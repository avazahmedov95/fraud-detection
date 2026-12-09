"""The second look's artefacts beside the served model, chosen on the cut-off rows
(the held-out slice is not read):

  second_look.json  the band (served score from `from` up to `review`) and TabPFN's
                    cut-off in it; the job uses it only while `review` is its cut-off.
  second_look.npz   TabPFN's context: every fraud of the training slice and the honest
                    rows the model ranks just under its alert level, in pieces.

Runs where TabPFN is installed (.venv-models), after train.py and export_onnx.py:

    cd ml
    python second_look.py --cache models_matrix.npz --tabpfn-model <checkpoint>
"""
import argparse
import hashlib
import json
import os

import lightgbm as lgb
import numpy as np
from scipy.special import expit
from sklearn.impute import SimpleImputer
from sklearn.model_selection import StratifiedKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

import dataset as D
import train as T

#: The band: the highest-scored cutoff rows under the review cut-off.
BAND = 100
#: TabPFN refuses more than this many context rows on a CPU.
TABPFN_ROWS = 5_000
#: A gigabyte each in the service; two held as much of the band's fraud as five.
PIECES = 2
#: TabPFN's honest examples are the training rows ranked in this share just under the
#: alert level: random ones are nearly all plainly honest, these look like the band.
HARD = 0.03
#: Out-of-fold scores rank the training rows as the model ranks rows it has not seen.
FOLDS = 3
#: The cut-off sits this far under the F1 peak, a fraud row's own score: the service's
#: cached TabPFN answers within 1e-5 of the scores it was chosen on.
TIE = 1e-4


def hard_rows(X, y, alert_share, share=HARD, folds=FOLDS):
    """The rows whose out-of-fold scores rank them in the `share` just under the top
    `alert_share`, the share of rows the model alerts on."""
    score = np.zeros(len(y))
    for k, (fit, rest) in enumerate(StratifiedKFold(folds, shuffle=True, random_state=0).split(X, y)):
        model = T.make_model(T.class_weight(int(y[fit].sum()), int((y[fit] == 0).sum())), k)
        score[rest] = model.fit(X[fit], y[fit]).predict_proba(X[rest])[:, 1]
    top, low = np.quantile(score, 1 - alert_share), np.quantile(score, 1 - alert_share - share)
    return np.flatnonzero((score >= low) & (score < top))


def pieces(yfit, rows_from, count=PIECES, rows=TABPFN_ROWS, seed=42):
    """`count` pieces of at most `rows`: every fraud row in each, and the honest rows of
    `rows_from` dealt out between them."""
    fraud = np.flatnonzero(yfit == 1)
    honest = rows_from[yfit[rows_from] == 0]
    honest = np.random.default_rng(seed).permutation(honest)[:count * (rows - len(fraud))]
    return [np.concatenate([fraud, part]) for part in np.array_split(honest, count)]


def tabpfn_scores(Xfit, yfit, X, context, checkpoint):
    """TabPFN reading each piece as a one-member model; the mean over the pieces."""
    from tabpfn import TabPFNClassifier
    total = np.zeros(len(X))
    for k, rows in enumerate(context, 1):
        model = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                              TabPFNClassifier(model_path=checkpoint, n_estimators=1,
                                               random_state=k))
        model.fit(Xfit[rows], yfit[rows])
        total += model.predict_proba(X)[:, 1]
    return total / len(context)


def _sha256(path):
    """The weights the cut-off was chosen with; the service refuses any others."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--cache", help="npz of the training matrix (X, y, names)")
    ap.add_argument("--tabpfn-model", dest="tabpfn_model", required=True,
                    help="the TabPFN checkpoint the second-look service will load")
    args = ap.parse_args()

    with open(os.path.join(T.MODELS_DIR, "thresholds.json"), encoding="utf-8") as fh:
        review = json.load(fh)["review"]
    X, y = D.cached_matrix(T.CSV, args.cache)
    cut = T.cut_index(len(y))
    fit = int(cut * T.FIT_SHARE)
    Xfit, yfit, Xva, yva = X[:fit], y[:fit], X[fit:cut], y[fit:cut]
    booster = lgb.Booster(model_file=os.path.join(T.MODELS_DIR, "model.txt"))
    served = expit(booster.predict(Xva, raw_score=True))
    below = np.flatnonzero(served < review)
    band = below[np.argsort(-served[below])][:BAND]
    context = pieces(yfit, hard_rows(Xfit, yfit, float(np.mean(served >= review))))
    tab = tabpfn_scores(Xfit, yfit, Xva[band], context, args.tabpfn_model)

    spec = {"from": float(served[band[-1]]), "review": review,
            "cut": T.choose_review_cutoff(yva[band], tab) - TIE, "pieces": len(context),
            "checkpoint": os.path.basename(args.tabpfn_model),
            "checkpoint_sha256": _sha256(args.tabpfn_model),
            "chosen_on": {"rows": len(yva), "band": len(band),
                          "band_fraud": int(yva[band].sum())}}
    rows = np.concatenate(context)
    np.savez_compressed(os.path.join(T.MODELS_DIR, "second_look.npz"), X=Xfit[rows],
                        y=yfit[rows],
                        piece=np.repeat(np.arange(len(context)), [len(p) for p in context]))
    with open(os.path.join(T.MODELS_DIR, "second_look.json"), "w", encoding="utf-8") as fh:
        json.dump(spec, fh, indent=2)
    print(f"band from {spec['from']:.4f} to {review:.4f}, TabPFN holding at "
          f"{spec['cut']:.4f}; {len(rows):,} context rows in {len(context)} pieces")


if __name__ == "__main__":
    main()
