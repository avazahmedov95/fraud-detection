"""Retrains the model on the logged decisions and people's verdicts, and says
whether it should replace the served one (ml/README.md, Retraining). Nothing changes
until a person promotes it (.\\run.ps1 promote-model). The outcome goes to
models/retrain_status.json for the demo and to fraud.retrain_runs for Grafana.

    python retrain.py [--cache models_matrix.npz] [--every-hours 168]
"""
import argparse
import json
import os
import time
import traceback
from datetime import datetime, timezone

import joblib
import numpy as np
from sklearn.metrics import average_precision_score

import dataset as D
import train as T

CANDIDATE_DIR = os.path.join(T.MODELS_DIR, "candidate")
STATUS = os.path.join(T.MODELS_DIR, "retrain_status.json")
#: Fewer known frauds in the deciding rows, and a comparison is noise.
MIN_FRAUD = 30
#: With 30 known frauds one fraud moves F1 by about 3 points, so one comparison can be
#: luck: the deciding rows are drawn again DRAWS times, and the retrained model must
#: win at least SURE of them.
DRAWS = 1000
SURE = 0.95
#: Population stability index over which a feature has moved (under 0.1: stable).
PSI_MOVED = 0.25
#: Fewer recent decisions, and a PSI reads the sample, not the traffic.
MIN_DRIFT_ROWS = 1000
#: The newest decisions read, so memory stays bounded.
MAX_ROWS = 1_000_000
#: A client reports a missed fraud within about a week. Newer decisions know mostly
#: the frauds the served model held, which would favour it.
REPORT_DELAY_S = 7 * 86400
#: The ids of the demo's episodes (demo/server.py). They and its background replay,
#: which sends the held-out days' own ids, replay the days a promoted model is
#: measured on, so they are left out.
REPLAY_PREFIX = "replay-"


def warehouse():
    import clickhouse_connect
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.environ["CLICKHOUSE_USER"], password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.getenv("CLICKHOUSE_DB", "fraud"))


def logged(client):
    """The newest decisions with a whole feature vector, one per transfer, in the
    job's order: their ids, features, labels (what people called fraud) and the
    times they were decided."""
    n = len(D.FEATURE_NAMES)
    rows = client.query(
        "SELECT transaction_id, features, toUnixTimestamp(scored_at_job) FROM ("
        "SELECT transaction_id, features, scored_at_job FROM transactions_scored "
        "WHERE length(features) = %(n)s "
        "ORDER BY scored_at_job DESC LIMIT 1 BY transaction_id LIMIT %(cap)s) "
        "ORDER BY scored_at_job", parameters={"n": n, "cap": MAX_ROWS}).result_rows
    fraud = {r[0] for r in client.query(
        "SELECT transaction_id FROM cases FINAL "
        "WHERE disposition = 'CONFIRMED_FRAUD'").result_rows}
    X = np.array([r[1] for r in rows], dtype="float32").reshape(-1, n)
    y = np.array([r[0] in fraud for r in rows], dtype="int8")
    return [r[0] for r in rows], X, y, np.array([r[2] for r in rows], dtype="int64")


def held_out_ids(csv=T.CSV):
    """The ids of the dataset's held-out days, ordered as train.py orders them."""
    import pandas as pd
    df = pd.read_csv(csv, usecols=["transaction_id", "event_time"]).sort_values("event_time")
    return set(df["transaction_id"].iloc[T.cut_index(len(df)):])


def replays(ids, held_out):
    """Which logged decisions replay the held-out days."""
    return np.array([i.startswith(REPLAY_PREFIX) or i in held_out for i in ids], dtype=bool)


def settled(t):
    """The decisions made at least REPORT_DELAY_S before the newest one, by the clock
    they were decided on: clients report in real time."""
    return t <= t.max() - REPORT_DELAY_S


def split(n):
    """Where fitting ends and where the cut-off rows end, as in train.py."""
    cut = T.cut_index(n)
    return int(cut * T.FIT_SHARE), cut


def same_workload_cut(new, old, old_cut):
    """The new model's cut-off: as many alerts as the served model's on these rows."""
    k = int((old >= old_cut).sum())
    return float(np.sort(new)[::-1][k - 1]) if k else float(new.max()) + 1e-9


def read(y, p, cut):
    """The alerts at a cut-off and what they make of the known frauds."""
    alert = p >= cut
    n, caught, fraud = int(alert.sum()), int((alert & (y == 1)).sum()), int(y.sum())
    prec = caught / n if n else 0.0
    rec = caught / fraud if fraud else 0.0
    return {"alerts": n, "caught": caught, "fraud": fraud, "precision": prec, "recall": rec,
            "f1": 2 * prec * rec / (prec + rec) if prec + rec else 0.0,
            "pr_auc": float(average_precision_score(y, p)) if fraud else None}


def chance_better(y, old_alert, new_alert, draws=DRAWS, seed=0):
    """The share of redraws of the deciding rows, each row counted a Poisson(1) number
    of times, in which the retrained model's F1 beats the served one's."""
    keep = (y == 1) | old_alert | new_alert            # other rows move neither F1
    fraud, old, new = (a[keep].astype(int) for a in (y == 1, old_alert, new_alert))
    w = np.random.default_rng(seed).poisson(1.0, size=(draws, len(fraud)))
    known = w @ fraud

    def f1(alert):
        return 2 * (w @ (alert * fraud)) / np.maximum(w @ alert + known, 1)
    return float(np.mean(f1(new) > f1(old)))


def psi(ref, cur, bins=10):
    """How far a feature moved from `ref` to `cur` (population stability index) over
    `ref`'s deciles; NaN is a bin of its own."""
    seen = ref[~np.isnan(ref)]
    edges = np.unique(np.quantile(seen, np.linspace(0, 1, bins + 1)[1:-1])) if len(seen) else []

    def shares(x):
        nan = np.isnan(x)
        counts = np.bincount(np.searchsorted(edges, x[~nan], side="right"),
                             minlength=len(edges) + 1)
        counts = np.append(counts, nan.sum())
        return (counts + 0.5) / (counts.sum() + 0.5 * len(counts))

    p, q = shares(ref), shares(cur)
    return float(np.sum((q - p) * np.log(q / p)))


def drift(ref, cur):
    """Every feature's PSI, the most moved first."""
    out = {name: psi(ref[:, j], cur[:, j]) for j, name in enumerate(D.FEATURE_NAMES)}
    return dict(sorted(out.items(), key=lambda kv: -kv[1]))


def run(cache):
    """One retrain: too_few_rows, too_few_fraud, better or not_better, with figures."""
    with open(os.path.join(T.MODELS_DIR, "thresholds.json"), encoding="utf-8") as fh:
        served_cut = json.load(fh)["review"]
    served = joblib.load(os.path.join(T.MODELS_DIR, "model.joblib"))
    Xh, yh = D.cached_matrix(T.CSV, cache)
    # The rows the served model was fitted and tuned on; its test slice is left out.
    Xh, yh = Xh[:T.cut_index(len(yh))], yh[:T.cut_index(len(yh))]
    ids, X, y, t = logged(warehouse())
    replayed = replays(ids, held_out_ids())
    X, y, t = X[~replayed], y[~replayed], t[~replayed]
    fit, cut = split(len(y))
    status = {"logged": int(len(y)), "known_fraud": int(y.sum()),
              "replays_left_out": int(replayed.sum()),
              "needed": {"rows": MIN_DRIFT_ROWS, "fraud": MIN_FRAUD}}
    print(f"logged decisions: {len(y):,}, {int(y.sum())} of them called fraud by people; "
          f"{int(replayed.sum()):,} replays of the held-out days left out")
    if len(y) - fit < MIN_DRIFT_ROWS:
        print(f"too few to read drift or compare ({len(y) - fit} recent of the "
              f"{MIN_DRIFT_ROWS} needed): keep the served model")
        return dict(status, outcome="too_few_rows", recent=int(len(y) - fit))

    moved = drift(Xh, X[fit:])
    print(f"\n=== drift: the latest {len(y) - fit:,} decisions against the served "
          f"model's training rows (PSI; over {PSI_MOVED} = moved) ===")
    for name, v in list(moved.items())[:5]:
        print(f"  {name:<32}{v:7.3f}{'  MOVED' if v > PSI_MOVED else ''}")
    rate_then = float((served.predict(Xh[int(len(Xh) * T.FIT_SHARE):]) >= served_cut).mean())
    rate_now = float((served.predict(X[fit:]) >= served_cut).mean())
    print(f"  served model's alert rate: {rate_then:.3%} on its own cut-off rows, "
          f"{rate_now:.3%} now")
    status.update(recent=int(len(y) - fit), alert_rate={"then": rate_then, "now": rate_now},
                  moved=[n for n, v in moved.items() if v > PSI_MOVED])

    old_enough = settled(t)
    X, y = X[old_enough], y[old_enough]
    fit, cut = split(len(y))
    status.update(settling=int((~old_enough).sum()))
    print(f"\nthe last week's {status['settling']:,} decisions wait for clients' reports; "
          f"the {len(y):,} before them are compared")
    known = int(y[cut:].sum())
    if known < MIN_FRAUD:
        print(f"\nThe deciding rows hold {known} known frauds, under the {MIN_FRAUD} a "
              f"comparison needs: no candidate. Keep the served model.")
        return dict(status, outcome="too_few_fraud", deciding_fraud=known)
    hfit = int(len(yh) * T.FIT_SHARE)
    model, _ = T.fit_committee(np.vstack([Xh[:hfit], X[:fit]]),
                               np.concatenate([yh[:hfit], y[:fit]]))
    new_cut = same_workload_cut(model.predict(X[fit:cut]), served.predict(X[fit:cut]),
                                served_cut)
    old_p, new_p = served.predict(X[cut:]), model.predict(X[cut:])
    old, new = read(y[cut:], old_p, served_cut), read(y[cut:], new_p, new_cut)
    print(f"\n=== the latest {len(y) - cut:,} decisions, {known} known frauds, "
          f"neither model trained on them ===")
    for label, r in (("served", old), ("retrained", new)):
        print(f"  {label:<10} alerts {r['alerts']:>6}  caught {r['caught']:>5}  "
              f"precision {r['precision']:.1%}  recall {r['recall']:.1%}  F1 {r['f1']:.1%}  "
              f"PR-AUC {r['pr_auc']:.3f}")
    chance = chance_better(y[cut:], old_p >= served_cut, new_p >= new_cut)
    better = chance >= SURE
    print(f"\nThe retrained model's F1 is higher in {chance:.0%} of {DRAWS:,} redraws of these "
          f"rows; {SURE:.0%} are needed.")
    print("The retrained model is better here: promote it with .\\run.ps1 promote-model."
          if better else "The retrained model is not surely better here: keep the served one.")

    os.makedirs(CANDIDATE_DIR, exist_ok=True)
    joblib.dump(model, os.path.join(CANDIDATE_DIR, "model.joblib"))
    with open(os.path.join(CANDIDATE_DIR, "feature_names.json"), "w") as fh:
        json.dump(list(D.FEATURE_NAMES), fh, indent=2)
    with open(os.path.join(CANDIDATE_DIR, "thresholds.json"), "w") as fh:
        json.dump(dict(review=new_cut, chosen_on=dict(rows=cut - fit, fraud=int(y[fit:cut].sum()),
                                                       alerts_as_served=True),
                       committee=len(T.COMMITTEE_SEEDS)), fh, indent=2)
    with open(os.path.join(CANDIDATE_DIR, "metrics.json"), "w") as fh:
        json.dump(dict(pr_auc=new["pr_auc"], thresholds=dict(review=new_cut), at_review=new,
                       by_fraud_type={}, served=old, better=better, chance_better=chance,
                       drift=moved,
                       measured_on=f"the latest {len(y) - cut} logged decisions, "
                                   f"labelled by analysts' verdicts and clients' reports"),
                  fh, indent=2)
    print(f"candidate written to {CANDIDATE_DIR}/")
    return dict(status, outcome="better" if better else "not_better", deciding_fraud=known,
                served=old, retrained=new, chance_better=chance)


def write_status(status, every_hours):
    """The latest run's outcome, for the demo page."""
    with open(STATUS, "w", encoding="utf-8") as fh:
        json.dump(dict(status, at=time.time(), every_hours=every_hours), fh, indent=2)


RUN_COLUMNS = ["run_at", "outcome", "logged", "known_fraud", "settling", "deciding_fraud",
               "served_alerts", "served_caught", "served_f1", "new_alerts", "new_caught",
               "new_f1", "moved", "error"]


def run_row(status, at):
    """A run as a row of fraud.retrain_runs; what a short run did not reach is 0."""
    s, n = status.get("served") or {}, status.get("retrained") or {}
    return [datetime.fromtimestamp(at, timezone.utc), status.get("outcome", ""),
            status.get("logged", 0), status.get("known_fraud", 0), status.get("settling", 0),
            status.get("deciding_fraud", 0), s.get("alerts", 0), s.get("caught", 0),
            s.get("f1", 0.0), n.get("alerts", 0), n.get("caught", 0), n.get("f1", 0.0),
            status.get("moved", []), status.get("error", "")]


def record_run(status):
    """The run into fraud.retrain_runs, which Grafana shows; a failed write costs the row."""
    try:
        warehouse().insert("retrain_runs", [run_row(status, time.time())],
                           column_names=RUN_COLUMNS)
    except Exception as exc:                           # noqa: BLE001 - the schedule goes on
        print(f"the run was not recorded in ClickHouse: {exc}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cache", help="npz of the training matrix (X, y, names)")
    ap.add_argument("--every-hours", type=float,
                    help="run again every so many hours, for ever: the retrainer service")
    a = ap.parse_args()
    while True:
        try:
            outcome = run(a.cache)
        except Exception as exc:                       # noqa: BLE001 - the schedule goes on
            traceback.print_exc()
            outcome = {"outcome": "failed", "error": f"{type(exc).__name__}: {exc}"[:300]}
        write_status(outcome, a.every_hours)
        record_run(outcome)
        if not a.every_hours:
            break
        print(f"next retrain in {a.every_hours:g} h", flush=True)
        time.sleep(a.every_hours * 3600)
