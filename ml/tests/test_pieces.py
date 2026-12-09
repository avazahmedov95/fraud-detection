"""TabPFN's context: the hard rows, cut into pieces it can read (second_look.py)."""

import numpy as np

import second_look as SL


def test_the_matrix_cache_is_read_only_for_the_data_it_was_built_from(tmp_path, monkeypatch):
    import pandas as pd
    import dataset as D
    built = []

    def build(path):
        built.append(path)
        return pd.DataFrame({**{n: [1.0] for n in D.FEATURE_NAMES}, "label": [0]})
    monkeypatch.setattr(D, "build_matrix", build)
    csv, cache = tmp_path / "t.csv", str(tmp_path / "m.npz")
    csv.write_text("a\n1\n")
    D.cached_matrix(str(csv), cache)
    D.cached_matrix(str(csv), cache)
    assert len(built) == 1
    csv.write_text("a\n2\n")                     # regenerated
    D.cached_matrix(str(csv), cache)
    assert len(built) == 2


def test_every_piece_holds_all_the_fraud_and_honest_rows_only_from_the_given_ones_once():
    y = np.zeros(60_000, "int8")
    y[::20] = 1                                            # 3,000 fraud rows
    given = np.arange(10_000, 20_000)                      # 9,500 honest, 500 fraud
    pieces = SL.pieces(y, given)
    assert len(pieces) == SL.PIECES
    assert all(y[p].sum() == 3_000 and len(p) <= SL.TABPFN_ROWS for p in pieces)
    honest = np.concatenate([p[y[p] == 0] for p in pieces])
    assert len(np.unique(honest)) == len(honest) == SL.PIECES * (SL.TABPFN_ROWS - 3_000)
    assert np.isin(honest, given).all()


def test_the_hard_rows_are_ranked_just_under_the_alert_level():
    rng = np.random.default_rng(0)
    X = rng.random((20_000, 3))
    y = (X[:, 0] + rng.normal(0, 0.03, 20_000) > 0.95).astype(int)
    rows = SL.hard_rows(X, y, alert_share=0.02, share=0.10)
    assert abs(len(rows) - 2_000) < 100
    assert 0.88 < np.median(X[rows, 0]) < 0.97                # the rows ranked 2-12% from the top
