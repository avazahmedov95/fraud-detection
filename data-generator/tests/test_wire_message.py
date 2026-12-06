"""What the producer actually puts on the wire: typed values, not the strings
csv.DictReader returns ("False" is truthy); and where a replay from a time starts."""

import csv
import io
import os
from datetime import datetime, timedelta

import pytest

import kafka_producer as P

_ROW = {
    "transaction_id": "t-1", "event_time": "2026-03-14T19:22:41",
    "sender_pinfl": "S1", "sender_card": "8600330000000001",
    "sender_network": "UZCARD", "receiver_pinfl": "R1",
    "receiver_card": "8600030000000002", "receiver_network": "UZCARD",
    "amount_uzs": "4800000", "device_id": "dev-1",
    "sender_region": "Tashkent City",
    "sender_balance_before": "9000000", "active_call": "False",
    "secs_login_to_confirm": "41.2",
}


def test_booleans_leave_as_booleans():
    msg = P._row_to_message(dict(_ROW))
    assert msg["active_call"] is False
    assert isinstance(msg["active_call"], bool)


def test_true_survives_too():
    msg = P._row_to_message(dict(_ROW, active_call="True"))
    assert msg["active_call"] is True


def test_numbers_leave_as_numbers():
    msg = P._row_to_message(dict(_ROW))
    assert msg["amount_uzs"] == 4_800_000 and isinstance(msg["amount_uzs"], int)
    assert msg["sender_balance_before"] == 9_000_000
    assert msg["secs_login_to_confirm"] == pytest.approx(41.2)


def test_a_malformed_latency_does_not_stop_the_stream():
    """One unparseable cell must not take down a replay of 50,000 rows."""
    msg = P._row_to_message(dict(_ROW, secs_login_to_confirm="n/a"))
    assert msg["secs_login_to_confirm"] == 0.0


def test_no_field_leaves_as_a_stringified_bool():
    """The general form: a field holding the text of a Python bool was never cast."""
    msg = P._row_to_message(dict(_ROW))
    offenders = [k for k, v in msg.items()
                 if isinstance(v, str) and v.strip() in ("True", "False")]
    assert not offenders, f"still travelling as text: {offenders}"


def test_the_payee_identity_is_not_on_the_wire():
    """receiver_pinfl must not travel: the sending bank sees a destination PAN, and
    the person behind it only for its own clients. sender_pinfl stays."""
    msg = P._row_to_message(dict(_ROW))
    assert "receiver_pinfl" not in msg
    assert msg["sender_pinfl"] == "S1"
    assert msg["receiver_card"] == "8600030000000002"


def test_the_ingress_hash_covers_only_fields_that_travel():
    """A hash over a field the message omits binds "", weakening it silently."""
    import integrity
    msg = P._row_to_message(dict(_ROW))
    missing = [f for f in integrity.INGRESS_FIELDS
               if f not in msg and f not in ("event_time",)]
    assert not missing, f"hashed but never sent: {missing}"


def test_the_issuer_is_not_on_the_wire():
    """The issuer is derived from the PAN's BIN, never carried by the message."""
    msg = P._row_to_message(dict(_ROW, sender_bank_name="X",
                                 receiver_bank_name="Y"))
    assert "sender_bank_name" not in msg and "receiver_bank_name" not in msg


def test_every_generated_row_survives_the_conversion():
    """Against the real dataset: a cast that throws on row 40,000 is not a cast."""
    here = os.path.dirname(os.path.abspath(__file__))
    csv_path = os.path.join(here, "..", "out", "transactions.csv")
    if not os.path.exists(csv_path):
        pytest.skip("dataset not generated")
    with open(csv_path, newline="", encoding="utf-8") as fh:
        for i, row in enumerate(csv.DictReader(fh)):
            msg = P._row_to_message(row)
            assert isinstance(msg["active_call"], bool), i
            assert isinstance(msg["amount_uzs"], int), i


def _replay_from(tmp_path, times, t, newline="\n"):
    """The ids a replay from time `t` sends, over a file holding `times` in order."""
    path = tmp_path / "rows.csv"
    lines = ["transaction_id,event_time,amount_uzs"]
    lines += [f"t{i},{x},{100 + i}" for i, x in enumerate(times)]
    path.write_bytes((newline.join(lines) + newline).encode())
    with open(path, "rb") as f:
        header = next(csv.reader([f.readline().decode()]))
        P.seek_time(f, datetime.fromisoformat(t), header.index("event_time"))
        rows = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", newline=""),
                              fieldnames=header)
        return [r["transaction_id"] for r in rows]


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_a_replay_starts_at_the_first_row_at_or_after_its_time(tmp_path, newline):
    times = ["2025-01-27T13:00:00", "2025-01-27T13:00:00.500000", "2025-01-27T13:00:01",
             "2025-01-27T13:00:01", "2025-01-27T13:05:00.250000"]
    def first(t):
        return (_replay_from(tmp_path, times, t, newline) or [None])[0]
    assert first("2025-01-27T12:00:00") == "t0"           # before the first row
    assert first("2025-01-27T13:00:00.500") == "t1"        # a row's own time
    assert first("2025-01-27T13:00:00.700") == "t2"        # between two rows
    assert first("2025-01-27T14:00:00") is None            # after the last row
    # Of two rows at one time, the first; and every row after it, whole.
    assert _replay_from(tmp_path, times, "2025-01-27T13:00:01", newline) == ["t2", "t3", "t4"]


def test_every_row_can_start_a_replay(tmp_path):
    base = datetime(2025, 1, 27)
    times = [(base + timedelta(milliseconds=1500 * (i // 2))).isoformat() for i in range(200)]
    for i, t in enumerate(times):                          # pairs share a time
        assert _replay_from(tmp_path, times, t)[0] == f"t{i - i % 2}", t
