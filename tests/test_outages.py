"""Outage (停报) tracking: detection, backfill, restart and reset semantics."""

from __future__ import annotations

import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from alertsvc import db  # noqa: E402
from alertsvc.app import create_app  # noqa: E402
from alertsvc.watchdog import OutageWatcher  # noqa: E402

GAP = db.OUTAGE_GAP_SECONDS  # 5.0
T0 = 1_000.0


@pytest.fixture()
def conn(tmp_path):
    c = db.connect(str(tmp_path / "outage.db"))
    db.init_db(c, now=T0)
    yield c
    c.close()


def all_outages(conn):
    return conn.execute("SELECT * FROM outages ORDER BY id").fetchall()


# ---------------------------------------------------------------------------
# State machine: 待探测 -> 上报中 -> 停报中 -> recovered
# ---------------------------------------------------------------------------


def test_pending_before_first_sample(conn):
    outage = db.status(conn)["outage"]
    assert outage["state"] == "pending"
    assert outage["last_batch_at"] is None
    assert outage["deadline_ts"] is None
    assert outage["total"] == 0
    assert db.list_outages(conn)["items"] == []
    # Nothing to register while no batch was ever ingested.
    assert db.register_outage_if_due(conn, now=T0 + 3600) is None


def test_live_within_gap_and_deadline_exposed(conn):
    db.ingest_samples(conn, [100], now=T0)
    outage = db.status(conn, outage_gap=GAP, now=T0 + 1.0)["outage"]
    assert outage["state"] == "live"
    assert outage["last_batch_at"] == T0
    assert outage["deadline_ts"] == T0 + GAP
    assert outage["open"] is None


def test_background_registers_open_outage_at_original_deadline(conn):
    db.ingest_samples(conn, [120], now=T0)
    # Not yet due.
    assert db.register_outage_if_due(conn, now=T0 + GAP - 0.01) is None
    assert all_outages(conn) == []
    # Due: record opens at last_batch + gap, not at the check time.
    created = db.register_outage_if_due(conn, now=T0 + GAP + 0.4)
    assert created is not None
    assert created["started_ts"] == T0 + GAP
    assert created["ended_ts"] is None

    rows = all_outages(conn)
    assert len(rows) == 1
    assert rows[0]["started_ts"] == T0 + GAP
    assert rows[0]["ended_ts"] is None
    assert rows[0]["detected_by"] == "background"
    assert rows[0]["last_sample_id"] == 1

    outage = db.status(conn)["outage"]
    assert outage["state"] == "outage"
    assert outage["open"]["id"] == rows[0]["id"]


def test_same_segment_registered_only_once(conn):
    db.ingest_samples(conn, [100], now=T0)
    assert db.register_outage_if_due(conn, now=T0 + GAP + 0.1) is not None
    # Repeated background ticks must not duplicate the open segment.
    assert db.register_outage_if_due(conn, now=T0 + GAP + 0.6) is None
    assert db.register_outage_if_due(conn, now=T0 + GAP + 30) is None
    assert len(all_outages(conn)) == 1


def test_ingest_closes_open_outage(conn):
    db.ingest_samples(conn, [100], now=T0)
    db.register_outage_if_due(conn, now=T0 + GAP + 0.2)
    db.ingest_samples(conn, [100, 100], now=T0 + 12.0)

    rows = all_outages(conn)
    assert len(rows) == 1
    assert rows[0]["started_ts"] == T0 + GAP
    assert rows[0]["ended_ts"] == T0 + 12.0
    assert rows[0]["resume_sample_id"] == 2  # first sample of the resuming batch
    assert db.status(conn, now=T0 + 13.0)["outage"]["state"] == "live"
    # Later background ticks see a fresh batch: no new record.
    assert db.register_outage_if_due(conn, now=T0 + 13.0) is None
    assert len(all_outages(conn)) == 1


def test_ingest_backfills_whole_segment_when_background_missed(conn):
    """恢复上报时若已到期而后台尚未登记，按原到期时刻和本批入库时刻补齐整段。"""
    db.ingest_samples(conn, [100], now=T0)
    # No background registration happened; the next batch lands past the gap.
    db.ingest_samples(conn, [100], now=T0 + 9.0)

    rows = all_outages(conn)
    assert len(rows) == 1
    assert rows[0]["started_ts"] == T0 + GAP  # original deadline
    assert rows[0]["ended_ts"] == T0 + 9.0  # this batch's ingest time
    assert rows[0]["detected_by"] == "ingest"
    # The background must not re-record the same segment afterwards.
    assert db.register_outage_if_due(conn, now=T0 + 9.5) is None
    assert len(all_outages(conn)) == 1


def test_batches_within_gap_create_no_outage(conn):
    db.ingest_samples(conn, [100], now=T0)
    db.ingest_samples(conn, [100], now=T0 + 4.9)
    db.ingest_samples(conn, [100], now=T0 + 9.8)
    assert all_outages(conn) == []
    assert db.status(conn, now=T0 + 14.0)["outage"]["state"] == "live"


def test_multiple_segments_produce_multiple_records(conn):
    db.ingest_samples(conn, [100], now=T0)
    db.ingest_samples(conn, [100], now=T0 + 10.0)  # segment 1: [T0+5, T0+10]
    db.ingest_samples(conn, [100], now=T0 + 30.0)  # segment 2: [T0+15, T0+30]
    rows = all_outages(conn)
    assert len(rows) == 2
    assert (rows[0]["started_ts"], rows[0]["ended_ts"]) == (T0 + 5.0, T0 + 10.0)
    assert (rows[1]["started_ts"], rows[1]["ended_ts"]) == (T0 + 15.0, T0 + 30.0)


# ---------------------------------------------------------------------------
# Restart semantics
# ---------------------------------------------------------------------------


def test_restart_keeps_original_deadline_and_backfills(tmp_path):
    path = str(tmp_path / "restart.db")
    c1 = db.connect(path)
    db.init_db(c1, now=T0)
    db.ingest_samples(c1, [100], now=T0)
    c1.close()

    # "Restart" 20s later: the outage expired at T0+5 and is still ongoing.
    c2 = db.connect(path)
    db.init_db(c2, now=T0 + 20.0)
    created = db.register_outage_if_due(c2, now=T0 + 20.0)
    assert created is not None
    assert created["started_ts"] == T0 + GAP  # original deadline, not restart time

    # Recovery after restart closes the whole segment.
    db.ingest_samples(c2, [100], now=T0 + 25.0)
    rows = all_outages(c2)
    assert len(rows) == 1
    assert rows[0]["started_ts"] == T0 + GAP
    assert rows[0]["ended_ts"] == T0 + 25.0
    c2.close()


def test_restart_with_open_outage_does_not_duplicate(tmp_path):
    path = str(tmp_path / "restart_open.db")
    c1 = db.connect(path)
    db.init_db(c1, now=T0)
    db.ingest_samples(c1, [100], now=T0)
    assert db.register_outage_if_due(c1, now=T0 + 6.0) is not None
    c1.close()

    # Restart while the segment is still open: no second record.
    c2 = db.connect(path)
    db.init_db(c2, now=T0 + 60.0)
    assert db.register_outage_if_due(c2, now=T0 + 60.0) is None
    assert len(all_outages(c2)) == 1
    c2.close()


# ---------------------------------------------------------------------------
# Alert engine is driven by real samples only
# ---------------------------------------------------------------------------


def test_outage_does_not_inject_samples_or_alert_events(conn):
    db.ingest_samples(conn, [900, 900, 900], now=T0)  # live alert at 3rd breach
    db.register_outage_if_due(conn, now=T0 + 10.0)
    db.ingest_samples(conn, [100], now=T0 + 20.0)  # recovery by a real sample

    kinds = [
        r["kind"]
        for r in conn.execute("SELECT kind FROM alert_events ORDER BY id").fetchall()
    ]
    assert kinds == ["alert", "recovery"]
    # The outage did not create synthetic samples.
    assert conn.execute("SELECT COUNT(*) AS n FROM samples").fetchone()["n"] == 4
    # And the outage segment is recorded separately.
    rows = all_outages(conn)
    assert len(rows) == 1
    assert rows[0]["started_ts"] == T0 + GAP
    assert rows[0]["ended_ts"] == T0 + 20.0


# ---------------------------------------------------------------------------
# Demo reset
# ---------------------------------------------------------------------------


def test_demo_reset_clears_outages_and_returns_to_pending(conn):
    db.ingest_samples(conn, [100], now=T0)
    db.register_outage_if_due(conn, now=T0 + 6.0)
    assert len(all_outages(conn)) == 1

    db.reset_demo(conn, now=T0 + 7.0)
    assert all_outages(conn) == []
    outage = db.status(conn)["outage"]
    assert outage["state"] == "pending"
    assert outage["total"] == 0
    # No stale deadline survives the reset.
    assert db.register_outage_if_due(conn, now=T0 + 3600) is None


# ---------------------------------------------------------------------------
# HTTP surface
# ---------------------------------------------------------------------------


@pytest.fixture()
def app(tmp_path):
    application = create_app(
        {
            "DATABASE": str(tmp_path / "http.db"),
            "OUTAGE_GAP_SECONDS": 0.25,
            "OUTAGE_CHECK_INTERVAL": 0.05,
        }
    )
    application.config["INIT_DB"]()
    application.config["TESTING"] = True
    return application


@pytest.fixture()
def client(app):
    return app.test_client()


def test_http_outage_lifecycle(client, app):
    st = client.get("/api/status").get_json()
    assert st["outage"]["state"] == "pending"
    assert st["outage"]["gap_seconds"] == 0.25

    res = client.post("/api/samples", json={"duration_ms": 120})
    assert res.status_code == 201
    assert res.get_json()["outage"]["state"] == "live"
    assert client.get("/api/status").get_json()["outage"]["state"] == "live"

    # Past the (tiny) gap the status flips to outage even before the
    # background registers it.
    time.sleep(0.3)
    assert client.get("/api/status").get_json()["outage"]["state"] == "outage"

    # The background registration itself (driven directly here; the watcher
    # thread is covered below).
    conn = db.connect(app.config["DATABASE"])
    created = db.register_outage_if_due(conn, gap=app.config["OUTAGE_GAP_SECONDS"])
    conn.close()
    assert created is not None

    listed = client.get("/api/outages").get_json()
    assert listed["total"] == 1
    item = listed["items"][0]
    assert item["status"] == "ongoing"
    assert item["ended_ts"] is None
    assert item["detected_by"] == "background"

    # Resume: the record closes and the list shows the full segment.
    res = client.post("/api/samples", json={"duration_ms": 130})
    assert res.get_json()["outage"]["state"] == "live"
    listed = client.get("/api/outages").get_json()
    assert listed["total"] == 1
    item = listed["items"][0]
    assert item["status"] == "recovered"
    assert item["ended_ts"] is not None
    assert item["ended_ts"] >= item["started_ts"]
    assert item["duration_s"] == pytest.approx(
        item["ended_ts"] - item["started_ts"], abs=0.001
    )

    # Reset wipes the records and returns to 待探测.
    assert client.post("/api/demo/reset").status_code == 200
    assert client.get("/api/outages").get_json()["total"] == 0
    assert client.get("/api/status").get_json()["outage"]["state"] == "pending"


def test_http_ingest_backfill_when_background_absent(client):
    client.post("/api/samples", json={"duration_ms": 100})
    time.sleep(0.3)  # gap is 0.25s; nobody registers in the meantime
    client.post("/api/samples", json={"duration_ms": 100})
    listed = client.get("/api/outages").get_json()
    assert listed["total"] == 1
    item = listed["items"][0]
    assert item["status"] == "recovered"
    assert item["detected_by"] == "ingest"


# ---------------------------------------------------------------------------
# Background watcher thread
# ---------------------------------------------------------------------------


def test_watcher_registers_within_one_second_without_requests(tmp_path):
    """服务正常运行且库可写时，后台须在到期后 1 秒内登记，即使无人访问。"""
    path = str(tmp_path / "watched.db")
    conn = db.connect(path)
    db.init_db(conn)
    db.ingest_samples(conn, [100], now=time.time())
    conn.close()

    watcher = OutageWatcher(path, gap=0.3, interval=0.05)
    watcher.start()
    try:
        deadline = time.time() + 3.0
        row = None
        while time.time() < deadline:
            conn = db.connect(path)
            row = conn.execute("SELECT * FROM outages").fetchone()
            conn.close()
            if row is not None:
                break
            time.sleep(0.05)
        assert row is not None, "watcher did not register the outage"
        assert row["ended_ts"] is None
        # Registered within 1s of the deadline (started_ts == last_batch + gap).
        assert row["created_at"] - row["started_ts"] <= 1.0
    finally:
        watcher.stop()
    assert not watcher.is_alive()


def test_watcher_recovers_from_unwritable_db(tmp_path):
    """A transiently unwritable database must not kill the watcher thread."""
    path = str(tmp_path / "flaky.db")
    conn = db.connect(path)
    db.init_db(conn)
    db.ingest_samples(conn, [100], now=time.time())
    # Hold an exclusive lock so watcher ticks fail for a moment.
    conn.execute("BEGIN EXCLUSIVE")
    conn.execute("CREATE TABLE IF NOT EXISTS lock_probe (id INTEGER)")

    watcher = OutageWatcher(path, gap=0.2, interval=0.05)
    watcher.start()
    try:
        time.sleep(0.3)  # several failing ticks while we hold the lock
        conn.execute("ROLLBACK")
        conn.close()
        deadline = time.time() + 3.0
        row = None
        while time.time() < deadline:
            c2 = db.connect(path)
            row = c2.execute("SELECT * FROM outages").fetchone()
            c2.close()
            if row is not None:
                break
            time.sleep(0.05)
        assert row is not None, "watcher did not recover after the db became writable"
    finally:
        watcher.stop()
