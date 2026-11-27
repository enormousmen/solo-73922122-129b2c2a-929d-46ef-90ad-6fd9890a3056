"""Background outage (停报) registration.

While the process is running and the database is writable, the watcher opens
an outage record within ~1s of its deadline even when no HTTP requests
arrive.  Registration itself lives in :func:`alertsvc.db.register_outage_if_due`
and is idempotent, so any number of watcher threads (e.g. one per gunicorn
worker) plus the ingest-time backfill cannot record the same segment twice.
"""

from __future__ import annotations

import logging
import threading
import time

from . import db

log = logging.getLogger(__name__)

DEFAULT_CHECK_INTERVAL = 0.5


class OutageWatcher(threading.Thread):
    """Periodically registers due outages against the SQLite database."""

    def __init__(
        self,
        db_path: str,
        *,
        gap: float = db.OUTAGE_GAP_SECONDS,
        interval: float = DEFAULT_CHECK_INTERVAL,
    ):
        super().__init__(name="outage-watcher", daemon=True)
        self._db_path = db_path
        self._gap = float(gap)
        self._interval = float(interval)
        self._stop_event = threading.Event()

    def run(self) -> None:
        # The first tick runs immediately, so outages that expired while the
        # process was down are backfilled (with their original deadline) right
        # after startup.
        while not self._stop_event.is_set():
            try:
                conn = db.connect(self._db_path)
                try:
                    created = db.register_outage_if_due(
                        conn, now=time.time(), gap=self._gap
                    )
                finally:
                    conn.close()
                if created:
                    log.info(
                        "outage #%s registered, started at %.3f",
                        created["id"],
                        created["started_ts"],
                    )
            except Exception:  # DB unwritable this tick; try again shortly
                log.exception("outage watcher tick failed; will retry")
            self._stop_event.wait(self._interval)

    def stop(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        self.join(timeout)


def start_outage_watcher(app) -> OutageWatcher:
    """Start the watcher for a Flask app and keep a handle on it."""
    watcher = OutageWatcher(
        app.config["DATABASE"],
        gap=app.config["OUTAGE_GAP_SECONDS"],
        interval=app.config["OUTAGE_CHECK_INTERVAL"],
    )
    watcher.start()
    app.extensions["outage_watcher"] = watcher
    return watcher
