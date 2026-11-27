"""Production entrypoint.  Runs schema bootstrap exactly once per worker."""

import os

from alertsvc.app import create_app
from alertsvc.watchdog import start_outage_watcher

app = create_app()
app.config["INIT_DB"]()
# Background outage registration: records a 停报 within ~1s of its deadline
# even when no requests arrive.  Each gunicorn worker runs one watcher; the
# registration itself is idempotent, so concurrent watchers cannot duplicate
# a segment.
start_outage_watcher(app)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
