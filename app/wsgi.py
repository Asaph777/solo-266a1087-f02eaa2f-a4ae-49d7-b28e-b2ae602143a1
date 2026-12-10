"""WSGI entry point: ``flask --app app.wsgi`` or ``python -m app.wsgi``."""
from __future__ import annotations

import os

from .server import app as flask_app

application = flask_app
app = flask_app

if __name__ == "__main__":
    flask_app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
                  threaded=True)
