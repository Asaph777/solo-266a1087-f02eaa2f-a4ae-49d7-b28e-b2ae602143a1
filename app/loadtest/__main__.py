"""Entry point for the load-test container: ``python -m app.loadtest``."""
from __future__ import annotations

from .http_server import main

if __name__ == "__main__":
    main()
