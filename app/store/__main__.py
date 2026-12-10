"""Entry point for the store container: ``python -m app.store``."""
from __future__ import annotations

from .http_server import main

if __name__ == "__main__":
    main()
