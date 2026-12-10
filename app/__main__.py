"""Entry point: ``python3 -m app`` or the Docker image's command."""
from __future__ import annotations

from .server import main

if __name__ == "__main__":
    main()
