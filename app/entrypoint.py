"""Image entry point: dispatch to the web, store or load-test process."""
from __future__ import annotations

import os

from .loadtest.http_server import main as loadtest_main
from .server import main as web_main
from .store.http_server import main as store_main


def main() -> None:
    role = os.environ.get("ROLE", "web")
    if role in ("store-legacy", "store-new", "store"):
        store_main()
    elif role == "loadtest":
        loadtest_main()
    else:
        web_main()


if __name__ == "__main__":
    main()
