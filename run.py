#!/usr/bin/env python3
"""Convenience launcher: ``python3 run.py [--port 8080]``.

Equivalent to ``python3 -m radio_play.server`` from the repository root.
"""

from radio_play.server import main

if __name__ == "__main__":
    raise SystemExit(main())
