"""Allow ``python -m koality_gateway``."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
