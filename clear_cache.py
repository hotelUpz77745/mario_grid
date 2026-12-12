# Path: clear_cache.py
# Role: Алиас сервиса очистки кэша MarioGrid (clean_cache.py) для удобства вызова (по образцу NVDA)

from __future__ import annotations

import sys

from clean_cache import main

if __name__ == "__main__":
    sys.exit(main())
