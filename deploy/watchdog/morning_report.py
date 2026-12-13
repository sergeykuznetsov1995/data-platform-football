#!/usr/bin/env python3
"""Совместимая обёртка над /root/watchdog/status_page.py.

Старый монолитный скрипт morning_report.py (со сканами Trino и многочастной
простынёй в Telegram) выведен из эксплуатации 2026-12-07 и сохранён в архиве:
  /root/watchdog/morning_report.py.retired-20261207

Любой ручной вызов morning_report.py перенаправляется в status_page.py --notify
(без единого запроса к Trino).
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

if __package__:
    from . import status_page
else:
    _sibling = Path(__file__).resolve().with_name("status_page.py")
    _spec = importlib.util.spec_from_file_location("status_page", _sibling)
    if _spec is None or _spec.loader is None:
        raise ImportError(f"Cannot load sibling {_sibling}")
    status_page = importlib.util.module_from_spec(_spec)
    sys.modules.setdefault("status_page", status_page)
    _spec.loader.exec_module(status_page)


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    forwarded = ["--notify", "--force-collect"]
    if "--dry-run" in raw:
        forwarded.append("--dry-run")
    return status_page.main(forwarded)


if __name__ == "__main__":
    sys.exit(main())
