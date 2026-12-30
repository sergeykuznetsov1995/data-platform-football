#!/usr/bin/env python3
"""Read-only Safe Auto-Deliver classifier for Transfermarkt (deploy/shared/auto_deliver_contract.md)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

SOURCE_ID = "transfermarkt"


def _load_shared():
    here = Path(__file__).resolve()
    candidates = (
        here.parents[1] / "shared" / "safe_auto_deliver_guard.py",
        Path("/root/data-platform-football/deploy/shared/safe_auto_deliver_guard.py"),
    )
    for candidate in candidates:
        if candidate.is_file():
            resolved = candidate.resolve()
            mod_name = f"dpf_shared_safe_auto_deliver_guard_{abs(hash(str(resolved)))}"
            existing = sys.modules.get(mod_name)
            if existing is not None:
                return existing
            spec = importlib.util.spec_from_file_location(mod_name, resolved)
            if spec is not None and spec.loader is not None:
                mod = importlib.util.module_from_spec(spec)
                sys.modules[mod_name] = mod
                spec.loader.exec_module(mod)
                return mod
    raise RuntimeError(f"shared safe_auto_deliver_guard.py not found near {here}")


_shared = _load_shared()
GuardDecision = _shared.GuardDecision


def classify_diff(
    changed_paths: list[str],
    diff_text: str = "",
    *,
    prod_sha: str = "",
    target_sha: str = "",
    include_shared: bool = True,
):
    return _shared.classify_diff_for_source(
        SOURCE_ID,
        changed_paths,
        diff_text,
        prod_sha=prod_sha,
        target_sha=target_sha,
        include_shared=include_shared,
    )


def evaluate_repo(
    repo_root: Path,
    prod_sha: str,
    target_sha: str,
    *,
    include_shared: bool = True,
):
    return _shared.evaluate_repo_for_source(
        SOURCE_ID,
        repo_root,
        prod_sha,
        target_sha,
        include_shared=include_shared,
    )


def build_parser():
    return _shared.build_parser(SOURCE_ID)


def main(argv: list[str] | None = None) -> int:
    return _shared.run_cli(SOURCE_ID, argv)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
