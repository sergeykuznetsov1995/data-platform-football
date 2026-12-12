"""Validate real Airflow 2.11.2 / Python 3.11 DagBag imports across all DAGs and contours."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Callable, Iterator

FOTMOB_ISOLATED_DAG_FILES = frozenset(
    {
        "dag_backfill_fotmob.py",
        "dag_collect_fotmob_players.py",
        "dag_ingest_fotmob.py",
        "dag_orchestrate_fotmob.py",
        "dag_refresh_fotmob.py",
        "dag_refresh_fotmob_c1.py",
        "dag_trigger_fotmob_daily.py",
    }
)


@contextmanager
def _scoped_env(overrides: dict[str, str | None]) -> Iterator[None]:
    saved = {k: os.environ.get(k) for k in overrides}
    try:
        for k, v in overrides.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        yield
    finally:
        for k, prev in saved.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev


def discover_all_dag_files(repo_root: Path) -> list[Path]:
    """Return every tracked `dag_*.py` under `dags/` and `deploy/*/dags/`."""
    found: list[Path] = []
    dags_dir = repo_root / "dags"
    if dags_dir.is_dir():
        found.extend(sorted(p for p in dags_dir.glob("dag_*.py") if p.is_file()))
    deploy_dir = repo_root / "deploy"
    if deploy_dir.is_dir():
        found.extend(sorted(p for p in deploy_dir.glob("*/dags/dag_*.py") if p.is_file()))
    return found


def _airflowignore_matches(ignore_path: Path, rel_path: str) -> bool:
    """Evaluate `.airflowignore` regex rules with Airflow's `#` comment-stripping semantics."""
    if not ignore_path.is_file():
        return False
    patterns: list[re.Pattern[str]] = []
    for raw in ignore_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        cleaned = re.sub(r"\s*#.*", "", raw).strip()
        if cleaned:
            patterns.append(re.compile(cleaned))
    if not patterns:
        return False
    parts = Path(rel_path).parts
    return any(
        any(p.search("/".join(parts[:depth])) for p in patterns)
        for depth in range(1, len(parts) + 1)
    )


def contour_specs(repo_root: Path) -> list[tuple[str, Path, Path]]:
    """Return `(contour_name, dags_source_dir, airflowignore_path)` tuples to verify."""
    specs: list[tuple[str, Path, Path]] = [
        ("sofascore", repo_root / "dags", repo_root / "deploy/sofascore/.airflowignore"),
        ("fotmob", repo_root / "dags", repo_root / "deploy/fotmob/isolated.airflowignore"),
        ("transfermarkt", repo_root / "dags", repo_root / "deploy/transfermarkt/.airflowignore"),
        ("whoscored", repo_root / "dags", repo_root / "deploy/whoscored/.airflowignore"),
        ("espn", repo_root / "deploy/espn/dags", repo_root / "deploy/espn/dags/.airflowignore"),
    ]
    shared_ignore = repo_root / "dags/.airflowignore"
    if _airflowignore_matches(shared_ignore, "utils/transfermarkt_native_v2.py"):
        specs.insert(0, ("shared", repo_root / "dags", shared_ignore))
    return specs


def verify_all_dags(
    repo_root: Path,
    dagbag_factory: Callable[..., object] | None = None,
) -> dict[str, int]:
    """Import every `dag_*.py` and validate contour directory walks with `.airflowignore`."""
    if dagbag_factory is None:
        from airflow.models import DagBag

        dagbag_factory = DagBag

    dag_files = discover_all_dag_files(repo_root)
    if not dag_files:
        raise SystemExit(f"no dag_*.py files found under {repo_root}")

    file_errors: list[str] = []
    task_counts: dict[str, int] = {}
    dag_owners: dict[str, str] = {}

    for dag_file in dag_files:
        rel = dag_file.relative_to(repo_root).as_posix()
        env_patch = (
            {"FOTMOB_ISOLATED_STACK": "1"}
            if dag_file.name in FOTMOB_ISOLATED_DAG_FILES
            else {"FOTMOB_ISOLATED_STACK": None}
        )
        with _scoped_env(env_patch):
            bag = dagbag_factory(
                dag_folder=str(dag_file),
                include_examples=False,
                safe_mode=False,
            )
        import_errors = getattr(bag, "import_errors", {})
        if import_errors:
            for err_path, err_msg in sorted(import_errors.items()):
                file_errors.append(f"{rel} ({err_path}): {err_msg}")
            continue
        dags = getattr(bag, "dags", {})
        if not dags:
            file_errors.append(f"{rel}: loaded 0 DAG objects")
            continue
        for dag_id, dag_obj in sorted(dags.items()):
            if dag_id in dag_owners:
                file_errors.append(
                    f"{rel} ({dag_id}): duplicate dag_id already defined in {dag_owners[dag_id]}"
                )
                continue
            dag_owners[dag_id] = rel
            tasks = getattr(dag_obj, "tasks", ())
            if len(tasks) < 1:
                file_errors.append(f"{rel} ({dag_id}): DAG has 0 tasks")
            task_counts[dag_id] = len(tasks)

    if file_errors:
        joined = "\n".join(file_errors)
        raise SystemExit(f"real Airflow per-file DAG import errors ({len(file_errors)}):\n{joined}")

    contour_errors: list[str] = []
    with tempfile.TemporaryDirectory(prefix="dpf-ci-contours-") as tmp:
        tmp_root = Path(tmp)
        for name, src_dir, ignore_path in contour_specs(repo_root):
            if not src_dir.is_dir():
                continue
            if name != "espn" and not ignore_path.is_file():
                contour_errors.append(f"[{name}] missing required .airflowignore: {ignore_path}")
                continue
            stage_dir = tmp_root / name
            shutil.copytree(src_dir, stage_dir, symlinks=True)
            if ignore_path.is_file():
                target_ignore = stage_dir / ".airflowignore"
                target_ignore.unlink(missing_ok=True)
                shutil.copyfile(ignore_path, target_ignore)
            contour_env = (
                {"FOTMOB_ISOLATED_STACK": "1"}
                if name == "fotmob"
                else {"FOTMOB_ISOLATED_STACK": None}
            )
            with _scoped_env(contour_env):
                bag = dagbag_factory(
                    dag_folder=str(stage_dir),
                    include_examples=False,
                    safe_mode=True,
                )
            import_errors = getattr(bag, "import_errors", {})
            if import_errors:
                for err_path, err_msg in sorted(import_errors.items()):
                    contour_errors.append(f"[{name}] {err_path}: {err_msg}")
            elif len(getattr(bag, "dags", {})) < 1:
                contour_errors.append(f"[{name}] loaded 0 DAGs from {src_dir}")

    if contour_errors:
        joined = "\n".join(contour_errors)
        raise SystemExit(f"real Airflow contour DagBag errors ({len(contour_errors)}):\n{joined}")

    return task_counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository root directory",
    )
    args = parser.parse_args(argv)
    counts = verify_all_dags(args.repo_root.resolve())
    print(f"Verified {len(counts)} DAGs across all contours with 0 import errors.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
