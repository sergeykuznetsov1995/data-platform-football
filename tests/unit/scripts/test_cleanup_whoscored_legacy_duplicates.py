"""Unit tests for scripts/cleanup_whoscored_legacy_duplicates.py (#1482)."""

from __future__ import annotations

import pytest

from scripts import cleanup_whoscored_legacy_duplicates as cli


class _FakeRepo:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []
        self.closed = False

    def __enter__(self) -> "_FakeRepo":
        return self

    def __exit__(self, *_args: object) -> bool:
        self.closed = True
        return False

    def cleanup_legacy_scope_matches(
        self,
        *,
        league: str,
        season: str,
        dry_run: bool,
        optimize: bool,
        retention_threshold: str,
    ) -> dict[str, dict[str, int]]:
        self.calls.append(
            {
                "league": league,
                "season": season,
                "dry_run": dry_run,
                "optimize": optimize,
                "retention_threshold": retention_threshold,
            }
        )
        if league == "ENG-Premier League":
            return {
                "whoscored_events": {
                    "legacy_before": 1000,
                    "replaceable": 1000,
                    "deleted": 0 if dry_run else 1000,
                    "legacy_after": 1000 if dry_run else 0,
                    "v2_rows": 1200,
                }
            }
        return {}


@pytest.mark.unit
def test_cli_defaults_to_safe_dry_run_over_six_one_off_scopes():
    fake = _FakeRepo()
    report = cli.run([], repository_factory=lambda: fake)

    assert fake.closed is True
    assert report["dry_run"] is True
    assert report["optimize"] is False
    assert len(fake.calls) == 6
    assert all(call["dry_run"] is True for call in fake.calls)
    assert report["totals"] == {
        "legacy_before": 1000,
        "replaceable": 1000,
        "deleted": 0,
        "legacy_after": 1000,
    }


@pytest.mark.unit
def test_cli_execute_and_optimize_selected_scopes():
    fake = _FakeRepo()
    report = cli.run(
        [
            "--execute",
            "--optimize",
            "--retention-threshold",
            "14d",
            "--scope",
            "ENG-Premier League=2526",
            "--scope",
            "INT-World Cup=2026",
        ],
        repository_factory=lambda: fake,
    )

    assert fake.closed is True
    assert report["dry_run"] is False
    assert report["optimize"] is True
    assert [f"{c['league']}={c['season']}" for c in fake.calls] == [
        "ENG-Premier League=2526",
        "INT-World Cup=2026",
    ]
    assert all(c["retention_threshold"] == "14d" for c in fake.calls)
    assert report["totals"]["deleted"] == 1000


@pytest.mark.unit
def test_cli_rejects_optimize_without_execute_and_bad_scope():
    fake = _FakeRepo()
    with pytest.raises(SystemExit):
        cli.run(["--optimize"], repository_factory=lambda: fake)

    with pytest.raises(SystemExit):
        cli.run(
            ["--execute", "--optimize", "--retention-threshold", "bad"],
            repository_factory=lambda: fake,
        )

    with pytest.raises(SystemExit):
        cli.run(
            [
                "--scope",
                "ENG-Premier League=2526",
                "--scope",
                "ENG-Premier League=2526",
            ],
            repository_factory=lambda: fake,
        )
    assert fake.calls == []

    with pytest.raises(ValueError, match="Expected '<league>=<season>'"):
        cli.run(["--scope", "ENG-Premier League"], repository_factory=lambda: fake)
