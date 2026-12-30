"""CLI contract checks for run_transfermarkt_squads_replay."""

from __future__ import annotations

import json

import pytest

from dags.scripts import run_transfermarkt_squads_replay as cli

pytestmark = pytest.mark.unit


def test_squads_replay_cli_defaults():
    args = cli._build_parser().parse_args(["replay"])
    assert args.leagues_per_commit == 10
    assert args.io_workers == 16


def test_squads_replay_cli_status_skip_iceberg(tmp_path, capsys):
    (tmp_path / "wave3-plan.json").write_text('{"scopes": []}', encoding="utf-8")
    (tmp_path / "wave3-squads-bronze-progress.json").write_text("{}", encoding="utf-8")
    rc = cli.main(["status", "--wave-dir", str(tmp_path), "--skip-iceberg"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert isinstance(payload, dict)
