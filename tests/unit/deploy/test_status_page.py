from __future__ import annotations

import fcntl
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from deploy.watchdog import morning_report, status_page

WATCHDOG_DIR = Path(__file__).resolve().parents[3] / "deploy" / "watchdog"


class StatusPageUnitTests(unittest.TestCase):
    def test_zero_trino_queries_in_code(self) -> None:
        src = (WATCHDOG_DIR / "status_page.py").read_text(encoding="utf-8")
        wrapper = (WATCHDOG_DIR / "morning_report.py").read_text(encoding="utf-8")
        forbidden = (
            "trino-ro.sh",
            "trino.dbapi",
            "SELECT count(*) FROM iceberg.",
            "iceberg.bronze.",
            "8443",
        )
        for marker in forbidden:
            self.assertNotIn(marker, src)
            self.assertNotIn(marker, wrapper)

    def test_redact_secrets_and_split_two_sentences(self) -> None:
        sample = (
            "url=http://proxyuser:supersecret123@10.0.0.1:8080 "
            "db=postgresql+psycopg2://airflow:S3cr3tP@ss@postgres:5432/airflow "
            "redis=redis://default:mypassword@redis:6379/0 "
            "Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9 "
            "Authorization: Basic dXNlcjpwYXNzd29yZA== "
            "tg=https://api.telegram.org/bot123456:ABCDEF_secret_token_987654321/sendMessage "
            "password='my_db_password' hash=$2a$14$abcdefghijklmnopqrstuv1234567890ABCDEFGHIJKLMN"
        )
        cleaned = status_page.redact_secrets(sample)
        self.assertNotIn("supersecret123", cleaned)
        self.assertNotIn("S3cr3tP@ss", cleaned)
        self.assertNotIn("mypassword", cleaned)
        self.assertNotIn("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9", cleaned)
        self.assertNotIn("dXNlcjpwYXNzd29yZA==", cleaned)
        self.assertNotIn("ABCDEF_secret_token_987654321", cleaned)
        self.assertNotIn("my_db_password", cleaned)
        self.assertIn("<REDACTED>", cleaned)
        self.assertIn("<BCRYPT_REDACTED>", cleaned)
        self.assertEqual(status_page.sql_lit("run'1"), "'run''1'")

        sents = status_page.split_two_sentences(
            "За сутки было 2 шт. Сбоев памяти 12.12. 09:00 МСК, но работают 5 сайтов. Красные SofaScore и FBref."
        )
        self.assertEqual(len(sents), 2)
        self.assertIn("09:00 МСК", sents[0])
        self.assertEqual(sents[1], "Красные SofaScore и FBref.")

        sents_date = status_page.split_two_sentences(
            "Срез на 12.12. Сервер в норме, работают 6 сайтов. На паузе Transfermarkt и Understat."
        )
        self.assertEqual(len(sents_date), 2)
        self.assertIn("На паузе Transfermarkt и Understat.", sents_date[1])

        sents_date2 = status_page.split_two_sentences(
            "Сервер в норме, работают 6 сайтов. Срез приёмки от 12.12. SofaScore и FotMob зелёные."
        )
        self.assertEqual(len(sents_date2), 2)
        self.assertIn("SofaScore и FotMob зелёные.", sents_date2[1])

    def test_pick_root_failed_task_skips_cleanup_task(self) -> None:
        fake_rows = [
            ["release_publication_lock", "-1", "1", "failed"],
            ["run_live_waves", "-1", "1", "failed"],
            ["validate_run", "-1", "0", "upstream_failed"],
        ]
        with mock.patch.object(status_page, "psql_rows", return_value=fake_rows):
            picked = status_page.pick_root_failed_task("postgres", "dag_ingest_fbref", "run_1")
        assert picked is not None
        self.assertEqual(picked["task_id"], "run_live_waves")

    def test_find_task_log_file_multi_root_and_extract_log_snippet_priority(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root_current = Path(tmp) / "release-new" / "logs"
            root_prev = Path(tmp) / "release-prev" / "logs"
            root_current.mkdir(parents=True)
            mapped_dir = (
                root_prev
                / "dag_id=dag_backfill_sofascore"
                / "run_id=scheduled__1"
                / "task_id=run_scope"
                / "map_index=2"
            )
            mapped_dir.mkdir(parents=True)
            log_file = mapped_dir / "attempt=1.log"
            log_file.write_text(
                "INFO normal modquad metric ok\n"
                "RuntimeError: upstream gateway 502\n"
                "INFO abort result: status=failed\n",
                encoding="utf-8",
            )

            found = status_page.find_task_log_file(
                [root_current, root_prev],
                "dag_backfill_sofascore",
                "scheduled__1",
                "run_scope",
                map_index=2,
                try_number=2,
            )
            self.assertEqual(found, log_file)
            one_liner, snippet = status_page.extract_log_snippet(found)
            self.assertIn("RuntimeError: upstream gateway 502", one_liner)
            self.assertNotIn("modquad", one_liner)
            self.assertIn("upstream gateway 502", snippet)

    def test_render_html_and_telegram_format(self) -> None:
        now = datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc)
        fake_server = {
            "id": "server",
            "kind": "server",
            "title": "Сервер и хранилище",
            "level": "green",
            "summary": "RAM свободно 20/63 ГБ",
            "meta": ["Контейнеры ядра: 10/10 ОК"],
            "error_preview": "",
            "error_copy": "",
        }
        fake_sites = [
            {
                "id": f"site_{i}",
                "kind": "site",
                "title": name,
                "level": "red" if i == 0 else ("pause" if i == 7 else "green"),
                "summary": "Тестовое описание <script>",
                "meta": ["Прошлый: ok"],
                "error_preview": "Ошибка <tag>" if i in (0, 7) else "",
                "error_copy": f"[{name}] Детали <secret>" if i in (0, 7) else "",
            }
            for i, name in enumerate(
                ("SofaScore", "FotMob", "WhoScored", "FBref", "ESPN", "Transfermarkt", "ClubElo", "Understat")
            )
        ]
        snapshot = {
            "generated_at_utc": "2026-12-07T06:00:00Z",
            "generated_at_msk": status_page.fmt_msk(now),
            "generated_epoch": int(now.timestamp()),
            "overall": "red",
            "counts": {"green": 7, "yellow": 1, "red": 1},
            "server": fake_server,
            "sites": fake_sites,
        }
        rendered = status_page.render_html(snapshot)
        self.assertIn("8 сайтов-источников", rendered)
        self.assertIn("Скопировать ошибку", rendered)
        self.assertIn("Скопировать детали", rendered)
        self.assertNotIn("<script>alert", rendered)
        self.assertIn("&lt;script&gt;", rendered)

        fb = status_page.fallback_two_sentences(snapshot)
        self.assertEqual(len(status_page.split_two_sentences(fb)), 2)

        tg = status_page.format_telegram_message(snapshot, fb)
        self.assertIn("09:00 МСК", tg)
        self.assertIn("https://football.sk-vpn-2026.uk/status/", tg)
        self.assertLess(len(tg), 900)

    def test_inspect_containers_handles_missing_health_key(self) -> None:
        ps_out = "clubelo-gw-clubelo_proxy_filter-1\npostgres"
        inspect_json = (
            '[{"Name":"/clubelo-gw-clubelo_proxy_filter-1","State":{"Status":"running","OOMKilled":false},'
            '"RestartCount":0,"HostConfig":{"Memory":0},"Id":"abc"},'
            '{"Name":"/postgres","State":{"Status":"running","Health":{"Status":"healthy"},"OOMKilled":false},'
            '"RestartCount":0,"HostConfig":{"Memory":1073741824},"Id":"def"}]'
        )
        with mock.patch.object(
            status_page,
            "run_cmd",
            side_effect=[(0, ps_out, ""), (0, inspect_json, "")],
        ):
            res = status_page.inspect_containers(["clubelo-gw-clubelo_proxy_filter-1", "postgres"])
        self.assertFalse(status_page.container_bad(res["clubelo-gw-clubelo_proxy_filter-1"]))
        self.assertFalse(status_page.container_bad(res["postgres"]))

    def test_only_msk_hour_gate_skips_other_hours(self) -> None:
        other_hour = (datetime.now(status_page.MSK).hour + 1) % 24
        with mock.patch.object(status_page, "collect_snapshot") as m_collect:
            rc = status_page.main(["--notify", "--only-msk-hour", str(other_hour)])
        self.assertEqual(rc, 0)
        m_collect.assert_not_called()

    def test_morning_report_wrapper_forwards_dry_run(self) -> None:
        with mock.patch.object(status_page, "main", return_value=0) as m_main:
            rc = morning_report.main(["--dry-run"])
        self.assertEqual(rc, 0)
        m_main.assert_called_once_with(["--notify", "--force-collect", "--dry-run"])

    def test_parse_handoff_meta_extracts_fields_beyond_1600b_and_strips_comments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sofascore-latest.md"
            preamble = "x" * 1800 + "\n"
            p.write_text(
                preamble
                + "<!-- handoff-meta\nsource: sofascore\nprod_sha: 2f8a095f # текущий бой\n"
                "delivery_mode: auto # автодоставка\nneeds_owner: false\n"
                'owner_action: "Выкат #2616 после 17.12"\nupdated_msk: 2026-12-08 07:50\n-->\n\n## Body\n',
                encoding="utf-8",
            )
            meta = status_page.parse_handoff_meta(p)
        self.assertEqual(meta["source"], "sofascore")
        self.assertEqual(meta["prod_sha"], "2f8a095f")
        self.assertEqual(meta["delivery_mode"], "auto")
        self.assertEqual(meta["needs_owner"], "false")
        self.assertEqual(meta["owner_action"], "Выкат #2616 после 17.12")

    def test_parse_delivered_journal_sha_and_fbref_manifest_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            journal = tdir / "journal.log"
            journal.write_text(
                "2026-12-09 18:10 МСК доставлено: sha=31d9300f ok\n"
                "2026-12-10 12:00 МСК нечего доставлять, база сдвинута sha=a7c98d00\n"
                "2026-12-12 10:00 МСК mode=--check кандидат sha=6e377d5c\n"
                "2026-12-12 10:05 МСК стоп: ОТМЕНА (флаг .off) sha=6e377d5c\n",
                encoding="utf-8",
            )
            missing_acc = tdir / "missing-accepted"
            self.assertEqual(
                status_page._parse_delivered_journal_sha(journal, (missing_acc,)),
                "a7c98d00",
            )

            # Rollback accepted vs unconfirmed
            journal_rb = tdir / "journal_rb.log"
            journal_rb.write_text(
                "2026-12-09 18:10 МСК доставлено: sha=31d9300f ok\n"
                "2026-12-11 09:00 МСК ручной откат deadbeef принят\n"
                "2026-12-11 09:05 МСК ручной откат badcafe0 НЕ подтверждён\n",
                encoding="utf-8",
            )
            self.assertEqual(status_page._parse_delivered_journal_sha(journal_rb), "deadbeef")

            # FBref verified manifest resolution
            m1 = tdir / "fbref-delivery-20261027" / "state-2606"
            m1.mkdir(parents=True)
            (m1 / "manifest.json").write_text(
                '{"phase": "verified", "source": "6a758eb71b83e65d092daddd887ce5635753cf15"}',
                encoding="utf-8",
            )
            self.assertEqual(status_page._resolve_fbref_verified_manifest_sha(tdir), "6a758eb7")

    def test_collect_control_plane_scans_all_handoffs_and_overlays_live_hold(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            hdir = Path(tmp) / "handoffs"
            hdir.mkdir()
            hold_file = Path(tmp) / "sofascore-auto-deliver.off"
            hold_file.write_text("hold until 17.12\n", encoding="utf-8")

            # Source handoff with auto + live .off hold + explicit needs_owner: false (should NOT spam owner_queue)
            (hdir / "sofascore-latest.md").write_text(
                "<!-- handoff-meta\nsource: sofascore\nprod_sha: aaaaaaaa\n"
                "delivery_mode: auto\nneeds_owner: false\n"
                'owner_action: "Ждём финиш приёмки 17.12"\nupdated_msk: 2026-12-12 10:00\n-->\n',
                encoding="utf-8",
            )
            # Non-source oversized + stale handoff + needs_owner: true
            (hdir / "fotmob-silver-latest.md").write_text(
                "<!-- handoff-meta\nsource: FotMob Silver\nneeds_owner: true\n"
                'owner_action: "Подтвердить выкат Silver"\nupdated_msk: 2026-11-20 10:00\n-->\n'
                + ("A" * 16000),
                encoding="utf-8",
            )

            hold_paths = {"sofascore": (("sofascore-auto-deliver.off", hold_file),)}
            with (
                mock.patch.object(status_page, "resolve_source_prod_sha", return_value="aaaaaaaa"),
                mock.patch.object(status_page, "count_master_gap", return_value=3),
            ):
                cp = status_page.collect_control_plane(
                    now,
                    {},
                    handoffs_dir=hdir,
                    hold_paths=hold_paths,
                    repo_root=Path(tmp) / "no-repo",
                )

            ss_row = next(r for r in cp["delivery_rows"] if r["site_id"] == "sofascore")
            self.assertEqual(ss_row["delivery_mode"], "held (sofascore-auto-deliver.off)")
            # Explicit needs_owner: false keeps sofascore out of owner_queue despite +3 pending commits
            queue_ids = {q["site_id"] for q in cp["owner_queue"]}
            self.assertNotIn("sofascore", queue_ids)
            # Non-source handoff with needs_owner: true is included
            self.assertIn("fotmob-silver", queue_ids)
            # Oversized and >7d stale handoffs are detected across all *-latest.md
            self.assertTrue(any("fotmob-silver-latest.md" in x for x in cp["hygiene"]["oversized_handoffs"]))
            self.assertIn("fotmob-silver-latest.md", cp["hygiene"]["stale_handoffs"])

    def test_render_html_and_telegram_with_control_plane_and_owner_queue(self) -> None:
        now = datetime(2026, 12, 8, 6, 0, tzinfo=timezone.utc)
        snapshot = {
            "generated_at_utc": "2026-12-08T06:00:00Z",
            "generated_at_msk": status_page.fmt_msk(now),
            "generated_epoch": int(now.timestamp()),
            "overall": "green",
            "counts": {"green": 9, "yellow": 0, "red": 0},
            "server": {
                "id": "server",
                "kind": "server",
                "title": "Сервер и хранилище",
                "level": "green",
                "summary": "RAM OK",
                "meta": [],
                "error_preview": "",
                "error_copy": "",
            },
            "sites": [],
            "control_plane": {
                "delivery_rows": [
                    {
                        "site_id": "fbref",
                        "title": "FBref",
                        "prod_sha": "714a1baa",
                        "pending_commits": 2,
                        "delivery_mode": "manual",
                        "needs_owner": True,
                        "owner_action": "Выкат <Wave2A>",
                    }
                ],
                "owner_queue": [
                    {
                        "site_id": "fbref",
                        "title": "FBref",
                        "reason": "Выкат <Wave2A>",
                        "pending_commits": 2,
                    }
                ],
                "hygiene": {
                    "worktrees_count": 12,
                    "oversized_handoffs": [],
                    "stale_handoffs": ["old-latest.md"],
                    "swap_used_pct": 45,
                },
            },
        }
        rendered = status_page.render_html(snapshot)
        self.assertIn("Пульт доставки и решений", rendered)
        self.assertIn("Выкат &lt;Wave2A&gt;", rendered)
        self.assertIn("Worktrees: 12", rendered)
        self.assertIn("Handoffs &gt;7дн: old-latest.md", rendered)
        fb = status_page.fallback_two_sentences(snapshot)
        tg = status_page.format_telegram_message(snapshot, fb)
        self.assertIn("📌 Ждут решения (1): FBref", tg)
        self.assertLess(len(tg), 900)

    def test_parse_ledger_today_bytes_avoids_double_counting_partial_head_and_auto_expands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "paid_requests.jsonl"
            lines = [
                '{"event_type":"bytes","occurred_at":"2026-12-07T23:59:00+00:00","bytes":9999}',
                '{"event_type":"bytes","occurred_at":"2026-12-08T01:00:00+00:00","bytes":1000}',
                '{"event_type":"lease_closed","occurred_at":"2026-12-08T01:01:00+00:00","total_bytes":1000}',
                '{"event_type":"bytes","occurred_at":"2026-12-08T02:00:00+00:00","bytes":248}',
            ]
            ledger.write_text("\n".join(lines) + "\n", encoding="utf-8")
            self.assertEqual(status_page.parse_ledger_today_bytes(ledger, "2026-12-08"), 1248)
            # Explicit small tail buffer without auto_expand drops truncated first line cleanly.
            self.assertEqual(
                status_page.parse_ledger_today_bytes(ledger, "2026-12-08", max_tail_bytes=95),
                248,
            )
            # With auto_expand=True, window expands until the start of today_utc is covered.
            self.assertEqual(
                status_page.parse_ledger_today_bytes(ledger, "2026-12-08", max_tail_bytes=95, auto_expand=True),
                1248,
            )

    def test_fetch_gateway_health_uses_python_dash_S_and_curl_fallback(self) -> None:
        payload = '{"live_exit_count": 40, "dead_exit_count": 0, "daily_total_bytes": 1048576, "daily_budget_bytes": 10485760}'
        with mock.patch.object(
            status_page,
            "run_cmd",
            side_effect=[(78, "", "guard"), (0, payload, "")],
        ) as m_run:
            health = status_page.fetch_gateway_health("sofascore_gw_951")
        self.assertEqual(m_run.call_args_list[0].args[0][:5], ["docker", "exec", "sofascore_gw_951", "python3", "-S"])
        self.assertEqual(m_run.call_args_list[1].args[0][:4], ["docker", "exec", "sofascore_gw_951", "curl"])
        self.assertEqual(health["live_exit_count"], 40)
        self.assertEqual(health["daily_total_bytes"], 1048576)
        self.assertEqual(health["daily_budget_bytes"], 10485760)

    def test_collect_proxy_spend_alerts_html_telegram_and_stale_bytes_fallback(self) -> None:
        now = datetime(2026, 12, 8, 7, 50, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fb_dir = root / "fb"
            tm_dir = root / "tm"
            pl_dir = root / "players"
            fb_dir.mkdir()
            tm_dir.mkdir()
            pl_dir.mkdir()
            (fb_dir / "bytes.json").write_text(
                '{"total_mb":2012.0,"daily":{"day":"2026-12-08","total_bytes":858993459,"budget_bytes":1073741824}}',
                encoding="utf-8",
            )
            (tm_dir / "bytes.json").write_text(
                '{"total_mb":132.0,"daily":{"day":"2026-12-08","total_bytes":0,"budget_bytes":null}}',
                encoding="utf-8",
            )
            (tm_dir / "paid_requests.jsonl").write_text(
                '{"event_type":"bytes","occurred_at":"2026-12-08T05:00:00+00:00","bytes":2097152}\n',
                encoding="utf-8",
            )
            # Stale bytes.json from 2 days ago WITH budget_bytes set: must fall back to /health or ledger!
            (pl_dir / "bytes.json").write_text(
                '{"total_mb":50.0,"daily":{"day":"2026-12-06","total_bytes":999999,"budget_bytes":536870912}}',
                encoding="utf-8",
            )
            (pl_dir / "paid_requests.jsonl").write_text(
                '{"event_type":"bytes","occurred_at":"2026-12-08T06:00:00+00:00","bytes":3145728}\n',
                encoding="utf-8",
            )
            containers = {
                "fbref_gw": {"status": "running"},
                "tm_gw": {"status": "running"},
                "pl_gw": {"status": "running"},
            }
            gateways = (
                ("fbref", "FBref", "fbref_gw", fb_dir),
                ("transfermarkt", "Transfermarkt", "tm_gw", tm_dir),
                ("players", "SofaScore players", "pl_gw", pl_dir),
            )
            health_map = {
                "fbref_gw": {"live_exit_count": 57, "dead_exit_count": 1, "registry_bytes": 52_000_000, "registry_limit_bytes": 60_000_000},
                "tm_gw": {"live_exit_count": 36, "dead_exit_count": 0},
                "pl_gw": {"live_exit_count": 20, "dead_exit_count": 0},
            }
            with mock.patch.object(
                status_page,
                "fetch_gateway_health",
                side_effect=lambda c: health_map[c],
            ):
                ps = status_page.collect_proxy_spend(now, containers, gateways=gateways)

            self.assertEqual(ps["rows"][0]["today_mib"], 819.2)
            self.assertEqual(ps["rows"][1]["today_mib"], 2.0)
            self.assertEqual(ps["rows"][2]["today_mib"], 3.0)
            self.assertGreaterEqual(len(ps["alerts"]), 3)

            html_out = status_page.render_proxy_spend_html(ps)
            self.assertIn("Трафик и бюджеты шлюзов", html_out)
            self.assertIn("819.2 / 1024 МБ (80%)", html_out)
            self.assertIn("нет суточного лимита", html_out)

            snap = {
                "generated_at_utc": "2026-12-08T07:50:00Z",
                "generated_at_msk": status_page.fmt_msk(now),
                "generated_epoch": int(now.timestamp()),
                "overall": "green",
                "counts": {"green": 9, "yellow": 0, "red": 0},
                "server": {"id": "server", "kind": "server", "title": "Сервер", "level": "green", "summary": "OK", "meta": []},
                "sites": [],
                "proxy_spend": ps,
            }
            tg = status_page.format_telegram_message(snap, "Сервер в норме, 8 сайтов ок. Все чисто.")
            self.assertIn("💰 Прокси сегодня:", tg)
            self.assertIn("FBref 819.2", tg)
            self.assertIn("⚠️", tg)
            self.assertIn("(+ WhoScored direct)", tg)

    def test_collect_storage_hygiene_signals_healthy_and_alerts(self) -> None:
        now = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            bdir = Path(tmp)
            # Local-only backup (offsite not_configured) must surface YELLOW, while paused utility DAGs do not false-yellow
            (bdir / "last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T05:21:16Z","rc":0,"offsite_sync":{"status":"not_configured"}}',
                encoding="utf-8",
            )
            (bdir / "restore_drill_last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T06:25:03Z","rc":0}',
                encoding="utf-8",
            )
            red, yellow, meta = status_page.collect_storage_hygiene_signals(
                now,
                backup_dir=bdir,
                fetch_maint_runs=lambda: [
                    ["dag_iceberg_maintenance_daily", "success", "2026-12-09T04:00:00Z", "f"],
                    ["dag_iceberg_maintenance", "success", "2026-12-07T04:00:00Z", "f"],
                    ["dag_ingest_matchhistory", "failed", "2026-12-08T04:00:00Z", "t"],
                    ["dag_e3_backfill", "failed", "2026-12-01T04:00:00Z", "t"],
                ],
            )
            self.assertEqual(red, [])
            self.assertEqual(yellow, ["Бэкап только локальный (offsite не настроен)"])
            self.assertIn("Бэкап: локально (2026-12-09, без offsite)", meta)
            self.assertIn("DR-тест: ОК (2026-12-09)", meta)
            self.assertIn("Iceberg уборка: ОК", meta)

            # Full offsite=ok + all sections/checks ok -> completely GREEN (red=[], yellow=[])
            all_secs = ",".join(f'"{s}":{{"ok":true}}' for s in status_page._REQUIRED_BACKUP_SECTIONS)
            all_chks = ",".join(f'"{c}":{{"ok":true}}' for c in status_page._REQUIRED_DRILL_CHECKS)
            (bdir / "last.json").write_text(
                f'{{"date":"2026-12-09","finished_at":"2026-12-09T05:21:16Z","rc":0,'
                f'"offsite_sync":{{"status":"ok"}},"sections":{{{all_secs}}}}}',
                encoding="utf-8",
            )
            (bdir / "restore_drill_last.json").write_text(
                f'{{"date":"2026-12-09","finished_at":"2026-12-09T06:25:03Z","rc":0,"checks":{{{all_chks}}}}}',
                encoding="utf-8",
            )
            red_ok, yellow_ok, meta_ok = status_page.collect_storage_hygiene_signals(
                now,
                backup_dir=bdir,
                fetch_maint_runs=lambda: [
                    ["dag_iceberg_maintenance_daily", "success", "2026-12-09T04:00:00Z", "f"],
                ],
            )
            self.assertEqual(red_ok, [])
            self.assertEqual(yellow_ok, [])
            self.assertIn("Бэкап: ОК (2026-12-09, offsite)", meta_ok)

            # Failed sub-section despite rc=0 + failed drill check despite rc=0 -> RED
            (bdir / "last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T05:21:16Z","rc":0,'
                '"offsite_sync":{"status":"ok"},"sections":{"pg_main":{"ok":false}}}',
                encoding="utf-8",
            )
            (bdir / "restore_drill_last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T06:25:03Z","rc":0,'
                '"checks":{"iceberg_readback":{"ok":false}}}',
                encoding="utf-8",
            )
            red_sec, _, _ = status_page.collect_storage_hygiene_signals(
                now, backup_dir=bdir, fetch_maint_runs=lambda: [["dag_iceberg_maintenance_daily", "success", "2026-12-09T04:00:00Z", "f"]],
            )
            self.assertTrue(any("Сбой секций полного бэкапа" in r for r in red_sec))
            self.assertTrue(any("DR:" in r for r in red_sec))

            # Stale backup (>30h) + failed DR + stale daily maintenance (>36h) + failed weekly & utility DAG
            (bdir / "last.json").write_text(
                '{"date":"2026-12-07","finished_at":"2026-12-07T05:00:00Z","rc":0,"offsite_sync":{"status":"ok"}}',
                encoding="utf-8",
            )
            (bdir / "restore_drill_last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T06:25:03Z","rc":1}',
                encoding="utf-8",
            )
            red2, yellow2, meta2 = status_page.collect_storage_hygiene_signals(
                now,
                backup_dir=bdir,
                fetch_maint_runs=lambda: [
                    ["dag_iceberg_maintenance_daily", "success", "2026-12-07T04:00:00Z"],
                    ["dag_iceberg_maintenance", "failed", "2026-12-08T04:00:00Z"],
                    ["dag_proxy_traffic_report", "failed", "2026-12-09T04:00:00Z"],
                ],
            )
            self.assertTrue(any("устарел" in r for r in red2))
            self.assertTrue(any("DR" in r for r in red2))
            self.assertTrue(any("dag_iceberg_maintenance_daily устарел" in y for y in yellow2))
            self.assertTrue(any("dag_iceberg_maintenance упал" in y for y in yellow2))
            self.assertTrue(any("dag_proxy_traffic_report упал" in y for y in yellow2))
            self.assertIn("Iceberg уборка: сбой", meta2)

            # Failed backup rc != 0, stale DR (>9d), and empty maintenance history
            (bdir / "last.json").write_text(
                '{"date":"2026-12-09","finished_at":"2026-12-09T05:21:16Z","rc":1}',
                encoding="utf-8",
            )
            (bdir / "restore_drill_last.json").write_text(
                '{"date":"2026-11-28","finished_at":"2026-11-28T05:00:00Z","rc":0}',
                encoding="utf-8",
            )
            red3, yellow3, _ = status_page.collect_storage_hygiene_signals(
                now, backup_dir=bdir, fetch_maint_runs=lambda: [],
            )
            self.assertTrue(any("Сбой полного бэкапа" in r for r in red3))
            self.assertTrue(any("старше 9 дн." in y for y in yellow3))
            self.assertTrue(any("Нет завершённых прогонов dag_iceberg_maintenance_daily" in y for y in yellow3))

    def test_evaluate_standard_site_missing_primary_dag_and_secondary_green_lie(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        all_conts = {"db": {"status": "running", "health": "healthy"}}

        missing_overview = {
            "dag_main": {"exists": False, "paused": False, "running": None, "last_done": None, "green_lie": False},
        }
        with mock.patch.object(status_page, "fetch_dag_overview", return_value=missing_overview):
            card_red = status_page.evaluate_standard_site(
                site_id="demo",
                title="Demo",
                now=now,
                metadb="db",
                log_root=Path("/nonexistent"),
                primary_dag="dag_main",
                required_containers=("db",),
                all_containers=all_conts,
            )
        self.assertEqual(card_red["level"], "red")
        self.assertIn("отсутствует в метабазе", card_red["summary"])

        sec_green_lie_overview = {
            "dag_main": {
                "exists": True,
                "paused": False,
                "running": None,
                "last_done": {"run_id": "r1", "state": "success", "start": now, "end": now},
                "green_lie": False,
            },
            "dag_sec": {
                "exists": True,
                "paused": False,
                "running": None,
                "last_done": {"run_id": "r2", "state": "success", "start": now, "end": now},
                "green_lie": True,
            },
        }
        with (
            mock.patch.object(status_page, "fetch_dag_overview", return_value=sec_green_lie_overview),
            mock.patch.object(status_page, "build_dag_error_copy", return_value=("sec failed task", "details")),
        ):
            card_yellow = status_page.evaluate_standard_site(
                site_id="demo",
                title="Demo",
                now=now,
                metadb="db",
                log_root=Path("/nonexistent"),
                primary_dag="dag_main",
                secondary_dags=("dag_sec",),
                required_containers=("db",),
                all_containers=all_conts,
            )
        self.assertEqual(card_yellow["level"], "yellow")
        self.assertIn("dag_sec", card_yellow["summary"])

    def test_collect_server_card_reports_import_errors_and_cgroup_oom_deltas(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        names = (*status_page.CORE_CONTAINERS, *status_page.SCHEDULER_CONTAINERS, *status_page.PROXY_CONTAINERS)
        all_conts = {
            name: {
                "status": "running",
                "health": "healthy",
                "restarts": 0,
                "mem_limit_gib": 4.0,
                "anon_gib": 1.0,
                "oom_kills": 2 if name == "postgres" else 0,
                "oom_killed_flag": name == "postgres",
            }
            for name in names
        }
        with tempfile.TemporaryDirectory() as tmp:
            oom_state = Path(tmp) / "cgroup_oom_state.json"
            with (
                mock.patch.object(status_page, "run_cmd", return_value=(0, "", "")),
                mock.patch.object(status_page, "collect_storage_hygiene_signals", return_value=([], [], ["Бэкап: ОК"])),
            ):
                # First run seeds baseline from historical running container counters -> green (no permanent false-yellow!)
                card_seed = status_page.collect_server_card(
                    now,
                    all_conts,
                    import_errors_by_db={},
                    cgroup_oom_state_path=oom_state,
                    persist_state=True,
                )
                self.assertEqual(card_seed["level"], "green")

                # Subsequent increment (+1 on postgres) + import_error -> yellow with both signals
                all_conts["postgres"]["oom_kills"] = 3
                card_delta = status_page.collect_server_card(
                    now,
                    all_conts,
                    import_errors_by_db={"postgres": 2},
                    cgroup_oom_state_path=oom_state,
                    persist_state=True,
                )
            self.assertEqual(card_delta["level"], "yellow")
            self.assertIn("import_error", card_delta["error_copy"])
            self.assertIn("postgres=+1", card_delta["error_copy"])

    def test_malformed_non_dict_json_and_secondary_green_lie_filter_scope(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            # Non-dict JSON in status.json and bytes.json and non-numeric ledger fields must never raise
            (tdir / "status.json").write_text("[]", encoding="utf-8")
            self.assertIsNone(status_page.load_recent_snapshot(tdir))

            gw_dir = tdir / "gw"
            gw_dir.mkdir()
            (gw_dir / "bytes.json").write_text("null", encoding="utf-8")
            (gw_dir / "paid_requests.jsonl").write_text(
                '{"event_type":"bytes","occurred_at":"2026-12-12T01:00:00Z","bytes":"not-an-int"}\n'
                '{"event_type":"bytes","occurred_at":"2026-12-12T01:01:00Z","bytes":1048576}\n',
                encoding="utf-8",
            )
            with mock.patch.object(
                status_page,
                "fetch_gateway_health",
                return_value={"transfermarkt_source_stop": {"until": "bad-float"}},
            ):
                ps = status_page.collect_proxy_spend(
                    now,
                    {"gw_c": {"status": "running"}},
                    gateways=(("gw", "GW", "gw_c", gw_dir),),
                )
            self.assertEqual(ps["rows"][0]["today_mib"], 1.0)

        # green_lie_task_filter must apply ONLY to primary DAG, not secondary DAG
        sql_calls: list[str] = []

        def _fake_psql(_db: str, sql: str, timeout: int = 15) -> list[list[str]]:
            del timeout
            sql_calls.append(sql)
            if "FROM dag " in sql:
                return [["dag_ingest_whoscored", "f"], ["dag_backfill_whoscored", "f"]]
            if "FROM dag_run " in sql:
                return [
                    ["dag_ingest_whoscored", "success", "r1", "2026-12-12T10:00:00Z", "2026-12-12T10:10:00Z", "1"],
                    ["dag_backfill_whoscored", "success", "r2", "2026-12-12T10:00:00Z", "2026-12-12T10:10:00Z", "1"],
                ]
            return [["1"]]

        with mock.patch.object(status_page, "psql_rows", side_effect=_fake_psql):
            ov = status_page.fetch_dag_overview(
                "whoscored-airflow-metadb",
                ("dag_ingest_whoscored", "dag_backfill_whoscored"),
                green_lie_task_filter=("discover_catalog", "ingest_matches"),
            )
        assert ov is not None
        self.assertTrue(ov["dag_backfill_whoscored"]["green_lie"])
        sec_sql = [s for s in sql_calls if "dag_backfill_whoscored" in s and "FROM task_instance" in s]
        self.assertEqual(len(sec_sql), 1)
        self.assertNotIn("discover_catalog", sec_sql[0])

    def test_main_notify_collects_fresh_deterministic_summary_and_waits_for_lock(self) -> None:
        now = datetime(2026, 12, 12, 6, 0, tzinfo=timezone.utc)
        fresh_snap = {
            "generated_at_utc": "2026-12-12T06:00:00Z",
            "generated_at_msk": status_page.fmt_msk(now),
            "generated_epoch": int(now.timestamp()),
            "overall": "green",
            "counts": {"green": 9, "yellow": 0, "red": 0},
            "server": {"id": "server", "kind": "server", "title": "Сервер", "level": "green", "summary": "OK", "meta": []},
            "sites": [],
        }
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "out"
            out_dir.mkdir()
            # Pre-populate a 20-minute-old cache file: --notify without --reuse-cache must ignore it!
            (out_dir / "status.json").write_text('{"generated_epoch": 1}', encoding="utf-8")
            lock_path = Path(tmp) / "status_page.lock"

            hold_fh = lock_path.open("w")
            fcntl.flock(hold_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

            def _release_soon() -> None:
                time.sleep(0.2)
                fcntl.flock(hold_fh.fileno(), fcntl.LOCK_UN)
                hold_fh.close()

            releaser = threading.Thread(target=_release_soon, daemon=True)
            releaser.start()

            with (
                mock.patch.object(status_page, "LOCK_PATH", lock_path),
                mock.patch.object(status_page, "collect_snapshot", return_value=fresh_snap) as m_collect,
                mock.patch.object(status_page, "generate_ai_two_sentences") as m_ai,
                mock.patch.object(status_page, "tg_send_checked", return_value=None) as m_tg,
            ):
                rc = status_page.main(["--notify", "--out-dir", str(out_dir), "--lock-wait-sec", "3"])

            releaser.join(timeout=2)
            self.assertEqual(rc, 0)
            m_collect.assert_called_once()
            m_ai.assert_not_called()
            m_tg.assert_called_once()


if __name__ == "__main__":
    unittest.main()
