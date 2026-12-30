"""Behavioral unit tests for deploy/watchdog/status_page.py and morning_report.py."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"
if str(WATCHDOG_DIR) not in sys.path:
    sys.path.insert(0, str(WATCHDOG_DIR))

import morning_report  # noqa: E402
import status_page  # noqa: E402


class StatusPageUnitTests(unittest.TestCase):
    def test_redact_secrets(self) -> None:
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
            "За сутки было 2 шт. сбоев памяти, но работают 5 сайтов. Красные SofaScore и FBref."
        )
        self.assertEqual(len(sents), 2)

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

    def test_find_task_log_file_supports_map_index_and_try_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mapped_dir = (
                root
                / "dag_id=dag_backfill_sofascore"
                / "run_id=scheduled__1"
                / "task_id=run_scope"
                / "map_index=2"
            )
            mapped_dir.mkdir(parents=True)
            log_file = mapped_dir / "attempt=1.log"
            log_file.write_text("AirflowException: scope failed\n", encoding="utf-8")

            found = status_page.find_task_log_file(
                root,
                "dag_backfill_sofascore",
                "scheduled__1",
                "run_scope",
                map_index=2,
                try_number=2,
            )
            self.assertEqual(found, log_file)
            one_liner, snippet = status_page.extract_log_snippet(found)
            self.assertIn("AirflowException: scope failed", one_liner)
            self.assertIn("scope failed", snippet)

    def test_render_html_and_telegram_format(self) -> None:
        now = datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc)
        fake_server = {
            "id": "server",
            "kind": "server",
            "title": "Сервер и хранилище",
            "level": "green",
            "summary": "RAM свободно 20/63 ГБ",
            "meta": ["Контейнеры ядра: 7/7 ОК"],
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

    def test_parse_handoff_meta_extracts_fields(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sofascore-latest.md"
            p.write_text(
                '<!-- handoff-meta\nsource: sofascore\nprod_sha: 2f8a095f\n'
                'delivery_mode: manual\nneeds_owner: true\n'
                'owner_action: "Выкат релиза"\nupdated_msk: 2026-12-08 07:50\n-->\n\n## Body\n',
                encoding="utf-8",
            )
            meta = status_page.parse_handoff_meta(p)
        self.assertEqual(meta["source"], "sofascore")
        self.assertEqual(meta["prod_sha"], "2f8a095f")
        self.assertEqual(meta["needs_owner"], "true")
        self.assertEqual(meta["owner_action"], "Выкат релиза")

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
                    "swap_used_pct": 45,
                },
            },
        }
        rendered = status_page.render_html(snapshot)
        self.assertIn("Пульт доставки и решений", rendered)
        self.assertIn("Выкат &lt;Wave2A&gt;", rendered)
        self.assertIn("Worktrees: 12", rendered)
        fb = status_page.fallback_two_sentences(snapshot)
        tg = status_page.format_telegram_message(snapshot, fb)
        self.assertIn("📌 Ждут решения (1): FBref", tg)
        self.assertLess(len(tg), 900)

    def test_parse_ledger_today_bytes_avoids_double_counting_and_partial_head(self) -> None:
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
            self.assertEqual(
                status_page.parse_ledger_today_bytes(ledger, "2026-12-08", max_tail_bytes=95),
                248,
            )

    def test_collect_proxy_spend_alerts_html_and_telegram(self) -> None:
        now = datetime(2026, 12, 8, 7, 50, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fb_dir = root / "fb"
            tm_dir = root / "tm"
            fb_dir.mkdir()
            tm_dir.mkdir()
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
            containers = {
                "fbref_gw": {"status": "running"},
                "tm_gw": {"status": "running"},
            }
            gateways = (
                ("fbref", "FBref", "fbref_gw", fb_dir),
                ("transfermarkt", "Transfermarkt", "tm_gw", tm_dir),
            )
            health_map = {
                "fbref_gw": {
                    "live_exit_count": 57,
                    "dead_exit_count": 1,
                    "registry_bytes": 52_000_000,
                    "registry_limit_bytes": 60_000_000,
                },
                "tm_gw": {"live_exit_count": 36, "dead_exit_count": 0},
            }
            with mock.patch.object(
                status_page,
                "fetch_gateway_health",
                side_effect=lambda c: health_map[c],
            ):
                ps = status_page.collect_proxy_spend(now, containers, gateways=gateways)

            self.assertEqual(ps["rows"][0]["today_mib"], 819.2)
            self.assertEqual(ps["rows"][1]["today_mib"], 2.0)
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
                "server": {
                    "id": "server",
                    "kind": "server",
                    "title": "Сервер",
                    "level": "green",
                    "summary": "OK",
                    "meta": [],
                },
                "sites": [],
                "proxy_spend": ps,
            }
            tg = status_page.format_telegram_message(snap, "Сервер в норме, 8 сайтов ок. Все чисто.")
            self.assertIn("💰 Прокси сегодня:", tg)
            self.assertIn("FBref 819.2", tg)
            self.assertIn("⚠️", tg)

    def test_collect_storage_hygiene_signals_healthy_and_alerts(self) -> None:
        now = datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            bdir = Path(tmp)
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
                    ["dag_iceberg_maintenance_daily", "success"],
                    ["dag_iceberg_maintenance", "success"],
                ],
            )
            self.assertEqual(red, [])
            self.assertEqual(yellow, [])
            self.assertIn("Бэкап: ОК (2026-12-09, локально)", meta)
            self.assertIn("DR-тест: ОК (2026-12-09)", meta)
            self.assertIn("Iceberg уборка: ОК", meta)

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
                    ["dag_iceberg_maintenance_daily", "success"],
                    ["dag_iceberg_maintenance", "failed"],
                ],
            )
            self.assertTrue(any("устарел" in r for r in red2))
            self.assertTrue(any("DR" in r for r in red2))
            self.assertTrue(any("dag_iceberg_maintenance упал" in y for y in yellow2))
            self.assertIn("Iceberg уборка: сбой", meta2)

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

    def test_collect_timer_contours_states_and_render(self) -> None:
        now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            id_dir = root / "identity"
            sf_dir = root / "sofifa"
            id_dir.mkdir()
            sf_dir.mkdir()

            # 1. Healthy enabled identity timer + disabled sofifa timer (0 MB RAM)
            (id_dir / "timer_last.json").write_text(
                '{"status":"success","finished_at_utc":"2026-12-30T07:45:00Z"}',
                encoding="utf-8",
            )
            (id_dir / "latest.json").write_text(
                '{"generated_at_utc":"2026-12-30T07:44:00Z","invariants":{"all_ok":true},'
                '"lifecycle":{"circuit_breaker_ok":true,"active_entities_total":67935},'
                '"review_queue":{"open_total":11169}}',
                encoding="utf-8",
            )
            cards = status_page.collect_timer_contours(
                now,
                all_containers={},
                identity_monitoring_dir=id_dir,
                sofifa_logs_dir=sf_dir,
                unit_state_fn=lambda u: "enabled" if "identity" in u else "disabled",
            )
            by_id = {c["id"]: c for c in cards}
            self.assertEqual(by_id["timer_identity"]["level"], "green")
            self.assertEqual(by_id["timer_sofifa"]["level"], "pause")
            html_out = status_page.render_timer_contours_html(cards)
            self.assertIn("Редкие контуры (systemd-таймеры)", html_out)
            self.assertIn("Identity (суточная склейка)", html_out)
            self.assertIn("0 МБ RAM", html_out)

            # 2. Failed identity timer receipt -> red
            (id_dir / "timer_last.json").write_text(
                '{"status":"failed","failed_step":"run","finished_at_utc":"2026-12-30T07:45:00Z"}',
                encoding="utf-8",
            )
            cards_red = status_page.collect_timer_contours(
                now,
                all_containers={},
                identity_monitoring_dir=id_dir,
                sofifa_logs_dir=sf_dir,
                unit_state_fn=lambda u: "enabled" if "identity" in u else "disabled",
            )
            self.assertEqual(cards_red[0]["level"], "red")
            self.assertIn("run", cards_red[0]["summary"])

            # 3. Overdue > 36h on running legacy scheduler -> yellow
            (id_dir / "timer_last.json").unlink()
            (id_dir / "latest.json").write_text(
                '{"generated_at_utc":"2026-12-28T07:44:00Z","invariants":{"all_ok":true},'
                '"lifecycle":{"circuit_breaker_ok":true}}',
                encoding="utf-8",
            )
            cards_old = status_page.collect_timer_contours(
                now,
                all_containers={"identity-airflow-scheduler": {"status": "running"}},
                identity_monitoring_dir=id_dir,
                sofifa_logs_dir=sf_dir,
                unit_state_fn=lambda _u: "disabled",
            )
            self.assertEqual(cards_old[0]["level"], "yellow")
            self.assertIn("36 ч", cards_old[0]["summary"])

            # 4. Telegram & fallback summary include active red/yellow timer alerts (not disabled pause)
            snap = {
                "generated_at_utc": "2026-12-30T12:00:00Z",
                "generated_at_msk": status_page.fmt_msk(now),
                "generated_epoch": int(now.timestamp()),
                "overall": "red",
                "counts": {"green": 1, "yellow": 0, "red": 1},
                "server": {
                    "id": "server",
                    "title": "Сервер",
                    "level": "green",
                    "summary": "OK",
                    "meta": [],
                },
                "sites": [],
                "timer_contours": cards_red,
            }
            fb = status_page.fallback_two_sentences(snap)
            tg = status_page.format_telegram_message(snap, fb)
            self.assertIn("Identity (суточная склейка)", fb)
            self.assertIn("Identity (суточная склейка)", tg)
            self.assertNotIn("SoFIFA v2", tg)
