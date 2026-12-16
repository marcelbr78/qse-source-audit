from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
import io
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch
import zipfile

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from web import app, public_audit


class WebPlatformTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / "data"
        self.file = self.data / "event_type=tick" / "asset=WINZ26" / "date=2026-12-09" / "events.jsonl"
        self.file.parent.mkdir(parents=True)
        self.rows = [
            {"event_type": "tick", "symbol": "WINZ26", "source": "CopyTicksRange_recovery",
             "source_time_msc": 1796754240001, "last": 100.0, "volume": 1, "flags": ["last", "volume"]},
            {"event_type": "tick", "symbol": "WINZ26", "source": "CopyTicksRange_recovery",
             "source_time_msc": 1796754240001, "last": 100.0, "volume": 1, "flags": ["last", "volume"]},
        ]
        self.file.write_text("".join(json.dumps(x) + "\n" for x in self.rows), encoding="utf-8")
        self.data_patch = patch.object(app, "DATA_DIR", self.data)
        self.data_patch.start()
        self.addCleanup(self.data_patch.stop)

    def test_cursor_pagination_preserves_identical_rows(self):
        first = app.event_page("tick", "WINZ26", "2026-12-09", limit=1)
        self.assertEqual(first["rows"], [self.rows[0]])
        self.assertFalse(first["complete"])
        second = app.event_page("tick", "WINZ26", "2026-12-09", offset=first["next_offset"], limit=1)
        self.assertEqual(second["rows"], [self.rows[1]])
        self.assertEqual(first["rows"][0], second["rows"][0])

    def test_plotfix_uses_original_template_and_redacts_public_market_data(self):
        password_file = self.root / "password"
        password_file.write_text("test-only-password\n", encoding="ascii")
        valid = "Basic " + base64.b64encode(b"qseadmin:test-only-password").decode()
        with patch.object(app, "PANEL_PASSWORD_FILE", password_file), \
             patch.object(app, "status_snapshot", return_value={"status": "receiving"}), \
             patch.object(app, "quality_snapshot", return_value={"status": "collecting"}):
            self.assertTrue(app._valid_panel_auth(valid))
            self.assertFalse(app._valid_panel_auth("Basic " + base64.b64encode(b"qseadmin:wrong").decode()))
            self.assertFalse(app._valid_panel_auth(None))
            public_page = app._panel_html("dashboard")
        self.assertIn(b'server-rendered-state', public_page)
        self.assertIn(b'<script src="/qse-panel/static/app.js"', public_page)
        snapshot = {"status": "receiving", "metrics": {"events_received": 5},
                    "assets": {"WINZ26": {"last_tick": {"last": 123456.0, "bid": 123450.0},
                                            "last_book": {"levels": [{"price": 123456.0}], "captured_levels": 1},
                                            "last_event": {"source": "MT5"}}}}
        public = app._public_status(snapshot)
        self.assertEqual(public["status"], "receiving")
        self.assertEqual(public["assets"]["WINZ26"]["last_book"]["captured_levels"], 1)
        self.assertNotIn("last_tick", public["assets"]["WINZ26"])
        self.assertNotIn("levels", public["assets"]["WINZ26"]["last_book"])
        self.assertNotIn("123456", json.dumps(public))

    def test_path_traversal_and_midline_cursor_are_rejected(self):
        with self.assertRaises(ValueError):
            app.event_page("tick", "../WINZ26", "2026-12-09")
        with self.assertRaises(ValueError):
            app.event_page("tick", "WINZ26", "2026-12-09", offset=1)

    def test_private_prompt_log_redacts_secret_fields(self):
        private = self.root / "private"
        with patch.object(app, "PRIVATE_DIR", private), patch.object(app, "PROMPT_LOG", private / "prompts.jsonl"):
            result = app._record_prompt({"objective": "auditar", "prompt": "senha=abc123 procurar histórico", "status": "received"})
            saved = json.loads((private / "prompts.jsonl").read_text(encoding="utf-8"))
        self.assertEqual(result["status"], "received")
        self.assertNotIn("abc123", saved["prompt"])
        self.assertTrue(saved["commands_executed_from_prompt"] is False)
        self.assertEqual((private / "prompts.jsonl").stat().st_mode & 0o777, 0o600)

    def test_upload_validation_rejects_invalid_archives_before_write(self):
        with self.assertRaisesRegex(ValueError, "invalid_zip"):
            app._validate_b3_zip(b"not a zip")
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            archive.writestr("README.txt", "no nested official zip")
        with self.assertRaisesRegex(ValueError, "nested_zip_not_found"):
            app._validate_b3_zip(stream.getvalue())

    def test_paper_status_route_is_loopback_read_only_and_never_enables_live(self):
        private = self.root / "private"
        paper = private / "paper_trading"
        paper.mkdir(parents=True)
        (paper / "runtime_status.json").write_text(json.dumps({
            "runtime_status":"observing", "events_read":12, "orders_enabled":False,
            "live_trading_enabled":False}), encoding="utf-8")
        (paper / "WINZ26.json").write_text(json.dumps({"symbol":"WINZ26", "mode":"PAPER",
            "orders_enabled":False, "status":"OBSERVATION_ONLY", "positions":[], "trades":[],
            "decisions":[], "rejection_reasons":{"market_feed_completeness_unvalidated":4}}), encoding="utf-8")
        with patch.object(app, "PRIVATE_DIR", private), patch.object(app, "liquidity_symbols", return_value=["WINZ26"]):
            server = app.LocalServer(("127.0.0.1", 0), app.Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3); self.addCleanup(conn.close)
            conn.request("GET", "/api/paper/status"); response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader("Cache-Control"), "no-store")
            data=json.loads(response.read())
            self.assertFalse(data["orders_enabled"]); self.assertFalse(data["live_trading_enabled"])
            self.assertEqual(data["symbols"]["WINZ26"]["rejection_reasons"]["market_feed_completeness_unvalidated"],4)
            conn.request("POST", "/api/paper/status", body="{}", headers={"Content-Type":"application/json"})
            rejected=conn.getresponse(); self.assertEqual(rejected.status,404); rejected.read()

    def test_site_strategy_profile_is_shared_with_paper_chart_and_live_orders_stay_off(self):
        private = self.root / "private"
        with patch.object(app, "PRIVATE_DIR", private), patch.object(app, "liquidity_symbols", return_value=["WINZ26"]):
            server = app.LocalServer(("127.0.0.1", 0), app.Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3); self.addCleanup(conn.close)
            conn.request("GET", "/api/strategy/profile?symbol=WINZ26")
            response = conn.getresponse(); initial = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertFalse(initial["orders_enabled"])
            self.assertFalse(initial["live_trading_enabled"])
            body = json.dumps({"symbol":"WINZ26", "strategy_parameters":{
                "max_realized_volatility":0.0002,"max_spread_relative":0.0004,"flow_threshold":0.3}})
            conn.request("POST", "/api/strategy/profile", body=body, headers={"Content-Type":"application/json"})
            response = conn.getresponse(); applied = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertEqual(applied["status"], "applied_to_paper_runtime_and_mt5_chart")
            self.assertFalse(applied["orders_enabled"])
            conn.request("GET", "/api/strategy/profile?symbol=WINZ26")
            response = conn.getresponse(); loaded = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertEqual(loaded["strategy_parameters"]["flow_threshold"], 0.3)
            self.assertEqual(loaded["strategy_parameters"]["max_spread_relative"], 0.0004)

    def test_completed_backtest_is_exported_to_mt5_overlay_and_export_failure_is_reported(self):
        with patch.object(app, "export_backtest_chart_overlay", return_value={
                "marker_count": 3, "sha256": "a"*64, "symbol": "WINZ26"}):
            result = app._chart_overlay_status("b"*32)
        self.assertEqual(result, {"status":"exported", "marker_count":3,
            "sha256":"a"*64, "symbol":"WINZ26"})
        with patch.object(app, "export_backtest_chart_overlay", side_effect=ValueError("no_source_clock")):
            failed = app._chart_overlay_status("b"*32)
        self.assertEqual(failed["status"], "unavailable")
        self.assertEqual(failed["reason"], "ValueError")
        self.assertEqual(failed["marker_count"], 0)

    def test_private_manual_and_pdf_are_loopback_host_checked_and_allowlisted(self):
        private = self.root / "manual"
        assets = private / "assets"
        assets.mkdir(parents=True)
        (private / "manual.html").write_text("<html>Manual privado</html>", encoding="utf-8")
        (private / "manual.css").write_text("body { color: #123; }", encoding="utf-8")
        (private / "manual.pdf").write_bytes(b"%PDF-private-manual")
        (assets / "overview.png").write_bytes(b"PNG-private-screenshot")
        with patch.object(app, "MANUAL_DIR", private):
            server = app.LocalServer(("127.0.0.1", 0), app.Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3); self.addCleanup(conn.close)
            for path, content_type, prefix in (
                ("/manual/", "text/html", b"<html>Manual privado</html>"),
                ("/manual/manual.css", "text/css", b"body { color: #123; }"),
                ("/manual.pdf", "application/pdf", b"%PDF-private-manual"),
                ("/manual/assets/overview.png", "image/png", b"PNG-private-screenshot"),
            ):
                conn.request("GET", path)
                response = conn.getresponse(); body = response.read()
                self.assertEqual(response.status, 200)
                self.assertEqual(response.getheader("Cache-Control"), "no-store")
                self.assertTrue(response.getheader("Content-Type").startswith(content_type))
                self.assertTrue(body.startswith(prefix))
            conn.request("GET", "/manual/assets/secret.png")
            self.assertEqual(conn.getresponse().status, 404)
            conn.request("GET", "/manual/", headers={"Host":"public.example"})
            rejected = conn.getresponse(); self.assertEqual(rejected.status, 421); rejected.read()

    def test_instrument_spec_route_returns_read_only_b3_contract_units(self):
        server=app.LocalServer(("127.0.0.1",0),app.Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(lambda:(server.shutdown(),thread.join(timeout=2)))
        conn=HTTPConnection("127.0.0.1",server.server_port,timeout=3);self.addCleanup(conn.close)
        for symbol,tick,value,tick_value in (("WINZ26",5,0.2,1),("INDZ26",5,1,5),
                                             ("WDOF27",0.5,10,5),("DOLF27",0.5,50,25)):
            conn.request("GET",f"/api/instrument/spec?symbol={symbol}")
            response=conn.getresponse();self.assertEqual(response.status,200)
            self.assertEqual(response.getheader("Cache-Control"),"no-store")
            body=json.loads(response.read())
            self.assertEqual((body["tick_size"],body["point_value_brl"],body["tick_value_brl"]),
                             (tick,value,tick_value))
            self.assertTrue(body["read_only"]);self.assertFalse(body["fees_included"])

    def test_versioned_status_snapshot_is_listed_and_readable(self):
        reports = self.root / "reports"
        with patch.object(app, "REPORTS", reports):
            saved = app.persist_status_snapshot({"read_only": True, "project": {"version": "test"}})
            status, content_type, body = app._audit_routes("/audit/history.json")
            history = json.loads(body)
            self.assertEqual(status, 200)
            self.assertIn(saved.name, [entry["name"] for entry in history["reports"]])
            status, content_type, body = app._audit_routes(f"/audit/history/{saved.name}/json")
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body)["project"]["version"], "test")

    def test_latest_report_discloses_confirmed_identical_win_query_overlap(self):
        audit = {"status": "ready", "target_date": "2026-12-08", "comparison": {
            "WINZ26": {"official_trades": 6_352_089, "recovered_trade_ticks": 796,
                       "official_contracts": 20_205_847, "recovered_volume": 60_572}
        }}
        summary = app._public_b3_summary(audit)
        overlap = summary["overlap_assessment"]["WINZ26"]
        self.assertEqual(overlap["single_response_trade_ticks"], 398)
        self.assertTrue(overlap["raw_counts_preserved"])
        report = {"project": {"updated_at_utc": "now", "version": "test", "git": {"reason": "n/a"}},
                  "operational_status": {}, "b3_audit": summary, "latency_sample": {}, "tests": {},
                  "recent_changes": [], "known_limitations": [], "pending": []}
        markdown = app.latest_markdown(report)
        self.assertIn("duas respostas de 499 ticks foram idênticas", markdown)
        self.assertIn("Nenhuma linha original foi removida", markdown)

    def test_status_websocket_delivers_json_without_market_commands(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0)); port = sock.getsockname()[1]

        async def run():
            with patch.object(app, "STATUS_URL", "http://127.0.0.1:1/api/status"):
                async with serve(app._ws_client, "127.0.0.1", port,
                                 origins=["http://127.0.0.1:18769"], ping_interval=None):
                    async with connect(f"ws://127.0.0.1:{port}/live", origin="http://127.0.0.1:18769") as ws:
                        return json.loads(await asyncio.wait_for(ws.recv(), 3))
        result = asyncio.run(run())
        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["market_server_timezone"], "unknown_not_instrumented")

    def test_live_quality_route_distinguishes_missing_fresh_and_stale_snapshots(self):
        server = app.LocalServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
        conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(conn.close)
        latest = self.root / "latest.json"

        def request_snapshot():
            conn.request("GET", "/api/quality/live")
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader("Cache-Control"), "no-store")
            document = json.loads(response.read())
            self.assertTrue(document["private_only"])
            return document

        with patch.object(app, "QUALITY_SNAPSHOT", latest):
            self.assertEqual(request_snapshot()["reason"], "snapshot_pending")
            document = {"status": "collecting", "schema_version": 1,
                        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                        "by_symbol": {"WINZ26": {"ticks_per_second": 0, "book_callbacks_per_second": None}}}
            latest.write_text(json.dumps(document), encoding="utf-8")
            fresh = request_snapshot()
            self.assertFalse(fresh["snapshot_stale"])
            self.assertEqual(fresh["by_symbol"], document["by_symbol"])
            document["generated_at_utc"] = (datetime.now(timezone.utc) - timedelta(minutes=3)).isoformat()
            latest.write_text(json.dumps(document), encoding="utf-8")
            self.assertTrue(request_snapshot()["snapshot_stale"])
            latest.write_text("{bad", encoding="utf-8")
            self.assertEqual(request_snapshot()["status"], "unavailable")

    def test_live_quality_is_absent_from_public_routes(self):
        self.assertNotIn("/api/quality/live", public_audit.DOCUMENTS)
        self.assertNotIn("/quality/live", public_audit.DOCUMENTS)

    def test_optional_nvidia_telemetry_is_host_scoped_and_cached(self):
        fake = subprocess.CompletedProcess([], 0, "NVIDIA GTX 1660, 1024, 6144, 17\n", "")
        with patch.object(app, "GPU_CACHE", None), patch.object(app.shutil, "which", return_value="/usr/bin/nvidia-smi"), \
             patch.object(app.subprocess, "run", return_value=fake) as run:
            first = app.gpu_snapshot()
            second = app.gpu_snapshot()
        self.assertTrue(first["available"])
        self.assertEqual(first["memory_total_bytes"], 6144 * 1024 * 1024)
        self.assertIn("cannot be attributed", first["scope"])
        self.assertEqual(second, first)
        run.assert_called_once()

    def test_private_liquidity_view_uses_only_selected_symbols_and_is_read_only(self):
        server = app.LocalServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
        conn = HTTPConnection("127.0.0.1", server.server_port, timeout=4)
        self.addCleanup(conn.close)
        quality = self.root / "quality.json"
        quality.write_text(json.dumps({"schema_version": 1,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "collector": {"selected_symbols": ["WINZ26", "INDZ26", "WDOF27", "DOLF27"]}}))
        private = self.root / "private"
        with patch.object(app, "QUALITY_SNAPSHOT", quality), patch.object(app, "PRIVATE_DIR", private), \
             patch.object(app, "LIQUIDITY_ENGINE", None):
            conn.request("GET", "/api/liquidity/assets")
            response = conn.getresponse(); assets = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertEqual(len(assets["symbols"]), 4)
            conn.request("GET", "/api/liquidity/view?symbol=WINZ26&date=2026-12-09")
            response = conn.getresponse(); view = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertTrue(view["read_only"])
            self.assertFalse(view["source_clock"]["conversion_applied"])
            self.assertEqual(view["input"]["duplicates_removed"], 0)
            conn.request("GET", "/api/liquidity/view?symbol=WINZ99&date=2026-12-09")
            response = conn.getresponse(); payload = json.loads(response.read())
            self.assertEqual(response.status, 400)
            self.assertEqual(payload["error"], "symbol_not_in_active_collector_selection")

    def test_loopback_http_routes_and_no_order_endpoint(self):
        server = app.LocalServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
        conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(conn.close)
        conn.request("GET", "/healthz")
        response = conn.getresponse()
        health = json.loads(response.read())
        self.assertEqual(response.status, 200)
        self.assertTrue(health["read_only"])
        conn.request("GET", "/api/historical/status")
        response = conn.getresponse()
        history = json.loads(response.read())
        self.assertEqual(response.status, 200)
        self.assertFalse(history["available"])
        conn.request("GET", "/audit/architecture")
        response = conn.getresponse()
        page = response.read().decode()
        self.assertEqual(response.status, 200)
        self.assertIn("text/html", response.getheader("Content-Type"))
        self.assertIn("Arquitetura", page)
        conn.request("POST", "/api/order", body=b"{}", headers={"Content-Length": "2"})
        response = conn.getresponse()
        self.assertEqual(response.status, 404)
        conn.request("GET", "/healthz", headers={"Host": "attacker.invalid"})
        response = conn.getresponse(); response.read()
        self.assertEqual(response.status, 421)

    def test_backtest_private_catalog_and_integrity_checked_result(self):
        server = app.LocalServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(lambda: (server.shutdown(), thread.join(timeout=2)))
        conn = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(conn.close)
        private = self.root / "private"
        quality = self.root / "quality.json"
        quality.write_text(json.dumps({"schema_version": 1,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "collector": {"selected_symbols": ["WINZ26"]}}))
        sample = {"mode": "BACKTEST", "read_only": True, "orders_enabled": False,
                  "trades": [], "metrics": {"trade_count": 0}, "dataset_hash": "a"*64}
        with patch.object(app, "PRIVATE_DIR", private), patch.object(app, "QUALITY_SNAPSHOT", quality):
            stored = app.persist_run(sample, private / "backtests")
            conn.request("GET", "/api/backtest/catalog")
            response = conn.getresponse(); catalog = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertFalse(catalog["orders_enabled"])
            self.assertFalse(catalog["live_enabled"])
            self.assertIn("WINZ26", catalog["symbols"])
            conn.request("GET", f"/api/backtest/result?run_id={stored['run_id']}")
            response = conn.getresponse(); payload = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertEqual(payload["result_hash"], stored["result_hash"])
            self.assertFalse(payload["orders_enabled"])
            conn.request("POST", "/api/order", body=b"{}", headers={"Content-Length": "2"})
            response = conn.getresponse(); response.read()
            self.assertEqual(response.status, 404)


if __name__ == "__main__":
    unittest.main()
