from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from auditor.market_replay_engine import MarketReplayEngine, ReplayEventCursor


class MarketReplayEngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / "data"
        self.private = self.root / "private"
        self.symbol = "WINZ26"
        self.day = "2026-12-08"
        self.base_ns = 1_796_754_240_000_000_000
        self.session = "bridge-session-test"

    def write(self, kind, rows):
        target = self.data / f"event_type={kind}" / f"asset={self.symbol}" / f"date={self.day}" / "events.jsonl"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
        return target

    def fixture(self):
        def common(seq, ms):
            return {"symbol": self.symbol, "collector_session": self.session,
                    "collector_seq": seq, "collector_received_ns": seq * 1_000_000,
                    "bridge_received_utc_ns": self.base_ns + ms * 1_000_000,
                    "bridge_processed_ns": seq * 1_000_000 + 500,
                    "bridge_processed_utc_ns": self.base_ns + ms * 1_000_000 + 500,
                    "collector_persisted_ns": seq * 1_000_000 + 900,
                    "bridge_flushed_utc_ns": self.base_ns + ms * 1_000_000 + 900,
                    "source_time_msc": 1_700_000_000_000 + seq}
        book1 = {**common(1, 1), "event_type": "book_snapshot", "levels": [
            {"type": 2, "price": 100, "volume": 10}, {"type": 1, "price": 101, "volume": 5}],
            "reported_levels": 2, "captured_levels": 2, "truncated": False}
        tick1 = {**common(2, 2), "event_type": "tick", "source": "OnTick", "last": 100,
                 "volume_real": 2, "flags": ["last", "volume", "buy"]}
        tick2 = {**tick1, **common(3, 3)}  # same trade signature is a distinct observation
        book2 = {**common(4, 4), "event_type": "book_snapshot", "levels": [
            {"type": 2, "price": 100, "volume": 12}, {"type": 1, "price": 101, "volume": 4}],
            "reported_levels": 2, "captured_levels": 2, "truncated": False}
        files = [self.write("book_snapshot", [book1, book2]), self.write("tick", [tick1, tick2])]
        return files

    def prepared(self):
        self.fixture()
        engine = MarketReplayEngine(self.data, self.private)
        info = engine.prepare(self.symbol, self.base_ns, self.base_ns + 10_000_000)
        return engine, info

    def test_deterministic_prefix_and_identical_trades_preserved(self):
        engine, info = self.prepared()
        state = engine.state_at(info["run_id"], 2)
        self.assertEqual(state["cursor_order"], 2)
        self.assertEqual(state["quality"]["future_event_count_exposed"], 0)
        self.assertTrue(state["quality"]["cursor_prefix_only"])
        self.assertEqual(len(state["trades"]), 2)
        self.assertEqual(state["metrics"]["cumulative_volume_delta"], "4")
        self.assertEqual(state["current_book"]["bids"][0]["volume"], "10")
        # The later book snapshot cannot appear in the prefix at cursor 2.
        self.assertEqual(len(state["snapshots"]), 1)
        self.assertEqual(state["source_time_msc"], 1_700_000_000_003)
        self.assertFalse(state["quality"]["source_timestamp_conversion_applied"])
        self.assertEqual(engine.advance_events(info["run_id"], 0, 2)["cursor_order"], 2)
        self.assertEqual(engine.advance_time(info["run_id"], 0, 3)["cursor_order"], 3)

    def test_prepare_reports_measurable_progress_by_phase(self):
        self.fixture()
        progress = []
        info = MarketReplayEngine(self.data, self.private).prepare(
            self.symbol, self.base_ns, self.base_ns + 10_000_000, progress=progress.append)
        phases = [item["phase"] for item in progress]
        self.assertEqual(phases[0], "snapshot")
        self.assertIn("indexing", phases)
        self.assertIn("ordering", phases)
        self.assertIn("rebuilding_state", phases)
        self.assertEqual(phases[-1], "complete")
        for item in progress:
            if item.get("bytes_total", 0):
                self.assertGreaterEqual(item.get("bytes_done", 0), 0)
                self.assertLessEqual(item["bytes_done"], item["bytes_total"])
            if item.get("events_total", 0):
                self.assertGreaterEqual(item.get("events_done", 0), 0)
                self.assertLessEqual(item["events_done"], item["events_total"])
        self.assertEqual(progress[-1]["events_done"], info["event_count"])
        self.assertEqual(info["manifest"]["event_counts_by_type"]["tick"], 2)
        self.assertEqual(info["manifest"]["first_event_receive_utc_ns"], self.base_ns + 1_000_000)
        self.assertEqual(info["manifest"]["last_event_receive_utc_ns"], self.base_ns + 4_000_000)

    def test_catalog_lists_available_days_without_payload_scan(self):
        self.write("tick", [{"symbol": self.symbol, "bridge_received_utc_ns": self.base_ns,
                             "collector_session": self.session, "collector_seq": 1}])
        catalog = MarketReplayEngine(self.data, self.private).catalog(self.symbol)
        self.assertEqual(catalog["first_available_day"], self.day)
        self.assertEqual(catalog["last_available_day"], self.day)
        self.assertEqual(catalog["days"][0]["source_kinds"], ["tick"])
        self.assertGreater(catalog["days"][0]["source_bytes"], 0)

    def test_prepared_catalog_reuses_existing_index_without_prepare(self):
        engine, info = self.prepared()
        catalog = engine.prepared_catalog(self.symbol)
        self.assertEqual(len(catalog["indexes"]), 1)
        item = catalog["indexes"][0]
        self.assertEqual(item["run_id"], info["run_id"])
        self.assertEqual(item["symbol"], self.symbol)
        self.assertEqual(item["event_count"], info["event_count"])
        self.assertEqual(item["event_counts_by_type"]["tick"], 2)

    def test_seek_backward_reconstructs_same_state_and_source_unchanged(self):
        files = self.fixture()
        before = [path.read_bytes() for path in files]
        engine = MarketReplayEngine(self.data, self.private)
        info = engine.prepare(self.symbol, self.base_ns, self.base_ns + 10_000_000)
        forward = engine.state_at(info["run_id"], 3)
        earlier = engine.state_at(info["run_id"], 1)
        fresh_engine = MarketReplayEngine(self.data, self.private / "second")
        fresh = fresh_engine.prepare(self.symbol, self.base_ns, self.base_ns + 10_000_000)
        fresh_state = fresh_engine.state_at(fresh["run_id"], 1)
        self.assertEqual(earlier["cursor_order"], 1)
        self.assertEqual(earlier["current_book"], fresh_state["current_book"])
        self.assertEqual(earlier["metrics"], fresh_state["metrics"])
        self.assertEqual(forward["metrics"]["cumulative_volume_delta"], "4")
        self.assertEqual([path.read_bytes() for path in files], before)

    def test_raw_duplicate_payloads_counted_but_not_removed(self):
        tick = {"symbol": self.symbol, "event_type": "tick", "collector_session": self.session,
                "collector_seq": 1, "collector_received_ns": 1,
                "bridge_received_utc_ns": self.base_ns + 1, "last": 100,
                "volume_real": 1, "flags": ["last", "volume"]}
        self.write("tick", [tick, tick])
        info = MarketReplayEngine(self.data, self.private).prepare(
            self.symbol, self.base_ns, self.base_ns + 10)
        self.assertEqual(info["event_count"], 2)
        self.assertEqual(info["manifest"]["duplicates_removed"], 0)
        self.assertEqual(info["manifest"]["duplicate_payload_occurrences"], 1)

    def test_mutating_source_is_captured_as_immutable_incomplete_snapshot(self):
        source = self.write("tick", [{"symbol": self.symbol, "event_type": "tick",
            "collector_session": self.session, "collector_seq": 1,
            "bridge_received_utc_ns": self.base_ns + 1, "last": 100}])
        original_read = __import__("os").read
        appended = False
        def read_then_append(fd, size):
            nonlocal appended
            block = original_read(fd, size)
            if block and not appended:
                appended = True
                with source.open("ab") as stream:
                    stream.write((json.dumps({"symbol": self.symbol, "event_type": "tick",
                        "collector_session": self.session, "collector_seq": 2,
                        "bridge_received_utc_ns": self.base_ns + 2, "last": 101}) + "\n").encode())
            return block
        engine = MarketReplayEngine(self.data, self.private)
        with patch("auditor.market_replay_engine.os.read", side_effect=read_then_append):
            info = engine.prepare(self.symbol, self.base_ns, self.base_ns + 10)
        self.assertEqual(info["event_count"], 1)
        self.assertTrue(info["manifest"]["immutable_source_snapshots"])
        self.assertTrue(info["manifest"]["source_changed_during_snapshot"])
        self.assertTrue(info["manifest"]["ingestion_truncated"])
        snapshot = self.private / info["manifest"]["source_files"][0]["snapshot_path"]
        self.assertEqual(snapshot.stat().st_size, info["manifest"]["source_files"][0]["snapshot_bytes"])
        self.assertEqual(snapshot.stat().st_mode & 0o222, 0)

    def test_shared_event_contract_preserves_clocks_and_marks_replay_origin(self):
        engine, info = self.prepared()
        event = engine.event_at(info["run_id"], 1)
        self.assertEqual(event.origin, "replay")
        self.assertEqual(event.source_time_msc, 1_700_000_000_002)
        self.assertEqual(event.receive_monotonic_ns, 2_000_000)
        self.assertEqual(event.processing_monotonic_ns, 2_000_500)
        self.assertEqual(event.persistence_write_started_ns, 2_000_900)
        self.assertEqual(event.persistence_receipt_utc_ns, self.base_ns + 2_000_900)
        self.assertEqual(event.payload["source_time_msc"], event.source_time_msc)
        self.assertEqual(event.replay_virtual_ns, 1_000_000)
        self.assertEqual(event.receive_utc_ns, self.base_ns + 2_000_000)

    def test_strategy_cursor_emits_one_sequential_event_without_future_batch(self):
        engine, info = self.prepared()
        self.assertEqual(info["event_count"], 4)
        cursor = ReplayEventCursor(engine, info["run_id"])
        first = cursor.next_event()
        self.assertEqual(cursor.position, 0)
        self.assertEqual(first.origin, "replay")
        second = cursor.next_event()
        self.assertEqual(cursor.position, 1)
        self.assertEqual(second.event_id, engine.event_at(info["run_id"], 1).event_id)
        self.assertIsNone(getattr(cursor, "seek", None))

    def test_feature_prefix_iterator_never_yields_beyond_cursor(self):
        engine, info = self.prepared()
        rows = list(engine.iter_events_through(info["run_id"], 1, max_events=10))
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row.replay_prefix_complete for row in rows))
        self.assertEqual([row.event_id for row in rows], [
            engine.event_at(info["run_id"], 0).event_id,
            engine.event_at(info["run_id"], 1).event_id,
        ])
        with self.assertRaisesRegex(ValueError, "prefix_limit_exceeded"):
            list(engine.iter_events_through(info["run_id"], 3, max_events=3))
        # The causal iterator no longer has the former hidden one-million-row ceiling.
        rows=list(engine.iter_events_through(info["run_id"],3,max_events=1_000_001))
        self.assertEqual(len(rows),4)

    def test_overlapping_sessions_merge_by_local_receive_time(self):
        rows = []
        for session, seq, ms in (("session-a", 1, 2), ("session-a", 2, 4),
                                 ("session-b", 1, 3)):
            rows.append({"symbol": self.symbol, "event_type": "tick", "collector_session": session,
                         "collector_seq": seq, "collector_received_ns": seq * 1_000_000,
                         "bridge_received_utc_ns": self.base_ns + ms * 1_000_000,
                         "last": 100 + ms, "volume_real": 1, "flags": ["last", "volume"]})
        self.write("tick", rows)
        engine = MarketReplayEngine(self.data, self.private)
        info = engine.prepare(self.symbol, self.base_ns, self.base_ns + 10_000_000)
        with engine._connect(info["run_id"]) as conn:
            ordered = conn.execute("SELECT receive_utc_ns,virtual_elapsed_ns FROM events ORDER BY order_index").fetchall()
        self.assertEqual([row[0] for row in ordered], sorted(row[0] for row in ordered))
        self.assertEqual([row[1] for row in ordered], sorted(row[1] for row in ordered))

    def test_scan_limit_and_missing_data_fail_closed(self):
        self.fixture()
        with self.assertRaisesRegex(ValueError, "scan_limit_exceeded"):
            MarketReplayEngine(self.data, self.private / "limited", max_source_bytes=1).prepare(
                self.symbol, self.base_ns, self.base_ns + 10_000_000)
        with self.assertRaisesRegex(ValueError, "no_replay_events"):
            MarketReplayEngine(self.data, self.private / "empty").prepare(
                self.symbol, self.base_ns + 99_000_000, self.base_ns + 100_000_000)


if __name__ == "__main__":
    unittest.main()
