"""Transient source errors must not consume a lifetime budget while work advances."""
from contextlib import ExitStack
import json
from unittest import mock

import cloud
from lb_etl.io import atomic_json
from test_pipeline import Isolated


class RetryProgressTests(Isolated):
    def run_retries(self, *, advancing, cooldown=None):
        with self.state.db:
            self.state.set("plan", {"fixture": True})
        now, attempts = [0.0], [0]
        failed, finished = mock.Mock(), mock.Mock()
        failed.poll.return_value = 2
        finished.poll.return_value = 0
        def launch(*args, **kwargs):
            attempts[0] += 1
            if attempts[0] > 14:
                return finished
            if advancing:
                with self.state.db:
                    self.state.bump_revision()
            # A refreshed heartbeat/error alone must NOT reset the stall count.
            atomic_json(self.root / "progress.json", {"updated_at_utc": str(attempts[0]),
                        "last_error": "fixture browser verification", "status": "failed",'retry_after_seconds':cooldown})
            return failed
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(cloud.time, "monotonic", side_effect=lambda: now[0]))
            stack.enter_context(mock.patch.object(cloud.time, "sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)))
            stack.enter_context(mock.patch.object(cloud, "snapshot", return_value={"id": "fixture", "profiles_checked": 1}))
            stack.enter_context(mock.patch.object(cloud, "report_progress"))
            stack.enter_context(mock.patch.object(cloud, "stop_child"))
            stack.enter_context(mock.patch.object(cloud.subprocess, "Popen", side_effect=launch))
            printer = stack.enter_context(mock.patch("builtins.print"))
            code = cloud.run_session(self.root, self.root / "private-backups", hours=4)
        events = []
        for call in printer.call_args_list:
            try:
                value = json.loads(call.args[0])
                if value.get("event") == "source_retry":
                    events.append(value)
            except (ValueError, TypeError):
                pass
        return code, attempts[0], now[0], events

    def test_more_than_twelve_failures_with_progress_can_continue(self):
        code, attempts, elapsed, events = self.run_retries(advancing=True)
        self.assertEqual(code, 0)
        self.assertEqual(attempts, 15)
        self.assertGreater(elapsed, 3600)
        self.assertTrue(all(e["committed_progress"] and e["stalled_failures"] == 0 for e in events))
        self.assertTrue(all(e["retry_after_seconds"] == 300 for e in events))

    def test_error_heartbeats_without_progress_still_stop_safely(self):
        code, attempts, elapsed, events = self.run_retries(advancing=False)
        self.assertEqual(code, 2)
        self.assertEqual(attempts, 12)
        self.assertEqual(events[-1]["stalled_failures"], 12)
        self.assertIsNone(events[-1]["retry_after_seconds"])
        self.assertIn("browser verification", events[-1]["reason"])

    def test_classified_representation_cooldown_is_used_without_resetting_stall_guard(self):
        code,attempts,elapsed,events=self.run_retries(advancing=False,cooldown=30)
        self.assertEqual((code,attempts),(2,12))
        self.assertTrue(all(e['retry_after_seconds']==30 for e in events[:-1]))
        self.assertLess(elapsed,600)

    def test_scan_cursor_is_progress_but_display_updates_are_not(self):
        first = cloud.collection_marker(self.root)
        atomic_json(self.root / "progress.json", {"updated_at_utc": "changed", "last_error": "fixture"})
        self.assertEqual(cloud.collection_marker(self.root), first)
        with self.state.db:
            self.state.set("scan_cursor", {"tar_offset": 123, "group": 0, "batch": 0})
        self.assertNotEqual(cloud.collection_marker(self.root), first)
