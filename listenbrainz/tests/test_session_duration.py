"""A long collector must not be terminated by an implicit four-hour deadline."""

from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

import cloud


class SessionDurationTests(unittest.TestCase):
    def test_default_run_crosses_four_hours_with_backups_and_reports(self):
        now, saved, reports = [0.0], [], []
        finished_at = 4 * 3600 + 30
        child = mock.Mock()
        child.poll.side_effect = lambda: 0 if now[0] >= finished_at else None

        def save(*args):
            saved.append(now[0])
            return {"id": "fixture", "profiles_checked": 1}

        def report(*args, **kwargs):
            reports.append((now[0], kwargs["event"], kwargs["session_code"]))

        with TemporaryDirectory() as folder, ExitStack() as stack:
            state, store = Path(folder) / "state", Path(folder) / "checkpoints"
            stack.enter_context(mock.patch.object(cloud.time, "monotonic", side_effect=lambda: now[0]))
            stack.enter_context(mock.patch.object(cloud.time, "sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)))
            stack.enter_context(mock.patch.object(cloud, "ready", return_value=True))
            stack.enter_context(mock.patch.object(cloud, "snapshot", side_effect=save))
            stack.enter_context(mock.patch.object(cloud, "report_progress", side_effect=report))
            stop = stack.enter_context(mock.patch.object(cloud, "stop_child"))
            launch = stack.enter_context(mock.patch.object(cloud.subprocess, "Popen", return_value=child))
            code = cloud.run_session(state, store)

        self.assertEqual(code, 0)
        self.assertEqual(now[0], finished_at)
        launch.assert_called_once()
        stop.assert_called_once_with(child)
        self.assertEqual(saved[-1], finished_at)
        self.assertTrue({0, 180, 360, 14400}.issubset(saved))
        self.assertIn((14400, "progress", None), reports)
        self.assertEqual(reports[-1], (finished_at, "session_end", 0))

    def test_invalid_time_limits_are_rejected_before_launch(self):
        with TemporaryDirectory() as folder, mock.patch.object(cloud.subprocess, "Popen") as launch:
            for hours in (0, -1, float("nan"), float("inf"), -float("inf")):
                with self.subTest(hours=hours), self.assertRaises(ValueError):
                    cloud.run_session(Path(folder) / "state", Path(folder) / "checkpoints", hours=hours)
            launch.assert_not_called()
            self.assertFalse((Path(folder) / "state").exists())
