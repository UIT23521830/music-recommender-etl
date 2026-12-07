"""Exercise direct powershell -File calls, including omitted StateDir defaults."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from unittest import TestCase


ROOT = Path(__file__).resolve().parents[1]


class PowerShellEntrypointTests(TestCase):
    def test_direct_file_default_paths_from_another_directory(self):
        if os.name != "nt":
            self.skipTest("Windows PowerShell entrypoint regression")
        with TemporaryDirectory(prefix="lb-powershell-default-") as folder:
            caller = Path(folder)
            scripts = caller / "thử script có dấu"
            scripts.mkdir()
            for name in ("run.ps1", "watch.ps1"):
                shutil.copyfile(ROOT / name, scripts / name)
            # Exact wrapper, harmless child: no production pipeline or API call.
            (scripts / "pipeline.py").write_text(
                "import sys,json\nfrom pathlib import Path\n"
                "Path(__file__).with_suffix('.argv.json').write_text(json.dumps(sys.argv[1:],ensure_ascii=False),encoding='utf-8')\n",
                encoding="utf-8")
            flags = subprocess.CREATE_NO_WINDOW
            run = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(scripts / "run.ps1"), "-ResumeOnNetwork"], cwd=caller, capture_output=True, timeout=20, creationflags=flags)
            self.assertEqual(run.returncode, 0, run.stderr.decode(errors="replace"))
            argv = json.loads((scripts / "pipeline.argv.json").read_text(encoding="utf-8"))
            self.assertEqual(argv[:2], ["run", "--state"])
            self.assertEqual(len(argv), 3)
            self.assertEqual(Path(argv[2]).resolve(), (scripts / "state").resolve())
            new_run = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(scripts / "run.ps1"), '-Mode', 'interactions'], cwd=caller, capture_output=True, timeout=20, creationflags=flags)
            self.assertEqual(new_run.returncode, 0, new_run.stderr.decode(errors='replace'))
            new_argv = json.loads((scripts/'pipeline.argv.json').read_text(encoding='utf-8'))
            self.assertEqual(Path(new_argv[2]).resolve(), (scripts/'state-interactions-pairs').resolve())
            self.assertEqual(new_argv[-2:], ['--mode', 'interactions'])
            state = scripts / "state"
            state.mkdir()
            (state / "progress.json").write_text(json.dumps({"updated_at_utc": datetime.now(timezone.utc).isoformat(), "status": "complete", "phase": "complete", "published_manifest": "synthetic-entrypoint-fixture"}), encoding="utf-8")
            watch = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(scripts / "watch.ps1")], cwd=caller, capture_output=True, timeout=20, creationflags=flags)
            self.assertEqual(watch.returncode, 0, watch.stderr.decode(errors="replace"))
            self.assertIn(b"synthetic-entrypoint-fixture", watch.stdout)
