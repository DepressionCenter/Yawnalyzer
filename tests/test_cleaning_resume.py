# Copyright © 2025 The Regents of the University of Michigan
#
# This file is part of Yawnalyzer.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License along
# with this program. If not, see <https://www.gnu.org/licenses/>.


import csv
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class CleaningResumeTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.output = self.root / "output"
        self.output.mkdir()
        self.done = self.root / "done.txt"
        self.script = "Yawnalyzer_Step1_Intial_Cleaning.py"
        shutil.copy(Path(__file__).resolve().parents[1] / self.script, self.root)
        (self.root / "PathKeeper.py").write_text(
            "inital_path = 'input'\n"
            "merged_data_path = 'output'\n"
            "completed_participant_path = 'done.txt'\n"
            "incomplete_participant_path = 'failed.txt'\n"
        )
        self.add_participant("A", 71)
        self.clean()
        self.before = self.snapshot()
        self.add_participant("B", 82)

    def add_participant(self, participant, value):
        folder = self.root / "input" / participant
        folder.mkdir(parents=True)
        stamp = "2025-03-10T08:00:00-04:00"
        for stream, time in (("watchAccel", 1000), ("accel", 2000)):
            (folder / f"2025-03-10 RID_{stream}.csv").write_text(
                f"Time,TimestampISO\n{time},{stamp}\n"
            )
        header = "Start,End,StartISO,EndISO\n"
        (folder / "2025-03-10 RID_sleep.csv").write_text(header)
        for stream, start in (("phoneSleep", 3000), ("watchSleep", 3090)):
            (folder / f"2025-03-10 RID_{stream}.csv").write_text(
                header + f"{start},{start + 100},{stamp},2025-03-10T08:01:00-04:00\n"
            )
        (folder / "2025-03-10 RID_heartrate.csv").write_text(
            f"Timestamp,TimestampISO,Value\n1000,{stamp},{value}\n"
        )

    def clean(self, *args, check=True):
        return subprocess.run(
            [sys.executable, *args, self.script],
            cwd=self.root,
            env={**os.environ, "PYTHONPATH": str(self.root)},
            check=check,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def snapshot(self):
        return {p.name: p.read_bytes() for p in [self.done, *self.output.iterdir()]}

    def assert_complete(self):
        self.assertCountEqual(self.done.read_text().splitlines(), ["A", "B"])
        for stream in ("hr", "accel", "sleep"):
            with (self.output / f"{stream}_collapsed.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            if stream == "hr":
                self.assertCountEqual(
                    [(r["ID"], r["Value"]) for r in rows], [("A", "71"), ("B", "82")]
                )
            elif stream == "sleep":
                self.assertCountEqual(
                    [(r["ID"], r["End"]) for r in rows],
                    [("A", "3190"), ("B", "3190")],
                )
            else:
                self.assertCountEqual([r["ID"] for r in rows], ["A", "B"] * 2)

    def test_resume_and_repeat(self):
        # Simulate the first resume from an older run without an input list.
        (self.output / "cleaning_inputs.json").unlink(missing_ok=True)
        self.clean()
        self.assert_complete()
        self.clean()
        self.assert_complete()

    def test_interrupted_write_then_retry(self):
        result = self.clean(
            "-c",
            """
import pandas as pd
import runpy
import sys
from unittest.mock import patch

write = pd.DataFrame.to_csv
def interrupt(frame, *args, **kwargs):
    if 'Value' in frame:
        raise OSError('interrupted heart rate write')
    return write(frame, *args, **kwargs)

with patch.object(pd.DataFrame, 'to_csv', interrupt):
    runpy.run_path(sys.argv[1])
""",
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("interrupted heart rate write", result.stderr)
        self.assertEqual(self.snapshot(), self.before)
        self.clean()
        self.assert_complete()

    def test_registry_replace_failure_then_retry(self):
        result = self.clean(
            "-c",
            """
import os
import runpy
import sys
from pathlib import Path
from unittest.mock import patch

replace = os.replace
def interrupt(source, target):
    if Path(target).name == 'done.txt':
        raise OSError('interrupted registry replacement')
    replace(source, target)

with patch('os.replace', interrupt):
    runpy.run_path(sys.argv[1])
""",
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("interrupted registry replacement", result.stderr)
        self.assertEqual(self.snapshot(), self.before)
        self.clean()
        self.assert_complete()

    def test_missing_previous_input(self):
        # The merged sleep interval only names the phone export.
        (self.root / "input/A/2025-03-10 RID_watchSleep.csv").unlink()
        for legacy in (False, True):
            with self.subTest(legacy=legacy):
                if legacy:
                    (self.output / "cleaning_inputs.json").unlink(missing_ok=True)
                before = self.snapshot()
                result = self.clean(check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Restore the original exports", result.stderr)
                self.assertEqual(self.snapshot(), before)
