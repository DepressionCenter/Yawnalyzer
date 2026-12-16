import csv
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class OptionalStreamsTests(unittest.TestCase):
    def test_individual_streams_and_empty_folder(self):
        accel = "Time,TimestampISO\n1000,2025-03-10T08:00:00-04:00\n"
        sleep = ("Start,End,StartISO,EndISO\n"
                 "1000,1100,2025-03-10T08:00:00-04:00,2025-03-10T08:01:00-04:00\n")
        for stream, content, output in [
            ("heartrate", "Timestamp,TimestampISO\n1000,2025-03-10T08:00:00-04:00\n", "hr"),
            ("accel", accel, "accel"),
            ("watchAccel", accel, "accel"),
            ("sleep", sleep, "sleep"),
            ("phoneSleep", sleep, "sleep"),
            ("unrelated", "other\n", None),
        ]:
            with self.subTest(stream=stream), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                participant = root / "input" / "A"
                participant.mkdir(parents=True)
                (participant / f"2025-03-10 RID_{stream}.csv").write_text(content)
                (root / "output").mkdir()
                (root / "PathKeeper.py").write_text(
                    "inital_path = 'input'\nmerged_data_path = 'output'\n"
                    "completed_participant_path = 'done.txt'\n"
                    "incomplete_participant_path = 'failed.txt'\n"
                )
                script = Path(__file__).resolve().parents[1] / "Yawnalyzer_Step1_Intial_Cleaning.py"
                shutil.copy(script, root)
                result = subprocess.run([sys.executable, script.name], cwd=root, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                if output is None:
                    self.assertFalse((root / "done.txt").exists())
                    self.assertEqual(list((root / "output").iterdir()), [])
                    continue
                with (root / "output" / f"{output}_collapsed.csv").open() as file:
                    rows = list(csv.DictReader(file))
                self.assertEqual([row["ID"] for row in rows], ["A"])
                self.assertEqual(rows[0]["submission_date"], "2025-03-10")
