import csv
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class ParticipantKeyTests(unittest.TestCase):
    def test_same_timestamp_across_participants(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "input"
            output = root / "output"
            output.mkdir()
            script = Path(__file__).resolve().parents[1] / "Yawnalyzer_Step1_Intial_Cleaning.py"
            shutil.copy(script, root)
            (root / "PathKeeper.py").write_text(
                "inital_path = 'input'\n"
                "merged_data_path = 'output'\n"
                "completed_participant_path = 'done.txt'\n"
                "incomplete_participant_path = 'failed.txt'\n"
            )
            ids = ["UMI1001", "UMI1002"]
            for participant in ids:
                folder = source / participant
                folder.mkdir(parents=True)
                (folder / "combined_all_surveys.csv").write_text(
                    "DATE_KEY,ANSWERS\n"
                    "Sleep_Survey,2025-03-10T08:00:00-04:00,"
                    "Sleep01: 3,Sleep02: 4,Sleep03: 2,\n"
                    "Memory_Cognitive,2025-03-10T09:00:00-04:00,"
                    "Cog01: 5,Cog02: 6,Cog03: 7,Cog04: 8\n"
                )
                for stream in ("heartrate", "gait", "asymmetry", "support"):
                    (folder / f"2025-03-10 RID_{stream}.csv").write_text(
                        "Timestamp,TimestampISO\n" + "1000,2025-03-10T08:00:00-04:00\n" * 2
                    )
                for stream, time in (("watchAccel", 1000), ("accel", 2000)):
                    (folder / f"2025-03-10 RID_{stream}.csv").write_text(
                        f"Time,TimestampISO\n{time},2025-03-10T08:00:00-04:00\n"
                    )
                for stream, start in (("phoneSleep", 3000), ("sleep", 4000)):
                    (folder / f"2025-03-10 RID_{stream}.csv").write_text(
                        "Start,End,StartISO,EndISO\n"
                        f"{start},{start+100},2025-03-10T08:00:00-04:00,2025-03-10T08:01:00-04:00\n"
                    )

            subprocess.run([sys.executable, script.name], cwd=root, check=True, stdout=subprocess.DEVNULL)
            for stream in ("hr", "gait", "asymmetry", "double_support", "accel", "sleep", "all_survey"):
                with self.subTest(stream=stream):
                    with (output / f"{stream}_collapsed.csv").open(newline="") as file:
                        actual = [row["ID"] for row in csv.DictReader(file)]
                    self.assertCountEqual(actual, ids * (2 if stream in ("accel", "sleep", "all_survey") else 1))
