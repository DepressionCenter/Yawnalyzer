import pandas as pd
import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "Yawnalyzer_Step3_JoinSummary.py"


class JoinSummaryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for category in ("HR_Summary", "Sleep_Summary", "Overall_Summary", "Gaps_HR"):
            (self.root / f"{category}_A.csv").write_text("ID,value\nA,1\n")

    def join(self):
        paths = SimpleNamespace(summarized_data_path=self.root)
        with patch.dict(sys.modules, PathKeeper=paths):
            runpy.run_path(str(SCRIPT))

    def test_fresh_run_and_rerun(self):
        self.join()
        (self.root / "HR_notes.txt").write_bytes(b"\xff")
        (self.root / "HR_directory.csv").mkdir()
        (self.root / "unrelated.csv").write_bytes(b"\xff")
        (self.root / "Overall_HRAndSleep.csv").write_text("ID,value\nold,9\n")
        self.join()
        outputs = list((self.root / "All_Participants").glob("*.csv"))
        self.assertEqual(len(outputs), 4)
        for output in outputs:
            self.assertEqual(pd.read_csv(output).to_dict("records"), [{"ID": "A", "value": 1}])

    def test_missing_category_names_the_missing_input(self):
        (self.root / "Sleep_Summary_A.csv").unlink()
        with self.assertRaisesRegex(ValueError, "Sleep"):
            self.join()
