# Copyright © 2025 The Regents of the University of Michigan

#

# This file is part of Yawnalyzer.

#

# This program is free software: you can redistribute it and/or modify

# it under the terms of the GNU General Public License as published by

# the Free Software Foundation, either version 3 of the License, or (at your option) any later version.

#

# This program is distributed in the hope that it will be useful,

# but WITHOUT ANY WARRANTY; without even the implied warranty of

# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the

# GNU General Public License for more details.

#

# You should have received a copy of the GNU General Public License along

# with this program. If not, see <https://www.gnu.org/licenses/>.
from pathlib import Path

import pandas as pd
import PathKeeper  # File containing machine-specific paths

summary_path = Path(PathKeeper.summarized_data_path)
output_path = summary_path / "All_Participants"
outputs = {
    "HR": "Overall_HRAndSleep.csv",
    "Sleep": "Overall_SleepSessions.csv",
    "Overall": "Overall_SleepStreaksVariability.csv",
    "Gaps": "Overall_GapsBetweenHRRecordings.csv",
}
summaries = {category: [] for category in outputs}

for path in summary_path.iterdir():
    if path.suffix.lower() != ".csv" or not path.is_file() or path.name in outputs.values():
        continue
    for category in summaries:
        if path.name.startswith(category):
            summaries[category].append(pd.read_csv(path))
            break

missing = [category for category, frames in summaries.items() if not frames]
if missing:
    raise ValueError(f"Missing summary CSVs in {summary_path}: {', '.join(missing)}")

output_path.mkdir(exist_ok=True)
for category, filename in outputs.items():
    pd.concat(summaries[category], ignore_index=True).to_csv(output_path / filename, index=False)
