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


import json
import os
import re
import shutil
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pandas as pd
import PathKeeper  # File with machine-specific paths

vars_used = [
    "all_else",
    "cog",
    "current_data",
    "data,"
    "df_cognitive_survey",
    "df_cognitive_survey_list",
    "df_fatigue_survey",
    "df_fatigue_survey_list",
    "df_hr",
    "df_hr_list",
    "df_sleep",
    "df_sleep_list",
    "df_survey",
    "df_survey_list",
    "df_gait",
    "df_gait_list",
    "df_support_list",
    "df_support",
    "df_asymmetry_list",
    "df_asymmetry",
    "id_value"
    "f",
    "file_type",
    "found_any",
    "individual_file",
    "nodate_file",
    "meta_data",
    "participant",
    "participant_dir",
    "RID",
    "survey_meta_data",
    "missing_participants",
    "submission_date",
    "question_cols",
    "parsed",
    "col",
    "val",
    "main_df",
    "row",
    "df_all_surveys",
    "df_all_surveys_list",
    "df_sleep_watch_or_phone_list",
    "quest_name",
    "quest_value",
    "reg_arg",
    "failed_participants",
    "_",
    "vars_used",
    "particpant_id_list",
    "number_pattern"
]

numeric_pattern = re.compile(r"^[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?")

surveys_only_combined_list = ["UMI1001","UMI1002","UMI1003","UMI1004"]
non_data_folder = {'CombinedFiles', 'NoSleep', 'UMI1030', 'logs', 'summaries', 'tmp_test_folder'}

def extract_numeric(response):
    numeric_response = numeric_pattern.match(response)

    if not numeric_response:
        return response
    number = float(numeric_response.group(0))
    return int(number) if number.is_integer() else number

def to_standardized_timezone(time_col, time_zone) :
    #Convert time column to datetime
    time_col = pd.to_datetime(time_col, errors="coerce", utc=True, unit="ns")
    #If there is no Timezone set, set timezone
    if getattr(time_col.dt, "tz", None) is None:
        return time_col.dt.tz_localize(time_zone)
    # Convert the datetime to the desired timezone.
    return time_col.dt.tz_convert(time_zone)


df_sleep_list = []
df_gait_list = []
df_hr_list = []
df_survey_list = []
df_cognitive_survey_list = []
df_all_surveys_list = []
df_asymmetry_list = []
df_support_list = []
df_accel_list = []

df_sleep_watch_or_phone_list = []
df_accel_watch_or_phone_list = []
particpant_id_list = []

# A collapsed CSV describes the entire cohort, so rebuild from all exports.
# The previous registry is a completeness check, not a list of folders to skip.
registry = Path(PathKeeper.completed_participant_path)
missing_participants = set(registry.read_text().splitlines()) if registry.exists() else set()
missing_participants.discard("")

if os.path.exists(PathKeeper.incomplete_participant_path):
    with open(PathKeeper.incomplete_participant_path, "r") as f:
        failed_participants = {line.strip() for line in f if line.strip()}
else:
    failed_participants = set()

for participant in os.listdir(PathKeeper.inital_path):
    participant_dir = os.path.join(PathKeeper.inital_path, participant)
    particpant_id_list.append(participant)

    # skip non-folders
    if not os.path.isdir(participant_dir):
        continue

    print("Participant:", participant)

    found_any = False

    # if participant == "UMI1003":
    #     participant_dir = os.path.join(participant_dir, "All")

    for individual_file in os.listdir(participant_dir):
        if individual_file.startswith("umi1003"):
            continue
        if individual_file.endswith("phoneSleep.csv") or individual_file.endswith(
            "watchSleep.csv"
        ):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                df_sleep_watch_or_phone_list.append(s)
                del s
                found_any = True

        if individual_file.endswith("_sleep.csv"):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                s["submission_date"] = submission_date
                df_sleep_list.append(s)
                del s
                found_any = True
        elif individual_file.endswith("phoneAccel.csv") or individual_file.endswith(
                    "watchAccel.csv"
                ):
                    print(individual_file)
                    if individual_file.startswith("combined"):
                        continue
                    else:
                        submission_date, nodate_file = individual_file.split()
                        RID, file_type = nodate_file.split("_")
                        file_type = file_type.removesuffix(".csv")
                        s = pd.read_csv(os.path.join(participant_dir, individual_file))
                        s["filename"] = individual_file
                        s["ID"] = participant
                        s["file_type"] = file_type
                        s["submission_date"] = submission_date
                        df_accel_watch_or_phone_list.append(s)
                        del s
                        found_any = True
        elif individual_file.endswith("_accel.csv"):
                    print(individual_file)
                    if individual_file.startswith("combined"):
                        continue
                    else:
                        submission_date, nodate_file = individual_file.split()
                        RID, file_type = nodate_file.split("_")
                        file_type = file_type.removesuffix(".csv")
                        s = pd.read_csv(os.path.join(participant_dir, individual_file))
                        s["filename"] = individual_file
                        s["ID"] = participant
                        s["file_type"] = file_type
                        s["submission_date"] = submission_date
                        df_accel_list.append(s)
                        del s
                        found_any = True
        elif individual_file.endswith("_heartrate.csv"):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                s["submission_date"] = submission_date
                df_hr_list.append(s)
                del s
                found_any = True
        elif individual_file.endswith("_gait.csv"):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                s["submission_date"] = submission_date
                df_gait_list.append(s)
                del s
                found_any = True
        elif individual_file.endswith("_asymmetry.csv"):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                s["submission_date"] = submission_date
                df_asymmetry_list.append(s)
                del s
                found_any = True
        elif individual_file.endswith("_support.csv"):
            print(individual_file)
            if individual_file.startswith("combined"):
                continue
            else:
                submission_date, nodate_file = individual_file.split()
                RID, file_type = nodate_file.split("_")
                file_type = file_type.removesuffix(".csv")
                s = pd.read_csv(os.path.join(participant_dir, individual_file))
                s["filename"] = individual_file
                s["ID"] = participant
                s["file_type"] = file_type
                s["submission_date"] = submission_date
                df_support_list.append(s)
                del s
                found_any = True
        elif individual_file == "Sleep.csv" or individual_file == "Fatigue.csv":
            print(individual_file)
            file_type = individual_file.removesuffix(".csv")
            s = pd.read_table(os.path.join(participant_dir, individual_file))
            s[["Survey", "Timestamp", "Question1", "Question2", "Question3"]] = s[
                "DATE_KEY,ANSWERS"
            ].str.split(pat=",", expand=True)
            s["filename"] = individual_file
            s["ID"] = participant
            s["file_type"] = file_type
            df_survey_list.append(s)
            del s
            found_any = True
        elif individual_file == "Cognitive.csv":
            file_type = individual_file.removesuffix(".csv")
            s = pd.read_table(os.path.join(participant_dir, individual_file))
            s[
                [
                    "Survey",
                    "Timestamp",
                    "Question1",
                    "Question2",
                    "Question3",
                    "Question4",
                ]
            ] = s["DATE_KEY,ANSWERS"].str.split(pat=",", expand=True)
            s["filename"] = individual_file
            s["ID"] = participant
            s["file_type"] = file_type
            df_cognitive_survey_list.append(s)
            del s
            found_any = True
        elif individual_file.endswith("all_surveys.csv") and (participant in surveys_only_combined_list):
            s = pd.read_table(os.path.join(participant_dir,individual_file))
            if participant == "UMI1003":
                s = s.sort_values(by='umid,DATE_KEY,ANSWERS,,,,', ascending=True)
                s[["UMID","Survey", "Timestamp", "Question1", "Question2", "Question3","Question4"]] = s['umid,DATE_KEY,ANSWERS,,,,'].str.split(pat=",", expand=True)
                s = s.drop("UMID", axis=1)
            else:
                s = s.sort_values(by="DATE_KEY,ANSWERS", ascending=True)
                s[["Survey", "Timestamp", "Question1", "Question2", "Question3","Question4"]] = s["DATE_KEY,ANSWERS"].str.split(pat=",", expand=True)
            s["filename"] = individual_file
            s["ID"] = participant
            s["file_type"] = s["Survey"].str.rsplit("_", n=1).str[-1]
            cog = s[s["Survey"].str.endswith("Cognitive")]
            all_else = s[~s["Survey"].str.endswith("Cognitive")]
            df_survey_list.append(all_else)
            df_cognitive_survey_list.append(cog)
            del(s)
            found_any = True
        else:
            continue
            # print("Not Steps "+filename2)
    if found_any:
        missing_participants.discard(participant)
    elif participant in missing_participants:
        raise ValueError("Missing previously processed data. Restore the original exports.")
    elif participant not in failed_participants:
        with open(PathKeeper.incomplete_participant_path, "a") as f:
            f.write(participant + "\n")
        failed_participants.add(participant)
        print(f"Participant {participant}: no relevant files, NOT added to registry.")

if missing_participants:
    raise ValueError("Missing previously completed participants. Restore the original exports.")

failed_participants = failed_participants - non_data_folder

print(f"Participants failed to Add: {len(failed_participants)}")
# Collect provenance before deduplication and merging overlapping sleep
# intervals. A single output row can represent more than one export.
sources = {
    (frame["ID"].iat[0], frame["filename"].iat[0])
    for group in (
        df_sleep_list, df_sleep_watch_or_phone_list, df_accel_list,
        df_accel_watch_or_phone_list, df_hr_list, df_gait_list, df_support_list,
        df_asymmetry_list, df_survey_list, df_cognitive_survey_list,
    )
    for frame in group if not frame.empty
}

print("*****\n Now joining the files")
if df_sleep_watch_or_phone_list:
    watch_or_phone_sleep_df = pd.concat(df_sleep_watch_or_phone_list, ignore_index=True)
    watch_or_phone_sleep_df = watch_or_phone_sleep_df.sort_values(
        by=["ID", "Start"], ascending=[True, True]
    ).reset_index(drop=True)

    new_rows = []
    for id_value, data in watch_or_phone_sleep_df.groupby("ID", sort=False):
        data = data.sort_values("Start")
        current_data = data.iloc[0].copy()
        start_value = current_data["Start"]
        end_value = current_data["End"]

        for _, row in data.iloc[1:].iterrows():
            if row["Start"] - end_value <= 30:
                end_value = max(end_value, row["End"])
            else:
                current_data["Start"] = start_value
                current_data["End"] = end_value
                new_rows.append(current_data)

                current_data = row.copy()
                start_value = current_data["Start"]
                end_value = current_data["End"]

        current_data["Start"] = start_value
        current_data["End"] = end_value
        new_rows.append(current_data)

        df_sleep_mulitpleSources = pd.DataFrame(new_rows)

if df_accel_watch_or_phone_list:
    df_accel_mulitpleSources =  pd.concat(df_accel_watch_or_phone_list, ignore_index=True)
    df_accel_mulitpleSources = df_accel_mulitpleSources.drop_duplicates(subset=["ID", "Time"], keep="first")
    df_accel_mulitpleSources["Time"] = to_standardized_timezone(df_accel_mulitpleSources["Time"], "America/Detroit")
    df_accel_mulitpleSources["TimestampISO"] = to_standardized_timezone(df_accel_mulitpleSources["TimestampISO"], "America/Detroit")
    df_accel_mulitpleSources["TimestampUnix"] = (df_accel_mulitpleSources['TimestampISO'] - pd.Timestamp("1970-01-01", tz="utc")) / (pd.Timedelta('1s'))
    df_accel_mulitpleSources = df_accel_mulitpleSources.sort_values("Time", ascending=True).reset_index(drop=True)


if df_accel_list:
    df_accel = pd.concat(df_accel_list, ignore_index=True)
    df_accel = df_accel.drop_duplicates(subset=["ID", "Time"], keep="first")
    df_accel["Time"] = to_standardized_timezone(df_accel["Time"], "America/Detroit")
    df_accel["TimestampISO"] = to_standardized_timezone(df_accel["TimestampISO"], "America/Detroit")
    df_accel["TimestampUnix"] = (df_accel['TimestampISO'] - pd.Timestamp("1970-01-01", tz="utc")) / (pd.Timedelta('1s'))
    df_accel = df_accel.sort_values("Time", ascending=True).reset_index(drop=True)

if df_sleep_list:
    df_sleep = pd.concat(df_sleep_list, ignore_index=True)
    df_sleep = df_sleep.drop_duplicates(subset=["ID", "Start"], keep="first")
    df_sleep["StartISO"] = to_standardized_timezone(df_sleep["StartISO"], "America/Detroit")
    df_sleep["EndISO"] = to_standardized_timezone(df_sleep["EndISO"], "America/Detroit")

if not df_accel_mulitpleSources.empty:
    df_accel = pd.concat([df_accel, df_accel_mulitpleSources], ignore_index=True)
    df_accel = df_accel.drop_duplicates(subset=["ID", "Time"], keep="first")
    df_accel["Time"] = to_standardized_timezone(df_accel["Time"], "America/Detroit")
    df_accel["TimestampISO"] = to_standardized_timezone(df_accel["TimestampISO"], "America/Detroit")

if not df_sleep_mulitpleSources.empty:
    df_sleep = pd.concat([df_sleep, df_sleep_mulitpleSources], ignore_index=True)
    df_sleep["StartISO"] = to_standardized_timezone(df_sleep["StartISO"], "America/Detroit")
    df_sleep["EndISO"] = to_standardized_timezone(df_sleep["EndISO"], "America/Detroit")

if df_hr_list:
    df_hr = pd.concat(df_hr_list, ignore_index=True)
    df_hr = df_hr.drop_duplicates(subset=["ID", "Timestamp"], keep="first")
    df_hr["TimestampISO"] = to_standardized_timezone(df_hr["TimestampISO"], "America/Detroit")

if df_gait_list:
    df_gait = pd.concat(df_gait_list, ignore_index=True)
    df_gait = df_gait.drop_duplicates(subset=["ID", "Timestamp"], keep="first")
    df_gait["TimestampISO"] = to_standardized_timezone(df_gait["TimestampISO"], "America/Detroit")


if df_asymmetry_list:
    df_asymmetry = pd.concat(df_asymmetry_list, ignore_index=True)
    df_asymmetry = df_asymmetry.drop_duplicates(subset=["ID", "Timestamp"], keep="first")
    df_asymmetry["TimestampISO"] = to_standardized_timezone(df_asymmetry["TimestampISO"], "America/Detroit")

if df_support_list:
    df_support = pd.concat(df_support_list, ignore_index=True)
    df_support = df_support.drop_duplicates(subset=["ID", "Timestamp"], keep="first")
    df_support["TimestampISO"] = to_standardized_timezone(df_support["TimestampISO"], "America/Detroit")


if df_survey_list:
    for survey in df_survey_list:
        if "Question4" not in survey.columns:
            survey["Question4"] = pd.NA
    df_survey = pd.concat(df_survey_list, ignore_index=True)
    #df_survey=df_survey.drop(['umid,DATE_KEY,ANSWERS,,,,', "DATE_KEY,ANSWERS"], axis=1)
    df_survey = df_survey.drop_duplicates(subset=["ID", "Survey", "Timestamp"], keep="first")
    df_survey["Timestamp"] = to_standardized_timezone(df_survey["Timestamp"], "America/Detroit")

#del survey

if df_cognitive_survey_list:
    df_cognitive_survey = pd.concat(df_cognitive_survey_list, ignore_index=True)
    df_cognitive_survey = df_cognitive_survey.drop_duplicates(subset=["ID", "Timestamp"], keep="first")
    #df_cognitive_survey=df_cognitive_survey.drop(['umid,DATE_KEY,ANSWERS,,,,', "DATE_KEY,ANSWERS"], axis=1)
    df_cognitive_survey["Timestamp"] = to_standardized_timezone(df_cognitive_survey["Timestamp"], "America/Detroit")


df_sleep = df_sleep if "df_sleep" in locals() else pd.DataFrame()
df_hr = df_hr if "df_hr" in locals() else pd.DataFrame()
df_survey = df_survey if "df_survey" in locals() else pd.DataFrame()
df_cognitive_survey = (
    df_cognitive_survey if "df_cognitive_survey" in locals() else pd.DataFrame()
)
df_gait = df_gait if "df_gait" in locals() else pd.DataFrame()
df_asymmetry = df_asymmetry if "df_asymmetry" in locals() else pd.DataFrame()
df_support = df_support if "df_support" in locals() else pd.DataFrame()

df_all_surveys = pd.DataFrame()

meta_data = ["ID", "submission_date", "file_type"]
survey_meta_data = ["ID", "file_type"]


if not df_cognitive_survey.empty and not df_survey.empty:
    df_all_surveys = pd.concat([df_cognitive_survey, df_survey], axis=0)
    # if df_all_surveys_list:
    #     df_all_surveys_list = pd.concat(df_all_surveys_list, ignore_index=True)

if not df_sleep.empty:
    df_sleep = df_sleep[
        meta_data + [col for col in df_sleep.columns if col not in meta_data]
    ]

if not df_hr.empty:
    df_hr = df_hr[meta_data + [col for col in df_hr.columns if col not in meta_data]]

if not df_accel.empty:
    df_accel = df_accel[meta_data + [col for col in df_accel.columns if col not in meta_data]]

df_sleep_survey = df_fatigue_survey = None
if not df_survey.empty:
    df_survey = df_survey[
        survey_meta_data
        + [col for col in df_survey.columns if col not in survey_meta_data]
    ]

    df_sleep_survey = df_survey[df_survey["file_type"] == "Sleep"]
    df_sleep_survey = df_sleep_survey.rename(
        columns={"Question1": "Sleep01", "Question2": "Sleep02", "Question3": "Sleep03"}
    )

    df_fatigue_survey = df_survey[df_survey["file_type"] == "Fatigue"]
    df_fatigue_survey = df_fatigue_survey.rename(
        columns={
            "Question1": "Physical_Fatigue",
            "Question2": "Brain_Fatigue",
            "Question3": "Sleepiness",
        }
    )

if not df_cognitive_survey.empty:
    df_cognitive_survey = df_cognitive_survey[
        survey_meta_data
        + [col for col in df_cognitive_survey.columns if col not in survey_meta_data]
    ]
    df_cognitive_survey = df_cognitive_survey.rename(
        columns={
            "Question1": "Cognitive01",
            "Question2": "Cognitive02",
            "Question3": "Pain",
            "Question4": "Depression",
        }
    )

if not df_gait.empty:
    df_gait = df_gait[
        meta_data + [col for col in df_gait.columns if col not in meta_data]
    ].rename(columns={"Value": "Balance"})

if not df_asymmetry.empty:
    df_asymmetry = df_asymmetry[
        survey_meta_data + [col for col in df_asymmetry.columns if col not in meta_data]
    ]

if not df_support.empty:
    df_support = df_support[
        survey_meta_data + [col for col in df_support.columns if col not in meta_data]
    ].rename(columns={"Value": "Percentage"})

# Save participant IDs before expanding answers, which can be named "ID".
survey_ids = set()
if not df_all_surveys.empty:
    survey_ids.update(df_all_surveys["ID"].unique())
    df_all_surveys = df_all_surveys[
        survey_meta_data
        + [col for col in df_all_surveys.columns if col not in survey_meta_data]
    ]
    question_cols = ["Question1", "Question2", "Question3", "Question4"]
    rows_fulltext = []
    for _, row in df_all_surveys.iterrows():
        main_df = {
            "ID": row["ID"],
            "file_type": row["file_type"],
            "Survey": row["Survey"],
            "Timestamp": row["Timestamp"],
            "filename": row["filename"],
        }
        parsed = {}
        for col in question_cols:
            val = row.get(col)
            if pd.isna(val) or not val.strip():
                continue
            if ":" in val:
                quest_name, quest_value = val.split(":", 1)
                quest_name = quest_name.strip()
                quest_value = quest_value.strip()
                parsed[quest_name] = extract_numeric(quest_value)
            else:
                continue
        rows_fulltext.append({**main_df, **parsed})
    df_all_surveys = pd.DataFrame(rows_fulltext)
    del rows_fulltext


def check_sleep_intervals(target, current):
    # Legacy sleep rows only name the first export in a merged interval.
    # A new export can join intervals, but must not shorten a previous one.
    kinds = ["watchSleep", "phoneSleep"]
    old = pd.read_csv(
        target, usecols=["ID", "file_type", "Start", "End"], dtype={"ID": str},
        keep_default_na=False, na_values={"Start": [""], "End": [""]},
        float_precision="round_trip",
    )
    merged = current[current["file_type"].isin(kinds)]
    for who, rows in old[old["file_type"].isin(kinds)].groupby("ID"):
        now = merged[merged["ID"] == who]
        intervals = pd.IntervalIndex.from_arrays(
            pd.to_numeric(now["Start"]), pd.to_numeric(now["End"]), closed="both"
        )
        starts = intervals.get_indexer(pd.to_numeric(rows["Start"]))
        ends = intervals.get_indexer(pd.to_numeric(rows["End"]))
        if (starts < 0).any() or (starts != ends).any():
            raise ValueError("Missing previous sleep data. Restore the original exports.")


def previous_inputs(inventory, streams):
    if inventory.exists():
        return set(map(tuple, json.loads(inventory.read_text())))

    # Older runs only recorded the sources still visible in the CSVs.
    known = set()
    for stream in streams:
        target = inventory.parent / f"{stream}_collapsed.csv"
        if target.exists():
            with pd.read_csv(
                target, usecols=["ID", "filename"], dtype=str,
                na_filter=False, chunksize=100_000,
            ) as chunks:
                for chunk in chunks:
                    known.update(zip(chunk["ID"], chunk["filename"]))
    return known


def save_outputs(frames):
    output = Path(PathKeeper.merged_data_path)
    inventory = output / "cleaning_inputs.json"
    if previous_inputs(inventory, frames) - sources:
        raise ValueError("Missing previous inputs. Restore the original exports.")

    if not sources:
        return

    sleep = output / "sleep_collapsed.csv"
    if not inventory.exists() and sleep.exists() and not frames["sleep"].empty:
        check_sleep_intervals(sleep, frames["sleep"])

    completed = set()
    with TemporaryDirectory(dir=output, prefix=".step1-") as staging:
        staged = Path(staging)
        (staged / inventory.name).write_text(json.dumps(sorted(sources)))
        pending = [inventory]
        for stream, frame in frames.items():
            # A survey run also produces a header for the unobserved subtype.
            if frame is None or (frame.empty and stream not in {"sleep_survey", "fatigue_survey"}):
                continue
            target = output / f"{stream}_collapsed.csv"
            frame.to_csv(staged / target.name, index_label="index_1")
            completed.update(survey_ids if stream == "all_survey" else frame["ID"].unique())
            pending.append(target)

        # Each replacement is atomic, not the entire batch. Keep rollback copies
        # until the registry has been published successfully on its own filesystem.
        with ExitStack() as rollback:
            # The registry may live in the input directory. A temporary folder
            # there would look like a participant if a run were interrupted.
            with NamedTemporaryFile("w", dir=registry.parent, delete=False) as record:
                new_registry = Path(record.name)
                rollback.callback(new_registry.unlink, missing_ok=True)
                record.writelines(f"{name}\n" for name in sorted(completed))

            for target in pending:
                source = staged / target.name
                if target.exists():
                    backup = staged / (target.name + ".bak")
                    shutil.copy2(target, backup)
                    shutil.copymode(target, source)
                    source.replace(target)
                    rollback.callback(backup.replace, target)
                else:
                    source.replace(target)
                    rollback.callback(target.unlink)
            if registry.exists():
                shutil.copymode(registry, new_registry)
            new_registry.replace(registry)
            rollback.pop_all()
    print(f"Participants added to registry: {len(completed)}")


save_outputs({
    "sleep": df_sleep,
    "hr": df_hr,
    "accel": df_accel,
    "sleep_survey": df_sleep_survey,
    "fatigue_survey": df_fatigue_survey,
    "cog": df_cognitive_survey,
    "gait": df_gait,
    "asymmetry": df_asymmetry,
    "double_support": df_support,
    "all_survey": df_all_surveys,
})


for variable in vars_used:
    if variable in locals():
        del locals()[variable]

del variable
