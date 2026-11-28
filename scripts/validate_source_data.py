
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq


# 1. Project configuration

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = PROJECT_ROOT / "data" / "lmrcx" / "members"


# 2. Discover all Parquet files

files = sorted(DATA_PATH.rglob("*.parquet"))

if not files:
    raise FileNotFoundError("No Parquet files found")

print("Total files discovered:", len(files))

dataframes = []


# 3. Read each Parquet file

for file in files:

    df = pq.ParquetFile(file).read().to_pandas()

    # Extract partition values from the file path

    df["datahub_ds"] = file.parent.parent.name.split("=")[1]

    df["datahub_ts"] = file.parent.name.split("=")[1]

    print(f"File: {file.name}")
    print(f"Records: {len(df)}")

    dataframes.append(df)


# 4. Combine all batches

members = pd.concat(
    dataframes,
    ignore_index=True
)


# TEST 1: Overall record count

print("\nTEST 1 - Overall record count")
print("=" * 60)

print("Total records:", len(members))
print("Unique members:", members["id"].nunique())
print("NULL IDs:", members["id"].isna().sum())


# TEST 2: Batch-wise record count

print("\nTEST 2 - Batch-wise record count")
print("=" * 60)

batch_counts = (
    members
    .groupby(["datahub_ds", "datahub_ts"])
    .size()
    .reset_index(name="total_records")
)

print(batch_counts.to_string(index=False))


# TEST 3: Repeated member IDs

print("\nTEST 3 - Repeated member IDs")
print("=" * 60)

repeated = members["id"].value_counts()

repeated = repeated[repeated > 1]

print(repeated.to_string())

print("Total repeated IDs:", len(repeated))


# TEST 4: Delete flag distribution

print("\nTEST 4 - Delete flag distribution")
print("=" * 60)

print(
    members["delete_flag"]
    .value_counts(dropna=False)
)


# TEST 5: Late-arriving records

print("\nTEST 5 - Late-arriving records")
print("=" * 60)

late_records = members[
    (members["datahub_ds"] == "20240306")
    &
    (
        members["updated_utc_ts"]
        .dt.strftime("%Y-%m-%d") == "2024-03-04"
    )
]

print("Late-arriving records:", len(late_records))


# TEST 6: Member update history

print("\nTEST 6 - Member update history")
print("=" * 60)

history = members[
    members["id"] == "MEM00000001"
].sort_values("updated_utc_ts")

columns = [
    "id",
    "member_status",
    "delete_flag",
    "orgnl_job_id",
    "ltst_job_id",
    "updated_utc_ts",
    "datahub_ds"
]

print(history[columns].to_string(index=False))


print("\nSource data validation completed.")
