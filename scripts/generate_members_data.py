
from pathlib import Path
from datetime import datetime, timedelta
import random

import pyarrow as pa
import pyarrow.parquet as pq


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

random.seed(42)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

OUTPUT_DIR = PROJECT_ROOT / "data" / "lmrcx" / "members"


# ==================================================
# 2. RAW SOURCE SCHEMA
# ==================================================

MEMBERS_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("org_id", pa.string()),
    ("loyalty_program_id", pa.string()),
    ("enrollment_date", pa.timestamp("ns")),
    ("enrollment_source", pa.string()),
    ("enrollment_location_id", pa.string()),
    ("enrollment_channel", pa.string()),
    ("member_status", pa.string()),
    ("first_name", pa.string()),
    ("city", pa.string()),
    ("state", pa.string()),
    ("country", pa.string()),
    ("zip_code", pa.string()),
    ("acquisition_date", pa.timestamp("ns")),
    ("acquisition_channel", pa.string()),
    ("social_id_type", pa.string()),
    ("last_activity_date", pa.timestamp("ns")),
    ("referral_code", pa.string()),
    ("gender", pa.string()),
    ("delete_flag", pa.string()),
    ("created_by", pa.string()),
    ("created_utc_ts", pa.timestamp("ns")),
    ("updated_by", pa.string()),
    ("updated_utc_ts", pa.timestamp("ns")),
    ("orgnl_job_id", pa.int64()),
    ("ltst_job_id", pa.int64()),
    ("can_preview", pa.bool_()),
    ("merge_pending_flag", pa.bool_()),
    ("unmerge_pending_flag", pa.bool_())
])


# ==================================================
# 3. SYNTHETIC REFERENCE VALUES
# ==================================================

CREATED_BY_VALUES = [
    "SYNTHETIC_SYSTEM_01",
    "SYNTHETIC_SYSTEM_02",
    "SYNTHETIC_SYSTEM_03",
    "SYNTHETIC_SYSTEM_04"
]

UPDATED_BY_VALUES = [
    "SYNTHETIC_SYSTEM_01",
    "SYNTHETIC_SYSTEM_02"
]

ORIGINAL_JOB_IDS = list(range(1001, 1014))

LATEST_JOB_IDS = list(range(2001, 2008))


# ==================================================
# 4. GENERATE NULLABLE VALUES
# ==================================================

def nullable(value, null_probability):

    if random.random() < null_probability:
        return None

    return value


# ==================================================
# 5. GENERATE ONE MEMBER RECORD
# ==================================================

def generate_member(member_number, update_ts):

    enrollment_ts = update_ts - timedelta(
        days=random.randint(1, 365),
        seconds=random.randint(1, 3600)
    )

    channel = random.choices(
        ["Mobile", "FNBO", "MOBILE"],
        weights=[169, 18, 1],
        k=1
    )[0]

    enrollment_source = random.choices(
        ["Anonymous", "Unknown"],
        weights=[186, 2],
        k=1
    )[0]

    member_status = random.choices(
        ["Active", "Inactive"],
        weights=[187, 1],
        k=1
    )[0]

    return {
        "id": f"MEM{member_number:08d}",

        "org_id": "SYNTHETIC_ORG_001",

        "loyalty_program_id": "SYNTHETIC_LP_001",

        "enrollment_date": enrollment_ts,

        "enrollment_source": enrollment_source,

        "enrollment_location_id": None,

        "enrollment_channel": channel,

        "member_status": member_status,

        "first_name": nullable(
            f"TestMember{member_number:04d}",
            20 / 188
        ),

        "city": None,

        "state": None,

        "country": nullable(
            "US",
            187 / 188
        ),

        "zip_code": nullable(
            f"{random.randint(0, 99999):05d}",
            25 / 188
        ),

        "acquisition_date": enrollment_ts,

        "acquisition_channel": channel,

        "social_id_type": "SYNTHETIC_TYPE",

        "last_activity_date": nullable(
            update_ts - timedelta(minutes=30),
            177 / 188
        ),

        "referral_code": None,

        "gender": None,

        "delete_flag": "N",

        "created_by": random.choice(CREATED_BY_VALUES),

        "created_utc_ts": enrollment_ts,

        "updated_by": random.choice(UPDATED_BY_VALUES),

        "updated_utc_ts": update_ts,

        "orgnl_job_id": random.choice(ORIGINAL_JOB_IDS),

        "ltst_job_id": random.choice(LATEST_JOB_IDS),

        "can_preview": False,

        "merge_pending_flag": False,

        "unmerge_pending_flag": False
    }


# ==================================================
# 6. WRITE PARQUET FILE
# ==================================================

def write_batch(records, datahub_ds, datahub_ts):

    partition_path = (
        OUTPUT_DIR
        / f"datahub_ds={datahub_ds}"
        / f"datahub_ts={datahub_ts}"
    )

    partition_path.mkdir(
        parents=True,
        exist_ok=True
    )

    file_name = (
        f"members_{datahub_ds}_{datahub_ts}_000.parquet"
    )

    file_path = partition_path / file_name

    table = pa.Table.from_pylist(
        records,
        schema=MEMBERS_SCHEMA
    )

    pq.write_table(
        table,
        file_path,
        compression="snappy"
    )

    print(f"Created: {file_path}")
    print(f"Records: {table.num_rows}")
    print(f"Columns: {table.num_columns}")
    print("-" * 60)


# ==================================================
# 7. GENERATE MULTIPLE SOURCE BATCHES
# ==================================================

def main():

    # BATCH 1: Initial load

    batch_1 = [
        generate_member(
            member_number=i,
            update_ts=datetime(2024, 3, 4, 5, 0, 0)
            + timedelta(seconds=i)
        )
        for i in range(1, 101)
    ]

    write_batch(
        batch_1,
        "20240304",
        "063459"
    )


    # BATCH 2: New members and existing member updates

    new_members = [
        generate_member(
            member_number=i,
            update_ts=datetime(2024, 3, 5, 5, 0, 0)
            + timedelta(seconds=i)
        )
        for i in range(101, 131)
    ]

    updated_members = []

    for index, original in enumerate(batch_1[:20]):

        updated = original.copy()

        updated["member_status"] = "Inactive"

        updated["updated_utc_ts"] = (
            datetime(2024, 3, 5, 5, 30, 0)
            + timedelta(seconds=index)
        )

        updated["ltst_job_id"] = 2008

        updated["updated_by"] = "SYNTHETIC_SYSTEM_02"

        updated_members.append(updated)

    batch_2 = new_members + updated_members

    write_batch(
        batch_2,
        "20240305",
        "063516"
    )


    # BATCH 3: Late-arriving records

    batch_3 = [
        generate_member(
            member_number=i,
            update_ts=datetime(2024, 3, 4, 23, 0, 0)
            + timedelta(seconds=i)
        )
        for i in range(131, 161)
    ]

    write_batch(
        batch_3,
        "20240306",
        "070000"
    )


    # BATCH 4: Data quality and deletion scenarios

    batch_4 = [
        generate_member(
            member_number=i,
            update_ts=datetime(2024, 3, 7, 5, 0, 0)
            + timedelta(seconds=i)
        )
        for i in range(161, 176)
    ]

    # Two duplicate records

    batch_4.append(batch_4[0].copy())
    batch_4.append(batch_4[1].copy())

    # One missing member ID

    null_id = generate_member(
        176,
        datetime(2024, 3, 7, 5, 30, 0)
    )

    null_id["id"] = None
    batch_4.append(null_id)

    # One missing first name

    null_name = generate_member(
        177,
        datetime(2024, 3, 7, 5, 31, 0)
    )

    null_name["first_name"] = None
    batch_4.append(null_name)

    # One deleted member update

    deleted = batch_1[0].copy()

    deleted["delete_flag"] = "Y"

    deleted["updated_utc_ts"] = datetime(
        2024, 3, 7, 6, 0, 0
    )

    deleted["ltst_job_id"] = 2009

    batch_4.append(deleted)

    write_batch(
        batch_4,
        "20240307",
        "080000"
    )

    print("Synthetic data generation completed.")
    print("Total files generated: 4")
    print("Total source records: 200")


if __name__ == "__main__":
    main()
