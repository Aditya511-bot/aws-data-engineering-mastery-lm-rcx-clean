import pyarrow.parquet as pq

file_path = input("Enter Parquet file path: ").strip('"')

df = pq.read_table(file_path).to_pandas()

print("\nDATASET SUMMARY")
print("=" * 60)
print("Total records:", len(df))
print("Total columns:", len(df.columns))

print("\nCOLUMN PROFILE")
print("=" * 60)

for col in df.columns:
    print(f"\nColumn: {col}")
    print("Data type:", df[col].dtype)
    print("NULL count:", df[col].isna().sum())
    print("Unique count:", df[col].nunique())

print("\nBUSINESS VALUE DISTRIBUTION")
print("=" * 60)

columns = [
    "enrollment_source",
    "enrollment_channel",
    "member_status",
    "acquisition_channel",
    "delete_flag",
    "can_preview",
    "merge_pending_flag",
    "unmerge_pending_flag"
]

for col in columns:
    if col in df.columns:
        print(f"\nColumn: {col}")
        print(df[col].value_counts(dropna=False))