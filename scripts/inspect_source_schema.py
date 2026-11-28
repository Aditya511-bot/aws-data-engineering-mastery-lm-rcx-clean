import pyarrow.parquet as pq

file_path = input("Enter Parquet file path: ").strip('"')

parquet_file = pq.ParquetFile(file_path)

print("RAW SOURCE SCHEMA")
print("-" * 60)

schema = parquet_file.schema_arrow

for field in schema:
    print(f"{field.name:30} {field.type}")

print("-" * 60)
print("Total columns:", len(schema))
print("Total records:", parquet_file.metadata.num_rows)