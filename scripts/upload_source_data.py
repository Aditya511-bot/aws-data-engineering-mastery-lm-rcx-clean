import argparse
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError


# AWS configuration
PROFILE_NAME = "de-mastery-dev"
REGION = "ap-south-1"
RAW_BUCKET = "de-mastery-dev-raw-7089"


# Local project configuration
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


def get_s3_client():

    session = boto3.Session(
        profile_name=PROFILE_NAME,
        region_name=REGION
    )

    return session.client("s3")


def get_batch_files(batch_date):

    batch_path = (
        DATA_DIR
        / "lmrcx"
        / "members"
        / f"datahub_ds={batch_date}"
    )

    if not batch_path.exists():
        raise FileNotFoundError(
            f"Batch directory not found: {batch_path}"
        )

    files = sorted(batch_path.rglob("*.parquet"))

    if not files:
        raise FileNotFoundError(
            f"No Parquet files found: {batch_path}"
        )

    return files


def upload_file(s3_client, file_path):

    s3_key = file_path.relative_to(DATA_DIR).as_posix()

    print(f"\nUploading: {file_path.name}")
    print(f"Destination: s3://{RAW_BUCKET}/{s3_key}")

    s3_client.upload_file(
        Filename=str(file_path),
        Bucket=RAW_BUCKET,
        Key=s3_key
    )

    # Verify the uploaded object
    response = s3_client.head_object(
        Bucket=RAW_BUCKET,
        Key=s3_key
    )

    local_size = file_path.stat().st_size
    uploaded_size = response["ContentLength"]

    if local_size != uploaded_size:
        raise ValueError(
            f"File size mismatch: {s3_key}"
        )

    print("Upload successful!")
    print(f"Local size: {local_size} bytes")
    print(f"S3 size: {uploaded_size} bytes")

    return s3_key


def main():

    parser = argparse.ArgumentParser(
        description="Upload synthetic members data to S3"
    )

    parser.add_argument(
        "--batch-date",
        required=True,
        help="Batch date in YYYYMMDD format"
    )

    args = parser.parse_args()

    print("=" * 60)
    print("MEMBERS SOURCE DATA UPLOAD")
    print("=" * 60)

    print(f"Batch date: {args.batch_date}")
    print(f"Bucket: {RAW_BUCKET}")
    print(f"Region: {REGION}")

    try:

        s3_client = get_s3_client()

        files = get_batch_files(args.batch_date)

        print(f"Files found: {len(files)}")

        uploaded_files = []

        for file_path in files:

            s3_key = upload_file(
                s3_client,
                file_path
            )

            uploaded_files.append(s3_key)

        print("\n" + "=" * 60)
        print("UPLOAD SUMMARY")
        print("=" * 60)

        print(f"Total files: {len(files)}")
        print(f"Uploaded files: {len(uploaded_files)}")
        print("Status: SUCCESS")

    except (
        BotoCoreError,
        ClientError,
        FileNotFoundError,
        ValueError
    ) as error:

        print(f"\nUpload failed: {error}")
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()