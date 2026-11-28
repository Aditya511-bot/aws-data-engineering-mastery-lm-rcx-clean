import boto3

PROFILE_NAME = "de-mastery-dev"
REGION = "ap-south-1"


def main():

    session = boto3.Session(
        profile_name=PROFILE_NAME,
        region_name=REGION
    )

    sts_client = session.client("sts")

    identity = sts_client.get_caller_identity()

    print("AWS connection successful!")
    print(f"Profile: {PROFILE_NAME}")
    print(f"Region: {session.region_name}")
    print(f"IAM Identity: {identity['Arn'].split('/')[-1]}")


if __name__ == "__main__":
    main()