import json
import logging
import os
import sys

from datetime import datetime, timezone

import boto3
from botocore.config import Config


logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(levelname)s:%(module)s.%(name)s.%(funcName)s: %(message)s"
)


class Utils:

    def __init__(self) -> None:

        self.logger = logging.getLogger(
            self.__class__.__name__
        )

        self.hwm_table = os.getenv(
            "HWM_TABLE",
            "de-mastery-dev-hwm"
        )

        self.region = os.getenv(
            "AWS_REGION",
            "ap-south-1"
        )

        profile_name = os.getenv("AWS_PROFILE")

        self.session = boto3.Session(
            profile_name=profile_name,
            region_name=self.region
        )

        retry_config = Config(
            retries={
                "max_attempts": 10,
                "mode": "standard"
            }
        )

        self.s3 = self.session.client(
            "s3",
            config=retry_config
        )

        self.ddb = self.session.resource(
            "dynamodb",
            config=retry_config
        )

    def read_json(
        self,
        bucket: str,
        key: str
    ) -> dict:

        self.logger.info(
            "Reading file object from %s/%s",
            bucket,
            key
        )

        response = self.s3.get_object(
            Bucket=bucket,
            Key=key
        )

        body = response["Body"]

        try:
            content = body.read().decode("utf-8")
        finally:
            body.close()

        if not content.strip():

            raise ValueError(
                f"Empty configuration file: s3://{bucket}/{key}"
            )

        data = json.loads(content)

        if not isinstance(data, dict):

            raise ValueError(
                "Configuration must be a JSON object"
            )

        self.logger.info(
            "Configuration read successfully"
        )

        return data

    def read_hwm_config(
        self,
        hwm_id: str,
        hwm_type: str = "custom"
    ) -> dict:

        self.logger.info(
            "Reading HWM for hwm_id=%s",
            hwm_id
        )

        table = self.ddb.Table(self.hwm_table)

        response = table.get_item(
            Key={
                "hwm_id": hwm_id,
                "hwm_type": hwm_type
            },
            ConsistentRead=True
        )

        if "Item" not in response:

            self.logger.info(
                "HWM configuration not found"
            )

            return {
                "status": False,
                "error": None
            }

        self.logger.info(
            "Existing HWM configuration found"
        )

        return {
            "status": True,
            "body": response["Item"]
        }

    def write_hwm_config(
        self,
        item: dict
    ) -> bool:

        hwm_id = item["hwm_id"]
        hwm_type = item["hwm_type"]

        self.logger.info(
            "Writing HWM: hwm_id=%s, hwm_type=%s",
            hwm_id,
            hwm_type
        )

        item["dh_audit_record_timestamp"] = (
            datetime.now(timezone.utc)
            .strftime("%Y%m%d%H%M%S")
        )

        table = self.ddb.Table(self.hwm_table)

        table.put_item(
            Item=item,
            ConditionExpression=(
                "attribute_not_exists(hwm_id)"
            )
        )

        self.logger.info(
            "HWM configuration written successfully"
        )

        return True