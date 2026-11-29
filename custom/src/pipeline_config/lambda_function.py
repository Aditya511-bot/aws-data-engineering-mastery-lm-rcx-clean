import logging
import os

from copy import deepcopy
from datetime import datetime, timezone

from botocore.exceptions import ClientError
from common import Utils


def lambda_handler(event: dict, context) -> dict:

    pipeline_config = PipelineConfig(
        event=event,
        context=context,
        utils=Utils()
    )

    return pipeline_config.apply()


class PipelineConfig:

    def __init__(self, event: dict, context, utils) -> None:

        self.logger = logging.getLogger(__name__)

        self.logger.setLevel(logging.INFO)

        self.peh_id = event.get("peh_id", "")

        self.utils = utils

        self.custom_payload = event.get("custom_payload")

        self.tenant = os.environ["TENANT"]

        self.subtenant = os.environ["SUBTENANT"]

        self.pipeline = os.environ["PIPELINE"]

        self.env = os.environ["ENVIRONMENT"]

        self.artifacts_bucket = os.environ["ARTIFACTS_BUCKET"]

        self.hwm_id = (
            f"{self.subtenant}#{self.pipeline}#data#model"
        )

        if self.peh_id:

            self.octagon_logging(self.peh_id)

    def octagon_logging(self, peh_id):

        # Temporary practice implementation.
        # Replace with execution history integration later.

        self.logger.info(
            "Execution ID: %s | Reading HWM: %s",
            peh_id,
            self.hwm_id
        )

    def apply(self) -> dict:

        self.logger.info(
            "Reading pipeline configuration: %s",
            self.hwm_id
        )

        response = self.utils.read_hwm_config(
            hwm_id=self.hwm_id
        )

        if response["status"]:

            self.logger.info(
                "Using existing DynamoDB configuration"
            )

            config = response["body"]

            base_config = deepcopy(
                config["source_config"][0]
            )

        else:

            self.logger.info(
                "HWM not found. Initializing from S3."
            )

            base_config = self.utils.read_json(
                bucket=self.artifacts_bucket,
                key=f"{self.pipeline}/config/hwm.json"
            )

            config = {
                "hwm_id": self.hwm_id,
                "hwm_type": "custom",
                "tenant_id": self.tenant,
                "tenant_env": self.env,
                "subtenant_id": self.subtenant,
                "zone": "transform",
                "sub_zone": "main",
                "hwm_value": "custom",
                "hwm_data_type": "string",
                "hwm_attribute": "custom",
                "dh_audit_record_timestamp": (
                    datetime.now(timezone.utc)
                    .strftime("%Y%m%d%H%M%S")
                ),
                "source_config": [
                    deepcopy(base_config)
                ]
            }

            try:

                self.utils.write_hwm_config(
                    item=config
                )

            except ClientError as error:

                error_code = error.response["Error"]["Code"]

                if error_code != "ConditionalCheckFailedException":
                    raise

                # Another execution initialized the record first.

                response = self.utils.read_hwm_config(
                    hwm_id=self.hwm_id
                )

                if not response["status"]:
                    raise

                base_config = deepcopy(
                    response["body"]["source_config"][0]
                )

        if self.custom_payload:

            datasets_to_process = [
                {
                    **dataset,
                    "custom_args": True
                }
                for dataset in self.custom_payload["datasets"]
            ]

            base_config.pop("datasets")

        else:

            datasets_to_process = base_config.pop(
                "datasets"
            )

            datasets_to_process = [
                dataset
                for dataset in datasets_to_process
                if dataset["is_active"]
            ]

        self.logger.info(
            "Datasets selected: %s",
            [
                dataset["dataset"]
                for dataset in datasets_to_process
            ]
        )

        return {
            "peh_id": self.peh_id,
            "hwm_id": self.hwm_id,
            "config": base_config,
            "datasets": datasets_to_process
        }