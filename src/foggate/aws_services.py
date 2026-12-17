"""AWS integrations: Polly Aditi bilingual SSML, S3 presigning, SQS, and Step Functions."""

from __future__ import annotations

import json
import os
import uuid
from typing import Any


class AwsServiceSuite:
    """Facade wrapping Polly Aditi, S3, SQS ingest/alert queues, and Step Functions."""

    def __init__(
        self,
        region_name: str | None = None,
        bucket_name: str | None = None,
        ingest_queue_url: str | None = None,
        alert_queue_url: str | None = None,
        sfn_arn: str | None = None,
    ) -> None:
        self.region_name = region_name or os.environ.get("AWS_REGION", "ap-southeast-2")
        self.bucket_name = bucket_name if bucket_name is not None else os.environ.get("FOGGATE_BUCKET", "")
        self.ingest_queue_url = (
            ingest_queue_url if ingest_queue_url is not None else os.environ.get("FOGGATE_INGEST_QUEUE_URL", "")
        )
        self.alert_queue_url = (
            alert_queue_url if alert_queue_url is not None else os.environ.get("FOGGATE_ALERT_QUEUE_URL", "")
        )
        self.sfn_arn = sfn_arn if sfn_arn is not None else os.environ.get("FOGGATE_SFN_ARN", "")
        self._clients: dict[str, Any] = {}

    def _client(self, service: str) -> Any:
        if service not in self._clients:
            import boto3

            self._clients[service] = boto3.client(service, region_name=self.region_name)
        return self._clients[service]

    def synthesize_aditi_ssml_to_s3(
        self, icao: str, state_epoch: int, ssml_text: str
    ) -> tuple[str, str]:
        """Render bilingual English+Hindi SSML via Polly Aditi, store in S3, and presign URL."""
        if not self.bucket_name:
            return ("", "")
        polly = self._client("polly")
        s3 = self._client("s3")
        speech = polly.synthesize_speech(
            Text=ssml_text,
            TextType="ssml",
            OutputFormat="mp3",
            VoiceId="Aditi",
        )
        audio_bytes = speech["AudioStream"].read()
        key = f"briefings/{icao}/epoch-{state_epoch}.mp3"
        s3.put_object(
            Bucket=self.bucket_name,
            Key=key,
            Body=audio_bytes,
            ContentType="audio/mpeg",
        )
        url = s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket_name, "Key": key},
            ExpiresIn=3600,
        )
        return (key, str(url))

    def presign_audio_key(self, key: str) -> str:
        """Create a fresh 1-hour presigned URL for an existing Polly MP3 object."""
        if not self.bucket_name or not key:
            return ""
        s3 = self._client("s3")
        return str(
            s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": self.bucket_name, "Key": key},
                ExpiresIn=3600,
            )
        )

    def enqueue_ingest_airports(self, icaos: list[str]) -> list[str]:
        """Fan out EventBridge scheduler tick into per-airport SQS ingest messages."""
        if not self.ingest_queue_url:
            return []
        sqs = self._client("sqs")
        msg_ids: list[str] = []
        for code in icaos:
            resp = sqs.send_message(
                QueueUrl=self.ingest_queue_url,
                MessageBody=json.dumps({"icao": code, "source": "eventbridge-schedule"}),
            )
            msg_ids.append(str(resp.get("MessageId", "")))
        return msg_ids

    def enqueue_passenger_alert(self, payload: dict[str, Any]) -> str:
        """Push passenger fog alert packet onto SQS alert queue."""
        if not self.alert_queue_url:
            return "local-alert-skipped"
        sqs = self._client("sqs")
        resp = sqs.send_message(
            QueueUrl=self.alert_queue_url,
            MessageBody=json.dumps(payload),
        )
        return str(resp.get("MessageId", ""))

    def start_transition_workflow(self, payload: dict[str, Any]) -> str:
        """Trigger Step Functions workflow on a CAT category shift or replay."""
        if not self.sfn_arn:
            return ""
        sfn = self._client("stepfunctions")
        icao = str(payload.get("icao", "VIDP"))
        epoch = int(payload.get("state_epoch", 1))
        name = f"{icao}-e{epoch}-{uuid.uuid4().hex[:6]}"
        resp = sfn.start_execution(
            stateMachineArn=self.sfn_arn,
            name=name,
            input=json.dumps(payload),
        )
        return str(resp["executionArn"])

    def describe_execution(self, execution_arn: str) -> dict[str, Any]:
        """Inspect Step Functions execution status for the AWS pipeline UI."""
        if not execution_arn:
            return {}
        try:
            sfn = self._client("stepfunctions")
            desc = sfn.describe_execution(executionArn=execution_arn)
            return {
                "execution_arn": execution_arn,
                "status": desc.get("status", "UNKNOWN"),
                "start_date": desc["startDate"].isoformat() if desc.get("startDate") else "",
                "stop_date": desc["stopDate"].isoformat() if desc.get("stopDate") else "",
            }
        except Exception as exc:
            return {"execution_arn": execution_arn, "status": "UNAVAILABLE", "error": str(exc)[:100]}
