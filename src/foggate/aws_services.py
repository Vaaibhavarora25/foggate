"""AWS integrations: Polly Aditi bilingual SSML, S3 presigning, SQS, and Step Functions."""

from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.request
import uuid
from typing import Any

from foggate.icao_parser import ICAO_TO_RAIL_CODE, RAIL_HUBS

LOGGER = logging.getLogger(__name__)


def deliver_live_push(payload: dict[str, Any], timeout_s: float = 4.0) -> dict[str, Any]:
    """Deliver a real phone push alert via ntfy.sh when contact targets an ntfy topic."""
    if os.environ.get("FOGGATE_DISABLE_OUTBOUND_PUSH") == "1":
        return {"delivered": False, "provider": "disabled", "reason": "env_disabled"}

    contact = str(payload.get("passenger_contact") or "").strip()
    lower = contact.lower()
    raw_topic = ""
    if lower.startswith("ntfy:"):
        raw_topic = contact[5:].strip()
    elif lower.startswith("https://ntfy.sh/"):
        raw_topic = contact[len("https://ntfy.sh/"):].strip()
    else:
        return {"delivered": False, "provider": "log_only", "reason": "non_push_contact"}

    topic = re.sub(r"[^A-Za-z0-9._-]", "", raw_topic)
    if not topic:
        return {"delivered": False, "provider": "ntfy", "reason": "invalid_topic"}

    flight = str(payload.get("flight_number") or "Flight").strip()
    orig = str(payload.get("icao") or "VIDP").upper()
    dest = str(payload.get("dest_icao") or "").upper()
    travel_mode = str(payload.get("travel_mode") or "flights").lower()
    rvr = int(payload.get("effective_rvr_m") or 0)
    cat = str(payload.get("cat_category") or "UNKNOWN").replace("_", "-")
    replay_tag = "[REPLAY] " if payload.get("is_replay") else ""

    if travel_mode.startswith("train"):
        r_orig = ICAO_TO_RAIL_CODE.get(orig, orig)
        r_dest = ICAO_TO_RAIL_CODE.get(dest, dest) if dest else ""
        route = f"{r_orig}->{r_dest}" if r_dest and r_dest != r_orig else r_orig
        speed_cap = 110 if rvr >= 800 else (75 if rvr >= 200 else 50)
        title = f"{replay_tag}FogGate Rail Alert: {flight} ({route})"
        transfer_code = r_dest if (r_dest and r_dest != r_orig) else r_orig
        backup_note = ""
        if rvr < 800:
            backups = (RAIL_HUBS.get(transfer_code) or {}).get("backup_services") or []
            if backups:
                backup_note = f" Backup at {transfer_code}: {backups[0]}."
        body = (
            f"{replay_tag}Visibility along {route} dropped to {rvr} m (fog speed cap {speed_cap} km/h). "
            f"Check {flight} transfer margin and platform time before leaving.{backup_note}"
        )
        tags = "train,fog"
    else:
        route = f"{orig}->{dest}" if dest and dest != orig else orig
        affected = str(payload.get("triggered_by") or orig).upper()
        title = f"{replay_tag}FogGate Alert: {flight} ({route})"
        body = (
            f"{replay_tag}Runway visibility at {affected} dropped to {rvr} m ({cat}). "
            f"Verify {flight} status before booking your cab."
        )
        tags = "airplane,fog"

    priority = "urgent" if rvr < 175 else "high"
    req = urllib.request.Request(
        url=f"https://ntfy.sh/{topic}",
        data=body.encode("utf-8"),
        method="POST",
        headers={
            "Title": title,
            "Priority": priority,
            "Tags": tags,
            "Content-Type": "text/plain; charset=utf-8",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = int(getattr(resp, "status", 200))
            return {
                "delivered": 200 <= status < 300,
                "provider": "ntfy",
                "topic": topic,
                "status": status,
            }
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        reason = str(exc)[:120]
        LOGGER.warning("ntfy push failed topic=%s error=%s", topic, reason)
        return {"delivered": False, "provider": "ntfy", "topic": topic, "reason": reason}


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
        self.region_name = (
            region_name
            or os.environ.get("FOGGATE_AWS_REGION")
            or os.environ.get("AWS_REGION", "ap-southeast-2")
        )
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
