import base64
import hmac
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace

from ._wire import decode, fields, parse_traceparent, pushed
from .errors import SystoleError, WebhookVerificationError
from .models import PushedJob


def verify_webhook(
    secret: str | Sequence[str],
    headers: Mapping[str, str],
    body: bytes | str,
    *,
    tolerance_seconds: float = 300,
) -> PushedJob:
    """Check the raw request body against one or more signing secrets."""
    values = {key.lower(): value for key, value in headers.items()}
    job_id = values.get("webhook-id")
    timestamp = values.get("webhook-timestamp", "")
    signatures = values.get("webhook-signature", "")
    if not job_id or not re.fullmatch("[0-9]{1,12}", timestamp):
        raise WebhookVerificationError("Missing webhook id or invalid timestamp")
    if not abs(time.time() - int(timestamp)) <= tolerance_seconds:
        raise WebhookVerificationError("Timestamp outside tolerance")

    raw = body.encode() if isinstance(body, str) else body
    signed = f"{job_id}.{timestamp}.".encode() + raw
    secrets = [secret] if isinstance(secret, str) else secret
    keys = [base64.b64decode(s.removeprefix("whsec_"), validate=True) for s in secrets]
    if not keys or not all(keys):
        raise ValueError("Expected at least one nonempty base64 secret")
    expected = [hmac.digest(key, signed, "sha256") for key in keys]
    for signature in signatures.split():
        if not signature.startswith("v1,"):
            continue
        try:
            candidate = base64.b64decode(signature[3:], validate=True)
        except ValueError:
            continue
        if any(hmac.compare_digest(mac, candidate) for mac in expected):
            try:
                job = pushed(fields(decode(raw)))
            except (SystoleError, ValueError, RecursionError) as exc:
                raise WebhookVerificationError("The signed body is not a job") from exc
            if job.id != job_id:
                raise WebhookVerificationError("The signed job id differs from webhook-id")
            header = values.get("traceparent")
            return replace(job, traceparent=header) if header and parse_traceparent(header) else job
    raise WebhookVerificationError("No signature matches")
