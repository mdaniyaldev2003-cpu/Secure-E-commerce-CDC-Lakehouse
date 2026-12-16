import hashlib
import hmac
import json
import re

EMAIL_RE = re.compile(
    r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"
)

CPF_RE = re.compile(
    r"\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b"
)

PHONE_RE = re.compile(
    r"(?<!\w)(?:\+\d{1,3}[\s.-]?)?"
    r"\(?\d{2,3}\)?[\s.-]\d{4,5}[\s.-]\d{4}(?!\w)"
)


def hash_identifier(value, secret):
    if value is None:
        return None

    return hmac.new(
        secret.encode("utf-8"),
        str(value).encode("utf-8"),
        hashlib.sha256
    ).hexdigest()


def mask_postal_code(value):
    if value is None:
        return None

    value = str(value)
    return value[:2] + "*" * max(0, len(value) - 2)


def redact_text(value):
    if value is None:
        return None

    value = EMAIL_RE.sub("[EMAIL]", str(value))
    value = CPF_RE.sub("[CPF]", value)
    value = PHONE_RE.sub("[PHONE]", value)

    return value


def protect_cdc_payload(payload_json, table_name, secret):
    if payload_json is None:
        return None

    try:
        record = json.loads(payload_json)
    except (ValueError, TypeError) as exc:
        raise ValueError("Invalid CDC JSON") from exc

    if not isinstance(record, dict):
        raise ValueError("CDC payload must be a JSON object")

    table = (table_name or "").lower()

    for field in ("customer_id", "customer_unique_id", "seller_id"):
        if record.get(field) is not None:
            record[field] = hash_identifier(record[field], secret)

    for field in list(record):
        if field.endswith("_zip_code_prefix"):
            record[field] = mask_postal_code(record[field])

    if table == "geolocation":
        for field in ("geolocation_lat", "geolocation_lng"):
            if record.get(field) is not None:
                record[field] = round(float(record[field]), 2)

    if table == "reviews":
        for field in ("review_comment_title", "review_comment_message"):
            if field in record:
                record[field] = redact_text(record[field])

    return json.dumps(record, ensure_ascii=False, separators=(",", ":"))
