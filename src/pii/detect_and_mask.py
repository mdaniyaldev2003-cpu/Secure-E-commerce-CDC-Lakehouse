"""Regex-based Presidio PII detection for synthetic demo records.

This deliberately uses Presidio's NoOpNlpEngine and explicit recognizers,
so no external NLP model download is required. Detection is not a guarantee
that every possible PII value will be found.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Iterable


def _build_engines():
    try:
        from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer, RecognizerRegistry
        from presidio_analyzer.nlp_engine import NoOpNlpEngine
        from presidio_anonymizer import AnonymizerEngine
        from presidio_anonymizer.entities import OperatorConfig
    except ImportError as exc:
        raise RuntimeError(
            "Presidio packages are missing. Install requirements.txt or use the Spark image."
        ) from exc

    registry = RecognizerRegistry(supported_languages=["en"])
    registry.add_recognizer(PatternRecognizer(
        supported_entity="EMAIL_ADDRESS",
        patterns=[Pattern(name="email", regex=r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", score=0.90)],
        supported_language="en",
    ))
    registry.add_recognizer(PatternRecognizer(
        supported_entity="PHONE_NUMBER",
        patterns=[Pattern(name="international_phone", regex=r"(?<!\w)\+?1[- ]?\(?202\)?[- ]?555[- ]?01\d{2}(?!\w)", score=0.85)],
        supported_language="en",
    ))
    registry.add_recognizer(PatternRecognizer(
        supported_entity="PAKISTAN_CNIC",
        patterns=[Pattern(name="pakistan_cnic", regex=r"\b\d{5}-\d{7}-\d\b", score=0.95)],
        supported_language="en",
    ))

    analyzer = AnalyzerEngine(
        registry=registry,
        nlp_engine=NoOpNlpEngine(),
        supported_languages=["en"],
        default_score_threshold=0.35,
    )
    anonymizer = AnonymizerEngine()
    return analyzer, anonymizer, OperatorConfig


@lru_cache(maxsize=1)
def _engines():
    return _build_engines()


def detect_and_mask(value: str | None, field_name: str) -> tuple[str | None, list[str]]:
    """Return masked value and detected entity type names."""
    if value is None or value == "":
        return value, []

    normalized_field = field_name.lower()
    if normalized_field in {"full_name", "name"}:
        return "[REDACTED_NAME]", ["PERSON_NAME_POLICY"]

    entities_by_field = {
        "email": ["EMAIL_ADDRESS"],
        "contact_email": ["EMAIL_ADDRESS"],
        "phone": ["PHONE_NUMBER"],
        "contact_phone": ["PHONE_NUMBER"],
        "national_id": ["PAKISTAN_CNIC"],
        "cnic": ["PAKISTAN_CNIC"],
    }
    requested_entities = entities_by_field.get(normalized_field)
    if not requested_entities:
        return value, []

    analyzer, anonymizer, OperatorConfig = _engines()
    results = analyzer.analyze(text=value, entities=requested_entities, language="en")
    if not results:
        return value, []

    masked = anonymizer.anonymize(
        text=value,
        analyzer_results=results,
        operators={"DEFAULT": OperatorConfig("replace", {"new_value": "[REDACTED]"})},
    ).text
    return masked, sorted({item.entity_type for item in results})


def mask_record(record: dict) -> tuple[dict, dict[str, list[str]]]:
    masked = dict(record)
    detections: dict[str, list[str]] = {}
    for field in ("full_name", "email", "phone", "national_id"):
        if field in masked and masked[field] is not None:
            masked[field], found = detect_and_mask(str(masked[field]), field)
            if found:
                detections[field] = found
    return masked, detections


if __name__ == "__main__":
    import argparse
    import json
    parser = argparse.ArgumentParser(description="Detect and mask synthetic PII fields.")
    parser.add_argument("--name", default="Ayesha Example")
    parser.add_argument("--email", default="ayesha.cdc@example.test")
    parser.add_argument("--phone", default="+1-202-555-0198")
    parser.add_argument("--national-id", default="00000-0000000-0")
    args = parser.parse_args()
    output, detections = mask_record({
        "full_name": args.name,
        "email": args.email,
        "phone": args.phone,
        "national_id": args.national_id,
    })
    print(json.dumps({"masked": output, "detections": detections}, indent=2))
