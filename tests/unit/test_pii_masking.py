import pytest
pytest.importorskip("presidio_analyzer")

from src.pii.detect_and_mask import mask_record


def test_synthetic_pii_is_masked():
    source = {
        "full_name": "Ayesha Example",
        "email": "ayesha.cdc@example.test",
        "phone": "+1-202-555-0198",
        "national_id": "00000-0000000-0",
        "event_note": "synthetic only",
    }
    masked, detections = mask_record(source)
    assert masked["full_name"] == "[REDACTED_NAME]"
    assert masked["email"] != source["email"]
    assert masked["phone"] != source["phone"]
    assert masked["national_id"] != source["national_id"]
    assert masked["event_note"] == "synthetic only"
    assert set(detections) == {"full_name", "email", "phone", "national_id"}
