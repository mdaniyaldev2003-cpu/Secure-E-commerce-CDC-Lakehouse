import hashlib
import json
from src.ingestion.load_geolocation import clean_value, generate_row_hash


def test_clean_value_empty_to_none():
    assert clean_value("") is None
    assert clean_value("   ") is None
    assert clean_value(" Campos ") == "Campos"


def test_hash_is_deterministic():
    row = ("24230", "-21.762", "-41.309", "Campos", "RJ")
    assert generate_row_hash(row) == generate_row_hash(row)


def test_hash_changes_when_value_changes():
    a = ("24230", "-21.762", "-41.309", "Campos", "RJ")
    b = ("24230", "-21.763", "-41.309", "Campos", "RJ")
    assert generate_row_hash(a) != generate_row_hash(b)
