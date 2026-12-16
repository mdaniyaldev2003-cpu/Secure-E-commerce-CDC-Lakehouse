import json
import os
from detect_and_mask import protect_cdc_payload

secret = os.environ["PII_HASH_SALT"]

customer = {
    "customer_id": "customer-test-123",
    "customer_unique_id": "unique-test-123",
    "customer_zip_code_prefix": "12345"
}

order = {"customer_id": "customer-test-123"}

protected_customer = json.loads(
    protect_cdc_payload(json.dumps(customer), "customers", secret)
)

protected_order = json.loads(
    protect_cdc_payload(json.dumps(order), "orders", secret)
)

assert protected_customer["customer_id"] == protected_order["customer_id"]
assert protected_customer["customer_id"] != "customer-test-123"
assert protected_customer["customer_zip_code_prefix"] == "12***"

review = {
    "review_comment_message": "Contact me at test@example.com"
}

protected_review = json.loads(
    protect_cdc_payload(json.dumps(review), "reviews", secret)
)

assert "test@example.com" not in protected_review["review_comment_message"]
assert "[EMAIL]" in protected_review["review_comment_message"]

print("PASS: Consistent customer hashing")
print("PASS: Postal code masking")
print("PASS: Review email redaction")
