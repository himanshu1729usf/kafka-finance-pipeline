"""
Field-level encryption for PII fields before they enter Kafka.

Why field-level (not whole-message) encryption:
- Downstream consumers that don't need PII can still read non-sensitive
  fields (amount, status, channel) without decrypting anything.
- Matches the D4 pattern: PII encrypted on-prem before crossing into
  Snowflake. Here, PII is encrypted before crossing into Kafka.

Uses Fernet (AES-128 in CBC mode + HMAC) from the `cryptography` library.
This is symmetric encryption — same key encrypts and decrypts.
In a real production setup, this key would come from a secrets manager
(AWS Secrets Manager, Vault, K8s Secret) — never hardcoded.
"""

import os
from cryptography.fernet import Fernet


# Fields in our transaction schema considered PII
PII_FIELDS = {"account_number", "customer_name", "ssn_last4"}


def load_or_create_key(key_path: str = "secret.key") -> bytes:
    """
    Load an existing Fernet key from disk, or generate + save a new one.

    In production: this key comes from a secrets manager / K8s Secret,
    injected as an environment variable. We use a local file here purely
    for local development convenience.
    """
    if os.path.exists(key_path):
        with open(key_path, "rb") as f:
            return f.read()

    key = Fernet.generate_key()
    with open(key_path, "wb") as f:
        f.write(key)
    print(f"Generated new encryption key at {key_path}")
    return key


class FieldEncryptor:
    """Encrypts/decrypts specific fields in a record dict."""

    def __init__(self, key: bytes, pii_fields: set = None):
        self.fernet = Fernet(key)
        self.pii_fields = pii_fields or PII_FIELDS

    def encrypt_record(self, record: dict) -> dict:
        """
        Return a copy of record with PII fields encrypted (as base64 strings).
        Non-PII fields pass through unchanged.
        """
        result = dict(record)
        for field in self.pii_fields:
            if field in result and result[field] is not None:
                plaintext = str(result[field]).encode("utf-8")
                result[field] = self.fernet.encrypt(plaintext).decode("utf-8")
        return result

    def decrypt_record(self, record: dict) -> dict:
        """
        Return a copy of record with PII fields decrypted back to plaintext.
        Used by consumers that are authorized to see PII (e.g. compliance).
        """
        result = dict(record)
        for field in self.pii_fields:
            if field in result and result[field] is not None:
                token = result[field].encode("utf-8")
                result[field] = self.fernet.decrypt(token).decode("utf-8")
        return result


if __name__ == "__main__":
    # Quick self-test
    key = load_or_create_key()
    enc = FieldEncryptor(key)

    record = {
        "event_id": "evt-001",
        "account_id": "ACC1001",
        "account_number": "4111-1111-1111-1234",
        "customer_name": "Jane Doe",
        "amount": 250.75,
        "status": "posted",
    }

    encrypted = enc.encrypt_record(record)
    print("Encrypted record:")
    for k, v in encrypted.items():
        print(f"  {k}: {v}")

    decrypted = enc.decrypt_record(encrypted)
    print("\nDecrypted record:")
    for k, v in decrypted.items():
        print(f"  {k}: {v}")

    assert decrypted == record, "Round-trip failed!"
    print("\nRound-trip OK: decrypted == original")
