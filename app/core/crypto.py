"""Symmetric encryption helpers for sensitive service Kafka credentials."""

from cryptography.fernet import Fernet, InvalidToken


def _build_fernet(key: str) -> Fernet:
    raw_key = key.strip()
    if not raw_key:
        raise ValueError("KAFKA_CONFIG_ENCRYPTION_KEY is required to encrypt or decrypt secrets")
    try:
        return Fernet(raw_key.encode("utf-8"))
    except Exception as exc:
        raise ValueError("KAFKA_CONFIG_ENCRYPTION_KEY must be a valid 32-byte url-safe base64 Fernet key") from exc


def encrypt_secret(plaintext: str, key: str) -> str:
    """Encrypt a plaintext secret with the configured Fernet key."""
    fernet = _build_fernet(key)
    return fernet.encrypt(plaintext.encode("utf-8")).decode("utf-8")


def decrypt_secret(ciphertext: str, key: str) -> str:
    """Decrypt a stored ciphertext secret with the configured Fernet key."""
    fernet = _build_fernet(key)
    try:
        return fernet.decrypt(ciphertext.encode("utf-8")).decode("utf-8")
    except InvalidToken as exc:
        raise ValueError("Failed to decrypt stored Kafka secret with configured key") from exc
