"""Encryption for the credentials kept in the settings table.

The key is derived from SECRET_KEY, so the database file alone does not reveal
them. If SECRET_KEY changes, the stored values can't be read: they load as blank
and stay untouched in the database until new ones are saved.
"""
import base64
import hashlib
import logging
import os
from functools import lru_cache

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import String, text
from sqlalchemy.types import TypeDecorator

PREFIX = "enc:v1:"
PLACEHOLDER = "placeholder"
CREDENTIAL_COLUMNS = ("plex_token", "tautulli_api_key", "tracearr_api_key", "smtp_pass")

logger = logging.getLogger(__name__)


@lru_cache(maxsize=4)
def _cipher(secret_key: str) -> Fernet:
    # The salt is fixed because the same key must come out after every restart.
    key = hashlib.scrypt(
        secret_key.encode("utf-8"),
        salt=b"plex-notifier:credentials:v1",
        n=2**14,
        r=8,
        p=1,
        dklen=32,
    )
    return Fernet(base64.urlsafe_b64encode(key))


def _current_cipher() -> Fernet:
    return _cipher(os.environ["SECRET_KEY"])


def encrypt(value):
    if not value or value == PLACEHOLDER:
        return value
    return PREFIX + _current_cipher().encrypt(value.encode("utf-8")).decode("ascii")


def decrypt(value):
    if not value or not value.startswith(PREFIX):
        return value
    try:
        return _current_cipher().decrypt(value[len(PREFIX):].encode("ascii")).decode("utf-8")
    except InvalidToken:
        return ""


class EncryptedString(TypeDecorator):
    """A string column that is encrypted in the database and plain in Python."""

    impl = String
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return encrypt(value)

    def process_result_value(self, value, dialect):
        return decrypt(value)


def protect_stored_credentials(engine) -> None:
    """Encrypt credentials saved by older versions and report unreadable ones."""
    is_sqlite = engine.dialect.name == "sqlite"
    encrypted_any = False
    unreadable = set()

    with engine.connect() as conn:
        if is_sqlite:
            # Overwrite the old plain values instead of leaving them in free space.
            conn.execute(text("PRAGMA secure_delete = ON"))
        rows = conn.execute(
            text(f"SELECT id, {', '.join(CREDENTIAL_COLUMNS)} FROM settings")
        ).mappings().all()
        for row in rows:
            for column in CREDENTIAL_COLUMNS:
                value = row[column]
                if not value or value == PLACEHOLDER:
                    continue
                if value.startswith(PREFIX):
                    if not decrypt(value):
                        unreadable.add(column)
                    continue
                conn.execute(
                    text(f"UPDATE settings SET {column} = :value WHERE id = :id"),
                    {"value": encrypt(value), "id": row["id"]},
                )
                encrypted_any = True
        conn.commit()

    if encrypted_any:
        if is_sqlite:
            # Also clears copies left behind by earlier edits. Optional, so a
            # full disk must not stop the app from starting.
            try:
                with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                    conn.execute(text("VACUUM"))
            except Exception as exc:
                logger.warning("Could not compact the database after encrypting it: %s", exc)
        logger.info("Encrypted the credentials stored in the database.")
    if unreadable:
        logger.error(
            "Could not read these saved credentials because SECRET_KEY has changed: %s. "
            "Set SECRET_KEY back to its earlier value, or enter them again in Settings.",
            ", ".join(sorted(unreadable)),
        )
