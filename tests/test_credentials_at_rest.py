import logging
import sqlite3

import pytest
from flask import Flask as RealFlask

KEY = "testing-secret-key-that-is-long-enough"
OTHER_KEY = "a-different-secret-key-that-is-long-enough"
SECRETS = {
    "plex_token": "fake-plex-token",
    "tautulli_api_key": "fake-tautulli-key",
    "tracearr_api_key": "fake-tracearr-key",
    "smtp_pass": "fake smtp pass",
}


@pytest.fixture
def start_app(monkeypatch, tmp_path):
    monkeypatch.setenv("SECRET_KEY", KEY)
    from notifier_app import webapp

    monkeypatch.setattr(
        webapp,
        "Flask",
        lambda *args, **kwargs: RealFlask(*args, instance_path=str(tmp_path), **kwargs),
    )
    monkeypatch.setattr(webapp, "start_scheduler", lambda *a, **k: None)
    monkeypatch.setattr(webapp, "reconcile_notifications", lambda *a, **k: None)
    monkeypatch.setattr(webapp, "reconcile_user_preferences", lambda *a, **k: None)

    def _start(key=KEY):
        monkeypatch.setenv("SECRET_KEY", key)
        return webapp.create_app()

    return _start


def _raw_row(tmp_path):
    conn = sqlite3.connect(tmp_path / "config.sqlite3")
    try:
        row = conn.execute(f"SELECT {', '.join(SECRETS)} FROM settings").fetchone()
    finally:
        conn.close()
    return dict(zip(SECRETS, row))


def _save_secrets(app):
    from notifier_app.config import Settings, db

    with app.app_context():
        settings = Settings.query.first()
        for name, value in SECRETS.items():
            setattr(settings, name, value)
        db.session.commit()


def _load_secrets(app):
    from notifier_app.config import Settings

    with app.app_context():
        settings = Settings.query.first()
        return {name: getattr(settings, name) for name in SECRETS}


def _write_plaintext(tmp_path):
    """Put the settings row in the form older versions saved."""
    conn = sqlite3.connect(tmp_path / "config.sqlite3")
    conn.execute(
        "UPDATE settings SET " + ", ".join(f"{name} = ?" for name in SECRETS),
        tuple(SECRETS.values()),
    )
    conn.commit()
    conn.close()


def _file_contains_a_secret(tmp_path):
    data = (tmp_path / "config.sqlite3").read_bytes()
    return [name for name, value in SECRETS.items() if value.encode() in data]


def test_saved_credentials_are_not_readable_in_the_file(start_app, tmp_path):
    _save_secrets(start_app())

    assert _file_contains_a_secret(tmp_path) == []


def test_saved_credentials_survive_a_restart(start_app):
    _save_secrets(start_app())

    assert _load_secrets(start_app()) == SECRETS


def test_credentials_from_an_older_version_are_encrypted_at_startup(start_app, tmp_path):
    start_app()
    _write_plaintext(tmp_path)
    assert len(_file_contains_a_secret(tmp_path)) == 4

    app = start_app()

    assert _file_contains_a_secret(tmp_path) == []
    assert _load_secrets(app) == SECRETS


def test_startup_does_not_rewrite_encrypted_credentials(start_app, tmp_path):
    _save_secrets(start_app())
    before = _raw_row(tmp_path)

    start_app()

    assert _raw_row(tmp_path) == before


def test_placeholder_and_empty_values_stay_as_they_are(start_app, tmp_path):
    app = start_app()

    assert _raw_row(tmp_path)["plex_token"] == "placeholder"
    assert _load_secrets(app) == {
        "plex_token": "placeholder",
        "tautulli_api_key": None,
        "tracearr_api_key": None,
        "smtp_pass": None,
    }


def test_a_changed_secret_key_starts_with_blank_credentials(start_app, caplog):
    _save_secrets(start_app())

    with caplog.at_level(logging.ERROR):
        app = start_app(OTHER_KEY)

    assert _load_secrets(app) == dict.fromkeys(SECRETS, "")
    assert "SECRET_KEY" in caplog.text
    assert not any(value in caplog.text for value in SECRETS.values())


def test_restoring_the_secret_key_brings_the_credentials_back(start_app):
    from notifier_app.config import Settings, db

    _save_secrets(start_app())
    app = start_app(OTHER_KEY)
    with app.app_context():
        settings = Settings.query.first()
        settings.notify_interval = 45
        settings.smtp_pass = settings.smtp_pass
        db.session.commit()

    assert _load_secrets(start_app()) == SECRETS
