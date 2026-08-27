"""
Regression tests for SMTP connection-setup error handling.

smtplib only opens a socket in its constructor when a host is actually given. With a
blank/missing host the object is built without connecting, and the first protocol command
(STARTTLS / EHLO / AUTH) raises SMTPServerDisconnected("please run connect() first").
That used to escape unhandled, so the job died with an opaque internal error (exit 2).
It must now surface as a UserException (exit 1) with an actionable message.

The job still fails in both cases — only the way it fails changed.
"""

import smtplib
from unittest.mock import MagicMock, patch

import pytest
from keboola.component.exceptions import UserException

from client import SMTPClient


def _make_client(connection_protocol: str, server_host: str = "", without_login: bool = False) -> SMTPClient:
    return SMTPClient(
        sender_email_address="sender@example.com",
        password="password",
        server_host=server_host,
        server_port=587,
        connection_protocol=connection_protocol,
        without_login=without_login,
    )


def _disconnected() -> smtplib.SMTPServerDisconnected:
    """A fresh instance per test, so tracebacks are not shared between cases."""
    return smtplib.SMTPServerDisconnected("please run connect() first")


@pytest.mark.parametrize("connection_protocol", ["TLS", "Unencrypted", "SSL"])
def test_blank_host_raises_user_exception_without_mocking_smtplib(connection_protocol):
    """
    No mocks: this pins the premise of the fix.

    A falsy host makes smtplib skip connect() in its constructor, so no socket is ever
    opened and the first protocol command fails. Nothing touches the network here.
    """
    client = _make_client(connection_protocol, server_host="")

    with pytest.raises(UserException) as exc_info:
        client.init_smtp_server()

    message = str(exc_info.value)
    assert "please run connect() first" in message
    assert "SMTP server host is not set" in message


def test_disconnect_during_starttls_raises_user_exception():
    """With a host configured, a disconnect raised from STARTTLS is reclassified too."""
    client = _make_client("TLS", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP") as mock_smtp:
        mock_smtp.return_value.starttls.side_effect = _disconnected()

        with pytest.raises(UserException) as exc_info:
            client.init_smtp_server()

    message = str(exc_info.value)
    assert "please run connect() first" in message
    assert "smtp.example.com:587" in message


def test_disconnect_during_unencrypted_login_raises_user_exception():
    """The same failure on the unencrypted path (raised from AUTH) is also a UserException."""
    client = _make_client("Unencrypted", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP") as mock_smtp:
        mock_smtp.return_value.login.side_effect = _disconnected()

        with pytest.raises(UserException) as exc_info:
            client.init_smtp_server()

    assert "please run connect() first" in str(exc_info.value)


def test_disconnect_during_ssl_login_raises_user_exception():
    """The same failure on the SSL path (raised from AUTH) is also a UserException."""
    client = _make_client("SSL", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP_SSL") as mock_smtp_ssl:
        mock_smtp_ssl.return_value.login.side_effect = _disconnected()

        with pytest.raises(UserException) as exc_info:
            client.init_smtp_server()

    assert "please run connect() first" in str(exc_info.value)


def test_transient_server_drop_also_surfaces_as_user_exception():
    """A server-side drop mid-handshake is the same exception class and is also reclassified."""
    client = _make_client("SSL", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP_SSL") as mock_smtp_ssl:
        mock_smtp_ssl.return_value.login.side_effect = smtplib.SMTPServerDisconnected("Connection unexpectedly closed")

        with pytest.raises(UserException) as exc_info:
            client.init_smtp_server()

    assert "Connection unexpectedly closed" in str(exc_info.value)


def test_without_login_skips_auth_and_still_stores_server():
    """without_login=True must keep skipping AUTH; the guard does not change that."""
    client = _make_client("SSL", server_host="smtp.example.com", without_login=True)

    with patch("client.smtplib.SMTP_SSL") as mock_smtp_ssl:
        server = MagicMock()
        mock_smtp_ssl.return_value = server

        client.init_smtp_server()

    server.login.assert_not_called()
    assert client.smtp_server is server


@pytest.mark.parametrize(
    ("connection_protocol", "smtp_attr"),
    [("TLS", "SMTP"), ("Unencrypted", "SMTP"), ("SSL", "SMTP_SSL")],
)
def test_successful_connection_is_unchanged(connection_protocol, smtp_attr):
    """The happy path is untouched: the server object is stored and no exception is raised."""
    client = _make_client(connection_protocol, server_host="smtp.example.com")

    with patch(f"client.smtplib.{smtp_attr}") as mock_smtp_cls:
        server = MagicMock()
        mock_smtp_cls.return_value = server

        client.init_smtp_server()

    assert client.smtp_server is server
    server.login.assert_called_once_with("sender@example.com", "password")
    if connection_protocol == "TLS":
        server.starttls.assert_called_once()


def test_other_smtp_errors_still_propagate_unchanged():
    """Only SMTPServerDisconnected is reclassified; other failures keep their original type."""
    client = _make_client("SSL", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP_SSL") as mock_smtp_ssl:
        mock_smtp_ssl.return_value.login.side_effect = smtplib.SMTPAuthenticationError(535, b"auth failed")

        with pytest.raises(smtplib.SMTPAuthenticationError):
            client.init_smtp_server()


def test_connection_error_still_propagates_unchanged():
    """A real network-level connect failure is not swallowed or reclassified."""
    client = _make_client("SSL", server_host="smtp.example.com")

    with patch("client.smtplib.SMTP_SSL", side_effect=ConnectionRefusedError("refused")):
        with pytest.raises(ConnectionRefusedError):
            client.init_smtp_server()
