import contextlib
import json
import logging
import os
import re
import smtplib
import socket
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Dict, Iterator, List, Union

import msal
import socks
from keboola.component import UserException
from O365 import Account, EnvTokenBackend

KEY_UNENCRYPTED = "Unencrypted"

KEY_TLS = "TLS"

KEY_SSL = "SSL"


class SMTPClient:
    """
    Client for sending emails
    """

    @staticmethod
    def _parse_recipient_addresses(recipient_string: str) -> List[str]:
        """
        Parse a recipient string that may contain multiple email addresses
        separated by commas or semicolons into a list of individual addresses.

        Args:
            recipient_string: Raw recipient string, e.g. "a@x.com; b@x.com, c@x.com"

        Returns:
            List of individual stripped email addresses, e.g. ["a@x.com", "b@x.com", "c@x.com"]
        """
        # Split by both semicolons and commas
        addresses = re.split(r"[;,]", recipient_string)
        return [addr.strip() for addr in addresses if addr.strip()]

    def __init__(
        self,
        sender_email_address: str,
        password: str,
        server_host: str,
        server_port: int,
        proxy_server_host: Union[str, None] = None,
        proxy_server_port: Union[int, None] = None,
        proxy_server_username: Union[str, None] = None,
        proxy_server_password: Union[str, None] = None,
        connection_protocol: str = "SSL",
        use_oauth: bool = False,
        tenant_id: Union[str, None] = None,
        client_id: Union[str, None] = None,
        client_secret: Union[str, None] = None,
        address_whitelist: List[str] = None,
        disable_attachments: bool = False,
        without_login: bool = False,
    ) -> None:

        self.sender_email_address = sender_email_address
        self.password = password
        self.server_host = server_host
        self.server_port = server_port
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.without_login = without_login

        # Customizations
        self.address_whitelist = address_whitelist
        self.disable_attachments = disable_attachments

        if proxy_server_host:
            socks.setdefaultproxy(
                proxy_type=socks.PROXY_TYPE_SOCKS5,
                addr=proxy_server_host,
                port=proxy_server_port,
                username=proxy_server_username,
                password=proxy_server_password,
            )
            socket.socket = socks.socksocket
            socks.wrapmodule(smtplib)

        if use_oauth:
            logging.info("Using O365 authentication to SMTP server")
            self.init_smtp_server = self._init_o365_smtp_server
            self.send_email = self.send_email_via_o365_oauth
        elif connection_protocol == KEY_SSL:
            logging.info("Using SSL communication to SMTP server")
            self.init_smtp_server = self._init_ssl_smtp_server
            self.send_email = self._send_email_via_ssl_server
        elif connection_protocol == KEY_TLS:
            logging.info("Using TLS communication to SMTP server")
            self.init_smtp_server = self._init_tls_smtp_server
            self.send_email = self._send_email_via_tls_server
        elif connection_protocol == KEY_UNENCRYPTED:
            logging.info("Using Unencrypted communication to SMTP server")
            self.init_smtp_server = self._init_unencrypted_smtp_server
            self.send_email = self._send_email_via_unencrypted_server
        else:
            raise UserException(f"Invalid connection protocol: {connection_protocol}")

    def build_email(
        self,
        *,
        recipient_email_address: str,
        subject: str,
        rendered_plaintext_message: str,
        rendered_html_message: Union[str, None] = None,
        attachments_paths_by_filename: Dict[str, str] = None,
        parse_multiple_recipients: bool = False,
        cc_email_address: Union[str, None] = None,
        bcc_email_address: Union[str, None] = None,
    ) -> MIMEMultipart:
        """
        Prepares email message including html version (if selected) and adds attachments (if they exist).

        When parse_multiple_recipients is True, the recipient_email_address string is parsed for
        comma/semicolon-separated addresses and all are included in the To header as a
        comma-separated list (per RFC 2822) so a single email is sent to all recipients.
        When False (default), the string is used as-is for a single recipient.

        cc_email_address and bcc_email_address are optional comma/semicolon-separated strings.
        All addresses in Cc and Bcc are validated against the address whitelist if configured.
        """
        if parse_multiple_recipients:
            parsed_addresses = self._parse_recipient_addresses(recipient_email_address)
        else:
            parsed_addresses = [recipient_email_address.strip()]

        parsed_cc = self._parse_recipient_addresses(cc_email_address) if cc_email_address else []
        parsed_bcc = self._parse_recipient_addresses(bcc_email_address) if bcc_email_address else []

        if self.address_whitelist:
            for addr in parsed_addresses:
                self.check_email_mask(addr)
            for addr in parsed_cc:
                self.check_email_mask(addr)
            for addr in parsed_bcc:
                self.check_email_mask(addr)

        # Format To header as comma-separated list per RFC 2822
        formatted_to = ", ".join(parsed_addresses)

        email_ = MIMEMultipart("mixed")
        email_["From"] = self.sender_email_address
        email_["To"] = formatted_to
        if parsed_cc:
            email_["Cc"] = ", ".join(parsed_cc)
        if parsed_bcc:
            email_["Bcc"] = ", ".join(parsed_bcc)
        email_["Subject"] = subject

        email_message = MIMEMultipart("alternative")
        email_message.attach(MIMEText(rendered_plaintext_message, "plain"))
        if rendered_html_message is not None:
            email_message.attach(MIMEText(rendered_html_message, "html"))

        email_.attach(email_message)

        if attachments_paths_by_filename and not self.disable_attachments:
            for attachment_filename, attachment_path in attachments_paths_by_filename.items():
                with open(attachment_path, "rb") as file:
                    attachment = MIMEBase("application", "octet-stream")
                    attachment.set_payload(file.read())
                    encoders.encode_base64(attachment)
                    attachment.add_header("Content-Disposition", f"attachment; filename={attachment_filename}")
                    email_.attach(attachment)
        return email_

    def _login(self, server):
        if not self.without_login:
            server.login(self.sender_email_address, self.password)
        logging.info("Connection to SMTP without login")

    @contextlib.contextmanager
    def _smtp_session_errors_as_user_exception(self) -> Iterator[None]:
        """
        Re-raise "no SMTP session" failures from the connection setup as UserException.

        smtplib only builds a socket in its constructor when a host is actually provided;
        with a blank/missing host the object is created without connecting and the first
        protocol command (STARTTLS / EHLO / AUTH) fails with
        SMTPServerDisconnected("please run connect() first"). That escaped as an unhandled
        exception, so the job died with an opaque internal error (exit 2) even though the
        cause is a configuration value only the user can fix. Surfacing it as UserException
        makes the job exit 1 with an actionable message. The job still fails either way.
        """
        try:
            yield
        except smtplib.SMTPServerDisconnected as exc:
            if not self.server_host:
                raise UserException(
                    "The SMTP server host is not set in the component configuration, so no connection was ever "
                    f"opened ({exc}). Fill in the SMTP server host and port and run the job again."
                ) from exc
            raise UserException(
                f"Could not open an SMTP session with the server '{self.server_host}:{self.server_port}' ({exc}). "
                "Check that the SMTP server host and port are set correctly in the component configuration, "
                "or retry the job if the server dropped the connection."
            ) from exc

    def _init_unencrypted_smtp_server(self) -> None:
        with self._smtp_session_errors_as_user_exception():
            server = smtplib.SMTP(self.server_host, self.server_port)
            self._login(server)
            self.smtp_server = server

    def _send_email_via_unencrypted_server(self, email: MIMEMultipart, **kwargs) -> None:
        self.smtp_server.send_message(email)

    def _init_tls_smtp_server(self) -> None:
        with self._smtp_session_errors_as_user_exception():
            server = smtplib.SMTP(self.server_host, self.server_port)
            server.starttls()
            self._login(server)
            self.smtp_server = server

    def _send_email_via_tls_server(self, email: MIMEMultipart, **kwargs) -> None:
        self.smtp_server.send_message(email)

    def _init_ssl_smtp_server(self) -> None:
        with self._smtp_session_errors_as_user_exception():
            server = smtplib.SMTP_SSL(host=self.server_host, port=self.server_port)
            self._login(server)
            self.smtp_server = server

    def _send_email_via_ssl_server(self, email: MIMEMultipart, **kwargs) -> None:
        self.smtp_server.send_message(email)

    def _init_o365_smtp_server(self) -> None:
        def get_access_token() -> Dict[str, Union[str, int]]:
            authority = f"https://login.microsoftonline.com/{self.tenant_id}"
            app = msal.ConfidentialClientApplication(
                self.client_id, authority=authority, client_credential=self.client_secret
            )
            result = app.acquire_token_for_client(scopes=["https://graph.microsoft.com/.default"])
            if "access_token" in result:
                return result
            error_detail = result.get("error") or "unknown error"
            error_description = result.get("error_description")
            if error_description:
                error_detail = f"{error_detail} - {error_description}"
            raise UserException(
                f"Failed to acquire O365 OAuth access token: {error_detail}. "
                "Check the OAuth client ID, client secret and tenant ID in the component configuration."
            )

        access_token_result = get_access_token()
        os.environ["O365TOKEN"] = json.dumps(access_token_result)
        account = Account(
            credentials=(self.client_id, self.client_secret),
            auth_flow_type="credentials",
            tenant_id=self.tenant_id,
            token_backend=EnvTokenBackend(),
        )
        account.authenticate()
        self.smtp_server = account

    def send_email_via_o365_oauth(
        self,
        email: MIMEMultipart,
        message_body: str,
        attachments_paths: List[str],
        html_message_body: Union[str, None] = None,
        **kwargs,
    ) -> None:
        email_ = self.smtp_server.new_message(resource=self.sender_email_address)

        # Add each recipient individually so O365/Microsoft Graph API handles them correctly
        for addr in self._parse_recipient_addresses(email["To"]):
            email_.to.add(addr)

        if email["Cc"]:
            for addr in self._parse_recipient_addresses(email["Cc"]):
                email_.cc.add(addr)

        if email["Bcc"]:
            for addr in self._parse_recipient_addresses(email["Bcc"]):
                email_.bcc.add(addr)

        email_.subject = email["Subject"]
        email_.body = html_message_body if html_message_body is not None else message_body

        if not self.disable_attachments:
            for attachment in attachments_paths:
                email_.attachments.add(attachment)
        email_.send()

    def check_email_mask(self, email: str) -> None:
        """
        Checks whether the provided email matches any of the patterns (masks) in the address
        whitelist. The masks may contain '*' as a wildcard character, which is translated into
        a regex pattern to match zero or more characters.

        Args:
            email (str): A single email address to be checked against the whitelist.

        Raises:
            UserException: If the email does not match any of the masks in the whitelist.

        """
        email = email.strip()
        for mask in self.address_whitelist:
            escaped = re.escape(mask).replace(r"\*", ".*")
            if re.match(rf"^{escaped}$", email):
                return

        raise UserException(f"Email '{email}' does not match any of the allowed masks.")
