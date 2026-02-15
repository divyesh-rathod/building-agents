"""
Google OAuth authentication for Gmail and Calendar APIs.
Follows Google's Python quickstart auth pattern: credentials.json + token.json reuse.
"""
from __future__ import annotations

import logging
from pathlib import Path

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build

logger = logging.getLogger(__name__)

# Scopes: gmail.readonly for reading emails, calendar for event creation
SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/calendar",
]

DEFAULT_CREDENTIALS_PATH = Path(__file__).resolve().parent.parent / "credentials.json"
DEFAULT_TOKEN_PATH = Path(__file__).resolve().parent.parent / "token.json"


def get_credentials(
    credentials_path: Path = DEFAULT_CREDENTIALS_PATH,
    token_path: Path = DEFAULT_TOKEN_PATH,
) -> Credentials:
    """
    Obtain credentials for Gmail and Calendar APIs.
    Uses token.json if valid; otherwise runs OAuth flow and saves token.
    """
    creds = None

    if token_path.exists():
        creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            logger.info("Refreshing expired credentials")
            creds.refresh(Request())
        else:
            if not credentials_path.exists():
                raise FileNotFoundError(
                    f"credentials.json not found at {credentials_path}. "
                    "Download it from Google Cloud Console."
                )
            flow = InstalledAppFlow.from_client_secrets_file(
                str(credentials_path), SCOPES
            )
            creds = flow.run_local_server(port=0)
        token_path.parent.mkdir(parents=True, exist_ok=True)
        with open(token_path, "w") as f:
            f.write(creds.to_json())
        logger.info("Credentials saved to %s", token_path)

    return creds


def build_gmail_service(creds: Credentials | None = None):
    """Build Gmail API service."""
    creds = creds or get_credentials()
    return build("gmail", "v1", credentials=creds)


def build_calendar_service(creds: Credentials | None = None):
    """Build Calendar API service."""
    creds = creds or get_credentials()
    return build("calendar", "v3", credentials=creds)
