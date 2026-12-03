"""Bounded, cycle-local observation of GET payloads before schema processing.

Context propagation covers both the v2 executor and the recursive legacy crawl.
No response is retained unless a debug-enabled cycle installs an observer.
"""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass, field
import json
import logging
import re
import time
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from .artifacts import DebugArtifactStore, describe_write_failure
from ..security.redaction import REDACTED, redact_text

logger = logging.getLogger(__name__)
active_capture: ContextVar[Any] = ContextVar("redfish_raw_capture", default=None)


def _safe_url(value: str) -> str:
    parts = urlsplit(value)
    # Session identifiers may be embedded in resource paths, not just values.
    path = re.sub(r"(?i)(/Sessions/)[^/#?]+", lambda m: m[1] + REDACTED, parts.path)
    return urlunsplit((parts.scheme, parts.netloc.rsplit("@", 1)[-1], path, "", parts.fragment))


def _redact(value: Any, token: str | None) -> Any:
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            folded = re.sub(r"[^a-z0-9]", "", key.lower())
            secret = any(word in folded for word in (
                "password", "passwd", "token", "authorization", "cookie",
                "secret", "credential", "privatekey", "sessionid", "passphrase",
                "authenticationkey", "encryptionkey", "communitystring", "snmpcommunity",
            )) or folded in {"pwd", "username", "apikey"}
            safe_key = _redact(key, token)
            result[safe_key] = REDACTED if secret else _redact(item, token)
        return result
    if isinstance(value, list):
        return [_redact(item, token) for item in value]
    if isinstance(value, str):
        value = value.replace(token, REDACTED) if token else value
        # Resource links can carry authentication material in query/userinfo.
        if value.startswith(("/", "http://", "https://")):
            value = _safe_url(value)
        else:
            value = re.sub(r'https?://[^\s"<>]+', lambda m: _safe_url(m[0]), value)
        value = re.sub(r'(?i)(?:Basic|Bearer)\s+[^\s"<>]+' , REDACTED, value)
        value = re.sub(r"-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----",
                       REDACTED, value, flags=re.DOTALL)
        return redact_text(value)
    return value


@dataclass
class RawCapture:
    store: DebugArtifactStore
    target_key: tuple[str, str]
    cycle_id: str
    started_at: float = field(default_factory=time.time)
    responses: list = field(default_factory=list)
    attempts: list = field(default_factory=list)
    used_bytes: int = 2048  # reserve envelope/status space; final store checks exact size
    truncated: bool = False
    capture_errors: int = 0
    excluded_auth_responses: int = 0

    def warn(self, exc: Exception) -> None:
        errno_name, stage = describe_write_failure(exc, *self.target_key)
        logger.warning(
            "raw debug artifact failed (event=debug_artifact_write_failed, artifact=RawData.json, error=%s, errno=%s, stage=%s)",
            type(exc).__name__, errno_name, stage,
        )

    def write(self) -> None:
        try:
            self.store.write(*self.target_key, "RawData.json", {
                "format_version": 1,
                "scope": "observed_get_responses_only",
                "cycle_id": self.cycle_id,
                "started_at": self.started_at,
                "updated_at": time.time(),
                "contains_cached_responses": False,
                "complete_target_snapshot": False,
                "truncated": self.truncated,
                "capture_errors": self.capture_errors,
                "excluded_auth_responses": self.excluded_auth_responses,
                "attempts": self.attempts,
                "responses": self.responses,
            })
        except Exception as exc:
            self.warn(exc)


@dataclass
class RawAttempt:
    capture: RawCapture
    context: Any
    target: Any
    metadata: dict
    closed: bool = False

    def observe(self, url: str, payload: Any, token: str | None, server: str, cycle_id: str | None) -> None:
        # Child tasks inherit ContextVars; explicitly revoke observations when
        # their attempt finishes, or their cycle has been closed/replaced.
        if (self.closed or not self.context.is_live()
                or self.target.active_cycle is not self.context
                or cycle_id != self.capture.cycle_id
                or server != self.capture.target_key[0]):
            return
        capture = self.capture
        if capture.truncated:
            return
        try:
            session_body = isinstance(payload, dict) and (
                str(payload.get("@odata.type", "")).lower().startswith("#session.")
                or "/sessionservice/sessions" in str(payload.get("@odata.id", "")).lower()
            )
            if session_body or "/sessionservice/sessions" in urlsplit(url).path.lower():
                capture.excluded_auth_responses += 1
                return
            record = {
                "uri": _redact(url, token), "collected_at": time.time(),
                "attempt": self.metadata["id"], "lane": self.metadata["lane"],
                "body": _redact(payload, token),
            }
            size = len(json.dumps(record, separators=(",", ":"))) + 1
            if capture.used_bytes + size > capture.store.max_file_bytes:
                capture.truncated = True
                return
            capture.responses.append(record)
            capture.used_bytes += size
        except Exception as exc:
            capture.capture_errors += 1
            capture.truncated = True
            capture.warn(exc)
