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
import sys
import time
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from .artifacts import DebugArtifactStore, describe_write_failure
from ..security.redaction import REDACTED, redact_text

logger = logging.getLogger(__name__)
active_capture: ContextVar[Any] = ContextVar("redfish_raw_capture", default=None)

_resource: ContextVar[str | None] = ContextVar("redfish_raw_resource", default=None)


def resource_fetch(fetch, resource):
    """Scope attribution across inherited fetch tasks; no wrapper when disabled."""
    if active_capture.get() is None:
        return fetch

    async def wrapped(*args, **kwargs):
        token = _resource.set(resource)
        try:
            return await fetch(*args, **kwargs)
        finally:
            _resource.reset(token)
    return wrapped


def response_source(payload):
    observer = active_capture.get()
    return observer.capture.sources.get(id(payload)) if observer is not None else None


def reuse_response(source, resource=None):
    """Attribute an already observed full response, preserving its provenance."""
    observer = active_capture.get()
    if observer is None or source is None or observer.closed or not observer.context.is_live():
        return
    if observer.target.active_cycle is not observer.context or observer.capture.truncated:
        return
    try:
        name = _resource.get() if resource is None else resource
        record = {**source, "resource": _redact(name, observer.context.token)}
        if record["resource"] != source["resource"]:
            if source["lane"] != observer.metadata["lane"]:
                # This lane reused another lane's in-cycle response. Keep its
                # origin explicit without referencing an absent local attempt.
                record.update(source_lane=source["lane"], source_attempt=source["attempt"],
                              lane=observer.metadata["lane"], attempt=observer.metadata["id"])
            observer.capture.add_response(record)
    except Exception as exc:
        observer.capture.capture_errors += 1
        observer.capture.truncated = True
        observer.capture.warn(exc)


def _safe_url(value: str) -> str:
    parts = urlsplit(value)
    # Session identifiers may be embedded in resource paths, not just values.
    path = re.sub(r"(?i)(/Sessions/)[^/#?]+", lambda m: m[1] + REDACTED, parts.path)
    return urlunsplit((parts.scheme, parts.netloc.rsplit("@", 1)[-1], path, "", ""))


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
        # Resource links can carry authentication material in userinfo, queries or fragments.
        if value.lower().startswith(("/", "http://", "https://")):
            value = _safe_url(value)
        else:
            value = re.sub(r'https?://[^\s"<>]+', lambda m: _safe_url(m[0]), value, flags=re.IGNORECASE)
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
    lane: str
    started_at: float = field(default_factory=time.time)
    responses: list = field(default_factory=list)
    attempts: list = field(default_factory=list)
    _response_sizes: list[int] = field(default_factory=list, init=False)
    _response_bytes: int = field(default=0, init=False)
    # Only fetched object identities, never unredacted payload references. Each
    # fetch replaces its entry before lookup; inline objects inherit provenance
    # explicitly rather than looking up their potentially recycled identities.
    sources: dict[int, dict] = field(default_factory=dict, init=False)
    truncated: bool = False
    capture_errors: int = 0
    excluded_auth_responses: int = 0

    @property
    def filename(self) -> str:
        return {"fast": "RawFastData.json", "slow": "RawSlowData.json"}[self.lane]

    def warn(self, exc: Exception) -> None:
        errno_name, stage = describe_write_failure(exc, *self.target_key)
        logger.warning(
            "raw debug artifact failed (event=debug_artifact_write_failed, artifact=%s, error=%s, errno=%s, stage=%s)",
            self.filename, type(exc).__name__, errno_name, stage,
        )

    def _document(self, updated_at: float) -> dict:
        return {
            "format_version": 1,
            "scope": "observed_get_responses_only",
            "cycle_id": self.cycle_id,
            "started_at": self.started_at,
            "updated_at": updated_at,
            "contains_cached_responses": False,
            "complete_target_snapshot": False,
            "truncated": self.truncated,
            "capture_errors": self.capture_errors,
            "excluded_auth_responses": self.excluded_auth_responses,
            "attempts": self.attempts,
            "responses": [],
        }

    def _size(self, document: dict, extra_response_bytes: int = 0) -> int:
        # Match the store's compact, ensure_ascii=True JSON encoding exactly.
        # Only the small envelope is reserialized; retained bodies are counted
        # from their sizes at admission, avoiding quadratic body serialization.
        count = len(self.responses) + bool(extra_response_bytes)
        return (len(json.dumps(document, separators=(",", ":")))
                + self._response_bytes + extra_response_bytes + max(0, count - 1))

    def _fits(self, *, attempt: dict | None = None, response_bytes: int = 0) -> bool:
        document = self._document(-sys.float_info.max)
        # Reserve the serialized completion fields before admitting data. The
        # float has the longest timestamp representation; status is the longest
        # terminal status. Counters reserve 20 decimal digits, or their actual
        # size if already larger. write() rechecks actual sizes defensively.
        document["truncated"] = False  # JSON false is longer than true
        for key in ("capture_errors", "excluded_auth_responses"):
            document[key] = max(document[key], 10**20 - 1)
        document["attempts"] = []
        for metadata in [*self.attempts, *([attempt] if attempt is not None else [])]:
            reserved = dict(metadata)
            if reserved.get("status") == "running":
                reserved.update(status="failed_or_cancelled", finished_at=-sys.float_info.max,
                                failed_requests=max(reserved["failed_requests"], 10**20 - 1))
            document["attempts"].append(reserved)
        return self._size(document, response_bytes) <= self.store.max_file_bytes

    def add_attempt(self, metadata: dict) -> bool:
        try:
            if len(self.attempts) < 32 and self._fits(attempt=metadata):
                self.attempts.append(metadata)
                return True
        except Exception as exc:
            self.capture_errors += 1
            self.warn(exc)
        self.truncated = True
        return False

    def add_response(self, record: dict) -> None:
        size = len(json.dumps(record, separators=(",", ":")))
        if not self._fits(response_bytes=size):
            self.truncated = True
            return
        self.responses.append(record)
        self._response_sizes.append(size)
        self._response_bytes += size

    def write(self) -> None:
        try:
            document = self._document(time.time())
            # Normally reservations already cover all growth. Recheck mutable
            # counters/metadata so even exceptional growth cannot strand an
            # oversized artifact. Drop responses before their attempt metadata.
            while self._size(document) > self.store.max_file_bytes:
                self.truncated = document["truncated"] = True
                if self.responses:
                    self.responses.pop()
                    self._response_bytes -= self._response_sizes.pop()
                elif self.attempts:
                    self.attempts.pop()
                else:
                    break  # the store reports an envelope that cannot fit
            document["responses"] = self.responses
            self.store.write(*self.target_key, self.filename, document)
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
        capture.sources.pop(id(payload), None)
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
                "resource": _redact(_resource.get(), token),
                "uri": _redact(url, token), "collected_at": time.time(),
                "attempt": self.metadata["id"], "lane": self.metadata["lane"],
                "body": _redact(payload, token),
            }
            capture.add_response(record)
            if not capture.truncated:
                capture.sources[id(payload)] = record
        except Exception as exc:
            capture.capture_errors += 1
            capture.truncated = True
            capture.warn(exc)
