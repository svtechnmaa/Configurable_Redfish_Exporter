"""`research.md` Group 2 (item 6): the unguarded, dispatcher-bypassing
`session.get()`/`session.post()` fallbacks must live ONLY in distinctly-named
`_..._debug_only` functions — never inlined directly into `fetch()` or
`login_and_get_token()` themselves — so a future call site cannot reach them
merely by forgetting to pass `dispatcher=`. This is a static/structural
guard: it inspects the actual function source, not merely behavior, since a
future refactor could re-inline the unguarded branch while every existing
behavioral test still happens to pass (no current caller omits `dispatcher`).
"""

from __future__ import annotations

import inspect
from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.targets import login as login_module


class TestUnguardedDirectSessionCallsLiveOnlyInIsolatedDebugOnlyFunctions:
    def test_fetch_itself_never_calls_session_get_directly(self) -> None:
        source = inspect.getsource(rawCollector.fetch)
        assert "session.get(" not in source, (
            "rawCollector.fetch() must delegate its unguarded fallback to "
            "_fetch_via_direct_session_debug_only(), never call session.get() inline"
        )

    def test_debug_only_fetch_helper_exists_and_contains_the_direct_call(self) -> None:
        assert hasattr(rawCollector, "_fetch_via_direct_session_debug_only")
        source = inspect.getsource(rawCollector._fetch_via_direct_session_debug_only)
        assert "session.get(" in source

    def test_login_and_get_token_itself_never_calls_session_post_directly(self) -> None:
        source = inspect.getsource(login_module.login_and_get_token)
        assert "session.post(" not in source, (
            "login_and_get_token() must delegate its unguarded fallback to "
            "_login_via_direct_session_debug_only(), never call session.post() inline"
        )

    def test_debug_only_login_helper_exists_and_contains_the_direct_call(self) -> None:
        assert hasattr(login_module, "_login_via_direct_session_debug_only")
        source = inspect.getsource(login_module._login_via_direct_session_debug_only)
        assert "session.post(" in source


class _Response:
    def __init__(self, status: int, body: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            from aiohttp import ClientResponseError

            raise ClientResponseError(None, (), status=self.status)

    async def json(self) -> Any:
        return self._body


class _RecordingSession:
    def __init__(self, response: "_Response") -> None:
        self._response = response
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> "_Response":
        self.calls.append({"url": url, **kwargs})
        return self._response


class TestDebugOnlyFetchNeverFollowsRedirectsAndBoundsBodySize:
    """Round-of-repair regression: A4 — this is the shipped, credential-
    bearing standalone `dataCollector()` path's ONLY transport, and it must
    not follow automatic redirects (aiohttp's own default is `True`, which
    would resend `X-Auth-Token` to whatever `Location` a compromised/
    hostile BMC returns) or buffer an unbounded response body."""

    @pytest.mark.anyio
    async def test_allow_redirects_is_explicitly_false(self) -> None:
        session = _RecordingSession(_Response(200, body={"ok": True}))
        semaphore = _NullSemaphore()

        result = await rawCollector._fetch_via_direct_session_debug_only(
            "https://192.0.2.10/redfish/v1/Foo", "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
        )
        assert result == {"ok": True}
        assert len(session.calls) == 1
        assert session.calls[0]["allow_redirects"] is False

    @pytest.mark.anyio
    async def test_oversized_body_rejected_not_buffered_unbounded(self) -> None:
        import json as _json

        huge_body = {"padding": "x" * (rawCollector._DEBUG_ONLY_MAX_BODY_BYTES + 1024)}
        assert len(_json.dumps(huge_body).encode("utf-8")) > rawCollector._DEBUG_ONLY_MAX_BODY_BYTES
        session = _RecordingSession(_Response(200, body=huge_body))
        semaphore = _NullSemaphore()

        result = await rawCollector._fetch_via_direct_session_debug_only(
            "https://192.0.2.10/redfish/v1/Foo", "FIXTURE-TOKEN", session, "192.0.2.10", semaphore,
        )
        # Bounded-reject path returns the same shaped error dict every other
        # failure branch does — never the raw oversized body.
        assert result["success"] is False


class _NullSemaphore:
    async def __aenter__(self) -> "_NullSemaphore":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None
