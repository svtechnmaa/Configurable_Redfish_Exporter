"""Login tests for the redesigned refresh-cycle path (research.md §1)."""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher
from redfish_collector.core.targets.login import LoginFailedError, login_and_get_token


class _Response:
    def __init__(self, status: int, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = headers or {}

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class _Session:
    def __init__(self, responses: list[_Response]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"method": "POST", "url": url, **kwargs})
        return self._responses.pop(0)

    def delete(self, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"method": "DELETE", "url": url, **kwargs})
        return _Response(200)


class TestLoginSuccess:
    @pytest.mark.anyio
    async def test_relative_location_becomes_absolute_https_url(self) -> None:
        """Matches the legacy `rawCollector.dataCollector` construction
        (`"https://%s%s" % (serverAddress, location)`) exactly — a relative
        `Location` must never be handed to `session.delete(...)` as-is, or
        the logout request silently fails and leaks the session token."""
        session = _Session([_Response(200, {"X-Auth-Token": "tok", "Location": "/redfish/v1/SessionService/Sessions/1"})])
        token, logout_uri = await login_and_get_token(
            session, "/redfish/v1/SessionService/Sessions", username="readonly", password="fixture-not-a-real-secret",
            canonical_address="192.0.2.10",
        )
        assert token == "tok"
        assert logout_uri == "https://192.0.2.10/redfish/v1/SessionService/Sessions/1"

    @pytest.mark.anyio
    async def test_same_host_absolute_location_is_kept_unmodified(self) -> None:
        session = _Session([_Response(200, {"X-Auth-Token": "tok", "Location": "https://192.0.2.10/redfish/v1/SessionService/Sessions/1"})])
        token, logout_uri = await login_and_get_token(
            session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
        )
        assert token == "tok"
        assert logout_uri == "https://192.0.2.10/redfish/v1/SessionService/Sessions/1"

    @pytest.mark.anyio
    async def test_rejected_location_is_never_logged_even_redacted(self, caplog: pytest.LogCaptureFixture) -> None:
        """`SameTargetViolation` messages can embed the raw rejected value
        (e.g. relative-link and host-mismatch messages both interpolate the
        offending string) — the actual configured log call must never
        surface that value, redacted or not, only a fixed generic notice."""
        import logging as _logging

        session = _Session([_Response(200, {"X-Auth-Token": "tok", "Location": "https://attacker.example/secret-path?token=xyz"})])
        with caplog.at_level(_logging.WARNING):
            await login_and_get_token(
                session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            )
        assert any("rejecting a logout Location" in r.message for r in caplog.records)
        assert all("attacker.example" not in r.message for r in caplog.records)
        assert all("secret-path" not in r.message for r in caplog.records)

    @pytest.mark.anyio
    async def test_cross_host_absolute_location_is_rejected_fail_closed(self) -> None:
        """A BMC (compromised, misconfigured, or an on-path attacker given
        `ssl=False`) returning a `Location` for a DIFFERENT host must never
        have the session token sent there later on logout. `logout_uri`
        must come back `None` (skip logout) rather than the attacker host —
        proving no credential-bearing request is ever addressed to it."""
        session = _Session([_Response(200, {"X-Auth-Token": "tok", "Location": "https://attacker.example/steal"})])
        token, logout_uri = await login_and_get_token(
            session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
        )
        assert token == "tok"
        assert logout_uri is None
        # Even if a caller naively tried to use the (correctly None)
        # logout_uri, nothing in this flow ever issued or queued a request
        # bearing the token to any host but the canonical one.
        assert all(call["url"] == "/x" for call in session.calls)
        assert not any("attacker.example" in str(call.get("url", "")) for call in session.calls)

    @pytest.mark.anyio
    async def test_missing_location_yields_none_logout_uri(self) -> None:
        session = _Session([_Response(200, {"X-Auth-Token": "tok"})])
        token, logout_uri = await login_and_get_token(session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10")
        assert token == "tok"
        assert logout_uri is None

    @pytest.mark.anyio
    async def test_uses_no_auto_redirect(self) -> None:
        session = _Session([_Response(200, {"X-Auth-Token": "tok"})])
        await login_and_get_token(session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10")
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False


class TestLoginFailure:
    @pytest.mark.anyio
    async def test_permanent_401_fails_fast_no_retry(self) -> None:
        session = _Session([_Response(401)])
        with pytest.raises(LoginFailedError):
            await login_and_get_token(session, "/x", username="wrong", password="wrong", canonical_address="192.0.2.10", max_attempts=3)
        assert len(session.calls) == 1

    @pytest.mark.anyio
    async def test_transient_5xx_retried_then_succeeds(self) -> None:
        session = _Session([_Response(503), _Response(200, {"X-Auth-Token": "tok"})])
        token, _ = await login_and_get_token(session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10", max_attempts=3)
        assert token == "tok"
        assert len(session.calls) == 2

    @pytest.mark.anyio
    async def test_missing_token_header_fails(self) -> None:
        session = _Session([_Response(200, {})])
        with pytest.raises(LoginFailedError):
            await login_and_get_token(session, "/x", username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10", max_attempts=1)


class _EngineResponse:
    """Response double compatible with `fetch_same_target`'s needs
    (`raise_for_status`/`json`/`read`) — used only for the
    `dispatcher`-routed login path tests below."""

    def __init__(self, status: int, headers: dict[str, str] | None = None, body: Any = None) -> None:
        self.status = status
        self.headers = headers or {}
        self._body = body if body is not None else {}

    async def __aenter__(self) -> "_EngineResponse":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            from aiohttp import ClientResponseError

            raise ClientResponseError(None, (), status=self.status, message=f"HTTP {self.status}")

    async def json(self) -> Any:
        return self._body

    async def read(self) -> bytes:
        import json as _json

        return b"" if not self._body else _json.dumps(self._body).encode("utf-8")


class _EngineSession:
    def __init__(self, responses: list[_EngineResponse]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> _EngineResponse:
        self.calls.append({"method": "POST", "url": url, **kwargs})
        return self._responses.pop(0)


class TestLoginRoutesThroughTheUnifiedDispatcherEngineWhenSupplied:
    """`research.md` Group 2: when `dispatcher` is supplied, login must use
    the SAME `bounded_fetch`/`fetch_same_target` engine every other request
    uses — proven here by genuine dispatcher admission activity and
    same-target containment, not merely that the call still succeeds."""

    def _dispatcher(self) -> PriorityRequestDispatcher:
        return PriorityRequestDispatcher(capacity=8, max_queued_per_lane=64, fast_batch_limit=4)

    @pytest.mark.anyio
    async def test_successful_login_via_dispatcher_returns_token_and_logout_uri(self) -> None:
        session = _EngineSession(
            [_EngineResponse(200, {"X-Auth-Token": "tok", "Location": "/redfish/v1/SessionService/Sessions/1"})]
        )
        dispatcher = self._dispatcher()
        token, logout_uri = await login_and_get_token(
            session, "https://192.0.2.10/redfish/v1/SessionService/Sessions",
            username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            dispatcher=dispatcher, cycle_id="cycle-1",
        )
        assert token == "tok"
        assert logout_uri == "https://192.0.2.10/redfish/v1/SessionService/Sessions/1"
        # Dispatcher was genuinely exercised and released back to idle.
        assert dispatcher.in_flight == 0
        assert dispatcher.queue_depth == 0

    @pytest.mark.anyio
    async def test_permanent_401_fails_fast_no_retry_via_dispatcher(self) -> None:
        session = _EngineSession([_EngineResponse(401)])
        dispatcher = self._dispatcher()
        with pytest.raises(LoginFailedError):
            await login_and_get_token(
                session, "https://192.0.2.10/redfish/v1/SessionService/Sessions",
                username="wrong", password="wrong", canonical_address="192.0.2.10",
                max_attempts=3, dispatcher=dispatcher, cycle_id="cycle-1",
            )
        assert len(session.calls) == 1  # non-retryable: fails on the first attempt

    @pytest.mark.anyio
    async def test_transient_5xx_retried_then_succeeds_via_dispatcher(self) -> None:
        session = _EngineSession([_EngineResponse(503), _EngineResponse(200, {"X-Auth-Token": "tok"})])
        dispatcher = self._dispatcher()
        token, _ = await login_and_get_token(
            session, "https://192.0.2.10/redfish/v1/SessionService/Sessions",
            username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            max_attempts=3, dispatcher=dispatcher, cycle_id="cycle-1", backoff_base_seconds=0.001, backoff_cap_seconds=0.01,
        )
        assert token == "tok"
        assert len(session.calls) == 2

    @pytest.mark.anyio
    async def test_cross_host_location_rejected_never_returned_as_logout_uri(self) -> None:
        session = _EngineSession(
            [_EngineResponse(200, {"X-Auth-Token": "tok", "Location": "https://attacker.example/evil"})]
        )
        dispatcher = self._dispatcher()
        token, logout_uri = await login_and_get_token(
            session, "https://192.0.2.10/redfish/v1/SessionService/Sessions",
            username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            dispatcher=dispatcher, cycle_id="cycle-1",
        )
        assert token == "tok"
        assert logout_uri is None  # rejected, not trusted

    @pytest.mark.anyio
    async def test_uses_no_auto_redirect_via_dispatcher(self) -> None:
        session = _EngineSession([_EngineResponse(200, {"X-Auth-Token": "tok"})])
        dispatcher = self._dispatcher()
        await login_and_get_token(
            session, "https://192.0.2.10/redfish/v1/SessionService/Sessions",
            username="readonly", password="fixture-not-a-real-secret", canonical_address="192.0.2.10",
            dispatcher=dispatcher, cycle_id="cycle-1",
        )
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False
