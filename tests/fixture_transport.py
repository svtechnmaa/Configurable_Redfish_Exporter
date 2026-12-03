"""No-network fixture transport standing in for `aiohttp.ClientSession`.

Drives the exporter's Redfish crawl logic against a canned response tree
(a "fixture.yml") instead of a live BMC, so tests are deterministic,
hermetic, and never touch a real management network. Supports the
success path (login/GET/logout), configurable per-route delay, bounded
transient-failure injection (real `aiohttp` exception types, so the
production retry/fail-fast branches are genuinely exercised), and a byte
limit per route body — plus a call log every test can assert against.
"""

from __future__ import annotations

import asyncio
import copy
import json as _json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml
from aiohttp import ClientConnectorError, ClientResponseError


class FixtureRouteNotFound(Exception):
    """No fixture route matches the requested method/path."""


@dataclass
class RouteSpec:
    status: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    delay: float = 0.0
    # "connection" -> ClientConnectorError, "timeout" -> asyncio.TimeoutError,
    # "5xx"/"429" -> ClientResponseError with that status. None = no injected failure.
    fail: Optional[str] = None
    fail_status: int = 503
    fail_times: int = 0  # number of leading attempts that fail before succeeding
    max_body_bytes: Optional[int] = None


class CallLog:
    """Records every request the fixture transport actually served."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def record(self, method: str, path: str) -> None:
        self.calls.append({"method": method, "path": path})

    def count(self, path: str, method: Optional[str] = None) -> int:
        return sum(
            1
            for c in self.calls
            if c["path"] == path and (method is None or c["method"] == method)
        )

    def max_concurrent(self) -> int:
        """Not tracked here (no timestamps) — see FixtureSession.concurrency_probe."""
        return 0


class FixtureResponse:
    """Mimics the subset of `aiohttp.ClientResponse` the collector uses."""

    def __init__(self, spec: RouteSpec) -> None:
        self._spec = spec
        self.status = spec.status
        self.headers = dict(spec.headers)

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise ClientResponseError(
                None, (), status=self.status, message=f"fixture HTTP {self.status}"
            )

    async def json(self) -> Any:
        body = self._spec.body
        if self._spec.max_body_bytes is not None:
            encoded = _json.dumps(body).encode("utf-8")
            if len(encoded) > self._spec.max_body_bytes:
                raise ClientConnectorError(None, OSError("fixture body exceeds max_body_bytes"))
        return copy.deepcopy(body)


class _RequestContext:
    """Returned by session.get/post/delete; behaves like aiohttp's lazy request.

    The actual route resolution, delay, and failure injection happen at
    `__aenter__` time (or on direct `await`), matching aiohttp's semantics
    where `session.get(...)` itself does not perform I/O.
    """

    def __init__(self, session: "FixtureSession", method: str, url: str) -> None:
        self._session = session
        self._method = method
        self._url = url

    async def __aenter__(self) -> FixtureResponse:
        return await self._session._perform(self._method, self._url)

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def __await__(self):
        async def _run() -> FixtureResponse:
            return await self._session._perform(self._method, self._url)

        return _run().__await__()


class FixtureSession:
    """Drop-in replacement for `aiohttp.ClientSession` used by rawCollector."""

    def __init__(self, routes: dict[str, RouteSpec], call_log: CallLog, *, host: str, **_ignored: Any) -> None:
        self._routes = routes
        self._call_log = call_log
        self._host = host
        self._attempts: dict[str, int] = {}
        self.in_flight = 0
        self.max_in_flight = 0

    async def __aenter__(self) -> "FixtureSession":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def _path_for(self, url: str) -> str:
        prefix = f"https://{self._host}"
        if url.startswith(prefix):
            return url[len(prefix):] or "/"
        return url

    async def _perform(self, method: str, url: str) -> FixtureResponse:
        path = self._path_for(url)
        key = f"{method} {path}"
        spec = self._routes.get(key) or self._routes.get(path)
        if spec is None:
            raise FixtureRouteNotFound(f"no fixture route for {method} {path}")

        self._attempts[key] = self._attempts.get(key, 0) + 1
        attempt = self._attempts[key]

        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            if spec.delay:
                await asyncio.sleep(spec.delay)

            if spec.fail and attempt <= spec.fail_times:
                if spec.fail == "timeout":
                    raise asyncio.TimeoutError(f"fixture timeout for {path}")
                if spec.fail == "connection":
                    raise ClientConnectorError(None, OSError(f"fixture connection error for {path}"))
                if spec.fail in ("5xx", "429"):
                    raise ClientResponseError(
                        None, (), status=spec.fail_status, message=f"fixture {spec.fail} for {path}"
                    )

            self._call_log.record(method, path)
            return FixtureResponse(spec)
        finally:
            self.in_flight -= 1

    def get(self, url: str, **_kwargs: Any) -> _RequestContext:
        return _RequestContext(self, "GET", url)

    def post(self, url: str, **_kwargs: Any) -> _RequestContext:
        return _RequestContext(self, "POST", url)

    def delete(self, url: str, **_kwargs: Any) -> _RequestContext:
        return _RequestContext(self, "DELETE", url)


class FixtureTCPConnector:
    """No-op stand-in for `aiohttp.TCPConnector`; fixtures need no real pool."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.limit = kwargs.get("limit")
        self.limit_per_host = kwargs.get("limit_per_host")
        self.ssl = kwargs.get("ssl")

    async def close(self) -> None:
        return None


def _parse_route_key(raw_key: str) -> tuple[Optional[str], str]:
    for method in ("GET", "POST", "DELETE", "PUT", "PATCH"):
        prefix = f"{method} "
        if raw_key.startswith(prefix):
            return method, raw_key[len(prefix):]
    return None, raw_key


def load_fixture_routes(fixture_path: Path) -> tuple[dict[str, RouteSpec], dict[str, Any]]:
    """Parse a fixture.yml into `{ "METHOD path" or "path": RouteSpec }` plus the raw login/logout blocks."""
    raw = yaml.safe_load(fixture_path.read_text(encoding="utf-8")) or {}
    routes: dict[str, RouteSpec] = {}
    for raw_key, spec in (raw.get("routes") or {}).items():
        spec = spec or {}
        routes[raw_key] = RouteSpec(
            status=spec.get("status", 200),
            body=spec.get("body"),
            headers=spec.get("headers", {}) or {},
            delay=spec.get("delay", 0.0),
            fail=spec.get("fail"),
            fail_status=spec.get("fail_status", 503),
            fail_times=spec.get("fail_times", 0),
            max_body_bytes=spec.get("max_body_bytes"),
        )

    login = raw.get("login") or {}
    login_route = RouteSpec(
        status=login.get("status", 200),
        headers={
            "X-Auth-Token": login.get("token", "FIXTURE-TOKEN"),
            **({"Location": login["location"]} if login.get("location") else {}),
        },
        fail=login.get("fail"),
        fail_times=login.get("fail_times", 0),
    )
    if "token_uri" in raw:
        routes[f"POST {raw['token_uri']}"] = login_route

    logout = raw.get("logout") or {}
    if "location" in login and login.get("location"):
        routes[f"DELETE {login['location']}"] = RouteSpec(status=logout.get("status", 200))

    return routes, raw


class InstalledFixture:
    def __init__(self, routes: dict[str, RouteSpec], raw: dict[str, Any], call_log: CallLog, host: str) -> None:
        self.routes = routes
        self.raw = raw
        self.call_log = call_log
        self.host = host

    def session_factory(self, *args: Any, **kwargs: Any) -> FixtureSession:
        return FixtureSession(self.routes, self.call_log, host=self.host)


def install_fixture_transport(monkeypatch: Any, module: Any, fixture_path: Path, *, host: str) -> InstalledFixture:
    """Monkeypatch `module.ClientSession`/`module.TCPConnector` to the fixture transport.

    `module` is typically `redfish_collector.core.rawCollector`. Returns an
    `InstalledFixture` whose `.call_log` records every request actually made,
    for assertions (e.g. single-flight coalescing, retry counts, isolation).
    """
    routes, raw = load_fixture_routes(fixture_path)
    call_log = CallLog()
    installed = InstalledFixture(routes, raw, call_log, host)
    monkeypatch.setattr(module, "ClientSession", installed.session_factory)
    monkeypatch.setattr(module, "TCPConnector", FixtureTCPConnector)
    return installed
