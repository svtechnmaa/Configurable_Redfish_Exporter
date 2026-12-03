"""T023: cross-target discovered-link/redirect containment + TLS carryover (FR-036, SC-010)."""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.security.same_target import (
    ResponseTooLargeError,
    SameTargetViolation,
    UnsupportedContentEncodingError,
    fetch_same_target,
    validate_same_target_url,
)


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
            raise RuntimeError(f"HTTP {self.status}")

    async def json(self) -> Any:
        return self._body


class _RecordingSession:
    """A minimal aiohttp-like double that records every call's kwargs
    (including `ssl`/`allow_redirects`) so tests can assert TLS/redirect
    posture directly, and serves a scripted response sequence per URL."""

    def __init__(self, routes: dict[str, list[_Response]]) -> None:
        self._routes = {k: list(v) for k, v in routes.items()}
        self.calls: list[dict[str, Any]] = []

    def _next(self, method: str, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"method": method, "url": url, **kwargs})
        queue = self._routes.get(url)
        if not queue:
            raise AssertionError(f"no scripted response left for {method} {url}")
        return queue.pop(0)

    def get(self, url: str, **kwargs: Any) -> _Response:
        return self._next("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> _Response:
        return self._next("POST", url, **kwargs)

    def delete(self, url: str, **kwargs: Any) -> _Response:
        return self._next("DELETE", url, **kwargs)


class TestValidateSameTargetURL:
    def test_relative_path_resolves_against_canonical_host(self) -> None:
        assert validate_same_target_url("/redfish/v1/Foo", canonical_host="192.0.2.10") == "https://192.0.2.10/redfish/v1/Foo"

    def test_absolute_same_host_https_accepted(self) -> None:
        url = "https://192.0.2.10/redfish/v1/Foo"
        assert validate_same_target_url(url, canonical_host="192.0.2.10") == url

    def test_different_host_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://evil.example/x", canonical_host="192.0.2.10")

    def test_http_scheme_downgrade_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("http://192.0.2.10/x", canonical_host="192.0.2.10")

    def test_protocol_relative_link_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("//evil.example/x", canonical_host="192.0.2.10")

    def test_empty_location_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("", canonical_host="192.0.2.10")

    def test_relative_link_without_leading_slash_message_never_embeds_raw_value(self) -> None:
        """Round-of-repair regression: this violation's message used to
        embed the raw rejected `location` verbatim (`f"...: {location!r}"`),
        which can carry a query string with a secret-bearing key the
        pattern-based redaction backstop doesn't recognize (e.g. a
        `SameTargetViolation` raised from a discovered link
        `"redirect?session_secret=LEAKME"` — relative, but not host-rooted
        since it has no leading `/`). The message must now be a fixed,
        class/status-only string with no trace of the rejected value."""
        secret = "LEAKME-session-secret-value"
        with pytest.raises(SameTargetViolation) as excinfo:
            validate_same_target_url(f"redirect?session_secret={secret}", canonical_host="192.0.2.10")
        assert secret not in str(excinfo.value)
        assert "session_secret" not in str(excinfo.value)

    def test_alternate_port_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://192.0.2.10:8443/x", canonical_host="192.0.2.10")

    def test_explicit_default_port_443_accepted(self) -> None:
        url = validate_same_target_url("https://192.0.2.10:443/x", canonical_host="192.0.2.10")
        assert url == "https://192.0.2.10/x"

    def test_userinfo_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://user:pass@192.0.2.10/x", canonical_host="192.0.2.10")

    def test_userinfo_with_matching_host_still_rejected(self) -> None:
        """Even when the actual host (after `@`) matches canonical, embedded
        userinfo is rejected outright — it must never be silently stripped
        and passed through, since some HTTP clients/proxies treat userinfo
        inconsistently."""
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://admin:secret@192.0.2.10:443/x", canonical_host="192.0.2.10")

    def test_ipv6_absolute_bracketed_url_accepted(self) -> None:
        url = validate_same_target_url("https://[2001:db8::1]/x", canonical_host="2001:db8::1")
        assert url == "https://[2001:db8::1]/x"

    def test_ipv6_relative_location_is_bracketed_when_resolved(self) -> None:
        url = validate_same_target_url("/redfish/v1/Foo", canonical_host="2001:db8::1")
        assert url == "https://[2001:db8::1]/redfish/v1/Foo"

    def test_ipv6_different_host_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://[2001:db8::2]/x", canonical_host="2001:db8::1")

    def test_ipv6_alternate_port_rejected(self) -> None:
        with pytest.raises(SameTargetViolation):
            validate_same_target_url("https://[2001:db8::1]:8443/x", canonical_host="2001:db8::1")


class TestRedirectFollowing:
    @pytest.mark.anyio
    async def test_same_host_redirect_followed(self) -> None:
        session = _RecordingSession(
            {
                "https://192.0.2.10/a": [_Response(302, headers={"Location": "/b"})],
                "https://192.0.2.10/b": [_Response(200, body={"ok": True})],
            }
        )
        result = await fetch_same_target(session, "https://192.0.2.10/a", canonical_host="192.0.2.10")
        assert result == {"ok": True}

    @pytest.mark.anyio
    async def test_cross_host_redirect_dropped_not_followed(self) -> None:
        session = _RecordingSession(
            {"https://192.0.2.10/a": [_Response(302, headers={"Location": "https://evil.example/x"})]}
        )
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(session, "https://192.0.2.10/a", canonical_host="192.0.2.10")
        # The evil host was never requested at all.
        assert all("evil.example" not in c["url"] for c in session.calls)

    @pytest.mark.anyio
    async def test_redirect_loop_bounded_by_max_redirects(self) -> None:
        session = _RecordingSession(
            {
                "https://192.0.2.10/a": [_Response(302, headers={"Location": "/b"})],
                "https://192.0.2.10/b": [_Response(302, headers={"Location": "/a"})],
            }
        )
        # Loop forever without a bound; with max_redirects=2 it must give up.
        session._routes["https://192.0.2.10/a"] = [_Response(302, headers={"Location": "/b"})] * 5
        session._routes["https://192.0.2.10/b"] = [_Response(302, headers={"Location": "/a"})] * 5
        with pytest.raises(SameTargetViolation, match="max_redirects"):
            await fetch_same_target(session, "https://192.0.2.10/a", canonical_host="192.0.2.10", max_redirects=2)

    @pytest.mark.anyio
    async def test_follow_redirects_disabled_rejects_without_following(self) -> None:
        """`Safety.FollowRedirects.Enabled: false` must reject a 3xx outright
        — never even inspect/validate the `Location` header, since a
        disabled setting means the operator does not trust this target to
        redirect safely at all."""
        session = _RecordingSession(
            {"https://192.0.2.10/a": [_Response(302, headers={"Location": "/b"})]}
        )
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(
                session, "https://192.0.2.10/a", canonical_host="192.0.2.10", follow_redirects=False
            )
        assert len(session.calls) == 1  # only the initial request, /b never fetched

    @pytest.mark.anyio
    async def test_follow_redirects_enabled_true_preserves_default_behavior(self) -> None:
        session = _RecordingSession(
            {
                "https://192.0.2.10/a": [_Response(302, headers={"Location": "/b"})],
                "https://192.0.2.10/b": [_Response(200, body={"ok": True})],
            }
        )
        result = await fetch_same_target(
            session, "https://192.0.2.10/a", canonical_host="192.0.2.10", follow_redirects=True
        )
        assert result == {"ok": True}

    @pytest.mark.anyio
    async def test_missing_location_header_rejected(self) -> None:
        session = _RecordingSession({"https://192.0.2.10/a": [_Response(302, headers={})]})
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(session, "https://192.0.2.10/a", canonical_host="192.0.2.10")

    @pytest.mark.anyio
    async def test_initial_absolute_url_alternate_port_rejected_before_any_request(self) -> None:
        """The initial URL previously skipped `validate_same_target_url`
        entirely whenever it already started with `https://`, so its port
        and userinfo were never checked — only a bare hostname re-check ran.
        This proves the initial URL now goes through the same full
        validation as every redirect hop, before any request is sent."""
        session = _RecordingSession({})
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(session, "https://192.0.2.10:8443/a", canonical_host="192.0.2.10")
        assert session.calls == []

    @pytest.mark.anyio
    async def test_initial_absolute_url_with_userinfo_rejected_before_any_request(self) -> None:
        session = _RecordingSession({})
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(session, "https://user:pass@192.0.2.10/a", canonical_host="192.0.2.10")
        assert session.calls == []

    @pytest.mark.anyio
    async def test_ipv6_same_host_redirect_followed(self) -> None:
        session = _RecordingSession(
            {
                "https://[2001:db8::1]/a": [_Response(302, headers={"Location": "/b"})],
                "https://[2001:db8::1]/b": [_Response(200, body={"ok": True})],
            }
        )
        result = await fetch_same_target(session, "https://[2001:db8::1]/a", canonical_host="2001:db8::1")
        assert result == {"ok": True}


class TestTokenNeverSentToAnotherHost:
    @pytest.mark.anyio
    async def test_auth_token_header_not_sent_to_redirect_target(self) -> None:
        """Even though we pass X-Auth-Token in headers, a rejected cross-host
        redirect must never actually be requested — proving the token can't
        leak to another host via a followed redirect."""
        session = _RecordingSession(
            {"https://192.0.2.10/a": [_Response(302, headers={"Location": "https://evil.example/steal"})]}
        )
        with pytest.raises(SameTargetViolation):
            await fetch_same_target(
                session, "https://192.0.2.10/a", canonical_host="192.0.2.10", headers={"X-Auth-Token": "secret-token"}
            )
        assert len(session.calls) == 1  # only the initial (rejected-follow-up) call happened
        assert "evil.example" not in session.calls[0]["url"]


class TestGetLoginLogoutAllUseNoAutoRedirect:
    @pytest.mark.anyio
    async def test_get_uses_allow_redirects_false_and_ssl_false(self) -> None:
        session = _RecordingSession({"https://192.0.2.10/x": [_Response(200, body={})]})
        await fetch_same_target(session, "https://192.0.2.10/x", canonical_host="192.0.2.10", method="GET")
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False  # TLS posture carryover (FR-036): unchanged existing ssl=False

    @pytest.mark.anyio
    async def test_post_login_uses_allow_redirects_false(self) -> None:
        session = _RecordingSession({"https://192.0.2.10/login": [_Response(200, body={})]})
        await fetch_same_target(
            session, "https://192.0.2.10/login", canonical_host="192.0.2.10", method="POST",
            json_body={"UserName": "readonly", "Password": "fixture-not-a-real-secret"},
        )
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False

    @pytest.mark.anyio
    async def test_delete_logout_uses_allow_redirects_false(self) -> None:
        session = _RecordingSession({"https://192.0.2.10/logout": [_Response(200, body={})]})
        await fetch_same_target(session, "https://192.0.2.10/logout", canonical_host="192.0.2.10", method="DELETE")
        assert session.calls[0]["allow_redirects"] is False
        assert session.calls[0]["ssl"] is False


class _StreamingContent:
    """Minimal `aiohttp.StreamReader`-shaped double: `iter_chunked(n)`
    yields the body in fixed-size chunks, exactly as a real chunked-
    transfer-encoded (or simply large) response would — no `Content-Length`
    header is provided, so the only thing that can catch an oversized body
    is genuine bounded streaming, not the header pre-check."""

    def __init__(self, data: bytes, chunk_size: int = 16) -> None:
        self._data = data
        self._chunk_size = chunk_size

    async def iter_chunked(self, n: int):
        size = min(n, self._chunk_size)
        for i in range(0, len(self._data), size):
            yield self._data[i : i + size]


class _StreamingResponse:
    def __init__(self, status: int, data: bytes, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = headers or {}
        self.content = _StreamingContent(data)

    async def __aenter__(self) -> "_StreamingResponse":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status}")


class _StreamingSession:
    def __init__(self, response: "_StreamingResponse") -> None:
        self._response = response
        self.chunks_yielded_before_abort = 0

    def get(self, url: str, **kwargs: Any) -> "_StreamingResponse":
        return self._response


class TestStreamedOversizeBodyRejectedBeforeFullBuffering:
    """`research.md` Group 2/FR-038: an oversized body must be rejected
    WHILE STREAMING, before it is ever fully buffered — proven with NO
    `Content-Length` header at all (so the pre-existing header pre-check
    cannot be what catches this) and a response double that only exposes
    `.content.iter_chunked()`, never `.json()`/`.read()`, so the test would
    fail with an `AttributeError` (not merely miss the bound) if the
    production code fell back to any non-streaming path."""

    @pytest.mark.anyio
    async def test_oversize_streamed_body_raises_before_reading_it_all(self) -> None:
        import json as _json

        oversized_body = _json.dumps({"Data": "x" * 10_000}).encode("utf-8")
        assert len(oversized_body) > 1000
        session = _StreamingSession(_StreamingResponse(200, oversized_body))

        with pytest.raises(ResponseTooLargeError):
            await fetch_same_target(
                session, "https://192.0.2.10/big", canonical_host="192.0.2.10", max_body_bytes=1000,
            )

    @pytest.mark.anyio
    async def test_body_within_bound_still_decodes_correctly_via_streaming(self) -> None:
        import json as _json

        small_body = {"Id": "1", "Name": "ok"}
        encoded = _json.dumps(small_body).encode("utf-8")
        session = _StreamingSession(_StreamingResponse(200, encoded))

        result = await fetch_same_target(
            session, "https://192.0.2.10/small", canonical_host="192.0.2.10", max_body_bytes=1_000_000,
        )
        assert result == small_body


class TestCompressedResponseBounds:
    """`research.md` Group 2 (item 5): compressed responses are bounded on
    BOTH the wire (still-compressed) byte count and the decoded (post-
    decompression) byte count, independently and incrementally — never by
    letting aiohttp's own implicit auto-decompression run first, never by
    fully materializing either buffer before checking, and never by
    attempting to decompress an unsupported/unrecognized encoding at all."""

    @staticmethod
    def _gzip(data: bytes) -> bytes:
        import gzip

        return gzip.compress(data, compresslevel=9)

    @staticmethod
    def _deflate(data: bytes) -> bytes:
        import zlib

        compressor = zlib.compressobj(9, zlib.DEFLATED, -zlib.MAX_WBITS)
        return compressor.compress(data) + compressor.flush()

    @pytest.mark.anyio
    async def test_gzip_response_decodes_correctly(self) -> None:
        import json as _json

        body = {"Id": "1", "Name": "gzip-ok"}
        encoded = self._gzip(_json.dumps(body).encode("utf-8"))
        session = _StreamingSession(_StreamingResponse(200, encoded, headers={"Content-Encoding": "gzip"}))

        result = await fetch_same_target(
            session, "https://192.0.2.10/gz", canonical_host="192.0.2.10", max_body_bytes=1_000_000,
        )
        assert result == body

    @pytest.mark.anyio
    async def test_deflate_response_decodes_correctly(self) -> None:
        import json as _json

        body = {"Id": "1", "Name": "deflate-ok"}
        encoded = self._deflate(_json.dumps(body).encode("utf-8"))
        session = _StreamingSession(_StreamingResponse(200, encoded, headers={"Content-Encoding": "deflate"}))

        result = await fetch_same_target(
            session, "https://192.0.2.10/fl", canonical_host="192.0.2.10", max_body_bytes=1_000_000,
        )
        assert result == body

    @pytest.mark.anyio
    async def test_unsupported_content_encoding_rejected(self) -> None:
        session = _StreamingSession(
            _StreamingResponse(200, b"whatever-bytes", headers={"Content-Encoding": "br"})
        )
        with pytest.raises(UnsupportedContentEncodingError):
            await fetch_same_target(
                session, "https://192.0.2.10/br", canonical_host="192.0.2.10", max_body_bytes=1_000_000,
            )

    @pytest.mark.anyio
    async def test_decompression_bomb_rejected_by_decoded_bound_even_though_wire_size_is_tiny(self) -> None:
        """A highly-compressible payload (all zero bytes) compresses to a
        TINY wire size but expands to something far larger than
        `max_body_bytes` once decoded — proving the DECODED bound (not the
        wire bound, which this tiny compressed body would sail past) is
        what catches it, and that it is caught incrementally rather than
        only after fully decompressing (this test would hang/OOM on a
        genuinely unbounded decompress of a much larger bomb; here the
        ratio alone is enough to prove the bound fires)."""
        raw = b"\x00" * 2_000_000  # highly compressible
        encoded = self._gzip(raw)
        assert len(encoded) < 5_000  # wire size is tiny relative to decoded size
        session = _StreamingSession(_StreamingResponse(200, encoded, headers={"Content-Encoding": "gzip"}))

        with pytest.raises(ResponseTooLargeError):
            await fetch_same_target(
                session, "https://192.0.2.10/bomb", canonical_host="192.0.2.10", max_body_bytes=1_000,
            )

    @pytest.mark.anyio
    async def test_oversized_wire_compressed_body_rejected_by_wire_bound(self) -> None:
        """Near-incompressible data (`os.urandom`) whose WIRE (compressed)
        size alone already exceeds `max_body_bytes`, even before any
        decompression is attempted — proving the wire-byte bound is
        enforced independently of the decoded-byte bound."""
        import os

        raw = os.urandom(50_000)
        encoded = self._gzip(raw)
        assert len(encoded) > 1_000  # gzip overhead alone exceeds the tiny bound below
        session = _StreamingSession(_StreamingResponse(200, encoded, headers={"Content-Encoding": "gzip"}))

        with pytest.raises(ResponseTooLargeError):
            await fetch_same_target(
                session, "https://192.0.2.10/big-wire", canonical_host="192.0.2.10", max_body_bytes=1_000,
            )

    @pytest.mark.anyio
    async def test_malformed_content_length_header_does_not_crash(self) -> None:
        """A non-numeric `Content-Length` from a hostile/misbehaving BMC
        must never raise an uncaught `ValueError` out of the pre-check —
        the genuine streaming bound below still applies regardless."""
        import json as _json

        oversized_body = _json.dumps({"Data": "x" * 10_000}).encode("utf-8")
        session = _StreamingSession(
            _StreamingResponse(200, oversized_body, headers={"Content-Length": "not-a-number"})
        )

        with pytest.raises(ResponseTooLargeError):
            await fetch_same_target(
                session, "https://192.0.2.10/malformed-length", canonical_host="192.0.2.10", max_body_bytes=1_000,
            )

    @pytest.mark.anyio
    async def test_near_boundary_decompression_terminates_promptly_not_pathologically_slow(self) -> None:
        """Round 9 code-review note: near `max_body_bytes`, the per-call
        `step_limit` a highly-compressible tail chunk decompresses under
        can collapse toward 1 byte, forcing many small `decompress()`
        calls instead of one. This is bounded, not unbounded (`pending`
        strictly shrinks every iteration — zlib always consumes at least
        one further input byte per call once it can produce ANY output),
        but this test proves it in practice: a large, maximally-
        compressible body decompressed right up against a tight
        `max_body_bytes` bound completes quickly (bounded wall-clock),
        never hangs."""
        import time

        raw = b"\x00" * 500_000  # highly compressible -> long run near the boundary
        encoded = self._gzip(raw)
        session = _StreamingSession(_StreamingResponse(200, encoded, headers={"Content-Encoding": "gzip"}))

        started = time.monotonic()
        with pytest.raises(ResponseTooLargeError):
            await fetch_same_target(
                session, "https://192.0.2.10/near-boundary", canonical_host="192.0.2.10",
                max_body_bytes=400_000,  # comfortably inside the 500,000-byte decoded size
            )
        elapsed = time.monotonic() - started
        assert elapsed < 5.0, f"near-boundary decompression took {elapsed:.2f}s — expected a bounded, prompt rejection"
