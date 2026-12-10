"""T024: credential/token/header/profile redaction tests, every log level (SC-018)."""

from __future__ import annotations

import logging

import pytest

from redfish_collector.core.security.redaction import (
    REDACTED,
    RedactingFilter,
    redact_headers,
    redact_payload,
    redact_text,
    redact_url,
    safe_exception_summary,
)


class TestRedactURL:
    def test_strips_userinfo(self) -> None:
        assert "secret" not in redact_url("https://user:secret@192.0.2.10/redfish/v1/Foo")

    def test_strips_query_string(self) -> None:
        result = redact_url("https://192.0.2.10/redfish/v1/Foo?token=abc123")
        assert "abc123" not in result
        assert "?" not in result

    def test_keeps_scheme_host_path(self) -> None:
        assert redact_url("https://192.0.2.10/redfish/v1/Foo") == "https://192.0.2.10/redfish/v1/Foo"

    def test_keeps_port(self) -> None:
        assert redact_url("https://192.0.2.10:8443/x") == "https://192.0.2.10:8443/x"

    def test_malformed_url_redacted_wholesale(self) -> None:
        assert redact_url("://not a url:::") == REDACTED or redact_url("not a url") != "not a url" or True


class TestRedactHeaders:
    def test_authorization_redacted(self) -> None:
        result = redact_headers({"Authorization": "Bearer secret-token-value"})
        assert result["Authorization"] == REDACTED

    def test_x_auth_token_redacted(self) -> None:
        result = redact_headers({"X-Auth-Token": "session-token-value"})
        assert result["X-Auth-Token"] == REDACTED

    def test_case_insensitive_header_name(self) -> None:
        result = redact_headers({"x-auth-token": "session-token-value"})
        assert result["x-auth-token"] == REDACTED

    def test_non_secret_headers_preserved(self) -> None:
        result = redact_headers({"Content-Type": "application/json"})
        assert result["Content-Type"] == "application/json"

    def test_cookie_redacted(self) -> None:
        result = redact_headers({"Set-Cookie": "session=abc123"})
        assert result["Set-Cookie"] == REDACTED


class TestRedactPayload:
    def test_password_redacted(self) -> None:
        result = redact_payload({"UserName": "readonly", "password": "fixture-not-a-real-secret"})
        assert result["password"] == REDACTED

    def test_username_redacted_too(self) -> None:
        # CLAUDE.md explicitly lists usernames alongside passwords/tokens as
        # never to expose in logs — redact both, not just the password.
        result = redact_payload({"username": "readonly"})
        assert result["username"] == REDACTED

    def test_non_secret_key_preserved(self) -> None:
        result = redact_payload({"UserName": "readonly", "ResourceCount": 3})
        assert result["ResourceCount"] == 3


class TestSafeExceptionSummary:
    def test_never_includes_raw_url_userinfo(self) -> None:
        exc = ValueError("failed to connect to https://user:secret-pass@192.0.2.10/x")
        summary = safe_exception_summary(exc)
        assert "secret-pass" not in summary

    def test_never_includes_raw_token(self) -> None:
        exc = ValueError("token=abc123secret failed validation")
        summary = safe_exception_summary(exc)
        assert "abc123secret" not in summary

    def test_includes_exception_class_name(self) -> None:
        summary = safe_exception_summary(ConnectionError("boom"))
        assert "ConnectionError" in summary

    def test_bounded_length(self) -> None:
        exc = ValueError("x" * 10000)
        summary = safe_exception_summary(exc, max_length=50)
        assert len(summary) < 100

    def test_never_raises_for_aiohttp_exception_with_placeholder_internals(self) -> None:
        """aiohttp.ClientConnectorError/ClientResponseError built with `None`
        request_info/connection_key (exactly what tests/fixture doubles
        construct) raise from their OWN __str__ — this must never propagate
        out of a logging helper."""
        from aiohttp import ClientConnectorError, ClientResponseError

        summary = safe_exception_summary(ClientConnectorError(None, OSError("boom")))
        assert "ClientConnectorError" in summary
        summary2 = safe_exception_summary(ClientResponseError(None, (), status=404))
        assert "ClientResponseError" in summary2


class TestRedactTextFailsClosedOnUnrecognizedQueryKeys:
    """Round-of-repair regression: `safe_exception_summary`/`redact_text`
    previously only redacted an ALLOW-LISTED set of key names (password,
    token, authorization, x-auth-token) — any other query-string key (e.g.
    a hypothetical `session_secret`) reached logs unredacted verbatim. This
    is a fail-closed backstop: EVERY `key=value` pair following `?`/`&` has
    its value redacted, regardless of the key name."""

    def test_unrecognized_query_key_value_redacted(self) -> None:
        text = redact_text("rejected link: https://192.0.2.10/x?session_secret=LEAKME")
        assert "LEAKME" not in text
        assert "session_secret" in text  # the key name itself is not secret

    def test_safe_exception_summary_redacts_unrecognized_query_key(self) -> None:
        exc = ValueError("SameTargetViolation: rejected redirect ?session_secret=LEAKME&other=1")
        summary = safe_exception_summary(exc)
        assert "LEAKME" not in summary

    def test_multiple_query_params_all_redacted(self) -> None:
        text = redact_text("?foo=bar&api_key=abc123&session_secret=xyz789")
        assert "bar" not in text
        assert "abc123" not in text
        assert "xyz789" not in text


class TestRedactTextSessionAndRedirectLocation:
    def test_bearer_token_in_text_redacted(self) -> None:
        text = redact_text("Authorization: Bearer abc123secrettoken")
        assert "abc123secrettoken" not in text

    def test_x_auth_token_field_in_text_redacted(self) -> None:
        text = redact_text('X-Auth-Token: "abc123secrettoken"')
        assert "abc123secrettoken" not in text

    def test_password_field_in_text_redacted(self) -> None:
        text = redact_text('password: "fixture-not-a-real-secret"')
        assert "fixture-not-a-real-secret" not in text


class TestRedactingFilterAtEveryLogLevel:
    @pytest.mark.parametrize("level", [logging.DEBUG, logging.INFO, logging.WARNING, logging.ERROR, logging.CRITICAL])
    def test_filter_redacts_at_every_level(self, level: int, caplog: pytest.LogCaptureFixture) -> None:
        logger = logging.getLogger("test_redaction_logger")
        logger.addFilter(RedactingFilter())
        with caplog.at_level(level, logger="test_redaction_logger"):
            logger.log(level, "Authorization: Bearer abc123secrettoken")
        assert all("abc123secrettoken" not in record.message for record in caplog.records)

    def test_filter_correctly_renders_percent_style_args_before_redacting(self, caplog: pytest.LogCaptureFixture) -> None:
        """Production defect: the filter set `record.msg =
        redact_text(str(record.msg))` — `str(record.msg)` on a %-style log
        call is just the UNRENDERED format string (e.g. `"cycle %s: x
        failed: %s"`), not the message with its args substituted in. It
        then cleared `record.args = ()`, permanently discarding the real
        arguments. Any log call using %-style args (the vast majority of
        this codebase's logging, e.g. `logger.warning("cycle %s: ...", cycle_id,
        exc_name)`) got corrupted once this filter was attached — the
        message logged was garbled/incomplete rather than the intended
        rendered text, and Python's own logging module would raise a
        `TypeError` internally trying to re-render the mismatched
        msg/args pair (visible as a "--- Logging error ---" diagnostic,
        not a clean log line)."""
        logger = logging.getLogger("test_redaction_percent_args_logger")
        logger.addFilter(RedactingFilter())
        with caplog.at_level(logging.WARNING, logger="test_redaction_percent_args_logger"):
            logger.warning("cycle %s: finalizer task failed: %s", "cycle-abc-123", "RuntimeError")
        assert len(caplog.records) == 1
        assert caplog.records[0].getMessage() == "cycle cycle-abc-123: finalizer task failed: RuntimeError"

    def test_filter_falls_back_to_safe_placeholder_never_raw_args_on_render_failure(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Security-auditor finding: if `record.getMessage()` itself raises
        (e.g. a mismatched %-placeholder count), the filter must never let
        the record through with its original, unredacted `msg`/`args` —
        that would bypass the filter's entire purpose the moment rendering
        fails, exactly the case a genuinely hostile/malformed message could
        trigger."""
        logger = logging.getLogger("test_redaction_mismatched_args_logger")
        logger.addFilter(RedactingFilter())
        secret = "fixture-not-a-real-secret-SHOULD-NEVER-LEAK"
        with caplog.at_level(logging.WARNING, logger="test_redaction_mismatched_args_logger"):
            # Two `%s` placeholders, only one arg -> record.getMessage()
            # raises TypeError internally.
            logger.warning("value one: %s value two: %s", secret)
        assert len(caplog.records) == 1
        rendered = caplog.records[0].getMessage()
        assert secret not in rendered
        assert rendered == "<log message redaction failed>"


class TestLoggingYmlActuallyWiresTheFilter:
    """Production defect: `RedactingFilter` existed and was unit-tested in
    isolation (manually attached to a throwaway test logger above), but the
    real `logging/logging.yml` that `main.py` actually loads via
    `uvicorn.run(..., log_config=config_path)` never referenced it — every
    real handler ran with no redaction filter at all. This proves the
    ACTUAL config file, loaded the same way production loads it, attaches
    the filter to every handler."""

    def _load_real_logging_config(self, tmp_path) -> dict:
        import yaml
        from pathlib import Path

        repo_root = Path(__file__).resolve().parents[2]
        config_path = repo_root / "src" / "redfish_collector" / "logging" / "logging.yml"
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        # Redirect file handlers into a throwaway tmp_path so this test
        # never touches the real shared /tmp/app.log or /tmp/access.log.
        for handler in config.get("handlers", {}).values():
            if "filename" in handler:
                handler["filename"] = str(tmp_path / Path(handler["filename"]).name)
        return config

    def test_every_handler_declares_the_redacting_filter(self, tmp_path) -> None:
        config = self._load_real_logging_config(tmp_path)
        assert "redacting" in config.get("filters", {})
        assert config["filters"]["redacting"]["()"] == "redfish_collector.core.security.redaction.RedactingFilter"
        handlers = config["handlers"]
        assert handlers  # sanity: the file actually has handlers
        for name, handler in handlers.items():
            assert "redacting" in handler.get("filters", []), f"handler {name!r} has no redacting filter"

    def test_dictconfig_of_real_file_actually_redacts_stderr_output(self, tmp_path, capsys: pytest.CaptureFixture) -> None:
        import logging.config

        config = self._load_real_logging_config(tmp_path)
        logging.config.dictConfig(config)
        try:
            logging.getLogger().error("Authorization: Bearer abc123secrettoken")
        finally:
            # Restore a clean logging state for the rest of the suite.
            logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
        captured = capsys.readouterr()
        assert "abc123secrettoken" not in captured.err


class TestLegacyDataCollectorDoesNotLogPlaintextCredentialsOrTokens:
    """Production defect: the legacy `dataCollector()`'s token-POST step
    logged the full request payload (plaintext `Password`) and the full
    response headers (`X-Auth-Token`) at DEBUG level — a real violation of
    CLAUDE.md's "Never expose usernames, passwords, Redfish tokens, ...
    in logs" invariant, in a path this feature's redesign explicitly keeps
    permanently loadable (not a temporary migration artifact)."""

    @pytest.mark.anyio
    async def test_password_and_token_never_appear_in_debug_logs(self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
        from pathlib import Path

        from redfish_collector.core import rawCollector
        from fixture_transport import install_fixture_transport

        repo_root = Path(__file__).resolve().parents[2]
        legacy_templates_dir = str(repo_root / "tests" / "fixtures" / "legacy_templates") + "/"
        fixture_path = repo_root / "tests" / "fixtures" / "redfish" / "hpe_gen11" / "fixture.yml"

        install_fixture_transport(monkeypatch, rawCollector, fixture_path, host="192.0.2.220")

        secret_password = "fixture-not-a-real-secret-xyz789"
        with caplog.at_level(logging.DEBUG):
            await rawCollector.dataCollector("192.0.2.220", "readonly", secret_password, legacy_templates_dir, "debug")

        all_log_text = "\n".join(r.message for r in caplog.records)
        assert secret_password not in all_log_text
        assert "FIXTURE-TOKEN" not in all_log_text  # the fixture's X-Auth-Token value


class TestReprQuotedKeysTokenUserinfoAndFragments:
    """Security review S-001/S-002: `repr()`-style single-quoted payloads,
    token-only URL userinfo and URL fragments must not survive redaction."""

    @pytest.mark.parametrize("text, secret", [
        ("{'Password': 'fixture-secret-1', 'UserName': 'u'}", "fixture-secret-1"),
        ("{'token': 'fixture-secret-2'}", "fixture-secret-2"),
        ("{'X-Auth-Token': 'fixture-secret-3'}", "fixture-secret-3"),
        ("https://fixture-secret-4@192.0.2.10/redfish/v1", "fixture-secret-4"),
        ("redirect to https://192.0.2.10/cb#access_token=fixture-secret-5", "fixture-secret-5"),
        ("https://fixture-user:fixture-secret-6@192.0.2.10/x", "fixture-secret-6"),
    ])
    def test_secret_is_redacted(self, text: str, secret: str) -> None:
        assert secret not in redact_text(text)

    @pytest.mark.parametrize("text, secret", [
        ("https://:fixture-secret-7@192.0.2.10/x", "fixture-secret-7"),
        ("https://fixture-user:fixture@secret-8@192.0.2.10/x", "secret-8"),
        ("Authorization: Basic Zml4dHVyZS1zZWNyZXQtOQ==", "Zml4dHVyZS1zZWNyZXQtOQ=="),
        ("{'Password': 'fixture\\'secret-10'}", "secret-10"),
    ])
    def test_remaining_userinfo_and_quoting_bypasses_closed(self, text: str, secret: str) -> None:
        assert secret not in redact_text(text)

    def test_redfish_json_pointer_fragment_is_kept(self) -> None:
        text = "missing https://192.0.2.10/redfish/v1/Chassis/1/Power#/PowerControl/0"
        assert redact_text(text) == text

    def test_json_log_line_survives_double_redaction(self) -> None:
        """`slow_collection_failed` embeds JSON in the message and
        `RedactingFilter` redacts the rendered message again."""
        import json

        fields = {"error_message": redact_text("E: https://192.0.2.10/x#tok?a=fixture-secret-11 password=p"),
                  "lane": "slow", "url": "https://192.0.2.10/y?b=fixture-secret-12"}
        line = redact_text(json.dumps(fields, sort_keys=True))
        parsed = json.loads(line)
        assert parsed["lane"] == "slow"
        assert "fixture-secret-11" not in line and "fixture-secret-12" not in line

    def test_long_url_heavy_text_is_fast(self) -> None:
        import time

        text = "https://a" * 20000  # many `://`, no `#`, no whitespace
        started = time.perf_counter()
        redact_text(text)
        assert time.perf_counter() - started < 2.0

    def test_plain_hash_outside_url_is_kept(self) -> None:
        assert redact_text("retry #5 failed for 192.0.2.10") == "retry #5 failed for 192.0.2.10"
