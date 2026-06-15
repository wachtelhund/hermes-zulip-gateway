"""Unit tests for the Zulip gateway adapter.

Transport (aiohttp / event queue) is mocked throughout. An optional live
end-to-end test lives in ``tests/e2e/``. Async methods are driven with
``asyncio.run`` so the suite needs no ``pytest-asyncio`` plugin.
"""
import asyncio
import json
from unittest.mock import AsyncMock

import pytest


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------

class TestRegistration:
    def test_platform_resolves(self, z_module):
        from gateway.config import Platform
        assert Platform("zulip").value == "zulip"

    def test_registered(self, z_module):
        from gateway.platform_registry import platform_registry
        assert platform_registry.is_registered("zulip")
        entry = platform_registry.get("zulip")
        assert entry.label == "Zulip"
        assert entry.standalone_sender_fn is z_module._standalone_send
        assert entry.max_message_length == z_module.MAX_MESSAGE_LENGTH
        assert entry.cron_deliver_env_var == "ZULIP_HOME_CHANNEL"

    def test_adapter_constructs(self, make_adapter):
        from gateway.config import Platform
        a = make_adapter()
        assert a.platform == Platform("zulip")
        assert a._site == "https://chat.example.com"


# ---------------------------------------------------------------------------
# Requirements
# ---------------------------------------------------------------------------

class TestRequirements:
    def test_ok(self, z_module, monkeypatch):
        monkeypatch.setenv("ZULIP_SITE", "https://chat.example.com")
        monkeypatch.setenv("ZULIP_EMAIL", "b@e.com")
        monkeypatch.setenv("ZULIP_API_KEY", "k")
        assert z_module.check_zulip_requirements() is True

    def test_missing_site(self, z_module, monkeypatch):
        monkeypatch.delenv("ZULIP_SITE", raising=False)
        monkeypatch.delenv("ZULIP_URL", raising=False)
        monkeypatch.setenv("ZULIP_EMAIL", "b@e.com")
        monkeypatch.setenv("ZULIP_API_KEY", "k")
        assert z_module.check_zulip_requirements() is False

    def test_missing_key(self, z_module, monkeypatch):
        monkeypatch.setenv("ZULIP_SITE", "https://chat.example.com")
        monkeypatch.setenv("ZULIP_EMAIL", "b@e.com")
        monkeypatch.delenv("ZULIP_API_KEY", raising=False)
        assert z_module.check_zulip_requirements() is False


# ---------------------------------------------------------------------------
# _parse_target
# ---------------------------------------------------------------------------

class TestParseTarget:
    def test_direct(self, z_module):
        assert z_module._parse_target("d:9,10") == ("direct", [9, 10], None)

    def test_stream_with_topic(self, z_module):
        assert z_module._parse_target("s:5:deploys") == ("stream", 5, "deploys")

    def test_stream_topic_with_colon(self, z_module):
        # topic may itself contain colons
        assert z_module._parse_target("s:5:re: incident") == ("stream", 5, "re: incident")

    def test_stream_named(self, z_module):
        assert z_module._parse_target("s:general:hi") == ("stream", "general", "hi")

    def test_friendly_slash(self, z_module):
        assert z_module._parse_target("general/hermes") == ("stream", "general", "hermes")

    def test_bare_uses_default_topic(self, z_module):
        assert z_module._parse_target("general", "fallback") == ("stream", "general", "fallback")

    def test_stream_no_topic_uses_default(self, z_module):
        assert z_module._parse_target("s:5:", "fallback") == ("stream", 5, "fallback")


# ---------------------------------------------------------------------------
# Helpers / format
# ---------------------------------------------------------------------------

class TestHelpers:
    def test_split_csv(self, z_module):
        assert z_module._split_csv("a, b") == {"a", "b"}
        assert z_module._split_csv(["x", " y "]) == {"x", "y"}
        assert z_module._split_csv("") == set()

    def test_format_strips_image_markdown(self, make_adapter):
        a = make_adapter()
        assert a.format_message("![x](https://h/i.png)") == "https://h/i.png"

    def test_format_preserves_markdown(self, make_adapter):
        a = make_adapter()
        c = "**bold** `code`"
        assert a.format_message(c) == c


# ---------------------------------------------------------------------------
# send
# ---------------------------------------------------------------------------

class TestSend:
    def test_send_stream(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "success", "id": 42})
        res = run(a.send("s:5:deploys", "hello"))
        assert res.success and res.message_id == "42"
        path, payload = a._api_post.await_args.args
        assert path == "messages"
        assert payload["type"] == "stream"
        assert payload["to"] == "5"
        assert payload["topic"] == "deploys"
        assert payload["content"] == "hello"

    def test_send_direct(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "success", "id": 7})
        run(a.send("d:9,10", "hi"))
        _, payload = a._api_post.await_args.args
        # "private" is the backward-compatible alias (works on every Zulip version)
        assert payload["type"] == "private"
        assert json.loads(payload["to"]) == [9, 10]
        assert "topic" not in payload

    def test_send_empty_noop(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock()
        res = run(a.send("s:5:t", ""))
        assert res.success
        a._api_post.assert_not_awaited()

    def test_send_chunks(self, make_adapter, z_module):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "success", "id": 1})
        run(a.send("s:5:t", "x" * (z_module.MAX_MESSAGE_LENGTH * 2 + 5)))
        assert a._api_post.await_count >= 2

    def test_send_failure(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "error", "msg": "no"})
        res = run(a.send("s:5:t", "hi"))
        assert not res.success and "no" in res.error

    def test_default_topic_used(self, make_adapter):
        a = make_adapter(extra={"default_topic": "lobby"})
        a._api_post = AsyncMock(return_value={"result": "success", "id": 1})
        run(a.send("general", "hi"))
        _, payload = a._api_post.await_args.args
        assert payload["topic"] == "lobby"


# ---------------------------------------------------------------------------
# get_chat_info
# ---------------------------------------------------------------------------

class TestChatInfo:
    def test_stream(self, make_adapter):
        info = run(make_adapter().get_chat_info("s:5:deploys"))
        assert info["type"] == "channel"

    def test_dm(self, make_adapter):
        info = run(make_adapter().get_chat_info("d:9,10"))
        assert info["type"] == "dm"


# ---------------------------------------------------------------------------
# Event handling
# ---------------------------------------------------------------------------

def _stream_msg(**over):
    base = {
        "id": 100, "sender_id": 7, "sender_full_name": "Alice",
        "sender_email": "alice@e.com", "type": "stream", "stream_id": 5,
        "display_recipient": "general", "subject": "deploys",
        "content": "hello there", "timestamp": 1700000000,
    }
    base.update(over)
    return base


def _dm_msg(**over):
    base = {
        "id": 200, "sender_id": 7, "sender_full_name": "Alice",
        "sender_email": "alice@e.com", "type": "private",
        "display_recipient": [{"id": 7}, {"id": 99}],
        "content": "hey bot", "timestamp": 1700000000,
    }
    base.update(over)
    return base


def _event(message, flags=None):
    return {"id": 1, "type": "message", "message": message, "flags": flags or []}


class TestEventHandling:
    def _prep(self, a):
        a.handle_message = AsyncMock()
        return a

    def test_ignores_own(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(sender_id=99), flags=["mentioned"])))
        a.handle_message.assert_not_awaited()

    def test_dedup(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_dm_msg())))
        run(a._handle_message_event(_event(_dm_msg())))
        assert a.handle_message.await_count == 1

    def test_dm_always(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_dm_msg())))
        a.handle_message.assert_awaited_once()
        ev = a.handle_message.await_args.args[0]
        assert ev.source.chat_type == "dm"
        assert ev.source.chat_id == "d:7,99"

    def test_stream_requires_mention(self, make_adapter, monkeypatch):
        monkeypatch.delenv("ZULIP_REQUIRE_MENTION", raising=False)
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=[])))
        a.handle_message.assert_not_awaited()

    def test_stream_mentioned_flag(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(content="@**Hermes Bot** hi"), flags=["mentioned"])))
        a.handle_message.assert_awaited_once()
        ev = a.handle_message.await_args.args[0]
        assert ev.text == "hi"  # bot mention stripped
        assert ev.source.chat_id == "s:5:deploys"
        assert ev.source.chat_topic == "deploys"

    def test_stream_wildcard_mention(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=["wildcard_mentioned"])))
        a.handle_message.assert_awaited_once()

    def test_free_response_channel(self, make_adapter, monkeypatch):
        monkeypatch.setenv("ZULIP_FREE_RESPONSE_CHANNELS", "5")
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=[])))
        a.handle_message.assert_awaited_once()

    def test_free_response_by_name(self, make_adapter, monkeypatch):
        monkeypatch.setenv("ZULIP_FREE_RESPONSE_CHANNELS", "general")
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=[])))
        a.handle_message.assert_awaited_once()

    def test_allowed_channels_blocks(self, make_adapter, monkeypatch):
        monkeypatch.setenv("ZULIP_ALLOWED_CHANNELS", "999")
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=["mentioned"])))
        a.handle_message.assert_not_awaited()

    def test_require_mention_false(self, make_adapter, monkeypatch):
        monkeypatch.setenv("ZULIP_REQUIRE_MENTION", "false")
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_stream_msg(), flags=[])))
        a.handle_message.assert_awaited_once()

    def test_command_type(self, make_adapter):
        a = self._prep(make_adapter())
        run(a._handle_message_event(_event(_dm_msg(content="/reset"))))
        from gateway.platforms.base import MessageType
        ev = a.handle_message.await_args.args[0]
        assert ev.message_type == MessageType.COMMAND


# ---------------------------------------------------------------------------
# Event queue loop
# ---------------------------------------------------------------------------

class TestPollLoop:
    def test_register_queue(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "success", "queue_id": "q1", "last_event_id": 5})
        assert run(a._register_queue()) is True
        assert a._queue_id == "q1"
        assert a._last_event_id == 5

    def test_register_queue_failure(self, make_adapter):
        a = make_adapter()
        a._api_post = AsyncMock(return_value={"result": "error", "msg": "nope"})
        assert run(a._register_queue()) is False

    def test_poll_once_processes_and_advances(self, make_adapter):
        a = make_adapter()
        a._queue_id = "q1"
        a._last_event_id = 0
        a._handle_message_event = AsyncMock()
        a._get_events = AsyncMock(return_value={
            "result": "success",
            "events": [
                {"id": 1, "type": "heartbeat"},
                {"id": 2, "type": "message", "message": _dm_msg(), "flags": []},
            ],
        })
        run(a._poll_once())
        assert a._last_event_id == 2
        a._handle_message_event.assert_awaited_once()

    def test_poll_long_poll_timeout_is_noop(self, make_adapter):
        a = make_adapter()
        a._queue_id = "q1"
        a._last_event_id = 5
        a._get_events = AsyncMock(return_value=None)  # expected long-poll timeout
        run(a._poll_once())  # must not raise
        assert a._last_event_id == 5

    def test_poll_bad_queue_reregisters(self, make_adapter):
        a = make_adapter()
        a._queue_id = "stale"
        a._get_events = AsyncMock(return_value={"result": "error", "code": "BAD_EVENT_QUEUE_ID", "msg": "expired"})
        run(a._poll_once())
        assert a._queue_id is None  # forces re-register on next loop

    def test_poll_other_error_raises(self, make_adapter):
        a = make_adapter()
        a._queue_id = "q1"
        a._get_events = AsyncMock(return_value={"result": "error", "code": "RATE_LIMIT", "msg": "slow down"})
        with pytest.raises(RuntimeError):
            run(a._poll_once())

    def test_poll_bad_event_does_not_drop_batch(self, make_adapter):
        """One handler failure must not stop the rest of the batch, and
        last_event_id must still advance past every event."""
        a = make_adapter()
        a._queue_id = "q1"
        a._last_event_id = 0
        calls = []

        async def _handler(event):
            calls.append(event["id"])
            if event["id"] == 11:
                raise ValueError("boom")
        a._handle_message_event = _handler
        a._get_events = AsyncMock(return_value={
            "result": "success",
            "events": [
                {"id": 11, "type": "message", "message": _dm_msg()},
                {"id": 12, "type": "message", "message": _dm_msg(id=999)},
            ],
        })
        run(a._poll_once())
        assert calls == [11, 12]  # second event still processed
        assert a._last_event_id == 12


# ---------------------------------------------------------------------------
# Config bridges
# ---------------------------------------------------------------------------

class TestConfigBridges:
    def test_is_connected(self, z_module, monkeypatch):
        import hermes_cli.gateway as gw
        monkeypatch.setattr(gw, "get_env_value", lambda k: {
            "ZULIP_SITE": "https://x", "ZULIP_EMAIL": "b@e.com", "ZULIP_API_KEY": "k",
        }.get(k, ""))
        assert z_module._is_connected(None) is True

    def test_is_connected_missing(self, z_module, monkeypatch):
        import hermes_cli.gateway as gw
        monkeypatch.setattr(gw, "get_env_value", lambda k: "")
        assert z_module._is_connected(None) is False

    def test_env_enablement(self, z_module, monkeypatch):
        monkeypatch.setenv("ZULIP_SITE", "https://chat.example.com/")
        monkeypatch.setenv("ZULIP_EMAIL", "b@e.com")
        assert z_module._env_enablement() == {"site": "https://chat.example.com", "email": "b@e.com"}

    def test_apply_yaml_config(self, z_module, monkeypatch):
        for k in ("ZULIP_SITE", "ZULIP_EMAIL", "ZULIP_REQUIRE_MENTION",
                  "ZULIP_ALL_PUBLIC_STREAMS", "ZULIP_FREE_RESPONSE_CHANNELS", "ZULIP_ALLOWED_CHANNELS"):
            monkeypatch.delenv(k, raising=False)
        extras = z_module._apply_yaml_config({}, {
            "site": "https://chat.example.com/",
            "email": "bot@e.com",
            "default_topic": "lobby",
            "require_mention": False,
            "all_public_streams": True,
            "free_response_channels": ["a", "b"],
            "allowed_channels": "c",
        })
        assert extras["site"] == "https://chat.example.com"
        assert extras["default_topic"] == "lobby"
        import os
        assert os.environ["ZULIP_REQUIRE_MENTION"] == "false"
        assert os.environ["ZULIP_ALL_PUBLIC_STREAMS"] == "true"
        assert os.environ["ZULIP_FREE_RESPONSE_CHANNELS"] == "a,b"


# ---------------------------------------------------------------------------
# Standalone cron sender
# ---------------------------------------------------------------------------

class TestStandaloneSend:
    def test_missing_config(self, z_module, monkeypatch):
        for k in ("ZULIP_SITE", "ZULIP_URL", "ZULIP_EMAIL", "ZULIP_API_KEY"):
            monkeypatch.delenv(k, raising=False)

        class _PC:
            token = ""
            extra = {}

        res = run(z_module._standalone_send(_PC(), "s:5:t", "hi"))
        assert "error" in res
