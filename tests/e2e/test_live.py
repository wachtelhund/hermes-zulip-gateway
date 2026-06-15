#!/usr/bin/env python3
"""Live end-to-end test for the Zulip gateway against a real server.

Drives a full round-trip against the Docker stack in this directory: the
tester posts a channel @mention and a DM, the adapter must receive both via
its event queue, and the adapter must be able to send a reply and deliver via
the standalone (cron) path.

Credentials come from the provisioning step (see docker-compose.yml header).
Pass them via env, or via tests/e2e/.creds (written as "EMAIL API_KEY" lines
labelled BOT_CREDENTIALS / TESTER_CREDENTIALS).

    ZULIP_SITE=http://localhost:18080 \
    ZULIP_BOT_EMAIL=hermes-bot@example.com ZULIP_BOT_KEY=... \
    ZULIP_TESTER_EMAIL=tester@example.com ZULIP_TESTER_KEY=... \
    HERMES_AGENT=~/.hermes/hermes-agent PYTHONPATH=$HERMES_AGENT \
        "$HERMES_AGENT/venv/bin/python" tests/e2e/test_live.py

Exits non-zero on any failed assertion.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

import aiohttp

SITE = os.environ.get("ZULIP_SITE", "http://localhost:18080")
_REPO_ROOT = Path(__file__).resolve().parents[2]


def _creds():
    bot = (os.environ.get("ZULIP_BOT_EMAIL"), os.environ.get("ZULIP_BOT_KEY"))
    tester = (os.environ.get("ZULIP_TESTER_EMAIL"), os.environ.get("ZULIP_TESTER_KEY"))
    creds_file = _REPO_ROOT / "tests" / "e2e" / ".creds"
    if creds_file.exists() and not all(bot + tester):
        for line in creds_file.read_text().splitlines():
            parts = line.split()
            if len(parts) == 3 and parts[0] == "BOT_CREDENTIALS":
                bot = (parts[1], parts[2])
            elif len(parts) == 3 and parts[0] == "TESTER_CREDENTIALS":
                tester = (parts[1], parts[2])
    return bot, tester


def _bootstrap():
    hermes = Path(os.environ.get("HERMES_AGENT", Path.home() / ".hermes" / "hermes-agent"))
    if str(hermes) not in sys.path:
        sys.path.insert(0, str(hermes))
    spec = importlib.util.spec_from_file_location("z_e2e_adapter", _REPO_ROOT / "adapter.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["z_e2e_adapter"] = module
    spec.loader.exec_module(module)
    from gateway.platform_registry import platform_registry
    if not platform_registry.is_registered(module.PLATFORM_NAME):
        from hermes_cli.plugins import PluginContext, PluginManager, PluginManifest
        ctx = PluginContext(
            PluginManifest(name="zulip-platform", kind="platform", source="user", path=str(_REPO_ROOT)),
            PluginManager(),
        )
        module.register(ctx)
    return module


PASS, FAIL = 0, 0


def check(label, cond):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  \033[0;32mPASS\033[0m {label}")
    else:
        FAIL += 1
        print(f"  \033[0;31mFAIL\033[0m {label}")


async def _post_message(session, email, key, payload):
    auth = aiohttp.BasicAuth(email, key)
    async with session.post(f"{SITE}/api/v1/messages", data=payload, auth=auth) as r:
        return await r.json()


async def main():
    (bot_email, bot_key), (tester_email, tester_key) = _creds()
    if not (bot_email and bot_key and tester_email and tester_key):
        print("\033[0;31mMissing credentials — run the provision step first.\033[0m")
        return 2

    module = _bootstrap()
    from gateway.config import PlatformConfig

    # Resolve bot + tester user ids.
    async with aiohttp.ClientSession() as s:
        async with s.get(f"{SITE}/api/v1/users/me", auth=aiohttp.BasicAuth(bot_email, bot_key)) as r:
            me = await r.json()
        bot_id = me.get("user_id")
        check("bot authenticates", me.get("result") == "success" and bot_id)
        async with s.get(f"{SITE}/api/v1/users/me", auth=aiohttp.BasicAuth(tester_email, tester_key)) as r:
            t_me = await r.json()
        tester_id = t_me.get("user_id")
        bot_full_name = me.get("full_name", "Hermes Bot")

    # Bring up the adapter as the bot.
    received = []
    config = PlatformConfig(enabled=True, token=bot_key, extra={"site": SITE, "email": bot_email})
    adapter = module.ZulipAdapter(config)

    async def _capture(event):
        received.append(event)
    adapter.handle_message = _capture

    print("▸ Connecting adapter (event queue) …")
    connected = await adapter.connect()
    check("adapter.connect() succeeded", connected)
    await asyncio.sleep(2)

    # As tester: @mention the bot in #general, and DM it.
    async with aiohttp.ClientSession() as s:
        await _post_message(s, tester_email, tester_key, {
            "type": "stream", "to": "general", "topic": "e2e",
            "content": f"@**{bot_full_name}** ping from channel",
        })
        await _post_message(s, tester_email, tester_key, {
            "type": "direct", "to": json.dumps([bot_id]), "content": "direct hello bot",
        })

    deadline = time.time() + 30
    while time.time() < deadline and len(received) < 2:
        await asyncio.sleep(0.5)

    texts = [e.text for e in received]
    types = {e.source.chat_type for e in received}
    check(f"received channel @mention (got {texts!r})", any("ping from channel" in t for t in texts))
    check("bot mention stripped", all("@**" not in t for t in texts))
    check("received DM", any("direct hello bot" in t for t in texts))
    check("DM classified as dm", "dm" in types)

    # Adapter sends a reply into the stream/topic and via the cron path.
    res = await adapter.send("s:" + str(next((e.raw_message.get("stream_id") for e in received
                                              if e.source.chat_type == "channel"), "")) + ":e2e",
                             "**reply** from the bot")
    check("adapter.send() to stream succeeded", res.success)

    std = await module._standalone_send(config, "general/e2e", "cron delivery line")
    check("standalone_send() succeeded", std.get("success") is True)

    await adapter.disconnect()
    print(f"\n▸ Result: {PASS} passed, {FAIL} failed")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
