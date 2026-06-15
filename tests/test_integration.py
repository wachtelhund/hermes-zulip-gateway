"""Integration test: drive the adapter against a local fake Zulip server.

Stands up a real aiohttp server speaking just enough of the Zulip REST API
(users/me, register, events long-poll, messages) to exercise the adapter
end-to-end: connect -> register event queue -> long-poll -> receive a stream
@mention + a DM -> reply via REST, plus BAD_EVENT_QUEUE_ID re-registration.
No Docker required, fully deterministic.
"""
import asyncio
import json

import pytest
from aiohttp import web


def run(coro):
    return asyncio.run(coro)


class FakeZulip:
    def __init__(self):
        self.app = web.Application()
        self.app.add_routes([
            web.get("/api/v1/users/me", self.me),
            web.post("/api/v1/register", self.register),
            web.get("/api/v1/events", self.events),
            web.delete("/api/v1/events", self.delete_queue),
            web.post("/api/v1/messages", self.messages),
        ])
        self.register_count = 0
        self.pending = []        # events queued for delivery
        self.next_event_id = 0
        self.sent = []           # captured outbound messages
        self.deleted_queues = []  # queue_ids released via DELETE
        self.fail_once_bad_queue = False
        self.runner = None
        self.port = None

    async def start(self):
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.port = list(self.runner.addresses)[0][1]
        return f"http://127.0.0.1:{self.port}"

    async def stop(self):
        await self.runner.cleanup()

    async def me(self, request):
        return web.json_response({
            "result": "success", "user_id": 99,
            "email": "bot@example.com", "full_name": "Hermes Bot",
        })

    async def register(self, request):
        self.register_count += 1
        return web.json_response({
            "result": "success", "queue_id": f"q{self.register_count}", "last_event_id": -1,
        })

    async def events(self, request):
        if self.fail_once_bad_queue:
            self.fail_once_bad_queue = False
            return web.json_response(
                {"result": "error", "code": "BAD_EVENT_QUEUE_ID", "msg": "expired"},
                status=400,
            )
        # Short long-poll: wait briefly for events, then return what we have.
        for _ in range(20):
            if self.pending:
                break
            await asyncio.sleep(0.05)
        events, self.pending = self.pending, []
        return web.json_response({"result": "success", "events": events})

    async def delete_queue(self, request):
        self.deleted_queues.append(request.query.get("queue_id"))
        return web.json_response({"result": "success"})

    async def messages(self, request):
        body = await request.post()
        self.sent.append(dict(body))
        return web.json_response({"result": "success", "id": 555})

    def queue_stream(self, text, flags=None, stream_id=5, stream="general", topic="deploys", sender_id=7):
        self.next_event_id += 1
        self.pending.append({
            "id": self.next_event_id, "type": "message", "flags": flags or [],
            "message": {
                "id": 1000 + self.next_event_id, "sender_id": sender_id,
                "sender_full_name": "Alice", "sender_email": "alice@e.com",
                "type": "stream", "stream_id": stream_id, "display_recipient": stream,
                "subject": topic, "content": text, "timestamp": 1700000000,
            },
        })

    def queue_dm(self, text, sender_id=7):
        self.next_event_id += 1
        self.pending.append({
            "id": self.next_event_id, "type": "message", "flags": [],
            "message": {
                "id": 2000 + self.next_event_id, "sender_id": sender_id,
                "sender_full_name": "Alice", "sender_email": "alice@e.com",
                "type": "private", "display_recipient": [{"id": 7}, {"id": 99}],
                "content": text, "timestamp": 1700000000,
            },
        })


async def _drive(z_module):
    from gateway.config import PlatformConfig

    server = FakeZulip()
    base = await server.start()
    try:
        config = PlatformConfig(enabled=True, token="key", extra={"site": base, "email": "bot@example.com"})
        adapter = z_module.ZulipAdapter(config)

        received = []
        sig = asyncio.Event()

        async def _capture(event):
            received.append(event)
            sig.set()
        adapter.handle_message = _capture

        ok = await adapter.connect()
        assert ok, "connect() failed"
        assert adapter._bot_user_id == 99

        for _ in range(40):
            if server.register_count >= 1:
                break
            await asyncio.sleep(0.05)
        assert server.register_count >= 1, "event queue never registered"

        # 1) Stream message without mention -> ignored.
        server.queue_stream("just chatting", flags=[])
        await asyncio.sleep(0.4)
        assert received == [], "stream message without mention should be ignored"

        # 2) Stream @mention -> delivered, mention stripped, topic preserved.
        sig.clear()
        server.queue_stream("@**Hermes Bot** deploy please", flags=["mentioned"])
        await asyncio.wait_for(sig.wait(), timeout=5)
        assert len(received) == 1
        assert received[0].text == "deploy please"
        assert received[0].source.chat_type == "channel"
        assert received[0].source.chat_id == "s:5:deploys"

        # 3) DM -> delivered.
        sig.clear()
        server.queue_dm("hi bot")
        await asyncio.wait_for(sig.wait(), timeout=5)
        assert len(received) == 2
        assert received[1].source.chat_type == "dm"
        assert received[1].source.chat_id == "d:7,99"

        # 4) Own message -> ignored.
        server.queue_stream("@**Hermes Bot** echo", flags=["mentioned"], sender_id=99)
        await asyncio.sleep(0.3)
        assert len(received) == 2, "own message should be ignored"

        # 5) BAD_EVENT_QUEUE_ID -> adapter re-registers.
        before = server.register_count
        server.fail_once_bad_queue = True
        for _ in range(60):
            if server.register_count > before:
                break
            await asyncio.sleep(0.05)
        assert server.register_count > before, "adapter did not re-register after BAD_EVENT_QUEUE_ID"

        # 6) Adapter sends to a stream and a DM over REST.
        r1 = await adapter.send("s:5:deploys", "stream reply")
        assert r1.success
        assert server.sent[-1]["type"] == "stream"
        assert server.sent[-1]["to"] == "5"
        assert server.sent[-1]["topic"] == "deploys"

        r2 = await adapter.send("d:7,99", "dm reply")
        assert r2.success
        assert server.sent[-1]["type"] == "private"
        assert json.loads(server.sent[-1]["to"]) == [7, 99]

        # 7) disconnect() releases the event queue via DELETE (not POST).
        active_queue = adapter._queue_id
        await adapter.disconnect()
        assert active_queue in server.deleted_queues, "event queue not released via DELETE on disconnect"
    finally:
        await server.stop()


def test_zulip_end_to_end(z_module):
    run(_drive(z_module))
