# Hermes Zulip Gateway

A [Hermes Agent](https://github.com/NousResearch/hermes-agent) **platform plugin**
that connects your agent to a [Zulip](https://zulip.com) organization. Message
your Hermes agent from any Zulip channel/topic or DM, and let it deliver cron
results and notifications back to a home channel.

It's a drop-in gateway adapter — **zero changes to Hermes core**. It registers a
`zulip` platform through the public plugin API, exactly like the bundled
Mattermost, IRC and Teams adapters.

| | |
|---|---|
| **Receiving** | REST event queue — `POST /api/v1/register` + long-poll `GET /api/v1/events` |
| **Sending** | REST API (`POST /api/v1/messages`, `POST /api/v1/user_uploads`) |
| **Dependencies** | `aiohttp` only (already a Hermes dependency) — no Zulip SDK |
| **Auth** | HTTP Basic — bot email + API key |

## Features

- 🗨️ Two-way messaging in channels (streams) and direct messages — **topic-aware**
- 🔔 `@mention`-gating in channels using Zulip's `mentioned` message flag
- 📎 Native **file uploads** (images, audio, documents) in both directions
- 🖼️ Inbound `/user_uploads` attachments are cached locally for vision/transcription tools
- 📬 **Home-channel cron delivery** (`stream/topic` form), including out-of-process cron jobs
- 🔒 Per-user allowlists, channel allowlists and free-response channels
- ♻️ Resilient long-poll loop: auto re-registers an expired event queue (`BAD_EVENT_QUEUE_ID`) and backs off on errors

## Install

### One-liner (`curl | sh`)

```sh
curl -fsSL https://raw.githubusercontent.com/wachtelhund/hermes-zulip-gateway/main/install.sh | sh
```

This clones the plugin into `~/.hermes/plugins/zulip-platform/` and enables it in
`~/.hermes/config.yaml` (`plugins.enabled`). Honours `$HERMES_HOME`.

### Via the Hermes plugin manager

```sh
hermes plugins install wachtelhund/hermes-zulip-gateway
```

## Configure

Create a **bot** in Zulip (Settings → *Personal* → *Bots* → *Add a new bot* →
*Generic bot*) and copy its **email** and **API key**.

Add to `~/.hermes/.env`:

```sh
ZULIP_SITE=https://example.zulipchat.com
ZULIP_EMAIL=hermes-bot@example.zulipchat.com
ZULIP_API_KEY=your-bot-api-key

# Recommended
ZULIP_ALLOWED_USERS=you@example.com        # who may talk to the bot
ZULIP_HOME_CHANNEL=general/hermes          # stream/topic for cron delivery
```

Then start the gateway:

```sh
hermes gateway restart
```

Subscribe the bot to a channel and `@**Hermes Bot**` it, or just send it a DM.

## Configuration reference

| Env var | Required | Default | Description |
|---------|:--------:|---------|-------------|
| `ZULIP_SITE` | ✅ | — | Realm URL, e.g. `https://example.zulipchat.com` |
| `ZULIP_EMAIL` | ✅ | — | Bot email |
| `ZULIP_API_KEY` | ✅ | — | Bot API key |
| `ZULIP_ALLOWED_USERS` | | *(open)* | Comma-separated sender emails/ids allowed to use the bot |
| `ZULIP_ALLOW_ALL_USERS` | | `false` | Allow any user (dev only) |
| `ZULIP_HOME_CHANNEL` | | — | Cron / notification target, `stream/topic` (e.g. `general/hermes`) |
| `ZULIP_REQUIRE_MENTION` | | `true` | Require `@bot` mention in channels |
| `ZULIP_FREE_RESPONSE_CHANNELS` | | — | Stream ids/names where `@mention` is not required |
| `ZULIP_ALLOWED_CHANNELS` | | *(all)* | If set, the bot only responds in these streams |
| `ZULIP_ALL_PUBLIC_STREAMS` | | `false` | Listen to all public streams, not just subscribed ones |
| `ZULIP_DEFAULT_TOPIC` | | `general` | Topic used when a target has none |

You can also configure it in `~/.hermes/config.yaml` under
`gateway.platforms.zulip` (`site`, `email`, `default_topic`, `require_mention`,
`all_public_streams`, `free_response_channels`, `allowed_channels`); env vars
take precedence.

## Chat id format

Replies route back to where a message came from via an encoded chat id:

| Form | Meaning |
|------|---------|
| `s:<stream_id>:<topic>` | a stream message under a topic |
| `d:<user_id>,<user_id>` | a direct message |
| `<stream>/<topic>` | friendly form accepted for `ZULIP_HOME_CHANNEL` |

## How it works

```
Zulip  ──register + long-poll GET /events──▶  ZulipAdapter ──▶  Hermes agent
   ▲                                                                  │
   └──────────────  POST /messages · /user_uploads  ◀─────────────────┘
```

The bot receives `message` events from its queue. In channels it stays quiet
unless `@mentioned` (Zulip sets the `mentioned` flag); in DMs it always responds.
Replies preserve the originating stream + topic, or go back as a DM. The
long-poll loop transparently re-registers an expired queue and backs off on
transient errors.

## Development & tests

The test suite imports Hermes' own `gateway.*` modules, so run it against a
Hermes checkout (or with `~/.hermes/hermes-agent` on `PYTHONPATH`):

```sh
HERMES_AGENT=~/.hermes/hermes-agent \
  PYTHONPATH="$HERMES_AGENT" \
  "$HERMES_AGENT/venv/bin/python" -m pytest tests/ -q
```

See [`tests/`](tests/) for unit coverage of config loading, target parsing,
message/event handling, mention-gating, send chunking, file upload+link, queue
re-registration and the standalone cron sender (all with mocked transports). An
optional live end-to-end test against a real Zulip Docker instance lives in
[`tests/e2e/`](tests/e2e/).

## License

MIT — see [LICENSE](LICENSE).

> Not affiliated with Kandra Labs / the Zulip project or Nous Research.
> "Zulip" is a trademark of its respective owner.
