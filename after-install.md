# Zulip gateway installed 🗨️

Set these in `~/.hermes/.env`, then run `hermes gateway restart`:

```
ZULIP_SITE=https://example.zulipchat.com
ZULIP_EMAIL=hermes-bot@example.zulipchat.com
ZULIP_API_KEY=<bot api key>
ZULIP_ALLOWED_USERS=you@example.com   # recommended
ZULIP_HOME_CHANNEL=general/hermes     # optional, stream/topic for cron delivery
```

Create the bot in Zulip: Settings → Personal → Bots → Add a new bot → Generic
bot. Then subscribe it to a channel and `@`-mention it, or DM it.

Full docs: https://github.com/wachtelhund/hermes-zulip-gateway
