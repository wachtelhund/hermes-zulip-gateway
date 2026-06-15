# Live end-to-end test (Zulip)

Spins up a real self-hosted Zulip stack (Postgres, Redis, RabbitMQ, Memcached,
Zulip) and exercises the gateway against it: event-queue receive (`@mention` +
DM), reply send, and the standalone cron send path.

> Heads up: the Zulip image is large and the stack is heavier than the
> Rocket.Chat one — first boot can take several minutes and needs a couple of
> GB of RAM.

```sh
# 1. Start the stack
docker compose -f tests/e2e/docker-compose.yml up -d

# 2. Wait for http://localhost:18080 to answer, then provision a realm + bot
docker compose -f tests/e2e/docker-compose.yml exec -T zulip \
  /home/zulip/deployments/current/manage.py shell < tests/e2e/provision.py \
  | tee tests/e2e/.creds

# 3. Run the live test (reads tests/e2e/.creds)
ZULIP_SITE=http://localhost:18080 \
  HERMES_AGENT=~/.hermes/hermes-agent PYTHONPATH=$HERMES_AGENT \
  "$HERMES_AGENT/venv/bin/python" tests/e2e/test_live.py

# 4. Tear down
docker compose -f tests/e2e/docker-compose.yml down -v
```

`provision.py` creates an `e2e` realm with an admin, a `tester` user, a
`Hermes Bot` generic bot, and a `general` channel, then prints the bot and
tester API keys (captured into `tests/e2e/.creds`).
