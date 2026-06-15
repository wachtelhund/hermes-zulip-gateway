# Provision a realm + admin + tester + bot + stream inside the Zulip container.
# Run via:  manage.py shell < tests/e2e/provision.py
# Prints a line "BOT_CREDENTIALS <email> <api_key>" the live test parses.
from zerver.models import UserProfile, Realm

try:
    from zerver.actions.create_realm import do_create_realm
    from zerver.actions.create_user import do_create_user
    from zerver.actions.streams import bulk_add_subscriptions
    from zerver.lib.streams import ensure_stream
except Exception as exc:  # pragma: no cover - version drift
    print("PROVISION_ERROR import", exc)
    raise

STRING_ID = "e2e"

realm = Realm.objects.filter(string_id=STRING_ID).first()
if realm is None:
    realm = do_create_realm(STRING_ID, "E2E Test Realm")


def _user(email, name, **kw):
    u = UserProfile.objects.filter(delivery_email=email, realm=realm).first()
    if u:
        return u
    return do_create_user(email, kw.pop("password", None), realm, name, acting_user=None, **kw)


admin = _user("admin@example.com", "Admin", password="admin1234",
              role=UserProfile.ROLE_REALM_ADMINISTRATOR)
tester = _user("tester@example.com", "Tester", password="tester1234")
bot = _user("hermes-bot@example.com", "Hermes Bot",
            bot_type=UserProfile.DEFAULT_BOT, bot_owner=admin)

stream = ensure_stream(realm, "general", acting_user=admin)
try:
    bulk_add_subscriptions(realm, [stream], [admin, tester, bot], acting_user=admin)
except Exception as exc:
    print("PROVISION_WARN subscribe", exc)

print(f"BOT_CREDENTIALS {bot.delivery_email} {bot.api_key}")
print(f"TESTER_CREDENTIALS {tester.delivery_email} {tester.api_key}")
print(f"REALM_READY {realm.string_id}")
