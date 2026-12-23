#!/usr/bin/env bash
# Create a read-only FreeIPA service account for the update_tracker freeipa plugin.
# Run on any FreeIPA node after `kinit admin`. Idempotent: safe to re-run
# (re-running resets the password and prints a new one).
#
# usage: create_freeipa_healthmon.sh [username]     (default: healthmon)
set -euo pipefail

USER_NAME="${1:-healthmon}"
ROLE="Health Monitor"
PRIVILEGE="Health Monitor Read"
# Passwords never expire for the service account (generalized time, far future).
EXPIRATION="20380101000000Z"

if ! klist -s 2>/dev/null; then
    echo "No valid Kerberos ticket. Run: kinit admin" >&2
    exit 1
fi

exists() { ipa "$@" >/dev/null 2>&1; }

# 1. Read-only privilege built from existing system read permissions.
#    Permission names vary slightly between releases, so add what exists and warn on the rest.
exists privilege-show "$PRIVILEGE" || \
    ipa privilege-add "$PRIVILEGE" --desc="Read-only access for cluster health monitoring" >/dev/null

for perm in \
    "System: Read IPA Masters" \
    "System: Read Replication Topology" \
    "System: Read Replication Topology Segments" \
    "System: Read Replication Topology Suffixes" \
    "System: Read Replication Agreements" \
    "System: Read Domain Level" \
    "System: Read Service Roles"
do
    if exists permission-show "$perm"; then
        ipa privilege-add-permission "$PRIVILEGE" --permissions="$perm" >/dev/null 2>&1 || true
    else
        echo "note: permission '$perm' not found, skipped" >&2
    fi
done

# 2. Role holding that privilege.
exists role-show "$ROLE" || ipa role-add "$ROLE" --desc="Read-only health monitoring" >/dev/null
ipa role-add-privilege "$ROLE" --privileges="$PRIVILEGE" >/dev/null 2>&1 || true

# 3. User with a random password (kept out of argv/process list; printed once below).
if exists user-show "$USER_NAME"; then
    out=$(ipa user-mod "$USER_NAME" --random)
else
    out=$(ipa user-add "$USER_NAME" --first=Health --last=Monitor \
              --shell=/sbin/nologin --random)
fi
password=$(sed -n 's/^ *Random password: *//p' <<<"$out")
if [[ -z "$password" ]]; then
    echo "Could not read generated password from ipa output:" >&2
    echo "$out" >&2
    exit 1
fi

# Admin-set passwords are flagged expired (forcing a change at first login), which
# would break the API's login_password; push the expiration far into the future.
ipa user-mod "$USER_NAME" --setattr="krbPasswordExpiration=$EXPIRATION" >/dev/null

ipa role-add-member "$ROLE" --users="$USER_NAME" >/dev/null 2>&1 || true

cat <<EOF

Service account ready.
  username: $USER_NAME
  password: $password

Add to update_tracker.yaml under plugins:
  freeipa:
    port: 443
    timeout seconds: 15
    expected nodes: 3
    servers: [ipa1.nmrhub.org, ipa2.nmrhub.org, ipa3.nmrhub.org]
    account:
      user: $USER_NAME
      password: $password
EOF
