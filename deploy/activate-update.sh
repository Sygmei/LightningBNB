#!/usr/bin/env bash
# Activate an already tested update; preserve the unit and all its arguments.
set -Eeuo pipefail

stage=$(realpath "${1:?usage: activate-update.sh STAGE INSTALLED_BINARY [--check]}")
installed=$(realpath "${2:?installed binary path is required}")
unit=lightningbnb.service

sha256sum --check "$stage/update.sha256"
grep -Fx -- "$(sha256sum "$installed")" "$stage/installed-before.sha256" >/dev/null || {
    echo 'Installed binary changed since staging; inspect and restage the update.' >&2
    exit 1
}
cmp "$stage/service-before.txt" <(systemctl cat "$unit") || {
    echo 'Service configuration changed since staging; inspect and restage the update.' >&2
    exit 1
}
"$stage/lightningbnb" version
if [[ ${3:-} == --check ]]; then
    echo 'Preflight passed; no changes made.'
    exit 0
fi
if [[ $EUID != 0 ]]; then
    echo 'Run with sudo to install the binary and restart lightningbnb.service.' >&2
    exit 1
fi

install -d -m 700 /var/backups/lightningbnb
backup=$(mktemp -d /var/backups/lightningbnb/update.XXXXXXXX)
cp -p "$installed" "$backup/lightningbnb"
cp "$stage/service-before.txt" "$backup/service.txt"
incoming=$(mktemp "$(dirname "$installed")/.lightningbnb-update.XXXXXXXX")
cp "$stage/lightningbnb" "$incoming"
chown --reference="$installed" "$incoming"
chmod --reference="$installed" "$incoming"

rollback_on_error() {
    trap - ERR
    echo "Activation failed; restoring previous binary from $backup" >&2
    cp -p "$backup/lightningbnb" "$incoming"
    mv -f "$incoming" "$installed"
    systemctl restart "$unit" || echo 'Rollback restart failed; inspect systemctl status.' >&2
    exit 1
}
trap rollback_on_error ERR
mv -f "$incoming" "$installed"
systemctl restart "$unit"

wait_for_advertisement() {
    local invocation
    for ((attempt=0; attempt<30; attempt++)); do
        invocation=$(systemctl show "$unit" -p InvocationID --value)
        if systemctl is-active --quiet "$unit" && [[ -n $invocation ]] &&
           journalctl "_SYSTEMD_INVOCATION_ID=$invocation" --no-pager -o cat |
               grep -F 'advertising "' >/dev/null; then
            return 0
        fi
        sleep 1
    done
    return 1
}
wait_for_advertisement
trap - ERR
echo "Update activated. Previous binary: $backup/lightningbnb"
systemctl status "$unit" --no-pager -l
