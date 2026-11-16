# Activating a tested systemd update

Build and test in a separate staging directory. Keep the running binary and
working checkout intact until activation. An update stage contains:

- `lightningbnb`: the tested Linux binary.
- `update.sha256`: `sha256sum` of the staged binary, with its absolute path.
- `installed-before.sha256`: `sha256sum` of the installed binary before staging.
- `service-before.txt`: output of `systemctl cat lightningbnb.service` before staging.

Run the read-only preflight:

```sh
bash deploy/activate-update.sh STAGE INSTALLED_BINARY --check
```

Activate with:

```sh
sudo bash deploy/activate-update.sh STAGE INSTALLED_BINARY
```

Activation briefly interrupts all bridged TCP connections. The script rejects
changes to the binary or unit since staging, backs up the previous executable
under `/var/backups/lightningbnb`, atomically installs the update with the
original ownership and permissions, and restarts the service. It preserves the
unit, service targets, flags, and persistent server identity. If the restart
fails or advertising does not start within 30 seconds, it restores the old
binary and restarts again. Advertising success does not prove client traffic
or long-term BLE stability; inspect reconnection logs and exercise the targets.

After activation, an existing client remains protocol-compatible. Update and
restart clients separately to get the busy countdown/retry handling and local
detach diagnostics. Keep normal background traffic logging at its ten-second
default. Enable `--transport-debug` on both peers only for a reproduction; this
adds one-second reports independently of the traffic stats interval.

Useful read-only diagnostics:

```sh
systemctl status lightningbnb.service --no-pager
journalctl -u lightningbnb.service --since '1 hour ago' --no-pager | grep -v ' traffic '
journalctl -k --since '1 hour ago' --no-pager | grep -Ei 'bluetooth|hci|btusb|suspend'
bluetoothctl show
```

A busy reply from a different session is intentional: the server protects the
retained session until its recovery window expires. A new session cannot safely
take over merely because it uses the same Bluetooth address. Do not increase
the retention window to solve a restarted client's busy rejection.
