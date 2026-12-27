#!/bin/bash
# Add automatic updates to a VM prepared with linux-install.sh.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
(( EUID == 0 )) || { echo "Run with sudo bash deploy/install.sh" >&2; exit 1; }
cd "$(dirname "$0")"
for tool in git curl tar python3 sudo visudo systemctl runuser; do
    command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
python3 -I -c 'import sys; sys.exit(0 if (3, 10) <= sys.version_info[:2] <= (3, 13) else "Python 3.10 to 3.13 required")'

legacy=/opt/chmi-radar-data
root=/opt/chmi-radar
user=chmi-radar-deploy
if [[ ! -x "$legacy/.venv/bin/python" || ! -f "$legacy/serve.py" ||
      ! -f "$legacy/radar_data_fetching.py" || ! -f /etc/chmi-radar-data/config.ini ]]; then
    echo "Complete the initial installation in deploy/README.md first." >&2
    exit 1
fi
visudo -cf "$user.sudoers"
if ! id "$user" >/dev/null 2>&1; then
    useradd --system --user-group --home-dir "/var/lib/$user" --shell /usr/sbin/nologin "$user"
fi
[[ $(id -u "$user") != 0 && $(id -gn "$user") == "$user" ]]
install -d -o "$user" -g "$user" -m 0700 "/var/lib/$user"
install -d -o "$user" -g "$user" -m 0755 "$root"
# Until the first tested release is activated, both units still use the old install.
if [[ ! -L "$root/current" ]]; then
    runuser -u "$user" -- ln -sT "$legacy" "$root/current"
fi
install -d -m 0755 /usr/local/libexec
install -m 0755 deploy.sh "/usr/local/libexec/$user"
install -m 0440 "$user.sudoers" "/etc/sudoers.d/$user"
install -m 0644 "$user.service" "$user.timer" /etc/systemd/system/
for service in chmi-radar-api chmi-radar-fetcher; do
    directory="/etc/systemd/system/$service.service.d"
    install -d -m 0755 "$directory"
    install -m 0644 "$service-release.conf" "$directory/20-release.conf"
done
systemctl daemon-reload
systemctl enable chmi-radar-api.service chmi-radar-fetcher.service
echo "Run sudo systemctl start $user.service && sudo systemctl enable --now $user.timer"
