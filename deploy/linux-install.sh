#!/bin/sh
set -eu
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
[ "$(id -u)" -eq 0 ] || { echo "Run with sudo/root." >&2; exit 1; }
cd "$(dirname "$0")/.."
if [ -e /etc/systemd/system/chmi-radar-api.service.d/20-release.conf ]; then
    echo "Automatic deployment is installed. Use sudo systemctl start chmi-radar-deploy.service" >&2
    exit 1
fi
app=chmi-radar-data
root=/opt/$app
config=/etc/$app/config.ini
state=/var/lib/$app
python3 -c 'import sys; sys.exit(0 if (3, 10) <= sys.version_info[:2] <= (3, 13) else "Use Python 3.10 to 3.13 for the pinned packages.")'
[ "$#" -le 1 ] || { echo "Usage: $0 [VM_IPV4]" >&2; exit 1; }
vm_ip=${1:-}
if [ -n "$vm_ip" ]; then
    [ ! -e "$config" ] || { echo "Existing configuration. Omit the IP when upgrading." >&2; exit 1; }
    python3 -I - "$vm_ip" <<'PY'
import ipaddress
import json
import subprocess
import sys

address = ipaddress.IPv4Address(sys.argv[1])
interfaces = json.loads(subprocess.check_output(["ip", "-j", "-4", "addr", "show", "scope", "global"]))
if not any(info["local"] == str(address) for iface in interfaces for info in iface["addr_info"]):
    sys.exit("Specify a non-loopback IPv4 address assigned to this VM.")
PY
fi
for unit in chmi-radar-api.service chmi-radar-fetcher.service; do
    case "$(systemctl show "$unit" -p ActiveState --value)" in
        inactive|failed) ;;
        *) echo "Stop $unit before installing." >&2; exit 1 ;;
    esac
done
if ! getent passwd "$app" >/dev/null; then
    useradd --system --user-group --home-dir "$state" --shell /usr/sbin/nologin "$app"
fi
[ "$(id -u "$app")" -ne 0 ] || exit 1
if ! getent passwd chmi-radar-api >/dev/null; then
    useradd --system --gid "$app" --home-dir /nonexistent --shell /usr/sbin/nologin chmi-radar-api
fi
[ "$(id -u chmi-radar-api)" -ne 0 ] || exit 1
[ "$(id -u chmi-radar-api)" -ne "$(id -u "$app")" ] || exit 1
install -d -m 0755 -o root -g root "$root" "$root/backend"
install -d -m 0750 -o root -g "$app" "/etc/$app"
install -d -m 0750 -o "$app" -g "$app" "$state"
if [ ! -e "$config" ]; then
    install -m 0640 -o root -g "$app" config.example.ini "$config"
    if [ -n "$vm_ip" ]; then
        # Keep host-specific bindings and source permissions outside the checkout.
        dropins=/etc/systemd/system/chmi-radar-api.service.d
        install -d -m 0755 -o root -g root "$dropins"
        printf '[Service]\nIPAddressAllow=%s\n' "$vm_ip" > "$dropins/10-local-address.conf"
        sed -i -e "/^listen =/s/$/ $vm_ip:5000/" -e "/^allowed_clients =/s/$/ $vm_ip/" "$config"
    fi
fi
python3 -m venv "$root/.venv"
"$root/.venv/bin/python" -m pip install -r requirements.txt
"$root/.venv/bin/python" -m pip check
install -m 0644 config.py conversions.py radar_data_fetching.py temperature.py serve.py "$root/"
install -m 0644 backend/*.py "$root/backend/"
for folder in templates static static/ui static/assets; do
    install -d -m 0755 -o root -g root "$root/backend/$folder"
done
install -m 0644 backend/templates/browser.html "$root/backend/templates/"
install -m 0644 backend/static/*.js backend/static/*.css "$root/backend/static/"
install -m 0644 backend/static/ui/components.css "$root/backend/static/ui/"
install -m 0644 backend/static/assets/* "$root/backend/static/assets/"
install -m 0644 deploy/chmi-radar-api.service deploy/chmi-radar-fetcher.service /etc/systemd/system/
systemctl daemon-reload
echo "Installed. Review $config before starting the radar services."
