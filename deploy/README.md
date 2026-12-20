# Linux VM installation

The native systemd units run the fetcher as `chmi-radar-data` and the API as
`chmi-radar-api`. They share the `chmi-radar-data` group. The API has a
read-only view of the application and image data. Both use a root-owned
Python virtual environment under `/opt/chmi-radar-data`.

## Install

On Debian or Ubuntu with Python 3.10–3.13, clone the public repository
and check which addresses belong to the VM.

```sh
sudo apt update
sudo apt install git python3 python3-venv ca-certificates curl iproute2
git clone https://github.com/TelcoSense/chmi-radar-data.git
cd chmi-radar-data
ip -brief -4 address
```

For the first install, enter the VM's own IPv4 address at the prompt to
listen on it and localhost, both on port 5000. Press Enter for localhost only.
The installer checks that the address belongs to the VM and saves it in
the installed config and a systemd drop-in outside Git.

```sh
read -r -p 'Optional VM IPv4 address: ' vm_ip
sudo sh deploy/linux-install.sh "$vm_ip"
sudoedit /etc/chmi-radar-data/config.ini
```

The installer leaves both services stopped. It copies `config.example.ini`
on first install and preserves existing settings on upgrades. Both units
use `CHMI_CONFIG` to locate the file. Keep secrets out of this shared file.
If using Discord notifications, put `DISCORD_WEBHOOK_URL=...` in the
optional root-owned file `/etc/chmi-radar-data/fetcher.env` with mode 0600.
Only the fetcher unit loads it.

## Prepare the shared disk

The supplied VM configuration expects the following storage layout.

```ini
[storage]
hdf_root = /mnt/data/radar/raw
png_root = /mnt/data/radar/images
required_mount = /mnt/data
```

Set `required_mount` to the actual mount point. Both services check it at
startup and the fetcher rechecks before each feed. Leave it empty for local
storage. This check uses Python's `Path.is_mount()` and may not recognize
same-filesystem bind mounts. Configure the VM to mount the disk on boot.

After installation, verify the expected disk and give the service accounts
access to just the radar directories. Run these commands on the VM. They
leave other applications on the shared disk untouched.

```sh
findmnt --mountpoint /mnt/data
mountpoint -q /mnt/data && (
    set -e
    sudo install -d -o root -g chmi-radar-data -m 0750 /mnt/data/radar
    sudo install -d -o chmi-radar-data -g chmi-radar-data -m 0700 /mnt/data/radar/raw
    sudo install -d -o chmi-radar-data -g chmi-radar-data -m 0750 /mnt/data/radar/images
    sudo -u chmi-radar-data test -w /mnt/data/radar/raw
    sudo -u chmi-radar-data test -w /mnt/data/radar/images
    sudo -u chmi-radar-api test -r /mnt/data/radar/images
    sudo -u chmi-radar-api test ! -w /mnt/data/radar/images
    sudo -u chmi-radar-api test ! -r /mnt/data/radar/raw
)
```

The fetcher creates product, month and day directories under the selected
roots, e.g. `raw/maxz/2026-12/20/*.hdf` and `images/maxz_png/2026-12/20/*.png`.
Pre-existing PNGs must be readable by the shared group, with search permission
on all parent directories. The first run may download thousands of files.
Raw files and PNGs are kept indefinitely. Monitor shared disk space.

The fetcher also needs HTTPS access to `data-provider.chmi.cz` for the
temperature overlays. It creates `temperature_png/YYYY-MM/DD/` under
`png_root`. Existing VM installations need no extra directory permissions,
configuration changes or services.

## Check the network and start

Port 5000 must be free on the configured addresses. To change the VM's
address later, update `listen` and `allowed_clients` under `[api]` in the
installed config and `IPAddressAllow` in
`/etc/systemd/system/chmi-radar-api.service.d/10-local-address.conf`.
Run `sudo systemctl daemon-reload` and restart the API after editing.

Only direct requests from the VM are allowed. The application checks the
connection's peer address and ignores forwarded client addresses. The API
unit also sets `IPAddressDeny=any` and `IPAddressAllow` for local addresses.
Keep port 5000 closed to external clients at the firewall. The application
check remains active if the host lacks systemd IP filtering support.

Any process on the VM can read the API. Do not expose it through port
forwarding or a local reverse proxy, which can make remote clients appear
local. The API uses plain HTTP without user authentication. To allow other
trusted clients later, update both `allowed_clients` and the unit's
`IPAddressAllow` via a systemd drop-in, then review the firewall. Never
publish port 5000 to the Internet.

```sh
ip -brief address
ss -ltn 'sport = :5000'
sudo systemctl enable --now chmi-radar-fetcher.service chmi-radar-api.service
sudo journalctl -u chmi-radar-fetcher -u chmi-radar-api -n 40 --no-pager
ss -ltn 'sport = :5000'
```

The API also serves the image browser at `/` on port 5000. No second
service is needed. Open the root page on an authorized machine and use
**Latest** to check the latest frame of each product.
The map is enabled by default and loads [standard OpenStreetMap tiles](https://operations.osmfoundation.org/policies/tiles/)
over HTTPS from the viewing browser. Only the browser needs outbound tile access.
The viewer still works if that connection is unavailable.

Once the fetcher creates the image directories, check the listeners in
the same shell on the VM. An empty list is normal until that interval is processed.

```sh
start=$(date -u -d '1 hour ago' +%FT%TZ)
end=$(date -u +%FT%TZ)
for host in localhost "${vm_ip:-}"; do
    [ -n "$host" ] || continue
    curl --noproxy '*' -fsS "http://$host:5000/api/maxz/list?start=$start&end=$end"
done
```

Check from a separate machine that access to the VM's port 5000 is blocked.
An HTTP 403 means the application denied access but the network still permits
connections. A successful response from another machine is unexpected.
Stop the API and review routing, proxy and firewall settings if this happens.

## Upgrade

From the existing checkout, pull the new version, stop both services before
replacing installed files, then reinstall and restart. The installer copies
the browser files and preserves the installed configuration and systemd
drop-ins. Omit the IP address on upgrades.

On startup the fetcher adds the estimated median temperature to existing
unscored filenames in the dated `temperature_png` directories. This renames
files in place and preserves the original PNG contents. Existing HTTP links
keep working. Scripts reading the disk directly should accept the new
`temperature_YYYYMMDDHHMMSS_<median>.png` names.

```sh
git pull --ff-only
sudo systemctl stop chmi-radar-fetcher chmi-radar-api
sudo sh deploy/linux-install.sh
sudo systemctl start chmi-radar-fetcher chmi-radar-api
systemctl is-active chmi-radar-fetcher chmi-radar-api
```

Check the **Temperature** tab at `http://localhost:5000/` or run the
following on the VM. The list can be empty until the first PNG arrives.

```sh
curl --noproxy '*' -fsS 'http://127.0.0.1:5000/api/temperature/list?day=latest'
```
