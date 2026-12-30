# Linux VM installation

The native systemd units run the fetcher as `chmi-radar-data` and the API as
`chmi-radar-api`. They share the `chmi-radar-data` group. The API has a
read-only view of the application and image data. First installation uses
a root-owned Python virtual environment under `/opt/chmi-radar-data`.

**Already running on the VM?** Go directly to [automatic deployment](#automatic-deployment).

## Install

On Debian or Ubuntu with Python 3.10–3.13, clone the public repository
and check which addresses belong to the VM.

```sh
sudo apt update
sudo apt install git python3 python3-venv ca-certificates curl iproute2 sudo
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

### TelcoSense output permissions

The API also reads [four existing output folders](../README.md#telcotemp-and-telcorain).
All authorized API clients and any applications proxying these routes can
read those PNGs. To disable a layer, leave its storage key explicitly empty
in `/etc/chmi-radar-data/config.ini` and restart `chmi-radar-api`.

The `chmi-radar-api` account needs search access on the parent directories,
read and search access on the output directories and read access on PNGs.
Keep ownership with each producer and ensure new files inherit read access.
Check the folders and fetch the newest image from each archive on the VM.

```bash
for folder in /mnt/data/telcotemp/outputs_{cml,meteo} /mnt/data/telcorain/outputs_{sum,web}; do
    sudo -u chmi-radar-api find "$folder" -type f -name '*.png' -readable -print -quit
done
for product in tempcz tempref rainsum raincz; do
    curl -sS -o /dev/null -w "$product %{http_code}\n" "http://127.0.0.1:5000/api/$product/latest"
done
```

Expect HTTP 200 for each populated archive. An empty archive returns 404.
A missing or inaccessible directory returns 503 on the first scan.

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

## Automatic deployment

Use the existing public Git checkout on the VM. Leave both services running
during setup. The VM needs outbound HTTPS access to GitHub and Python
package downloads. Public HTTPS requires no GitHub credentials or inbound
webhook. Only trusted changes should reach `main` because the running
fetcher can write the archive and read its own secrets.

```sh
cd ~/chmi-radar-data
git pull --ff-only
sudo bash deploy/install.sh
sudo systemctl start chmi-radar-deploy.service && sudo systemctl enable --now chmi-radar-deploy.timer
systemctl is-active chmi-radar-api chmi-radar-fetcher chmi-radar-deploy.timer
sudo journalctl -u chmi-radar-deploy.service -n 25 --no-pager
```

The startup check uses `http://127.0.0.1:5000/`. If you changed the local
port, set `Environment=RADAR_HEALTH_ADDRESS=127.0.0.1:PORT` in the
`[Service]` section of `sudo systemctl edit chmi-radar-deploy.service`
before the first start. Keep localhost authorized.

The installer adds `20-release.conf` drop-ins for both application units.
It preserves the installed configuration, client access rules, mount
settings, working directory and archive. The separate `chmi-radar-deploy`
account has a sudo rule limited to restarting the two application units
together. The updater runs without the fetcher's environment file.

The timer checks `main` about every minute. A new commit gets its own
virtual environment in `/opt/chmi-radar/releases/<commit>`. The updater
runs dependency checks and the test suite before atomically switching
`/opt/chmi-radar/current`. Both services restart briefly. The updater
checks that both stay active and that the browser returns the expected
build ID. Open the viewer and check the version in the footer.

The previous working release stays on disk. The first rollback target is
the original `/opt/chmi-radar-data` installation. A failed startup restores
the previous target and records the failed commit in `/opt/chmi-radar/failed`.
The next run recovers an interrupted switch before checking GitHub.
Build and test failures leave the active services alone.

For normal updates, push to `main`. Revert an unwanted release on `main`.
To retry a failed activation after correcting VM settings, remove
`/opt/chmi-radar/failed` and start `chmi-radar-deploy.service` again.
For changes to the updater, timer or deployment drop-ins, pull the checkout,
rerun `sudo bash deploy/install.sh` and restart the timer. The updater
does not install privileged scripts or systemd files from fetched releases.

```sh
systemctl list-timers chmi-radar-deploy.timer
readlink /opt/chmi-radar/current
sudo journalctl -u chmi-radar-deploy.service -n 50 --no-pager
```

To pause updates, run `sudo systemctl disable --now chmi-radar-deploy.timer`.
Allow any in-progress deployment to finish. The running release stays active.

## Manual upgrade without automatic deployment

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
