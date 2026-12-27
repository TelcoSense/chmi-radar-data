#!/bin/bash
set -euo pipefail
umask 022
cd /opt/chmi-radar

# systemd serializes timer and manual starts. Only the two restarts need sudo.
repo=https://github.com/TelcoSense/chmi-radar-data.git
export GIT_TERMINAL_PROMPT=0 PIP_DISABLE_PIP_VERSION_CHECK=1 MPLBACKEND=Agg
address=${RADAR_HEALTH_ADDRESS:-127.0.0.1:5000}

activate() {
    [[ "$1" == /opt/chmi-radar-data || "$1" =~ ^releases/[0-9a-f]{40}$ ]] || return 1
    [[ -x "$1/.venv/bin/python" ]] || return 1
    ln -sfnT "$1" current.new || return 1
    mv -Tf current.new current || return 1
    sudo -n /usr/bin/systemctl restart chmi-radar-api.service chmi-radar-fetcher.service
}

healthy() {
    local attempt page successes=0
    for attempt in {1..20}; do
        if systemctl is-active --quiet chmi-radar-api.service &&
           systemctl is-active --quiet chmi-radar-fetcher.service &&
           page=$(curl -q --noproxy '*' -fs --max-time 2 "http://$address/") &&
           [[ -z "$1" || "$page" == *"data-build=\"$1\""* ]]; then
            # Give the fetcher time to import its dependencies and check the mount.
            (( ++successes >= 4 )) && return 0
        else
            successes=0
        fi
        sleep 1
    done
    return 1
}

rollback() {
    local previous
    previous=$(cat pending)
    echo "Restoring $previous" >&2
    activate "$previous"
    healthy "" || { echo "Rollback health check failed" >&2; exit 1; }
    rm -f pending
}

# A stopped service or reboot may have interrupted a switch.
if [[ -f pending ]]; then rollback; fi
if [[ ! -d repository ]]; then git init --quiet --bare repository; fi
git -C repository fetch --quiet --no-tags "$repo" '+refs/heads/main:refs/remotes/origin/main'
commit=$(git -C repository rev-parse --verify 'refs/remotes/origin/main^{commit}')
[[ "$commit" =~ ^[0-9a-f]{40}$ ]]
release=releases/$commit
previous=$(readlink current)
if [[ "$previous" == "$release" ]]; then exit 0; fi
if [[ -f failed && $(cat failed) == "$commit" ]]; then
    echo "Skipping failed release $commit until main changes or /opt/chmi-radar/failed is removed"
    exit 0
fi

echo "Preparing $commit"
mkdir -p releases
if [[ -d "$release" ]]; then rm -rf -- "$release"; fi
mkdir "$release"
git -C repository archive "$commit" '*.py' backend requirements.txt tests | tar -x -C "$release"
build=$(git -C repository rev-parse --short "$commit")
(
    cd "$release"
    grep -Fq "data-build=\"$build\"" backend/templates/browser.html
    python3 -m venv .venv
    .venv/bin/python -m pip install --quiet -r requirements.txt
    .venv/bin/python -m pip check
    .venv/bin/python -c 'import serve, radar_data_fetching'
    .venv/bin/python -m unittest discover -s tests -v
)

echo "$previous" > pending.new
mv -T pending.new pending
if ! activate "$release" || ! healthy "$build"; then
    echo "$commit" > failed
    rollback
    exit 1
fi
rm -f pending failed
echo "Deployed $commit"

# Preserve the previous working release and the original manual install.
for old in releases/*; do
    if [[ "$old" =~ ^releases/[0-9a-f]{40}$ && "$old" != "$release" && "$old" != "$previous" ]]; then
        rm -rf -- "$old"
    fi
done
