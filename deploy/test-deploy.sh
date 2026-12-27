#!/bin/bash
# Offline exercise of the updater. Only Git, the archive and symlink switches are real.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export PATH="$tmp/bin:$PATH"
mkdir -p "$tmp"/{bin,vm,legacy/.venv/bin,origin/backend/templates,origin/tests}
sed -e "s|/opt/chmi-radar-data|$tmp/legacy|g" -e "s|^cd /opt/chmi-radar$|cd $tmp/vm|" \
    -e "s|^repo=.*|repo=$tmp/origin|" deploy/deploy.sh > "$tmp/deploy.sh"
cp .gitattributes "$tmp/origin/"
cd "$tmp"
ln -s /bin/true legacy/.venv/bin/python
mkdir -p legacy/backend/templates
echo 'Original radar installation' > legacy/backend/templates/browser.html
ln -s "$tmp/legacy" vm/current
cat > bin/python3 <<'PYTHON'
#!/bin/bash
set -eu
[[ "$*" == "-m venv .venv" ]]
mkdir -p .venv/bin
ln -s "$(command -v test-python)" .venv/bin/python
PYTHON
cat > bin/test-python <<'PYTHON'
#!/bin/bash
if [[ "$*" == "-m unittest "* && -f tests/broken ]]; then exit 1; fi
PYTHON
cat > bin/sudo <<'SUDO'
#!/bin/bash
[[ "$*" == "-n /usr/bin/systemctl restart chmi-radar-api.service chmi-radar-fetcher.service" ]] || exit 1
readlink current >> restarts
SUDO
cat > bin/systemctl <<'SYSTEMCTL'
#!/bin/bash
[[ ! -f "current/tests/$3" ]]
SYSTEMCTL
cat > bin/curl <<'CURL'
#!/bin/bash
if [[ -f current/tests/bad-http ]]; then exit 1; fi
cat current/backend/templates/browser.html
CURL
ln -s /bin/true bin/sleep
chmod +x bin/{sudo,systemctl,curl,python3,test-python}
git init -q -b main origin
touch origin/{requirements.txt,serve.py,tests/ok}
echo '<span data-build="$Format:%h$"></span>' > origin/backend/templates/browser.html
commit() {
    git -C origin add .
    git -C origin -c user.name=Test -c user.email=test@example.org commit -qm "$1"
    revision=$(git -C origin rev-parse HEAD)
}
reject() {
    if bash deploy.sh; then echo "Unexpected deployment success" >&2; exit 1; fi
}

touch origin/tests/bad-http
commit first-failure
reject
[[ $(readlink vm/current) == "$tmp/legacy" && $(cat vm/failed) == "$revision" ]]
bash deploy.sh
[[ $(wc -l < vm/restarts) == 2 ]]
rm origin/tests/bad-http
commit first-good
bash deploy.sh
good=releases/$revision
[[ $(readlink vm/current) == "$good" && ! -e vm/failed ]]
bash deploy.sh
[[ $(wc -l < vm/restarts) == 3 ]]
touch origin/tests/broken
commit failed-tests
reject
[[ $(wc -l < vm/restarts) == 3 && $(readlink vm/current) == "$good" ]]
rm origin/tests/broken
for unit in chmi-radar-api.service chmi-radar-fetcher.service; do
    touch "origin/tests/$unit"
    commit "failed $unit"
    reject
    [[ $(readlink vm/current) == "$good" && ! -e vm/pending ]]
    rm "origin/tests/$unit"
done
echo "$good" > vm/pending
ln -sfn "$tmp/legacy" vm/current
bash deploy.sh
[[ $(readlink vm/current) == "$good" && ! -e vm/pending ]]
commit second-good
bash deploy.sh
[[ $(readlink vm/current) == "releases/$revision" && -d vm/$good ]]
[[ $(find vm/releases -mindepth 1 -maxdepth 1 -type d | wc -l) == 2 ]]
echo "Deployment checks passed"
