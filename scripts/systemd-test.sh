#!/usr/bin/env bash
# Installs packaging/systemd/* the way docs/recipes/systemd.md says and checks
# that the server and a mount work as real system services. It changes the
# machine (a user, files in /etc, /srv and /usr/local/bin) and needs sudo: meant
# for a throwaway CI runner.
#
#   scripts/systemd-test.sh <gmountie-binary>
set -euo pipefail

[ -n "${CI:-}" ] || { echo "refusing to run outside CI: this installs system services" >&2; exit 1; }
bin=$1
units=$(cd "$(dirname "$0")/../packaging/systemd" && pwd)
config=/etc/gmountie/server.yaml
password=systemd-test-password

fail() {
  echo "FAIL: $*" >&2
  sudo systemctl --no-pager status gmountie gmountie-mount@shared >&2 || true
  sudo journalctl --no-pager -n 60 -u gmountie -u gmountie-mount@shared >&2 || true
  exit 1
}
wait_for() { # <what> <command...>
  local what=$1
  shift
  for _ in $(seq 60); do "$@" >/dev/null 2>&1 && return; sleep 0.5; done
  fail "timed out waiting for $what"
}

echo "== server, as in the recipe"
sudo install -m 755 "$bin" /usr/local/bin/gmountie
sudo useradd --system --no-create-home --shell /usr/sbin/nologin gmountie
sudo install -d -m 750 -g gmountie /etc/gmountie
sudo install -d -o gmountie -g gmountie /srv/shared
hash=$(printf '%s\n%s\n' "$password" "$password" | gmountie genpass 2>/dev/null | grep -o '\$argon2id\$[^ "]*')
sudo tee "$config" >/dev/null <<YAML
server:
  address: 0.0.0.0
  port: 9449
auth:
  type: basic
  users:
    - username: admin
      password_hash: $hash
      volumes: ["*"]
volumes:
  - name: shared
    path: /srv/shared
YAML
sudo chown root:gmountie "$config"
sudo chmod 640 "$config"
sudo install -m 644 "$units/gmountie.service" /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/gmountie.service || fail "the server unit has mistakes"
sudo systemctl daemon-reload
sudo systemctl enable --now gmountie
wait_for "the server" curl -fsS http://127.0.0.1:9090/readyz

echo "== mount, as in the recipe"
# User= names the person who needs the files: here, the one running this.
sed "s/^User=alice$/User=$(id -un)/" "$units/gmountie-mount@.service" |
  sudo tee /etc/systemd/system/gmountie-mount@.service >/dev/null
sed -e 's/^SERVER=.*/SERVER=admin@127.0.0.1:9449/' -e "s/^GMOUNTIE_AUTH_PASSWORD=.*/GMOUNTIE_AUTH_PASSWORD=$password/" \
  "$units/gmountie.env.example" | sudo install -m 600 /dev/stdin /etc/gmountie/shared.env
sudo install -d -o "$(id -un)" /mnt/shared
sudo systemctl daemon-reload
sudo systemctl enable --now gmountie-mount@shared.service
wait_for "the mount" mountpoint -q /mnt/shared
echo hello > /mnt/shared/file
[ "$(sudo cat /srv/shared/file)" = hello ] || fail "the write did not reach the server"
[ "$(sudo stat -c %U /srv/shared/file)" = gmountie ] || fail "the file does not belong to the server's user"

echo "== reload"
sudo gmountie user add alice --volumes shared -c "$config" <<<"$password"$'\n'"$password" >/dev/null
sudo systemctl reload gmountie || fail "a reload with a valid config failed"
wait_for "the new user" env GMOUNTIE_AUTH_PASSWORD="$password" gmountie ls alice@127.0.0.1:9449
sudo cp -p "$config" "$config.good"
echo "volums: []" | sudo tee -a "$config" >/dev/null
if sudo systemctl reload gmountie; then fail "a reload with a broken config succeeded"; fi
systemctl is-active --quiet gmountie || fail "a failed reload stopped the server"
sudo mv "$config.good" "$config"
# Taking access away must work even while a disk is missing.
sudo mv /srv/shared /srv/away
sudo gmountie user remove alice -c "$config" >/dev/null
sudo systemctl reload gmountie || fail "a reload while a volume's folder is missing failed"
sudo mv /srv/away /srv/shared
wait_for "the removed user to be refused" sh -c "! GMOUNTIE_AUTH_PASSWORD='$password' gmountie ls alice@127.0.0.1:9449"
echo more >> /mnt/shared/file || fail "the mount did not survive the reloads"

echo "== restarts"
sudo systemctl restart gmountie
echo again >> /mnt/shared/file || fail "the mount did not survive a server restart"
[ "$(sudo wc -l < /srv/shared/file)" = 3 ] || fail "lines are missing after the restart"
sudo systemctl kill -s KILL gmountie-mount@shared
sleep 1
wait_for "the mount after a crash" sh -c 'mountpoint -q /mnt/shared && grep -q again /mnt/shared/file'

echo "== a container uses the mount (docs/recipes/mount-in-containers.md)"
echo user_allow_other | sudo tee -a /etc/fuse.conf >/dev/null
echo GMOUNTIE_FUSE_ALLOW_OTHER=true | sudo tee -a /etc/gmountie/shared.env >/dev/null
sudo systemctl restart gmountie-mount@shared
wait_for "the mount with allow_other" mountpoint -q /mnt/shared
docker run -d --name mount-user --user "$(id -u):$(id -g)" -v /mnt:/data:rslave alpine sleep 600 >/dev/null
trap 'docker rm -f mount-user >/dev/null' EXIT
docker exec mount-user sh -c 'grep -q again /data/shared/file && echo container >> /data/shared/file' ||
  fail "the container cannot use the mount"
sudo systemctl restart gmountie-mount@shared
wait_for "the container to see the new mount" docker exec mount-user grep -q container /data/shared/file

echo "== stop"
sudo systemctl stop gmountie-mount@shared
if mountpoint -q /mnt/shared; then fail "stopping the unit left the folder mounted"; fi
sudo systemctl stop gmountie
[ "$(systemctl show -p Result --value gmountie)" = success ] || fail "the server did not stop cleanly"
echo "systemd units OK"
