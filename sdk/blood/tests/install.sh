#!/usr/bin/env bash
# Installs the client like the README says, from the last commit, into a new project outside the
# repository. Builds the program of the README there and runs it against a server. Then the same with a
# handler that never returns, which only a second signal ends.
# Usage: bash sdk/blood/tests/install.sh ./systole
set -euo pipefail
systole=$(realpath "$1")
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
dir=$(mktemp -d)
server= worker=
trap 'kill -9 $server $worker 2>/dev/null || true; rm -rf "$dir"' EXIT

# The first two examples: the package file and the program.
mkdir "$dir/mail" && cd "$dir/mail"
awk '/^```blood$/ { n++; on = 1; next } /^```$/ { on = 0 } on { print > (n == 1 ? "package.blood" : n == 2 ? "main.blood" : "/dev/null") }' "$repo/sdk/blood/README.md"
add() { blood pkg add "file://$repo" --rev "$(git -C "$repo" rev-parse HEAD)" --name systole --path sdk/blood "$@"; }
caps=$(sed -n 's/^blood pkg add .* --caps //p' "$repo/sdk/blood/README.md")

# Without any rights it is refused, and what that prints is what the README says.
mv package.blood granted.blood
sed '/^    grants:/,/^    ]/d' granted.blood > package.blood
status=0
add > refused.txt 2>&1 || status=$?
cat refused.txt
[[ $status == 3 ]]
grep -q -- "--caps $caps\$" refused.txt
diff <(grep -o 'Grant {.*' granted.blood) <(grep -o 'Grant {.*' refused.txt)
rm refused.txt
mv granted.blood package.blood

add --caps "$caps"
cat package.blood
blood build mail.main -o mail

export SYSTOLE_TOKEN=test-token SYSTOLE_URL="http://127.0.0.1:${PORT:-27717}"
"$systole" serve --addr "${SYSTOLE_URL#http://}" --data "$dir/systole.db" > "$dir/server.log" 2>&1 &
server=$!
api() { curl -fsS --retry 20 --retry-connrefused --retry-delay 1 -H "Authorization: Bearer $SYSTOLE_TOKEN" "$SYSTOLE_URL$1"; }
api /v1/queues > /dev/null
./mail work 2> "$dir/worker.log" &
worker=$!
id=$(./mail add ada@example.com)
for _ in $(seq 100); do
  job=$(api "/v1/jobs/$id")
  [[ $job == *'"state":"completed"'* ]] && break
  sleep 0.1
done
echo "$job"
[[ $job == *'"result":{"message_id":"message-to-ada@example.com"}'* ]]
kill -TERM $worker
wait $worker
worker=
test ! -s "$dir/worker.log"
echo "Installed, built, ran a job and stopped"

sed 's|{ "message-to-$to" }|{ loop { if to == "nobody" { break to.clone() } } }|' main.blood > stuck.blood
cmp -s main.blood stuck.blood && exit 1
mv stuck.blood main.blood
blood build mail.main -o stuck
# $1: seconds between the two signals.
kill_twice() {
  ./stuck work 2> "$dir/worker.log" &
  worker=$!
  id=$(./stuck add ada@example.com)
  for _ in $(seq 100); do
    [[ $(api "/v1/jobs/$id") == *'"state":"active"'* ]] && break
    sleep 0.1
  done
  kill -TERM $worker
  sleep "$1"
  kill -0 $worker # It waits for the handler.
  kill -TERM $worker
  for _ in $(seq 50); do
    kill -0 $worker 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 $worker 2>/dev/null; then echo "It ignores the second signal"; exit 1; fi
  status=0
  wait $worker || status=$?
  worker=
  [[ $status == 143 ]] # Killed by SIGTERM.
}
kill_twice 2
# A second signal that comes at once counts too.
for _ in 1 2 3 4 5; do kill_twice 0.05; done
echo "A second signal ended a worker with a handler that never returns"
