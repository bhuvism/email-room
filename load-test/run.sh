#!/usr/bin/env bash
# Load test of email-reader and attachment-reader on this machine. See README.md.
#   RATE=500 SECONDS_LONG=60 MAILBOXES=50 load-test/run.sh
#   BREAK=attachment-reader load-test/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."

: "${RATE:=100}" "${SECONDS_LONG:=45}" "${MAILBOXES:=50}" "${FILE_KB:=2000}" "${CONNECTION_LIMIT:=15}"
: "${BREAK:=}" "${BREAK_AFTER:=15}" "${DOWN_SECONDS:=15}"      # what fails, when, and for how long
case $BREAK in "") ;; email-reader | attachment-reader | mongo | redis | mail | storage) : "${CATCH_UP_SECONDS:=300}" ;;
  *) echo "BREAK must be email-reader, attachment-reader, mongo, redis, mail or storage" >&2; exit 2 ;; esac
: "${CATCH_UP_SECONDS:=60}"                                  # how long to wait after the last email
: "${LOGIN_MS:=800}" "${COMMAND_MS:=200}" "${UPLOAD_MS:=300}" # how slow the mail server and R2 are
: "${MAX_PROCESSORS:=16}" "${MAX_CONCURRENT:=40}" "${STORE_AT_ONCE:=60}" "${CPUS:=0.25}" "${MEMORY_MB:=500}" # as in cloudflare/
: "${NAME:=emailroom-load}"                                  # another name lets two tests run at once

work=$(mktemp -d)
parts=(email-reader attachment-reader world redis mongo)
cleanup() {
  for p in "${parts[@]}"; do docker rm -f -v "$NAME-$p" >/dev/null 2>&1 || true; done
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "${work:?}"
}
trap cleanup EXIT

export CGO_ENABLED=0 GOOS=linux
go build -o "$work/" ./cmd/email-reader ./cmd/attachment-reader ./load-test/world

docker network create "$NAME" >/dev/null
start() { local p=$1; shift; docker run -d --name "$NAME-$p" --network "$NAME" --network-alias "$p" "$@" >/dev/null; }
start mongo -v "$PWD/dev/mongo-init.js:/docker-entrypoint-initdb.d/init.js:ro" mongo:7
start redis redis:7-alpine
# Only the final start of MongoDB listens on the network, after mongo-init.js has run.
for _ in $(seq 60); do docker exec "$NAME-mongo" mongosh --quiet --host mongo --eval 1 >/dev/null 2>&1 && break; sleep 0.5; done

shared=(-v "$work:/work" -e MONGO_URI=mongodb://mongo:27017 -e MONGO_DB_NAME=emailroom)
start world --network-alias imap.gmail.com "${shared[@]}" -e CERTIFICATE=/work/ca.pem \
  -e RATE="$RATE" -e SECONDS="$SECONDS_LONG" -e MAILBOXES="$MAILBOXES" -e FILE_KB="$FILE_KB" \
  -e CONNECTION_LIMIT="$CONNECTION_LIMIT" -e CATCH_UP_SECONDS="$CATCH_UP_SECONDS" -e STORE_AT_ONCE="$STORE_AT_ONCE" \
  -e LOGIN_MS="$LOGIN_MS" -e COMMAND_MS="$COMMAND_MS" -e UPLOAD_MS="$UPLOAD_MS" redis:7-alpine /work/world
for _ in $(seq 60); do [ -s "$work/ca.pem" ] && break; sleep 0.5; done

# The same size as on Cloudflare. redis:7-alpine is only a small Linux to run the program in.
service=("${shared[@]}" --memory "${MEMORY_MB}m" --cpus "$CPUS" -e GOMEMLIMIT="$((MEMORY_MB * 3 / 4))MiB" -e MONGO_MAX_POOL_SIZE=16
  -e SSL_CERT_FILE=/work/ca.pem -e ENV=production -e REDIS_URL=redis://redis:6379
  -e AWS_REGION=auto -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test)
start attachment-reader "${service[@]}" -e PORT=8081 -e MAX_CONCURRENT="$MAX_CONCURRENT" -e ATTACHMENT_BYTE_BUDGET_MB=128 \
  -e S3_BUCKET=attachments -e S3_ENDPOINT=http://world:9000 redis:7-alpine /work/attachment-reader
start email-reader "${service[@]}" -e PORT=8080 -e HANDOFF_URL=http://world/ -e MAX_WORKERS=10000 \
  -e MAX_PROCESSORS="$MAX_PROCESSORS" redis:7-alpine /work/email-reader

# Services are killed without a warning; the databases stop answering, but keep their data.
break_it() {
  until docker logs "$NAME-world" 2>&1 | grep -q sending; do sleep 0.5; done
  sleep "$BREAK_AFTER"
  tell() { docker exec "$NAME-world" wget -qO- "http://localhost/$1" >/dev/null; }
  tell "broken?what=$BREAK"
  case $BREAK in *-reader) docker kill "$NAME-$BREAK" ;; mongo | redis) docker pause "$NAME-$BREAK" ;; esac >/dev/null
  sleep "$DOWN_SECONDS"
  case $BREAK in *-reader) docker start "$NAME-$BREAK" ;; mongo | redis) docker unpause "$NAME-$BREAK" ;; esac >/dev/null
  tell back
}
if [ -n "$BREAK" ]; then break_it & fi

result=$(timeout $((SECONDS_LONG + CATCH_UP_SECONDS + 90)) docker wait "$NAME-world" || echo 1)
echo "== $RATE emails a minute, $MAILBOXES mailbox(es), $FILE_KB KB files; reading $MAX_PROCESSORS, storing $MAX_CONCURRENT, in the workflow $STORE_AT_ONCE at once"
docker logs "$NAME-world" 2>&1 | tail -n +1
for p in email-reader attachment-reader; do
  docker exec "$NAME-$p" sh -c 'echo "'$p': memory at most $(($(cat /sys/fs/cgroup/memory.peak) >> 20)) of '$MEMORY_MB' MB, '$CPUS' processors, $(awk "/^usage_usec/{u=\$2}/^nr_periods/{p=\$2}/^nr_throttled/{t=\$2}END{printf \"%.0f s used, held back %d%% of the time\", u/1e6, p?100*t/p:0}" /sys/fs/cgroup/cpu.stat)"' || true
done
if [ -n "${LOGS:-}" ]; then mkdir -p "$LOGS"; for p in email-reader attachment-reader; do docker logs "$NAME-$p" >"$LOGS/$NAME-$p.log" 2>&1; done; fi
exit "$result"
