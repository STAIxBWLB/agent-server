#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: scripts/smoke-postgres-image.sh IMAGE" >&2
  exit 2
fi

image=$1
work=$(mktemp -d)
suffix=${work##*.}
network="asrv-pg-smoke-$suffix"
volume="asrv-data-smoke-$suffix"
app="asrv-smoke-$suffix"
db="asrv-pg-smoke-db-$suffix"
cleanup() {
  docker rm -f -v "$app" "$db" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
  rmdir "$work"
}
trap cleanup EXIT

docker network create --internal "$network" >/dev/null
docker volume create "$volume" >/dev/null
password=$(openssl rand -hex 32)
mount="type=volume,source=$volume,target=/data"
printf '%s\n' '{"storage":{"driver":"postgres","url":"postgres://asrv@asrv-postgres/asrv?sslmode=disable"}}' |
  docker run --rm -i --mount "$mount" --entrypoint sh "$image" -ec 'umask 077; cat >/data/config.json'
printf '%s\n' "$password" |
  docker run --rm -i --mount "$mount" --entrypoint sh "$image" -ec 'umask 077; cat >/data/pg-password'
docker run --rm --mount "$mount" "$image" token create --data-dir /data --out /data/token >/dev/null
docker run --rm --mount "$mount" "$image" token rotate --data-dir /data \
  --label fixture --machine-id fixture --out /data/machine-token >/dev/null
token=$(docker run --rm --mount "$mount" --entrypoint cat "$image" /data/machine-token)

docker run -d --name "$db" --network "$network" --network-alias asrv-postgres \
  -e POSTGRES_DB=asrv -e POSTGRES_USER=asrv -e "POSTGRES_PASSWORD=$password" \
  --tmpfs /var/lib/postgresql/data:rw,size=128m \
  pgvector/pgvector:pg17@sha256:b513c48566e4777cd3370451400000c78eda6a08131d68f4c31d4a76f27bd8fd >/dev/null
for _ in {1..30}; do
  if docker exec "$db" pg_isready -h 127.0.0.1 -U asrv -d asrv >/dev/null; then break; fi
  sleep 1
done
if ! docker exec "$db" pg_isready -h 127.0.0.1 -U asrv -d asrv >/dev/null; then
  docker logs "$db"
  exit 1
fi

docker run -d --name "$app" --network "$network" --mount "$mount" \
  --health-interval 2s --health-timeout 2s --health-retries 10 \
  -e ASRV_STORAGE_PASSWORD_FILE=/data/pg-password "$image" \
  serve --host 0.0.0.0 --data-dir /data --token-file /data/token >/dev/null
for _ in {1..30}; do
  if [[ "$(docker inspect --format '{{.State.Health.Status}}' "$app")" == healthy ]]; then break; fi
  sleep 1
done
if [[ "$(docker inspect --format '{{.State.Health.Status}}' "$app")" != healthy ]]; then
  docker inspect --format '{{json .State.Health}}' "$app"
  docker logs "$app"
  exit 1
fi
docker exec "$app" asrv --json health | jq -e '.ok and .storage == "postgres"' >/dev/null
docker exec "$app" test ! -e /data/server.db

# Send requests from the isolated database container without publishing asrv's port.
api() {
  local method=$1 route=$2 payload=${3:-}
  printf '%s %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %s\r\nConnection: close\r\n\r\n%s' \
    "$method" "$route" "$app" "$token" "${#payload}" "$payload" |
    docker exec -i "$db" bash -ec '
      exec 3<>"/dev/tcp/$1/8796"
      cat >&3
      read -r protocol status rest <&3
      if [[ "$status" != 200 ]]; then
        printf "Unexpected HTTP status: %s\n" "$status" >&2
        cat <&3 >&2
        exit 1
      fi
      while IFS= read -r header <&3 && [[ "$header" != $'\''\r'\'' ]]; do :; done
      cat <&3
    ' bash "$app"
}

body='PostgreSQL smoke fixture'
hash=$(printf %s "$body" | shasum -a 256 | cut -d ' ' -f 1)
bundle=$(jq -cn --arg body "$body" --arg hash "$hash" '{
    machineId:"fixture",vaultId:"fixture",streamRevision:1,
    items:[{stem:"example",body:$body,contentSha256:$hash,privacyTier:"standard"}]
}')
api POST /v1/ingest/vmem "$bundle" | jq -e '.uploaded == 1'
api POST /v1/search '{"query":"fixture","mode":"lexical","scope":"vmem","vaultId":"fixture"}' |
  jq -e --arg hash "$hash" '.hits | any(.stem == "example" and .contentSha256 == $hash)'
api GET /v1/status | jq -e '.storage == "postgres" and .machineCount == 1'
