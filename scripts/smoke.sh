#!/usr/bin/env bash
set -euo pipefail

BASE=${BASE:-http://localhost:8080}
RUN=$RANDOM
STAGES=(data auth tweets full)
STAGE=${1:-full}

level() {
  local i
  for i in "${!STAGES[@]}"; do
    [[ ${STAGES[$i]} == "$1" ]] && {
      echo "$i"; return
    }
  done
  echo "unknown stage $1: use one of ${STAGES[*]}" >&2
  exit 2
}
LEVEL=$(level "$STAGE")
at_least() { ((LEVEL >= $(level "$1"))); }

call() {
  local method=$1 path=$2 body=${3:-} auth=${4:-}
  curl -sS -X "$method" "$BASE$path" -H 'Content-Type: application/json' \
    ${auth:+-H "Authorization: Bearer $auth"} ${body:+-d "$body"} -w '\n%{http_code}'
}

expect() {
  local want=$1 out=$2 got
  got=$(tail -n1 <<<"$out")
  if [[ $got != "$want" ]]; then
    echo "FAIL: want $want, got $got: $(head -n1 <<<"$out")" >&2
    exit 1
  fi
  head -n1 <<<"$out"
}

body() {
  local out
  out=$(call "$@")
  echo "${out%%$'\n'*}"
}

field() { sed -E "s/.*\"$1\":\"?([^\",}]+)\"?.*/\1/"; }

eventually() {
  local desc=$1; shift
  for _ in $(seq 1 30); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  echo "FAIL: $desc" >&2
  exit 1
}

signup() {
  expect 201 "$(call POST /v1/auth/signup "{\"handle\":\"$1\",\"password\":\"password123\"}")"
}

echo "== data"
kubectl -n chirp exec statefulset/postgres -- pg_isready -q
kubectl -n chirp exec statefulset/postgres-replica -- pg_isready -q
kubectl -n chirp exec statefulset/redis -- redis-cli cluster info | grep -q 'cluster_state:ok'
echo "postgres primary, replica, and redis cluster answer: ok"
at_least auth || {
  echo "stage $STAGE: pass"; exit 0
}

echo "== auth"
alice_json=$(signup "alice_$RUN")
alice=$(field access_token <<<"$alice_json")
alice_id=$(field user_id <<<"$alice_json")
refresh=$(field refresh_token <<<"$alice_json")
bob=$(field access_token <<<"$(signup "bob_$RUN")")

expect 200 "$(call GET /v1/me '' "$alice")" >/dev/null
expect 200 "$(call POST /v1/auth/refresh "{\"refresh_token\":\"$refresh\"}")" >/dev/null
expect 401 "$(call POST /v1/auth/refresh "{\"refresh_token\":\"$refresh\"}")" >/dev/null
expect 401 "$(call GET /v1/timeline/home)" >/dev/null
echo "signup, login, refresh rotation, reuse detection: ok"

echo "== graph"
expect 200 "$(call GET "/v1/users/alice_$RUN" '' "$bob")" >/dev/null
expect 204 "$(call POST "/v1/users/$alice_id/follow" '' "$bob")" >/dev/null
followers=$(expect 200 "$(call GET "/v1/users/$alice_id/followers" '' "$bob")")
grep -q "bob_$RUN" <<<"$followers"
echo "follow, followers list: ok"
at_least tweets || {
  echo "stage $STAGE: pass"; exit 0
}

echo "== write path"
tweet=$(expect 201 "$(call POST /v1/tweets '{"text":"hello from smoke"}' "$alice")")
tweet_id=$(field id <<<"$tweet")
in_home() { grep -q "$tweet_id" <<<"$(body GET /v1/timeline/home '' "$bob")"; }
if at_least full; then
  eventually "tweet $tweet_id never reached bob's home timeline" in_home
  echo "tweet fanned out to follower: ok"
fi

expect 200 "$(call PATCH /v1/users/me '{"display_name":"Alice","bio":"keep-me"}' "$alice")" >/dev/null
patched=$(expect 200 "$(call PATCH /v1/users/me '{"display_name":"Alice A"}' "$alice")")
grep -q '"bio":"keep-me"' <<<"$patched"
echo "partial profile update keeps omitted fields: ok"

expect 204 "$(call POST "/v1/tweets/$tweet_id/like" '' "$bob")" >/dev/null
liked() { grep -q '"like_count":1' <<<"$(body GET "/v1/tweets/$tweet_id" '' "$bob")"; }
eventually "like_count never reached 1" liked
expect 201 "$(call POST "/v1/tweets/$tweet_id/retweet" '' "$bob")" >/dev/null
expect 409 "$(call POST "/v1/tweets/$tweet_id/retweet" '' "$bob")" >/dev/null
echo "tweet, like, retweet, duplicate retweet: ok"

if at_least full; then
  user_tl=$(expect 200 "$(call GET "/v1/timeline/users/$alice_id" '' "$bob")")
  grep -q '"handle":"alice_'"$RUN"'"' <<<"$user_tl"
  echo "user timeline with hydrated author: ok"
fi

echo "== delete"
expect 404 "$(call DELETE "/v1/tweets/$tweet_id" '' "$bob")" >/dev/null
expect 204 "$(call DELETE "/v1/tweets/$tweet_id" '' "$alice")" >/dev/null
gone() { ! grep -q "\"id\":\"$tweet_id\"" <<<"$(body GET /v1/timeline/home '' "$bob")"; }
if at_least full; then
  eventually "deleted tweet still in bob's home timeline" gone
fi
expect 404 "$(call GET "/v1/tweets/$tweet_id" '' "$bob")" >/dev/null
expect 404 "$(call POST "/v1/tweets/$tweet_id/like" '' "$bob")" >/dev/null
echo "only author can delete, deleted tweet hidden: ok"

echo "== unfollow"
expect 204 "$(call DELETE "/v1/users/$alice_id/follow" '' "$bob")" >/dev/null
echo "ok"
echo "stage $STAGE: pass"
