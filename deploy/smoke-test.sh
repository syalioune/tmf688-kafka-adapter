#!/usr/bin/env bash
# End-to-end test against the compose stack: publish -> filter -> webhook delivery -> read back -> clean up.
#   docker compose -f deploy/docker-compose.yml up -d --build && deploy/smoke-test.sh
# Without authentication (docker-compose.no-auth.yml up): AUTH=false deploy/smoke-test.sh
# Requires bash, curl, jq and docker compose.
set -euo pipefail

ADAPTER=${ADAPTER:-http://localhost:8080}
API=$ADAPTER/tmf-api/event/v4
COMPOSE="docker compose -f $(dirname "$0")/docker-compose.yml"
RUN="smoke-$(date +%s)"

fail() { echo "FAIL: $*" >&2; exit 1; }

# retry <attempts> <command...>: one attempt every 2 seconds
retry() {
    local attempts=$1
    shift
    for _ in $(seq "$attempts"); do
        "$@" && return 0
        sleep 2
    done
    return 1
}

AUTH=${AUTH:-true}
TOKEN_URL=${TOKEN_URL:-http://localhost:8180/realms/tmf688/protocol/openid-connect/token}
AUTHZ=()

# token <client>: client credentials grant with the demo secrets of deploy/keycloak/tmf688-realm.json
token() {
    curl -fsS "$TOKEN_URL" -d grant_type=client_credentials -d "client_id=$1" -d "client_secret=$1-secret" \
        | jq -r .access_token
}

# curl with the admin token unless AUTH=false
acurl() { curl ${AUTHZ[@]+"${AUTHZ[@]}"} "$@"; }

status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

ready() { curl -fsS "$ADAPTER/actuator/health/readiness" >/dev/null 2>&1; }

# Reads the whole log before matching, so that grep never closes the pipe early under pipefail.
delivered() { [[ "$($COMPOSE logs --no-log-prefix listener)" == *"$1"* ]]; }

post() { acurl -fsS -X POST "$1" -H 'Content-Type: application/json' -d "$2"; }

publish() { # <id> <eventType> <domain>
    post "$API/topic/$TOPIC/event" \
        "{\"id\":\"$1\",\"eventType\":\"$2\",\"domain\":\"$3\",\"correlationId\":\"$RUN\",\"event\":{}}" >/dev/null
}

hub_running() { [[ "$(acurl -fsS "$API/topic/$TOPIC/hub/$HUB" | jq -r .status)" == RUNNING ]]; }

# A new hub starts at the latest offset, so probe until its consumer has joined.
probe() { publish "$RUN-probe-$RANDOM" KeepEvent Commercial && delivered "$RUN-probe-"; }

echo "waiting for the adapter"
retry 90 ready || fail "adapter is not ready"

if [[ $AUTH == true ]]; then
    AUTHZ=(-H "Authorization: Bearer $(token tmf688-admin)")
    reader=$(token tmf688-reader)
    [[ "$(status "$API/topic")" == 401 ]] || fail "anonymous request was not rejected"
    [[ "$(status "$API/topic" -H "Authorization: Bearer $reader")" == 200 ]] || fail "reader cannot list topics"
    [[ "$(status -X POST "$API/topic" -H "Authorization: Bearer $reader" \
        -H 'Content-Type: application/json' -d '{"name":"nope"}')" == 403 ]] || fail "reader could create a topic"
    echo "authentication and authorisation ok"
fi

TOPIC=$(post "$API/topic" "{\"name\":\"$RUN\"}" | jq -r .id)
HUB=$(post "$API/topic/$TOPIC/hub" \
    '{"callback":"http://listener:8080/listener","query":"eventType=KeepEvent&domain!=Internal"}' | jq -r .id)

echo "waiting for hub $HUB"
retry 30 hub_running || fail "hub never reached RUNNING"
retry 30 probe || fail "nothing was delivered to the listener"

# Same correlationId, hence same partition and order: once the last event arrives, the others were processed.
publish "$RUN-wrong-type" DropEvent Commercial
publish "$RUN-wrong-domain" KeepEvent Internal
publish "$RUN-last" KeepEvent Commercial
retry 30 delivered "$RUN-last" || fail "matching event was not delivered"
delivered "$RUN-wrong-type" && fail "eventType filter let an event through"
delivered "$RUN-wrong-domain" && fail "domain!= filter let an event through"
echo "delivery and filtering ok"

[[ "$(acurl -fsS "$API/topic/$TOPIC/event?eventType=DropEvent" | jq -r '.[].id')" == "$RUN-wrong-type" ]] \
    || fail "GET /event filter returned the wrong events"
[[ "$(acurl -fsS "$API/topic/$TOPIC/event/$RUN-last" | jq -r .id)" == "$RUN-last" ]] \
    || fail "GET /event/{id} did not return the event"
acurl -fsS "$ADAPTER/actuator/prometheus" >/dev/null || fail "metrics endpoint is not available"
curl -fsS "$ADAPTER/v3/api-docs" | jq -e '.paths | length > 0' >/dev/null || fail "OpenAPI document is not served"
echo "retrieval ok"

curl -fsS "$ADAPTER/ui/index.html" >/dev/null || fail "web console is not served"
curl -fsS "$ADAPTER/ui/config.json" | jq -e --argjson auth "$AUTH" '.securityEnabled == $auth and has("signIn") == $auth' >/dev/null \
    || fail "web console settings are wrong"

# The same Idempotency-Key and body write once.
idempotent() {
    post_keyed "$API/topic/$TOPIC/event" "$RUN-key" '{"eventType":"OnceEvent","event":{}}' | jq -r .id
}
post_keyed() { acurl -fsS -X POST "$1" -H 'Content-Type: application/json' -H "Idempotency-Key: $2" -d "$3"; }
first=$(idempotent)
[[ "$(idempotent)" == "$first" ]] || fail "a repeated request got another event id"
[[ "$(acurl -fsS "$API/topic/$TOPIC/event?eventType=OnceEvent" | jq length)" == 1 ]] \
    || fail "a repeated request published twice"
[[ "$(status ${AUTHZ[@]+"${AUTHZ[@]}"} -X POST "$API/topic/$TOPIC/event" -H "Idempotency-Key: $RUN-key" \
    -H 'Content-Type: application/json' -d '{"eventType":"OtherEvent","event":{}}')" == 422 ]] \
    || fail "an idempotency key could be reused for another request"
echo "idempotency ok"

[[ "$(status ${AUTHZ[@]+"${AUTHZ[@]}"} -X DELETE "$API/topic/$TOPIC")" == 409 ]] \
    || fail "topic with a hub must not be deletable"
acurl -fsS -X DELETE "$API/topic/$TOPIC/hub/$HUB"
acurl -fsS -X DELETE "$API/topic/$TOPIC"
echo "PASS"
