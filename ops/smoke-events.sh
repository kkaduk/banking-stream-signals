#!/usr/bin/env bash
set -euo pipefail

# Pipe to the Kafka console producer on an isolated development topic.
# An ASCII tab separates the Kafka key from the JSON value.
run=${SMOKE_ID:-smoke-$(date +%s)}
if ! [[ "$run" =~ ^[a-zA-Z0-9_-]{1,60}$ ]]; then
    printf '%s\n' 'SMOKE_ID must contain 1–60 ASCII letters, digits, hyphens or underscores.' >&2
    exit 2
fi

# Place the test in the previous 5-minute pane. The advancement event closes it.
now=$(date +%s)
window_start=$(( (now / 300 - 1) * 300 ))

emit() {
    local key=$run-$1
    local timestamp=$(( (window_start + $2) * 1000 ))
    printf '%s\t{"transactionId":"%s","revision":%d,"eventTime":%d,"senderId":"%s-%s","receiverId":"%s-%s","amountMinor":%d,"currency":"PLN","status":"%s"}\n' \
        "$key" "$key" "$3" "$timestamp" "$run" "$4" "$run" "$5" "$6" "$7"
}

emit tx1 10 1 a b 10000 POSTED
emit tx2 20 1 b c 9800 POSTED
emit tx3 30 1 c a 9700 POSTED
emit tx4 40 1 d b 5000 POSTED
emit tx5 50 1 e b 4000 POSTED
emit tx5 50 1 e b 4000 POSTED
emit clock "$(( now - window_start ))" 1 x y 100 POSTED
