#!/bin/sh
# Seed a scratch cluster with the data of the README screenshots and recording.
# Usage: KAF_BROKERS=localhost:29092 KAF_SCHEMA_REGISTRY=http://localhost:28081 scripts/demo/seed.sh
set -eu
here=$(dirname "$0")
kaf topic create orders -p 3 >/dev/null
kaf topic create payments -p 3 >/dev/null
kaf topic create users -p 1 --compact >/dev/null
kaf topic create big-orders -p 3 >/dev/null
kaf schema register payments-value -f "$here/../../examples/schemas/payment.avsc" >/dev/null

python3 - <<'PY' | kaf produce orders --input jsonl >/dev/null
import json, random
random.seed(7)
customers = ["customer-3", "customer-5", "customer-8", "customer-11", "customer-17", "customer-42"]
items = ["keyboard", "monitor", "usb-hub", "desk-lamp", "webcam", "headset"]
for i in range(1, 61):
    c = random.choice(customers)
    print(json.dumps({"key": c, "value": {"id": 1000 + i, "customer": c, "item": random.choice(items),
        "qty": random.randint(1, 4), "total": round(random.uniform(8, 480), 2)}}))
PY

python3 - <<'PY' | kaf produce payments --value-schema payments-value >/dev/null
import json, random
random.seed(11)
for i in range(1, 41):
    print(json.dumps({"id": 5000 + i, "order_id": 1000 + random.randint(1, 60),
        "amount": round(random.uniform(8, 480), 2), "currency": random.choice(["EUR", "EUR", "USD"])}))
PY

printf '%s\n' \
  '{"key":"customer-17","value":{"name":"Ada","tier":"gold"}}' \
  '{"key":"customer-42","value":{"name":"Linus","tier":"free"}}' \
  | kaf produce users --input jsonl >/dev/null

# Two consumer groups with committed offsets, so that `kaf groups --lag` has something to show.
kaf consume orders -g billing --commit -y -l 4 >/dev/null 2>&1
kaf consume payments -g fraud-check --commit -y -l 2 >/dev/null 2>&1
