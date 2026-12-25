#!/bin/bash
# Checks that consumers using the new schemas can read data written with the old ones.
#
# Registers src/main/avro as it is on a base branch, then asks the registry whether the working copy
# is compatible. The schemas include the ones of the state stores: a change that breaks those would
# make the stored state unreadable.
#
# Needs git, curl and jq.
# Usage: scripts/check-schema-compatibility.sh [base ref] [registry url]
set -euo pipefail

base=${1:-origin/main}
registry=${2:-http://localhost:8081}
json='Content-Type: application/vnd.schemaregistry.v1+json'
failed=0

request() { jq -n --arg schema "$1" '{schema: $schema}'; }

for file in src/main/avro/*.avsc; do
  # Separate subjects, so that the check never touches the ones of real topics
  subject="compatibility-check-$(basename "$file" .avsc)"
  if ! old=$(git show "$base:$file" 2>/dev/null); then
    echo "new      $file"
    continue
  fi
  request "$old" | curl -sS --fail-with-body -o /dev/null -H "$json" -d @- \
    "$registry/subjects/$subject/versions"
  answer=$(request "$(cat "$file")" | curl -sS --fail-with-body -H "$json" -d @- \
    "$registry/compatibility/subjects/$subject/versions/latest?verbose=true")
  if [ "$(jq -r .is_compatible <<<"$answer")" = true ]; then
    echo "ok       $file"
  else
    echo "BREAKING $file"
    jq -r '.messages[]?' <<<"$answer"
    failed=1
  fi
done
exit $failed
