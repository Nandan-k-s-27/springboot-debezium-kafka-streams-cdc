#!/bin/bash
# Checks that the schemas in src/main/avro fit the ones of a base commit.
#
# Registers the schemas of the base commit, then asks the registry whether the working copy is
# compatible.
#
#   FULL      EnrichedOrder and SegmentTotal, which are published. Consumers update when they like, so
#             old readers must read new records, and new readers the old records.
#   BACKWARD  All others. Only this service reads them, but it must read its stored state and the
#             records in its internal topics, which an older version wrote.
#
# Fails when a schema of the base commit is missing, because its data still exists.
#
# Needs git, curl and jq.
# Usage: scripts/check-schema-compatibility.sh [base ref] [registry url]
set -euo pipefail
cd "$(dirname "$0")/.."

base=${1:-origin/main}
registry=${2:-http://localhost:8081}
schemas=src/main/avro
json='Content-Type: application/vnd.schemaregistry.v1+json'
failed=0

if ! commit=$(git rev-parse --verify --quiet "$base^{commit}"); then
  echo "not a commit: $base" >&2
  exit 1
fi

request() { curl -sS --fail-with-body -H "$json" "$@"; }
schema_body() { jq -n --arg schema "$1" '{schema: $schema}'; }

old_files=$(git ls-tree --name-only "$commit" "$schemas/")
for file in $old_files; do
  if [ ! -f "$file" ]; then
    echo "MISSING  $file"
    failed=1
  fi
done

for file in "$schemas"/*.avsc; do
  if ! grep -qxF "$file" <<<"$old_files"; then
    echo "new      $file"
    continue
  fi
  name=$(basename "$file" .avsc)
  case "$name" in
    EnrichedOrder | SegmentTotal) mode=FULL ;;
    *) mode=BACKWARD ;;
  esac
  # Separate subjects, so that the check never touches the ones of real topics. The commit is part
  # of the name, so that an earlier check against another base has no effect on this one.
  subject="compatibility-check-$commit-$name"
  old=$(git show "$commit:$file")
  schema_body "$old" | request -o /dev/null -d @- "$registry/subjects/$subject/versions"
  jq -n --arg mode "$mode" '{compatibility: $mode}' |
    request -o /dev/null -X PUT -d @- "$registry/config/$subject"
  answer=$(schema_body "$(cat "$file")" | request -d @- \
    "$registry/compatibility/subjects/$subject/versions/latest?verbose=true")
  if [ "$(jq -r .is_compatible <<<"$answer")" = true ]; then
    echo "ok       $file ($mode)"
  else
    echo "BREAKING $file ($mode)"
    jq -r '.messages[]?' <<<"$answer"
    failed=1
  fi
done
exit $failed
