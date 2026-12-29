#!/usr/bin/env bash
set -euo pipefail

# Include transitive and test dependencies after Maven version mediation.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mvn -B -ntp dependency:tree -DoutputType=json -DoutputFile="$work/tree.json"
jq -e '{
  queries: [.children[] | recurse(.children[]?) |
    {package: {ecosystem: "Maven", name: (.groupId + ":" + .artifactId)}, version}
  ] | unique
} | select(.queries | length > 0)' "$work/tree.json" > "$work/query.json"

curl --fail --silent --show-error --retry 3 --max-time 60 \
  -H 'Content-Type: application/json' --data-binary @"$work/query.json" \
  https://api.osv.dev/v1/querybatch > "$work/result.json"

# OSV returns one result per query in order. Reject incomplete responses.
jq -es '
  .[0].queries as $queries | .[1].results as $results |
  if ($results | type != "array" or length != ($queries | length)) or
     any($results[]; type != "object" or has("next_page_token") or
         (has("vulns") and (.vulns | type != "array")))
  then error("Incomplete OSV response") else
    [$results | to_entries[] | $queries[.key] as $q | .value.vulns[]? |
      {package: $q.package.name, version: $q.version, id}] |
    {dependencies: ($queries | length), advisories: (map(.id) | unique | length), findings: .}
  end
' "$work/query.json" "$work/result.json" > "$work/report.json"
cat "$work/report.json"
jq -e '.advisories == 0' "$work/report.json" > /dev/null
