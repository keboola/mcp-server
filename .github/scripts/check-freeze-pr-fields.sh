#!/usr/bin/env bash
# Checks the Class/Switch/Tests lines of a pull request description for the freeze branch.
# Input: PR_BODY and PR_AUTHOR_TYPE environment variables. Exit 1 when a field is missing.
set -u
# Bot accounts (dependabot[bot], renovate[bot]) cannot fill the fields.
if [[ "$PR_AUTHOR_TYPE" == "Bot" ]]; then
  echo "Pull request opened by a bot account: fields not required."
  exit 0
fi
# HTML comments are not part of the visible description, so the template's own
# guidance lines must not satisfy a field; an unterminated comment hides the rest.
body="$(printf '%s\n' "$PR_BODY" | tr -d '\r' | perl -0777 -pe 's/<!--.*?(?:-->|\z)//gs')"
class_re='^Class:[[:space:]]*([ABC])([[:space:]]|$)'
switch_re='^Switch:[[:space:]]*([^[:space:]].*)$'
tests_re='^Tests:[[:space:]]*[^[:space:]]'
class=""
has_switch=0
switch_value=""
has_tests=0
while IFS= read -r line; do
  if [[ -z "$class" && "$line" =~ $class_re ]]; then class="${BASH_REMATCH[1]}"; fi
  if [[ "$line" =~ $switch_re ]]; then
    has_switch=1
    if [[ -z "$switch_value" ]]; then switch_value="${BASH_REMATCH[1]}"; fi
  fi
  if [[ "$line" =~ $tests_re ]]; then has_tests=1; fi
done <<< "$body"

failed=0
if [[ -z "$class" ]]; then
  echo "::error::Add a line 'Class: A', 'Class: B' or 'Class: C' to the description."
  failed=1
fi
if [[ "$class" == "C" ]]; then
  echo "::error::Class C is live on deploy and does not go to the integration branch; use the contract branch."
  failed=1
fi
if [[ "$has_switch" -eq 0 ]]; then
  echo "::error::Add a line 'Switch: <name and default>' (or 'Switch: none' for class A)."
  failed=1
fi
if [[ "$class" == "B" && "${switch_value,,}" =~ ^none([^[:alnum:]]|$) ]]; then
  echo "::error::Class B is behind a switch; name it instead of 'Switch: none' (none is for class A)."
  failed=1
fi
if [[ "$class" == "B" && "$has_tests" -eq 0 ]]; then
  echo "::error::Class B needs a line 'Tests: <off equals today test; on works test>'."
  failed=1
fi
exit "$failed"
