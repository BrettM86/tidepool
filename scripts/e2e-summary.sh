#!/bin/sh
# e2e-summary.sh prints a `go test -json` e2e run as a readable result: build
# errors, the output of every failed test and of every test that started but
# never finished (a suite timeout), a panic with its goroutine dump, skipped
# tests, the package result lines, and the slowest top-level tests.
# `make e2e` keeps the whole JSON stream (E2E_JSON) for per-test timings and
# full logs.
#
# Usage: scripts/e2e-summary.sh <go-test-json-file> [slowest-count]
set -eu

json=${1:?usage: e2e-summary.sh <go-test-json-file> [slowest-count]}
slowest=${2:-25}

if [ ! -s "$json" ]; then
	echo "e2e-summary: $json is empty; go test wrote no events" >&2
	exit 0
fi
if ! command -v jq >/dev/null 2>&1; then
	echo "e2e-summary: jq is not installed; failures are in $json (\"Action\":\"fail\")" >&2
	exit 1
fi

# Lines that are not JSON (a stray print) are skipped by fromjson?. Since Go
# 1.24 go test -json reports compile errors as build-output events, not on
# stderr. A suite timeout ends with no fail event for the hung tests, and its
# panic is attributed to whichever test the runner last wrote for, so the
# unfinished tests and everything from the first "panic: " are printed too.
jq -R -r -s '
	[split("\n")[] | fromjson? | select(type == "object")] as $events
	| ($events | map(select(.Test != null and (.Action | IN("run", "pass", "fail", "skip"))))
		| group_by(.Test) | map(select(all(.Action == "run")) | .[0].Test)) as $unfinished
	| ($events | map(select(.Action == "fail" and .Test != null) | .Test) | unique) as $failed
	| ($events | map(select(.Action == "output" and .Test != null and (.Test | IN(($failed + $unfinished)[]))))
		| group_by(.Test) | map("=== \(.[0].Test)\n" + (map(.Output) | join(""))) | join("\n")) as $tests
	| ($events | map(select(.Action == "output") | .Output) | join("")
		| (index("panic: ") // null) as $at | if $at then .[$at:] else "" end) as $panic
	| [
		($events | map(select(.Action == "build-output") | .Output) | join("")),
		$tests,
		(if ($unfinished | length) > 0 then "Started but never finished: \($unfinished | join(", "))\n" else "" end),
		(if $panic != "" and ($tests | contains("panic: ") | not) then $panic else "" end),
		($events | map(select(.Action == "skip" and .Test != null) | .Test)
			| if length > 0 then "Skipped (a skip is a failure in this suite): \(join(", "))\n" else "" end),
		($events | map(select(.Action == "output" and .Test == null) | .Output) | join(""))
	  ] | map(select(length > 0)) | join("\n")
' "$json"

echo "Slowest top-level tests:"
jq -R -r -s --argjson n "$slowest" '
	[split("\n")[] | fromjson? | select(type == "object")
	 | select((.Action == "pass" or .Action == "fail") and .Test != null and (.Test | contains("/") | not))]
	| sort_by(-(.Elapsed // 0)) | .[:$n][]
	| "  \(if .Elapsed == null then "?" else (.Elapsed | tostring | .[0:8]) end)s\t\(.Action)\t\(.Test)"
' "$json"
