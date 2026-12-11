#!/bin/sh
set -eu
audit_tmp=$(mktemp -d)
trap 'rm -rf "$audit_tmp"' EXIT HUP INT TERM
GOBIN="$audit_tmp" go install golang.org/x/vuln/cmd/govulncheck@v1.10.0
"$audit_tmp/govulncheck" -show verbose ./cmd/logmantle ./client
