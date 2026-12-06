#!/bin/sh
set -eu

protocol_tmp=$(mktemp -d)
trap 'rm -rf "$protocol_tmp"' EXIT HUP INT TERM
case "$(uname -s)/$(uname -m)" in
  Darwin/arm64)
    platform=osx-aarch_64
    digest=9cd98a532c5c5e0c4161314de0225de27e4c8a323917b6ea7b1b714d3ae23466
    ;;
  Linux/x86_64)
    platform=linux-x86_64
    digest=121f6c7afe1d4d0e3ea6aab9432038599250134cbf4474cb1167d2c7decd4278
    ;;
  *)
    echo 'unsupported protocol generation platform' >&2
    exit 1
    ;;
esac
protocol_compiler=${LOGMANTLE_PROTOC:-}
if [ -z "$protocol_compiler" ]; then
    curl -fLsS "https://github.com/protocolbuffers/protobuf/releases/download/v36.2/protoc-36.2-$platform.zip" -o "$protocol_tmp/protoc.zip"
    printf '%s  %s\n' "$digest" "$protocol_tmp/protoc.zip" | shasum -a 256 -c -
    unzip -q "$protocol_tmp/protoc.zip" -d "$protocol_tmp/compiler"
    protocol_compiler="$protocol_tmp/compiler/bin/protoc"
fi
test "$("$protocol_compiler" --version)" = 'libprotoc 36.2'
mkdir -p "$protocol_tmp/plugins" "$protocol_tmp/generated"
GOBIN="$protocol_tmp/plugins" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
GOBIN="$protocol_tmp/plugins" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
PATH="$protocol_tmp/plugins:$PATH" "$protocol_compiler" \
  --go_out="paths=source_relative:$protocol_tmp/generated" \
  --go-grpc_out="paths=source_relative:$protocol_tmp/generated" internal/wire/*.proto
for generated in "$protocol_tmp"/generated/internal/wire/*.go; do
    checked_in="internal/wire/$(basename "$generated")"
    if [ "${1:-check}" = generate ]; then
        cp "$generated" "$checked_in"
    else
        diff -u "$checked_in" "$generated"
    fi
done
