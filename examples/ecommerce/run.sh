#!/bin/sh
# Runs the shop demo on a fresh three-broker cluster (ports 7150-7152, dashboard 7160).
# Options are passed on, for example: run.sh -exit
set -eu
cd "$(dirname "$0")/../.."
go build -p 3 -o bin/pulsemq ./cmd/pulsemq
go build -p 3 -o bin/ecommerce ./examples/ecommerce
exec bin/ecommerce -pulsemq bin/pulsemq "$@"
