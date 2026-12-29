#!/bin/sh
# Builds the client and runs its tests against real brokers.
set -eu
cd "$(dirname "$0")"
./build.sh
mkdir -p build/test
javac --release 21 -d build/test -cp build/pulsemq.jar src/test/java/dev/pulsemq/*.java
PULSEMQ_BIN="${PULSEMQ_BIN:-$PWD/../../bin/pulsemq}" exec java -cp build/pulsemq.jar:build/test dev.pulsemq.ClientTest
