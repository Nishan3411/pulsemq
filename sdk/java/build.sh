#!/bin/sh
# Compiles the client into sdk/java/build/pulsemq.jar. Needs only a JDK, version 21 or newer.
set -eu
cd "$(dirname "$0")"
rm -rf build && mkdir -p build/classes
javac --release 21 -Xlint:all,-serial -Werror -d build/classes src/main/java/dev/pulsemq/*.java
jar --create --file build/pulsemq.jar -C build/classes .
