#!/usr/bin/env bash
# Builds target/jbroker.jar with only a JDK (no Maven needed). `mvn package` works too.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf target/classes
mkdir -p target/classes
javac --release 21 -Xlint:all -Werror -d target/classes $(find src/main/java -name '*.java')
jar --create --file target/jbroker.jar --main-class dev.jbroker.Main -C target/classes .
echo "built target/jbroker.jar"
