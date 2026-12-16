#!/usr/bin/env bash
# Builds the broker and runs the test suite against it with real Kafka clients.
#   pip install -r tests/requirements.txt
#   (optional) cd tests/node && npm install     # enables the kafkajs cross-client test
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
python3 -m unittest discover -s tests -t tests -v "$@"
