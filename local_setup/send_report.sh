#!/bin/bash

# Copyright 2026 Red Hat, Inc
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Sends a report to the ccx.ocp.results topic, where the notification writer
# reads it and stores it in new_reports, see docs/local_setup.md.
#
# Usage: local_setup/send_report.sh [report.json]   default: local_setup/report.json
#
# The file must contain one message per line. COMPOSE can be set to the compose
# command to use, otherwise "podman compose" or "docker compose" is used.

set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
report=$(realpath "${1:-$root/local_setup/report.json}")

if [[ -z "${COMPOSE:-}" ]]; then
    if command -v podman > /dev/null; then
        COMPOSE="podman compose"
    else
        COMPOSE="docker compose"
    fi
fi

kafka() {
    $COMPOSE -f "$root/docker-compose.yml" exec -T kafka "$@"
}

# The writer only reads the messages sent after it joined its consumer group.
for _ in $(seq 60); do
    if kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group ccx-notification-writer --members 2> /dev/null | grep -q '^ccx-notification-writer '; then
        kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
            --topic ccx.ocp.results < "$report"
        echo "Sent $report"
        exit 0
    fi
    sleep 2
done

echo "The notification writer isn't consuming ccx.ocp.results, check: $COMPOSE logs notification-writer" >&2
exit 1
