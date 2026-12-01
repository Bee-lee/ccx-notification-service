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

# Builds the service and runs it against the local environment started with
# docker-compose.yml, see docs/local_setup.md.
#
# Usage:
#   local_setup/run.sh [flags]                   default flags: --instant-reports
#                                                (flags replace it, so add it back when needed)
#   TARGET=servicelog local_setup/run.sh [flags]  send to the ServiceLog mock instead of Kafka

set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

make build

export CCX_NOTIFICATION_SERVICE_CONFIG_FILE="${CCX_NOTIFICATION_SERVICE_CONFIG_FILE:-$root/config-devel.toml}"

# The service stores notified_at in local time but compares it with the
# database clock, which is UTC in the container. With another time zone the
# cooldown doesn't work.
export TZ=UTC

if [[ "${TARGET:-kafka}" == "servicelog" ]]; then
    export CCX_NOTIFICATION_SERVICE__KAFKA_BROKER__ENABLED=false
    export CCX_NOTIFICATION_SERVICE__SERVICE_LOG__ENABLED=true
    # test_rule from the content mock isn't tagged osd_customer
    export CCX_NOTIFICATION_SERVICE__SERVICE_LOG__TAG_FILTER_ENABLED=false
fi

if [[ $# -eq 0 ]]; then
    set -- --instant-reports
fi

exec ./ccx-notification-service "$@"
