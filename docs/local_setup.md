---
layout: page
nav_order: 9
---

# Local setup

The service runs on your machine, and everything it talks to runs in containers started from `docker-compose.yml`. Only the service is built from source. The other parts use the public images of ccx-notification-writer, insights-results-aggregator and insights-behavioral-spec (its mocks), the same way the BDD tests do.

| Container | What it's for | Port |
|-----------|---------------|------|
| `db` | PostgreSQL 18 (as in stage and prod) with the `notification` and `aggregator` databases | 5432 |
| `kafka` | Kafka, with the `ccx.ocp.results`, `platform.notifications.ingress` and `platform.payload-status` (used by the writer) topics | 9092 |
| `init-notification-db` | Creates the notification database tables (ccx-notification-writer migrations), then exits | |
| `init-aggregator-db` | Creates the aggregator database tables, including the disabled rules (`cluster_rule_toggle`, `rule_disable`), then exits | |
| `notification-writer` | Reads `ccx.ocp.results` and writes the reports into `new_reports` | |
| `content-service` | Content service mock with one rule, `test_rule`, and an error key for each total risk | 8082 |
| `pushgateway` | Prometheus Pushgateway for the metrics | 9091 |
| `template-renderer`, `service-log`, `token-refreshment` | Mocks for the ServiceLog target, only started with `--profile servicelog` | 8083, 8000, 8001 |

The files used by the containers and the helper scripts are in `local_setup/`. `config-devel.toml` is the service configuration for this setup.

## What `podman compose up -d` does

1. Starts `db` and `kafka`. On its first start, `db` also creates the `aggregator` database (`local_setup/create_aggregator_db.sql`).
1. Once they are ready, runs the one-off containers, which exit when they're done:
   - `init-notification-db` creates the notification database tables with ccx-notification-writer, which owns that schema;
   - `init-aggregator-db` creates the aggregator database tables with insights-results-aggregator, which owns that schema;
   - `create-topics` creates the Kafka topics.
1. Starts `notification-writer`, after the notification database and the topics exist.
1. Starts the mocks and the Pushgateway, which don't depend on anything.

`podman compose ps -a` shows the one-off containers as `Exited (0)` when everything went well. If one of them failed, `podman compose logs <name>` shows why.

## Relation to the BDD tests

The BDD tests in [insights-behavioral-spec](https://github.com/RedHatInsights/insights-behavioral-spec) prepare the same dependencies, and `docker-compose.yml` repeats some of that:

| Here | In insights-behavioral-spec |
|------|-----------------------------|
| `init-notification-db` | The `initializenotificationdb` service in its `docker-compose.yml`: the same image and commands |
| `local_setup/create_aggregator_db.sql` and `init-aggregator-db` | The steps "aggregator database is in initial state" and "I migrate aggregator database to latest version" in `features/ccx-notification-service/notifications_disabled_rules.feature`: the same database name, credentials and migrations, but with an aggregator binary built from source |
| `content-service`, `template-renderer`, `service-log`, `token-refreshment` | The mocks in `mocks/`, which the test scripts start inside the test container. Here they run from the same image |
| `notification-writer` | Not used, the tests write into `new_reports` directly |

Its `docker-compose.yml` can't be used for running the service locally as it is. It's made for running the tests inside its own container:

- its Kafka advertises the host name `kafka`, which the service on your machine can't resolve without editing `/etc/hosts`;
- its PostgreSQL is version 13.9, on port 25432, and the database is called `test` unless `POSTGRES_DB_NAME` is set;
- the aggregator database, the mocks and the notification writer aren't part of it.

So this repository has its own compose file, and only the notification service needs to be built.

## Prerequisites

- Go and `make`
- Podman with podman-compose, or Docker with the compose plugin
- [kcat](https://github.com/edenhill/kcat) (formerly kafkacat), to read the notifications

The commands below use `podman compose`. With Docker, use `docker compose`.

## Run the service

Start the containers. The first start downloads the images (the insights-behavioral-spec image is about 1 GB):

```
podman compose up -d
```

Send the test report from `local_setup/report.json`. It hits the critical, moderate and low error keys of `test_rule` on one cluster. The script waits until the notification writer is ready, because the writer only reads the messages sent after it started:

```
local_setup/send_report.sh
```

Build and run the service:

```
local_setup/run.sh
```

The script runs `make build`, then `./ccx-notification-service --instant-reports` with `config-devel.toml` and `TZ=UTC`. Flags given to the script replace `--instant-reports`, for example `local_setup/run.sh --show-configuration`. To process the reports with other flags, add it back: `local_setup/run.sh --instant-reports --ignore-disabled-rules`.

The log should contain `Number of high impact issues notified: 2`. Read the notification:

```
kcat -C -b localhost:9092 -t platform.notifications.ingress -o beginning -e
```

There is one message for the cluster, with two events: the critical issue (`"total_risk": "4"`) and the moderate one (`"total_risk": "2"`). The low one is below the threshold (`totalRisk >= 2`). If you run the service again within the cooldown (1 minute in `config-devel.toml`), nothing is sent and the cluster gets a `same` record in the `reported` table.

To look into the databases:

```
podman compose exec db psql -U postgres -d notification
podman compose exec db psql -U postgres -d aggregator
```

## Disable a rule

`local_setup/disable_rule.sql` disables the critical error key for the cluster in the test report, the same way Advisor does when a customer disables a recommendation for one cluster:

```
podman compose exec -T db psql -U postgres -d aggregator < local_setup/disable_rule.sql
```

Wait for the cooldown, then run `local_setup/run.sh` again. Only the moderate issue is sent now.

## ServiceLog target

Start the ServiceLog mocks too, then run the service with `TARGET=servicelog`:

```
podman compose --profile servicelog up -d
TARGET=servicelog local_setup/run.sh
```

This turns off the Kafka target, turns on ServiceLog and turns off the tag filter, because `test_rule` isn't tagged `osd_customer`. The ServiceLog threshold is `0`, so all three issues are sent (minus the disabled ones). Read the entries from the mock:

```
curl -s -H 'Authorization: Bearer test' http://localhost:8000/api/service_logs/v1/clusters/34c3ecc5-624a-49a5-bab8-4fdc5e51a266/cluster_logs
```

## Configuration

`config-devel.toml` uses the same thresholds as stage and prod, a cooldown of one minute, no cluster filtering, and the addresses of the containers and mocks above.

Any value can be overridden with an environment variable with the `CCX_NOTIFICATION_SERVICE__` prefix and `__` between the section and the key, for example:

```
CCX_NOTIFICATION_SERVICE__KAFKA_BROKER__TOTAL_RISK_THRESHOLD=3 local_setup/run.sh
```

See [Configuration](configuration.md) for all the options.

`local_setup/run.sh` sets `TZ=UTC` because the service stores the time of each notification in local time, but compares it with the database clock, which is UTC in the container. With any other time zone the cooldown doesn't work as expected. If you run the binary yourself, set it too.

## Command line options

| Option | Description |
|--------|-------------|
| `--instant-reports` | Process the new reports and send the notifications |
| `--verbose` | Enable verbose logging |
| `--ignore-disabled-rules` | Don't read the disabled rules from the aggregator database |
| `--show-configuration` | Print the configuration and exit |
| `--show-version` | Print the version and exit |
| `--show-authors` | Print the authors and exit |
| `--print-new-reports-for-cleanup` | Print the old records from `new_reports` that would be cleaned up |
| `--new-reports-cleanup` | Delete the old records from `new_reports` |
| `--print-old-reports-for-cleanup` | Print the old records from `reported` that would be cleaned up |
| `--old-reports-cleanup` | Delete the old records from `reported` |
| `--cleanup-on-startup` | Clean up both tables, then process the new reports |
| `--max-age` | Age of the records to clean up, as a PostgreSQL interval, for example `"8 days"` |

## Clean up

```
podman compose --profile servicelog down
```

The databases and topics aren't kept, the next `up` starts from scratch.
