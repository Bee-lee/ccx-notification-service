# Local setup files

Files used by `docker-compose.yml` and helper scripts for running the service locally. See [docs/local_setup.md](../docs/local_setup.md) for how to use them.

| File | What it does |
|------|--------------|
| `create_aggregator_db.sql` | Creates the `aggregator` database when the `db` container starts for the first time |
| `report.json` | Test report for `ccx.ocp.results`, with the critical, moderate and low error keys of `test_rule` on one cluster |
| `send_report.sh` | Sends a report (by default `report.json`) once the notification writer is ready |
| `run.sh` | Builds the service and runs it with `config-devel.toml` and `TZ=UTC`, `TARGET=servicelog` for the ServiceLog target |
| `disable_rule.sql` | Disables the critical error key of `test_rule` for the cluster in `report.json` |
