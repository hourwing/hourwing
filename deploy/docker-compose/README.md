# Hourwing 3-Node RF=2 Docker Compose Quickstart

Start three Hourwing storage nodes, a query gateway, Prometheus, the native console, and a preconfigured Grafana dashboard from one checkout. Prometheus collects the demo's metrics and sends them to Hourwing automatically.

## Prerequisites

- Git and Docker with `docker compose` v2+
- At least 4 GiB RAM available to Docker

Start Docker, then check that it can reach the engine with `docker info --format '{{.ServerVersion}}'`.

## Start the Cluster

```bash
cd deploy/docker-compose
docker compose up -d --build --wait
```

The first run downloads images and builds Hourwing. Compose waits for the console and Grafana. The [local home page](http://localhost:18381/) and [benchmark report](http://localhost:18381/bench/) work without a connection to the public demo. The report uses the measurements checked into this revision. It never runs a benchmark against your data.

- Open the [PromQL tab](http://localhost:18381/console/#query). It runs `hourwing_self_up` for the `hourwing-internal` tenant. After the first sample, expect four values of `1` for the gateway and three storage nodes. Open [Overview](http://localhost:18381/console/#overview) to check node health or select a tablet to compare both replicas.
- [Grafana dashboard](http://localhost:3000/d/hourwing-overview) shows write activity, queries, and node memory. The charts populate after the first few Prometheus scrapes.

To check the stored Prometheus samples directly, [run the `up` query through Hourwing](http://localhost:9200/r/quickstart/api/v1/query?query=up%7Bjob%3D%22hourwing-cluster%22%7D). Each storage node that was successfully scraped returns `1`.

All published ports bind to `127.0.0.1`. Grafana grants anonymous visitors the Viewer role. The Hourwing containers run with `HOURWING_ALLOW_ANONYMOUS=true`, so Prometheus, Grafana and the console reach them over the Compose network without credentials. Do not publish these ports beyond loopback without enabling strict authentication (see [`SECURITY.md`](../../SECURITY.md)).

## Sign In to Grafana

The [hosted Grafana](https://hourwing.com/grafana/) is a read-only public demo.

For the local Grafana, use [Sign in](http://localhost:3000/login) to manage dashboards and data sources or use Explore. The initial username and password are both `admin`. Grafana prompts you to change the default password on first sign-in. If you changed the Grafana host port, use that port in the sign-in URL.

After signing in, go to **Connections → Data sources** and select **Hourwing**. The quickstart loads it from the [data source configuration](grafana/provisioning/datasources/hourwing.yml).

To choose a password before the first startup, set `HOURWING_GRAFANA_ADMIN_PASSWORD` in the `.env` file beside `docker-compose.yml`. Grafana reads this setting when it initializes the `grafana-data` volume. Use Grafana's profile settings to change a password after that.

## Troubleshoot Startup

- If Docker cannot connect to its socket, start your Docker runtime and run `docker info` again. With Colima, use `colima start`.
- If Docker reports `no space left on device`, check the disk used by Docker. Colima stores images and container logs on its own virtual disk. Check its free space with `colima ssh -- df -h /var/lib/docker`.
- If the dashboard is empty, wait for a few five-second scrapes, refresh the page, and try the first query above. Use `docker compose ps` and `docker compose logs prometheus` to check the services if it stays empty.

### Change a UI port

If a UI port is in use, set the corresponding host port in a `.env` file beside `docker-compose.yml`. The example below changes all three UI ports.

```dotenv
HOURWING_GRAFANA_PORT=13000
HOURWING_PROMETHEUS_PORT=19090
HOURWING_CONSOLE_PORT=28381
```

Use free ports on your machine when you run the startup command. With the example values, open [Grafana on port 13000](http://localhost:13000/d/hourwing-overview), [Prometheus on port 19090](http://localhost:19090), or [the console on port 28381](http://localhost:28381/console/).

### Try a second copy

To keep an existing Hourwing cluster running, run the quickstart in an independent Docker environment, such as a separate VM. A second checkout on the same Docker daemon still shares container names, so running `docker compose up` there can replace existing containers. Use free host ports if both environments expose services on the same machine.

## Send Your Own Metrics

Add an entry like this to the `remote_write` list in your Prometheus configuration. The example uses a Prometheus process running on the same host and stores the data under the `my-app` scope.

```yaml
remote_write:
  - url: http://127.0.0.1:9201/r/my-app/api/v1/write
```

Query your metrics through the gateway at `http://127.0.0.1:9200/r/my-app/api/v1/query`. Use the same scope name in the write and query URLs. The demo dashboard reads from the `quickstart` scope. See the [configuration guide](../../docs/configuration.md) for deployment options and authentication.

## Local Cluster Settings

The demo runs all three storage nodes on one machine with separate Docker volumes. For production fault tolerance, use separate hosts and disks for the three nodes.

The storage nodes read `retention_period` from [config/cluster.json](config/cluster.json) at startup. To change the default seven days to thirty, set it to `"30d"`, recreate the services on their existing volumes, and check each node for `2592000.000` seconds.

```bash
docker compose up -d --force-recreate hourwing-1 hourwing-2 hourwing-3 hourwing-gateway
for port in 9201 9202 9203; do
  curl -fsS "http://127.0.0.1:$port/metrics" | grep '^hourwing_storage_retention_period_seconds '
done
```

> **Security note**: Before the nodes start, the one-shot `hourwing-certs` service runs `hourwing cert` and creates a CA and mutual-TLS identities for this installation in the `hourwing-tls` volume; later runs reuse them. Every container mounts that volume read-only, including the CA key, so treat this setup as local evaluation only. In production, give each process only its own identity directory and keep `ca.key` offline (see [SECURITY.md](../../SECURITY.md)). To revoke an identity here, run `docker compose run --rm hourwing-certs --revoke node-2`: the containers reread `crl.pem` from the volume within two seconds and cut node 2 off. `docker compose run --rm hourwing-certs` then issues its replacement, and `docker compose restart hourwing-2` starts the node with it ([revocation](../../docs/configuration.md#revoking-a-certificate)).

## Verify Cross-Entry RF=2 Writes & Reads

Prometheus scrapes all three Hourwing nodes every 5 seconds and Remote Writes to **Node 1** (`http://hourwing-1:9201/r/quickstart/api/v1/write`). Query **Node 2** or **Node 3** directly:

```bash
# Health and readiness probes for the gateway and the storage nodes
curl -fsS http://localhost:9200/-/ready
curl -fsS http://localhost:9201/-/ready
curl -fsS http://localhost:9202/-/ready
curl -fsS http://localhost:9203/-/ready

# Cross-entry PromQL query from Node 2
curl -sG 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# Tenant isolation check: another RouteKey cannot see `quickstart` data
curl -sG 'http://localhost:9202/r/other-tenant/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'
```

## Test single-node takeover

Stop one storage node. After 8 seconds without its heartbeat, the control-plane leader gives each tablet with a replica on that node an interim replica on another node, and writes to those tablets are accepted again; until then, requests touching them can return HTTP 503. The stopped node's disk is kept as a read-only donor. When it starts again within the dead-node delay (5 minutes by default), it copies only the writes it missed and takes its tablets back, however much data the tablets hold. `docker compose stop` without `-t 0` sends `SIGTERM`, which moves the node's tablets before it exits, so writes are refused only briefly.

```bash
docker compose stop -t 0 hourwing-3

# Prometheus continues to write through node 1. Query the same scope through node 2.
curl -fsSG --retry 10 --retry-delay 2 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=hourwing_write_requests'

# Rejoin using the original volume.
docker compose start hourwing-3
```

## Stop or Remove the Demo

Use `docker compose stop` to pause the demo and `docker compose start` to resume it.

The following command removes the local demo and deletes its stored metrics and Grafana settings.

```bash
docker compose down -v
```

## Updating the Console Assets

Compose serves the bundled [site](console/) and forwards console reads to the local gateway. The report is a read-only mount from the engine's evidence directory. To refresh the bundle, check out the reviewed [Hourwing UI revision](https://github.com/hourwing/hourwing-ui) and run the following from this directory.

```bash
python3 -B sync_ui.py ../../../hourwing-ui
python3 -B sync_ui.py ../../../hourwing-ui --check
```

The script checks that both repositories publish the same measurements before writing files. When adding a new report, update the report mount in `docker-compose.yml` first. The bundled report page hides the visitor test because Compose only serves static results.

## Run the quickstart regression

With the newly built `hourwing` on `PATH`, run `python3 -B test_quickstart.py -v` from this directory. Set `HOURWING_TEST_NGINX=1` with Docker running to exercise all three pages, their assets, the JSON download and blocked write routes in a temporary Nginx container on loopback. The test renders the Compose configuration and runs its entrypoint with three native nodes and a gateway on temporary loopback ports. It interrupts the first boot, restarts with the same data directories, and verifies that a 30-day policy keeps an eight-day-old sample and expires a 31-day-old sample.
