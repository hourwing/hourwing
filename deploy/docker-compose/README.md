# Hourwing 3-Node RF=2 Docker Compose Quickstart

Run a complete 3-node distributed Hourwing cluster (embedded OpenRaft + PacificA RF=2 dual-disk `fdatasync` + `RouteKey` tenant isolation + 7-day Retention TTL) alongside Prometheus and Grafana in one command.

## Prerequisites

- Docker Desktop / Docker Engine with `docker compose` v2+
- At least 4 GiB RAM available to Docker

## Start the Cluster

```bash
cd deploy/docker-compose
docker compose up -d --build
```

All published ports bind to `127.0.0.1`. Grafana grants anonymous visitors the Viewer role.

The storage nodes read `retention_period` from [config/cluster.json](config/cluster.json) at startup. To change the default seven days to thirty, set it to `"30d"`, recreate the services on their existing volumes, and check each node for `2592000.000` seconds.

```bash
docker compose up -d --force-recreate hourwing-1 hourwing-2 hourwing-3 hourwing-gateway
for port in 9201 9202 9203; do
  curl -fsS "http://127.0.0.1:$port/metrics" | grep '^hourwing_storage_retention_period_seconds '
done
```

> **Security note**: `config/dev-peer-secret.hex` is for local development only. For any non-local deployment, replace it with a freshly generated 256-bit hex secret (`openssl rand -hex 32`) owned by the container user (UID `10001`) with `0600` permissions.

## Verify Cross-Entry RF=2 Writes & Reads

Prometheus scrapes all three Hourwing nodes every 5 seconds and Remote Writes to **Node 1** (`http://172.28.0.11:9201/r/quickstart/api/v1/write`). Query **Node 2** or **Node 3** directly:

```bash
# Health & readiness probes
curl -s http://localhost:9201/-/ready
curl -s http://localhost:9202/-/ready
curl -s http://localhost:9203/-/ready

# Cross-entry PromQL query from Node 2
curl -sG 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# Tenant isolation check: another RouteKey cannot see `quickstart` data
curl -sG 'http://localhost:9202/r/other-tenant/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'
```

Open Grafana at **http://localhost:3000** (pre-loaded with the `Hourwing RF=2 Cluster Overview` dashboard querying Node 2).

## Test single-node takeover

Use the same Hourwing build on the three storage nodes and gateway for this procedure. After a replacement replica is installed, its manifest contains a recovery receipt that requires a build with rebuild support to reopen the disk.

Keep one storage node offline. The two survivors elect a leader if necessary, let the previous lease expire, and copy affected tablets from the surviving replica. During recovery, requests touching those tablets can return HTTP 503. After takeover, the two remaining disks hold the acknowledged history and confirm new writes. The time needed depends on how much data must be copied.

```bash
docker compose stop -t 0 hourwing-3

# Prometheus continues to write through node 1. Query the same scope through node 2.
curl -fsSG --retry 10 --retry-delay 2 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=hourwing_write_requests'

# Rejoin using the original volume.
docker compose start hourwing-3
```

## Tear Down

```bash
docker compose down -v
```

## Run the quickstart regression

With the newly built `hourwing` on `PATH`, run `python3 -B test_quickstart.py -v` from this directory. The test renders the Compose configuration and runs its entrypoint with three native nodes and a gateway on temporary loopback ports. It interrupts the first boot, restarts with the same data directories, and verifies that a 30-day policy keeps an eight-day-old sample and expires a 31-day-old sample.
