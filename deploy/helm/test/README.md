# Testing the Chart on kind

[kind](https://kind.sigs.k8s.io) runs each Kubernetes node as a container on one machine. With one storage pod per node, the chart meets real Kubernetes scheduling, DNS, Services, PersistentVolumeClaims, rolling updates and pod rescheduling with new IPs. All nodes still share the machine's CPUs, disk, kernel and clock, so the results say nothing about independent hardware, and other work on the same machine shows up as stalls.

[`elasticity-probe.py`](elasticity-probe.py) writes continuously while it deletes, kills and freezes storage nodes, adds nodes, restarts the StatefulSet and scales gateways, then reads every acknowledged sample back. The [report](../../../docs/evidence/2026-12-12-helm-elasticity-on-kind.md) has the results.

## Requirements

- Docker with at least 6 CPUs and 10 GiB of memory for the containers, `kind`, `kubectl`, `helm` and Python 3.
- `fs.inotify.max_user_instances` of at least 512 on the Linux machine or VM that runs Docker, for example `colima ssh -- sudo sysctl -w fs.inotify.max_user_instances=512`. With the common default of 128, kube-proxy on one of the seven nodes can fail with `too many open files`, and the pods on that node cannot resolve their peers.

## Run

From the repository root:

```bash
kind create cluster --config deploy/helm/test/kind.yaml
docker build -f deploy/docker-compose/Dockerfile -t hourwing:dev .
kind load docker-image hourwing:dev --name hourwing

kubectl create namespace hw
HOURWING="docker run --rm -u $(id -u) -v $PWD:/w -w /w --entrypoint hourwing hourwing:dev" \
  HOURWING_CA_DIR=kind-peer-tls deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls hw
helm install hw deploy/helm/hourwing -n hw -f deploy/helm/test/values-kind.yaml --wait

python3 deploy/helm/test/elasticity-probe.py /tmp/hw-elasticity \
  baseline:30 delete:2 crash:3 freeze:1:30 scale:4 scale:5 scale:6 gateways:4 rollout baseline:30
```

The client Service is on `http://127.0.0.1:19201`. The probe prints one line per step and writes `summary.json` and `timeline.json` to the output directory. It exits with an error if an acknowledged sample is missing.

To start again from empty volumes, keep the Secret and run:

```bash
helm uninstall hw -n hw
kubectl -n hw delete pvc -l app.kubernetes.io/instance=hw
helm install hw deploy/helm/hourwing -n hw -f deploy/helm/test/values-kind.yaml --wait
```

`kind delete cluster --name hourwing` removes everything. Delete `kind-peer-tls`, which holds the test CA key.

## Reading the Results

For each step, `rejected` counts writes that did not return 204, `longest_no_ack_s` is the longest interval in which no write was acknowledged, and `placement` lists primaries and secondaries per storage node after the step converged. `client_stalls` lists the times the probe process itself did not run for more than 0.25 s. A no-ack interval that matches a client stall comes from the test machine, not from the cluster.
