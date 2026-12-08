# Agent Substrate — Stateful Multiplexing Density Demo

A self-contained, zero-dependency Go demo showing how [Agent Substrate](https://ate.dev/) solves the **AI agent density problem** by multiplexing **250 stateful AI agent Actors across just 8 warm gVisor Worker Pods** on a local `kind` cluster.

![Agent Substrate multiplexing in action](assets/agent-substrate-demo-animated.gif)


## What This Demo Proves

* **31.25:1 Active Density:** 250 registered Actors (`agent-001` through `agent-250`) consume **0 Pods** while suspended, sharing a static 8-Pod `WorkerPool`.
* **Full-State Continuity (`SNAPSHOT_FIDELITY_MEMORY`):** Each turn inside the agent workload updates three independent state layers—in-memory RAM (`mem_turns`), a mounted `durableDir` volume (`/data/history.jsonl`), and the writable container rootfs (`/tmp/rootfs-turns.txt`). All three survive suspend/resume cycles intact.
* **Location Independence (The "Pinball Effect"):** A spotlight actor (`agent-042`) is biased for frequent turns so you can watch it suspend from one Worker Pod and resume on a completely different Worker Pod in `<500ms` without losing state.
* **Graceful Request Parking:** Pushing concurrency above the 8 available Worker slots (`make burst-parking`) demonstrates `atenet-router` parking excess requests instead of returning `503` errors.

---

## Repository Structure

```text
agent-substrate-density-demo/
├── Dockerfile                                # Multi-stage static OCI image for the stateful agent
├── Makefile                                  # Build, digest-pin, deploy, seed, burst, and teardown
├── go.mod                                    # Pure Go stdlib (zero external dependencies)
├── manifests/
│   ├── workerpool-8.yaml.tmpl                # 8-replica gVisor WorkerPool CRD template
│   └── stateful-agent-template.yaml.tmpl     # Digest-pinned ActorTemplate with MEMORY snapshots
├── workload/
│   └── main.go                               # Stateful agent verifying RAM + /data + rootfs state
└── cmd/
    ├── burst-driver/
    │   └── main.go                           # Async request generator + idle auto-suspender
    └── dashboard/
        ├── main.go                           # Live SSE server polling kubectl-ate & router /statusz
        └── static/
            └── index.html                    # 8-Worker Matrix + 250-Actor Grid + Pinball Feed
```

---

## Prerequisites

1. **Docker**, **Go 1.24+**, **`kubectl`**, and **`curl`**.
2. A local **`kind` cluster** with Agent Substrate installed and `kubectl-ate` on your `$PATH`, following the [Agent Substrate Quickstart](https://ate.dev/docs/get-started/quickstart/):

```bash
git clone https://github.com/agent-substrate/substrate.git
cd substrate
./hack/create-kind-cluster.sh

export ATE_INSTALL_KIND=true
go run ./cmd/ate-setup deploy ate-system \
  --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client

go install ./cmd/kubectl-ate
```

---

## Quickstart Runbook

### 1. Build, Digest-Pin, and Deploy Infrastructure

Builds the `stateful-agent` OCI image, pushes it to the local `kind` registry (`localhost:5001`), pins both the `WorkerPool` image and `ActorTemplate` image by `@sha256:` digest, deploys the 8-Pod `WorkerPool`, and waits for the Golden Snapshot to build:

```bash
make deploy SUBSTRATE_DIR=../substrate
```

### 2. Register 250 Stateful Actors

Creates `agent-001` through `agent-250` in the `density-demo` atespace. All 250 start `SUSPENDED` consuming **0 Pods**:

```bash
make seed
```

### 3. Launch the Live Dashboard & Request Parking Feed

Open **Terminal 1** to start the live Worker-to-Actor matrix UI (bound to `0.0.0.0:8090`):

```bash
make dashboard
```

Open **Terminal 2** (optional, recommended) to forward `atenet-router`'s `/statusz` endpoint so the dashboard displays live Request Parking metrics:

```bash
make statusz
```

Open `http://localhost:8090` (or `http://<host-ip>:8090` from another machine on your LAN) in your browser.

### 4. Drive Asynchronous Bursts

Open **Terminal 3** to send randomized asynchronous turns across all 250 Actors (6 concurrent loops across 8 warm Workers):

```bash
make burst
```

To oversubscribe the 8-Pod `WorkerPool` (10 concurrent loops) and observe **Request Parking** in action with zero `503` errors:

```bash
make burst-parking
```

### 5. Verify State Continuity via CLI

```bash
make verify-pinball
```

---

## Accessing the Dashboard from Another Machine

The dashboard binds to `0.0.0.0:8090` by default.
* **Direct LAN:** Ensure TCP port `8090` is allowed through your host firewall (e.g., `sudo ufw allow 8090/tcp`) and browse to `http://<host-ip>:8090`.
* **SSH Tunnel:** Run `ssh -N -L 8090:127.0.0.1:8090 <user>@<host-ip>` on your client machine and browse to `http://localhost:8090`.

*(Port `4040` from `make statusz` is polled locally by the Go dashboard server and does not need to be exposed over the network.)*

---

## Teardown

Deletes all 250 Actors, the `ActorTemplate`, the `density-demo` atespace, and the 8-Pod `WorkerPool`:

```bash
make teardown
```