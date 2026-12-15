# Gleaner

**Gleaner harvests spare cloud capacity.**

Gleaner runs stateless services on spot instances across regions and machine types.
It picks the cheapest placement that still meets your throughput and latency targets,
drains workers when the cloud reclaims them, and launches replacements automatically.

> **Status: pre-alpha.** The control plane (brain, gateway, agent), the gRPC data plane and
> the Python client run end to end with the `local` and `alicloud` drivers. No release yet.

## Try it locally

The `local` driver runs every "instance" as a child process on your machine and reclaims
them at random, so you can watch launches, reclaims, drains and replacements without a
cloud account. Run from the repository root:

```sh
go build -o bin/gleaner ./cmd/gleaner      # on Windows: -o bin/gleaner.exe
go build -o bin/cpuhash ./examples/cpuhash # on Windows: -o bin/cpuhash.exe

./bin/gleaner brain -config examples/local/brain.json
./bin/gleaner gateway -config examples/local/gateway.json   # in a second terminal
```

The brain API is then at `http://127.0.0.1:17600/api/v1` with the admin token
`local-dev-admin-token`:

```sh
curl -H "Authorization: Bearer local-dev-admin-token" http://127.0.0.1:17600/api/v1/overview
```

State is kept in `local-dev.db`. Delete it to start over.

## Why

Spot capacity is the same hardware as on-demand, sold at a fraction of the price.
In December 2026 we measured Tencent Cloud spot prices at 8%–20% of on-demand.
The catch is that the cloud can take the machine back with only minutes of notice.

For a stateless service that catch is an engineering problem. It is not a reason to pay
five times more. Gleaner solves it once, so the service itself does not have to:

- **Reclaim is a routine event.** A reclaimed worker stops taking new work, finishes what
  it has, and a replacement boots from a pre-baked image.
- **Placement is measured.** Gleaner chooses regions and machine types from observed
  throughput, p95 latency and reclaim rate, not from spec sheets.
- **Capacity goes where it is cheapest.** A service asks for a total number of slots; the
  brain splits it over the enabled regions at the lowest effective cost, which already
  prices in each machine type's reclaim rate. Every service runs on at least two machines.

## How it differs

| | Gleaner | Kubernetes node autoscalers | Single-region cloud autoscaling groups |
|---|---|---|---|
| Needs Kubernetes | No | Yes | No |
| Chooses across regions by measured cost | Yes | No | No |
| Drains workers on reclaim notice | Yes | Partly | Varies by cloud |
| Placement objective | Cost per unit of measured throughput | Fit pending pods | Desired capacity |

Gleaner targets services that are stateless, retryable and CPU- or memory-bound,
such as computation APIs, workers that render, transcode or hash, and batch-style RPC backends.

## Architecture

```mermaid
flowchart TB
    subgraph CP["Control plane"]
        B["gleaner brain<br/>pricing · placement · desired capacity"]
    end

    C["Clients"]

    subgraph R1["Region A"]
        G1["gleaner gateway<br/>subscription · fixed bandwidth"]
        W1["spot worker<br/>gleaner agent + service"]
        W2["spot worker<br/>gleaner agent + service"]
        G1 -- private network --> W1 & W2
    end

    subgraph R2["Region B"]
        G2["gleaner gateway"]
        W3["spot worker<br/>gleaner agent + service"]
        G2 -- private network --> W3
    end

    CLOUD["Cloud provider API"]

    C -- "gRPC, weighted by gateway capacity" --> G1 & G2
    G1 & G2 -- "heartbeat: capacity, reclaims, versions" --> B
    B -- launch / terminate --> CLOUD
```

| Component | Runs on | Role |
|---|---|---|
| `gleaner brain` | Any always-on host | Collects heartbeats, scores placements, launches and terminates instances, enforces spending caps |
| `gleaner gateway` | One subscription instance per region | Single entry point for the region; routes requests to healthy workers over the private network and stops routing to workers that are draining |
| `gleaner agent` | Every spot instance | Watches for reclaim notices, registers with the regional gateway, reports health, runs the service container |
| `gleaner` CLI | Your machine | Inspects state, runs benchmarks, previews placement plans |

### Deployment

New to it? [docs/deploy.md](docs/deploy.md) walks through Alibaba Cloud step by step, from
the RAM user and its policy to the first request, with a check after every step.

**One region.** Run the brain and the gateway in one process on an always-on instance in
the same VPC as the workers:

```sh
gleaner standalone -config standalone.json
```

`standalone.json` has a `brain` section (the same fields as `brain.json`) and a `gateway`
section without `brain`, `secret` and `brain_cert_sha256`; the embedded gateway reaches
the brain over loopback. See [`examples/local/standalone.json`](examples/local/standalone.json).

**Several regions.** Run one brain anywhere with a public address, and one gateway in each
region that has workers. Gateways connect out to the brain, so only the brain needs an
open port. Serve the brain over TLS. Without a domain, generate a self-signed certificate
and pin it in every gateway:

```sh
gleaner cert -hosts 203.0.113.10 -cert brain.crt -key brain.key
# prints brain_cert_sha256: <fingerprint>
```

```jsonc
// brain.json
"tls": { "cert_file": "brain.crt", "key_file": "brain.key" }
// gateway.json
"brain": "https://203.0.113.10:17600",
"brain_cert_sha256": "<fingerprint>"
```

Browsers do not trust a self-signed certificate; open the brain URL once and accept it
before pointing the console at it.

**Regions.** With a driver that can create networks and images and look up instances
(`alicloud` can), the brain sets every enabled region up itself. Give the brain its
public address and the gleaner binary it hands to new instances:

```jsonc
// brain.json
"public_url": "https://203.0.113.10:17600",
"binaries": { "linux/amd64": "/opt/gleaner/bin/gleaner" }
```

Then enable the region in the settings:

```json
{ "driver": "alicloud", "region": "ap-northeast-1", "enabled": true, "preference_weight": 1, "max_instances": 4 }
```

The brain then, in the background:

1. creates a VPC, a vswitch in every zone and a security group, all tagged
   `gleaner-network`, with the data-plane port 17620 open to the internet;
2. builds an image on a temporary spot instance: it installs gleaner as the `gleaner-node`
   service, docker and make;
3. launches spot workers as usual, once the region has an online gateway.

`GET /api/v1/regions` and the `region.*` and `image.*` events show progress. Images the
brain built are deleted, with their snapshots, once nothing runs on them.

**Gateways are yours.** The brain never buys a gateway. Launch the machine yourself, with
whatever size, billing and bandwidth plan you want, in one of the region's vswitches and
its security group (`RegionStatus.network`), then import it: `POST /api/v1/gateways` (or
the console) returns a bash script; run it once as root on the machine. The gateway
installs as the `gleaner-gateway` service, enrolls with a one-time token and gets its own
secret. From then on the brain reads its addresses and public bandwidth cap from the cloud
and, when the brain is upgraded, reinstalls gleaner on it in place (traffic stops for a
few seconds). See [docs/gateways.md](docs/gateways.md) for importing, monitoring and
replacing a gateway that has grown too small.

How the brain picks regions and machines, and the knobs that steer it, are in
[docs/placement.md](docs/placement.md). To get events such as an overloaded gateway in
chat or mail, add a webhook: [docs/notifications.md](docs/notifications.md).

Measured on Alibaba Cloud, enabling `ap-northeast-1` with no VPC or image there, brain in
`ap-southeast-1`:

| Step | Time |
| --- | --- |
| Network: VPC, 5 vswitches, security group | 10 s |
| Image: builder launch, setup, snapshot | 2 min 7 s |
| First worker: launch to taking work | 21 s |

A driver without these capabilities uses the network in its driver config, a gateway you
start from a config file (`gleaner gateway -config gateway.json`) and an image you provide.

### Design rules

1. **The control plane is not on the data path.** Requests go client → gateway → worker.
   If the brain is down, nothing is replaced, but traffic keeps flowing to existing capacity.
2. **Reclaim means drain, not drop.** On notice the gateway stops sending new work to the
   worker and lets in-flight work and open sticky sessions finish.
3. **Nothing is sent twice.** Neither the gateway nor the client SDK retries a request
   that may have reached a worker. Whether to start over is the caller's decision.
4. **Boot fast.** Workers boot from a custom image with the service image already loaded.
   Nothing is pulled at startup.
5. **One core for the system.** The agent pins the service to cores `1..N-1` with
   `--cpuset-cpus` and leaves 1 GiB of memory unallocated. A saturated service then cannot
   starve the reclaim watcher, and an OOM never selects the agent.
6. **Hard spending limits.** Maximum instances per region and maximum spend per hour are
   enforced by the brain. Any instance carrying the Gleaner tag that has not registered
   within a configured time after boot is terminated.
7. **No canary.** Heartbeats carry the image version. A new version means a new image,
   and the brain replaces every worker still on the old one.

## Calling services

Clients call a gateway over gRPC with TLS on its public port (17620). One call carries one
HTTP request, which the gateway hands to a worker over the private network as it is, so
services keep speaking plain HTTP. The [Python client](sdk/python) looks like `requests`:

```python
import gleaner

s = gleaner.Session("203.0.113.10:17620", workload="solver", token="glc_...", cert_sha256="9f2c...")
r = s.post("/solve", json={"x": 1}, timeout=30)
```

- **Tokens** are created with `POST /api/v1/tokens`; the brain hands their hashes to every
  gateway with each heartbeat. The gateway's certificate is self-signed on first start and
  its fingerprint is in `GET /api/v1/gateways`; clients pin it.
- **Slots.** Each worker takes as many requests at once as it has slots. A new request goes
  to the ready worker with the lowest share of slots in use. When every slot is taken it
  waits at the gateway, and fails with `RESOURCE_EXHAUSTED` shortly before its deadline,
  without having been sent anywhere.
- **Sticky sessions.** Calls with the same `affinity` key go to the same worker, for
  protocols whose state lives in one process. The first call takes a slot, held until the
  client releases it or two minutes pass without a call. If that worker is gone, the call
  fails with `FAILED_PRECONDITION`.
- **Failures are never hidden.** A response from the service, 5xx included, is returned as
  is. If the worker cannot be reached or does not answer, the call fails with
  `UNAVAILABLE` or `DEADLINE_EXCEEDED`. The gateway opens a new connection for every
  request, so the Go HTTP client never replays one on a broken keep-alive connection.
- **Metrics.** Gateways report per-workload request counts, failures, rejections and a
  latency histogram with each heartbeat; agents report machine CPU and memory every 15
  seconds. The brain stores them per minute as `throughput`, `p95_ms`, `error_rate`,
  `rejected`, `cpu_percent` and `memory_used_gib` in `GET /api/v1/metrics`, so you can see
  whether `cpu_per_slot` and `memory_gib_per_slot` fit the service.

Bodies are gzip compressed on the wire and may be up to 64 MiB each way.

## Placement

For every (region, machine type) pair Gleaner computes

```
effective cost = instance price × (1 + stability weight × reclaim rate) / region preference weight
```

and finds the minimum-cost combination for which the slots meet the target and measured
p95 latency stays within the SLA. The search space is small, so exhaustive search is
enough.

Two weights are left to you:

- **stability weight**: how much a high reclaim rate should cost
- **region preference weight**: bias toward or away from specific regions

Throughput, p95 and reclaim rate are accumulated from heartbeats. A region or machine type
that has never run the service gets a benchmark round before it receives real traffic.

### Sizing

A workload says what one slot (one concurrent request, one worker thread) needs:

```json
{ "name": "solver", "cpu_per_slot": 0.8, "memory_gib_per_slot": 0.6, "target_concurrency": 100 }
```

Every worker keeps one vCPU and `placement.reserved_memory_gib` for the system, so a
16 vCPU, 16 GiB machine with 0.5 GiB reserved takes min(15 / 0.8, 15.5 / 0.6) = 18 slots.
In each region the optimizer tries one instance type, or two types where the second tops
up the first, for every slot count up to the target. It then picks how many slots each
region takes so the total effective cost is lowest, with at least two machines in all so
one reclaim never takes the whole service down. Nothing forces a split: if one region is
clearly cheapest, everything lands there; lower its `max_instances` or preference weight
to push part of it elsewhere. On Alibaba Cloud spot prices measured on 2026-12-07:

| Slots (0.8 vCPU, 0.6 GiB each) | cn-heyuan | cn-hangzhou |
| --- | --- | --- |
| 20 | 16c16G + 4c4G, ¥0.202/h | 8c8G + 12c24G, ¥0.290/h |
| 100 | 5 × 16c16G + 12c12G, ¥0.949/h | 2 × 32c64G + 2 × 12c24G, ¥1.238/h |

`POST /api/v1/placement/sizing` runs the same optimizer for any slot size and count in the
regions you choose, enabled or not, so the console can answer "what would 100 slots cost
in Heyuan" before anything is launched.

### Choosing machines

Gleaner does not keep a fixed list of instance types. Every hour it reads what each region
sells as spot in every zone, with specs and the cloud's interruption rate, and reads spot
prices for the types it needs. The `machines` settings decide what the brain may launch:

```json
"machines": {
  "family_levels": ["enterprise"],
  "arch": "amd64",
  "min_cpu": 2,
  "max_cpu": 32,
  "max_interruption_rate": 0.05,
  "list_mode": "deny",
  "list": []
}
```

An offering is one instance type in one zone, and it must pass every condition. `list` holds
instance types or families. In `allow` mode only listed ones are launched. In `deny` mode
everything else is. The price comparison shows every type that passes the filters in the
regions you pick, marks the ones the brain would not launch and says why, so the console can add a
cheap new family to the list in one click.

On Alibaba Cloud the spot price per vCPU is flat within a family, and one vCPU per machine
is kept for the system, so larger machines cost less per usable core. Larger sizes are
not always cheaper, though: their spot price can sit at the on-demand price while smaller
sizes of the same family are discounted 80%. Prices are therefore read per type, never
extrapolated.

## Plugins

Every moving part of Gleaner is an interface: the cloud, the placement optimizer and the
workload. Each implementation is a self-contained type that can be swapped in or removed
without touching the rest. Implementations register themselves at compile time, the same
way `database/sql` drivers do.

### Cloud

A cloud is a driver in package `cloud`. A driver has two halves: a `Provider` used by the
brain, and a `Metadata` used by the agent running on the instance.

```go
// Provider talks to a cloud from the control plane.
type Provider interface {
    Regions(ctx context.Context) ([]string, error)
    // every spot instance type on sale in every zone, without prices
    Catalog(ctx context.Context, region string) ([]Offering, error)
    // spot price of one type in each zone
    SpotPrices(ctx context.Context, region, instanceType string) ([]SpotPrice, error)
    Launch(ctx context.Context, spec LaunchSpec) (Instance, error)
    Terminate(ctx context.Context, ids []string) error
    List(ctx context.Context, tags map[string]string) ([]Instance, error)
    Close() error
}

// Metadata reads the instance's own information from inside the instance.
type Metadata interface {
    InstanceID(ctx context.Context) (string, error)
    UserData(ctx context.Context) (string, error)
    WatchReclaim(ctx context.Context) (<-chan ReclaimNotice, error)
}

func init() {
    cloud.Register("mycloud", cloud.Driver{
        NewProvider: newProvider, // func(raw json.RawMessage) (cloud.Provider, error)
        NewMetadata: newMetadata, // func() (cloud.Metadata, error)
    })
}
```

| Driver | Status |
|---|---|
| `local` | Done. Instances are child processes. A local metadata endpoint serves instance ID, user data and reclaim notices, and reclaims can be triggered by hand or at a random rate. For development and CI |
| `alicloud` | Next. ECS preemptible instances |
| `tencentcloud` | Planned. CVM spot instances |

### Optimizer

An optimizer turns observed state and demand into a placement plan: how many instances of
which type in which region.

```go
type Optimizer interface {
    Plan(ctx context.Context, state State, demands []Demand) (Plan, error)
}
```

Built in: `cost`, the formula in [Placement](#placement). When the target does not fit
within the instance limits, it places as much as fits and marks the plan infeasible; it
never scales a running service to zero because the full target is out of reach.

### Workload

A workload is a deploy script plus environment variables. Every worker runs the script
as root at boot and whenever the workload changes. It starts the service so that it
listens on `PORT`, or replaces the one a previous deploy started, and exits 0. Its first
line picks the interpreter: `#!/bin/bash` (the default), `#!/usr/bin/make -f`,
`#!/usr/bin/env python3`, or anything else installed on the worker. The gateway then
health-checks the service over HTTP and sends it work.

```bash
#!/bin/bash
set -e
docker load -i "$GLEANER_ARTIFACTS/solver.tar.gz"
docker rm -f solver 2>/dev/null || true
docker run -d --name solver -p "$PORT:8080" solver:latest
```

Pull from a registry, or upload the image or a tar.gz to the brain (`PUT
/api/v1/artifacts/{name}`) and list it in the workload's `artifacts`. Workers download
uploaded files through their gateway, which fetches each one from the brain once.
Several workloads can share one script from `scripts` and differ only in their env. See
[docs/workloads.md](docs/workloads.md) for the full contract.

Changing the script, the env or an uploaded file, or pressing redeploy, updates the
workers in place, one per group at a time: the gateway stops giving the worker new work,
waits for in-flight requests, the worker runs the script for the new revision, and takes
work again once healthy. If the script fails, the rollout stops there: the other workers
keep serving the old revision and no worker is launched with the failing one until the
workload changes again.

An out-of-process gRPC protocol for third-party plugins is planned, so that a new cloud
can be added without forking Gleaner.

## Relay mode (optional)

Some workers should compute but should not reach the network themselves. They may need to
stay sandboxed, or the client may need to keep its own network identity. In relay mode,
each outbound request the worker needs is sent back to the client over the same gRPC
stream. The client performs the request and streams the response back to the worker.

Relay traffic is compressed with zstd. Stable static resources can be listed in a URL
allowlist: the client sends a content hash first and only sends the body when the worker
does not already have it.

Because one call may take several round trips, the latency between client and gateway
adds up quickly. Placement therefore uses measured end-to-end latency instead of
theoretical values.

## Temporary machines and jobs

`gleaner spot` is a separate subcommand that does not use the scheduler: it opens
temporary spot machines on request, over MCP and REST, with persistent volumes that
hibernate to snapshots, and keeps long jobs running across reclaims by checkpointing and
resuming on a new machine. See [docs/spot.md](docs/spot.md).

## Roadmap

| Version | Scope |
|---|---|
| v0.1 | `local` and `alicloud` drivers, agent, single-region gateway, reclaim drain and replacement, spending limits |
| v0.1.x | `tencentcloud` driver |
| v0.2 | Multiple regions, client-side weighted routing and failover between two replicas, relay mode |
| v0.3 | Brain adjusts desired capacity per region from measured data, built-in benchmark rounds |
| Later | More providers, out-of-process provider protocol |

## Non-goals

- Stateful workloads and anything that needs checkpointing in the scheduler (`gleaner spot` jobs cover checkpointed batch work)
- Replacing Kubernetes or a general-purpose scheduler
- Long-running jobs that cannot be retried

## License

Apache-2.0
