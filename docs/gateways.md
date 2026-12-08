# Gateways

A gateway is the entry of one region: clients send requests to it, it forwards them to the
region's workers over the private network and reports to the brain every 5 seconds. Every
request and response of the region passes through it, so its CPU and bandwidth bound what
the region can serve.

The brain never buys gateways. You launch the machine, so you choose its size, billing and
bandwidth plan, and import it.

## Import

1. Enable the region in the settings and wait until `GET /api/v1/regions` shows
   `network_ready` and a `network`.
2. Launch a Linux machine (systemd, x86-64; Ubuntu 24.04 is what we test on) with a public
   IP, in one of the subnets of `network.subnets` and in the security group
   `network.security_group_id`. That group already lets clients reach port 17620 and
   workers reach port 17610.
3. `POST /api/v1/gateways {"driver": "alicloud", "region": "ap-northeast-1"}` (the console
   has a button) returns `install_script`. Run it once as root on the machine within 24
   hours:

   ```bash
   sudo bash install.sh   # or paste it into a root shell
   ```

   It downloads gleaner from the brain, checks its SHA-256, writes
   `/var/lib/gleaner/join.json` and starts the `gleaner-gateway` service.
4. The gateway enrolls: the brain checks with the cloud that the instance is in that region
   and has a public IP, then hands it its own secret. `GET /api/v1/gateways` shows it
   `online` a few seconds later, and workers start launching behind it.

The install command is single-use. An import that is not used within 24 hours disappears;
`DELETE /api/v1/gateways/{id}` drops it earlier.

When the brain is upgraded, it reinstalls gleaner on imported gateways in place through
the cloud's remote command service (Alibaba Cloud: Cloud Assistant). The machine and its
IP stay the same; traffic stops for a few seconds.

## Monitor

Every heartbeat carries the gateway machine's load. `GET /api/v1/gateways` shows the last
one:

| Field | Meaning |
| --- | --- |
| `load.cpu_percent` | CPU over all cores |
| `load.memory_used_gib` / `memory_total_gib` | Memory in use |
| `load.net_rx_mbps` / `net_tx_mbps` | All NICs except `lo`, public and private together |
| `public_bandwidth_mbps` | Outbound public bandwidth cap, read from the cloud |
| `bandwidth_usage` | `net_tx_mbps / public_bandwidth_mbps`; slightly high, since traffic to workers is counted too |

History is in `GET /api/v1/metrics`, per minute, filter with `gateway=<id>`:
`gateway_cpu_percent`, `gateway_memory_used_gib`, `gateway_net_rx_mbps`,
`gateway_net_tx_mbps`, `gateway_bandwidth_usage`. `traffic_in_mbps` and
`traffic_out_mbps` are the data-plane bytes per workload and gateway, which tells which
service eats the bandwidth.

A `gateway_overloaded` alert (and a `gateway.overloaded` event) fires when CPU stays above
85%, memory above 90% or `bandwidth_usage` above 80% for a minute, and clears after the
value stays below 90% of the line for a minute.

To be told rather than look, send `gateway.overloaded` and `gateway.lost` to a webhook, see
[notifications.md](notifications.md).

## Replace a gateway

When a gateway cannot grow any more (largest size, bandwidth cap), move the region to a new
machine without dropping traffic:

1. Import the new gateway in the same region as above and wait until it is `online`.
2. `POST /api/v1/gateways/{old}/drain`. No new worker goes to the old gateway. Its workers
   are replaced like in a rollout: new ones launch behind the new gateway, and the old ones
   are drained and released only after the new ones are ready.
3. Clients keep using the old gateway's address meanwhile. A client connects to the one
   gateway it is given, so once the old gateway has no ready worker left it relays each
   request over the private network to another online gateway of the region (requests
   with the same affinity go to the same one). Nothing is dropped, but every request now
   crosses two machines and counts against both gateways' bandwidth.
4. When no worker is left behind the old gateway, a `gateway.drained` event fires. Point
   the clients at the new gateway (`public_addr` and `cert_sha256` from
   `GET /api/v1/gateways`), then `DELETE /api/v1/gateways/{old}` and release the machine.

`POST /api/v1/gateways/{id}/resume` stops a replacement; workers that already moved stay.
With several online gateways in a region, new workers go to the one with the fewest, and
any gateway with no ready worker for a workload relays to one that has some, a gateway
being drained included. This covers clients that switch to the new gateway early, and
resuming after a finished replacement. A relayed request is never relayed again.

A gateway started from a config file can be drained the same way. Removing it is refused
while it is still online; stop its service first.
