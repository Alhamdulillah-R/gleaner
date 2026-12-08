# Deploying on Alibaba Cloud

From an empty Alibaba Cloud account to a service answering through Gleaner. Follow the
steps in order; each one ends with a check, so you know it worked before going on.

| Step | What you do | Takes |
| --- | --- | --- |
| [1. RAM user](#1-ram-user) | Create the account the brain calls the cloud with | 5 min |
| [2. Brain host](#2-brain-host) | Launch one small always-on machine | 5 min |
| [3. Install the brain](#3-install-the-brain) | Binary, certificate, config, systemd | 10 min |
| [4. Enable a region](#4-enable-a-region) | Brain builds network and image there | 3 min, unattended |
| [5. Import a gateway](#5-import-a-gateway) | Launch the region's entry machine, run one script | 5 min |
| [6. Add a service](#6-add-a-service) | Describe your service; brain launches workers | 2 min + boot |
| [7. Call it](#7-call-it) | Client key, SDK | 2 min |

Where something fails, see [Troubleshooting](#troubleshooting) at the end.

## 1. RAM user

The brain needs an AccessKey to look up prices and launch and release spot instances.
Never give it the main account's key: create a RAM user that can only do what Gleaner
does.

1. RAM console → **Identities → Users → Create User**. Name it `gleaner`, tick
   **Using permanent AccessKey to access** (OpenAPI access) only, no console login.
2. Save the AccessKey ID and secret the page shows. The secret is shown once; if you
   lose it, create a new key and delete the old one.
3. **Permissions → Policies → Create Policy → JSON**, paste
   [`examples/alicloud/ram-policy.json`](../examples/alicloud/ram-policy.json), name it
   `GleanerBrain`.
4. Back on the user, **Add Permissions** → the `GleanerBrain` policy, scope the whole
   account.

What the policy allows and why:

| Actions | Used for |
| --- | --- |
| `ecs:Describe*` listed in the policy | Prices, stock, interruption rates, instance types, images, instances, security groups |
| `ecs:RunInstances`, `ecs:DeleteInstances` | Launching and releasing spot workers and the temporary image builder |
| `ecs:CreateImage`, `ecs:DeleteImage`, `ecs:DeleteSnapshot` | Building each region's worker image, and deleting unused ones together with their snapshots (the cloud keeps and bills an image's snapshot after the image is gone) |
| `ecs:CreateSecurityGroup`, `ecs:AuthorizeSecurityGroup` | The security group of a region's network |
| `ecs:RunCommand`, `ecs:DescribeCloudAssistantStatus`, `ecs:DescribeInvocationResults` | Setting up the image builder and upgrading imported gateways in place (Cloud Assistant) |
| `vpc:CreateVpc`, `vpc:CreateVSwitch`, `vpc:Describe*` | A region's VPC and one vswitch per zone |
| `ecs:TagResources`, `vpc:TagResources` | Tags on what it creates (`gleaner-network`, the worker tags) |

The policy grants these actions on every resource of the account (`"Resource": "*"`), so
keep the key as carefully as an ECS admin key.

If you are only trying Gleaner out, the system policies `AliyunECSFullAccess` and
`AliyunVPCFullAccess` work too; switch to `GleanerBrain` before running it for real.

The account itself must be able to buy pay-as-you-go instances (real-name verification,
balance or a payment method). Launch one small pay-as-you-go instance by hand once if you
are not sure; whatever stops you there stops the brain too.

**Check:** with the [aliyun CLI](https://help.aliyun.com/zh/cli/) configured with the new
key, `aliyun sts GetCallerIdentity` prints `"IdentityType": "RAMUser"` and
`aliyun ecs DescribeRegions` lists regions.

## 2. Brain host

One always-on Linux machine runs the brain. It is the control plane only: no client
traffic passes through it, and the workers keep serving if it is down for a while.

- **Size:** 2 vCPU, 2 GiB is plenty (we run `ecs.e-c1m1.large`).
- **Billing:** pay-as-you-go or subscription, **not spot**; it must not be reclaimed.
- **Region:** any. It does not have to be where the workers are; gateways and new
  machines reach it over its public address.
- **OS:** Ubuntu 24.04, x86-64.
- **Public IP:** yes, a fixed one (static public IP or EIP). Gateways and new machines
  connect to it.
- **Security group:** allow inbound TCP **17600** from anywhere (gateways, the image
  builder, the console), and 22 from your own address for SSH.

**Check:** you can SSH in, and `curl -s ifconfig.me` prints the public IP you will put
in the config.

## 3. Install the brain

All commands as root on the brain host.

**Binary.** Build it on any machine with Go (`GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go
build -trimpath -ldflags "-s -w" -o gleaner ./cmd/gleaner`) or take it from a release, and
copy it over:

```sh
mkdir -p /opt/gleaner/bin /etc/gleaner /var/lib/gleaner
install -m 755 gleaner /opt/gleaner/bin/gleaner
```

The brain also hands this same file to every gateway and worker, so it must be the
Linux x86-64 build.

**Certificate.** Without a domain, generate a self-signed one for the public IP:

```sh
/opt/gleaner/bin/gleaner cert -hosts 203.0.113.10 -cert /etc/gleaner/brain.crt -key /etc/gleaner/brain.key
chmod 600 /etc/gleaner/brain.key
```

Gateways you import learn its fingerprint from the install script; you only need the
printed `brain_cert_sha256` for a gateway you start from a config file.

**Config.** Start from [`examples/alicloud/brain.json`](../examples/alicloud/brain.json)
and save it as `/etc/gleaner/brain.json` (mode 600, it holds secrets). Change:

| Field | Set to |
| --- | --- |
| `public_url` | `https://<public IP>:17600` |
| `admin_token` | A random string, at least 16 characters. The console and the API log in with it |
| `gateway_secret` | Another random string, at least 16 characters |
| `drivers.alicloud.access_key_id` / `access_key_secret` | The RAM user's key from step 1 |
| `drivers.alicloud.regions` | Remove it, unless you want workers in an existing VPC (see below) |
| `cors_origins` | The address the console is served from, if it runs on another origin |
| `settings` | Initial settings: regions, budget, machines, workloads. Read **only on the first start**; afterwards change settings through the console or `PUT /api/v1/settings` |

Random strings: `openssl rand -hex 24`.

`drivers.alicloud.regions` is for an existing VPC: give a region's `security_group_id`
and one `vswitches` entry per zone, and the brain launches there instead of creating its
own network. Without it the brain creates a VPC per region (step 4).

**Service.** `/etc/systemd/system/gleaner-brain.service`:

```ini
[Unit]
Description=Gleaner brain
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/opt/gleaner/bin/gleaner brain -config /etc/gleaner/brain.json
WorkingDirectory=/var/lib/gleaner
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
```

```sh
systemctl daemon-reload
systemctl enable --now gleaner-brain
journalctl -u gleaner-brain -f
```

A config error makes it exit at once with the field named in the log, for example
`admin_token (at least 16 characters)`.

**Check:** from your own machine,

```sh
curl -sk https://203.0.113.10:17600/api/v1/overview -H "Authorization: Bearer <admin_token>"
```

returns JSON. A browser warns about the self-signed certificate; open the URL once and
accept it before pointing the console at it.

## 4. Enable a region

Put the region in the settings with `"enabled": true` (console: Settings page, or the
initial `settings` in the config):

```json
{ "driver": "alicloud", "region": "ap-northeast-1", "enabled": true, "preference_weight": 1, "max_instances": 4, "max_spot_price": null }
```

`max_instances` caps the region's workers, all services together. Set `budget.max_per_hour`
and `budget.max_per_day` before anything else: the brain never spends past them.

The brain then, unattended:

1. creates a VPC, a vswitch per zone and a security group, tagged `gleaner-network`; the
   group lets everything through inside the VPC and opens TCP 17620 (the gateway's client
   port) to the internet (`region.network_ready`);
2. builds the worker image on a temporary spot instance and deletes the instance
   (`image.built`, about 2 minutes, sometimes much longer when the builder type is short).

**Check:** `GET /api/v1/regions` shows the region with `network_ready: true`, a `network`
(security group and subnets) and an image. No worker starts until the region also has a
gateway.

## 5. Import a gateway

Every region with workers needs one gateway: clients connect to it, and it forwards to
the workers over the private network. The brain does not buy it, because you choose its
size and especially its bandwidth plan.

1. ECS console, same region: launch a machine (we use `ecs.e-c1m1.large`, Ubuntu 24.04,
   not spot) **in the VPC, a vswitch and the security group** that
   `GET /api/v1/regions` lists under `network`, with a public IP. Its bandwidth is the
   region's bandwidth: every request and response passes through it.
2. `POST /api/v1/gateways {"driver": "alicloud", "region": "ap-northeast-1"}` (console:
   Gateways page) returns `install_script`.
3. Run it once as root on the machine within 24 hours (paste it into a root shell, or
   save it and `bash install.sh`).

**Check:** `GET /api/v1/gateways` shows the gateway `online` with its
`public_bandwidth_mbps` and load. Monitoring, alerts and replacing a gateway:
[gateways.md](gateways.md).

## 6. Add a service

A service is a script that starts your program on a worker, a port, a health check and
how much CPU and memory one concurrent request takes. Add it on the console's Settings
page or under `workloads` in the settings:

```json
{
  "name": "myservice",
  "script": "#!/bin/bash\nset -e\ndocker load -i \"$GLEANER_ARTIFACTS/myservice\"\ndocker run -d --name myservice --restart unless-stopped -p \"$PORT:8080\" myservice:latest",
  "artifacts": ["myservice"],
  "port": 8080,
  "health_check": { "path": "/health", "interval_seconds": 5 },
  "cpu_per_slot": 0.9,
  "memory_gib_per_slot": 0.7,
  "target_concurrency": 16,
  "sla_p95_ms": 1000
}
```

`target_concurrency` is how many requests run at once across all regions; the brain picks
the cheapest machines that hold that many slots. How to write the script, upload
artifacts and size slots: [workloads.md](workloads.md). How machines are chosen:
[placement.md](placement.md).

**Check:** the event list shows `instance.launched`, then `instance.ready` about a minute
later, and `GET /api/v1/workloads` shows `current_concurrency` reaching the target.

## 7. Call it

1. `POST /api/v1/tokens {"name": "my-client"}` (console: Settings, client tokens) returns
   a `secret` starting with `glc_`. It is shown once.
2. Take the gateway's `public_addr` and `cert_sha256` from `GET /api/v1/gateways`.
3. With the Python SDK in [`sdk/python`](../sdk/python):

```python
import gleaner

session = gleaner.Session("116.62.213.60:17620", workload="myservice",
                          token="glc_...", cert_sha256="<gateway cert_sha256>")
print(session.get("/health").status_code)
```

Requests that must reach the same worker (multi-step sessions) go through
`session.sticky()`; close it when done, or it holds a slot. More in
[README.md#calling-services](../README.md#calling-services).

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Brain log or event says `Forbidden.RAM` / `NoPermission` with an action name | The RAM user lacks that action: add it to the `GleanerBrain` policy |
| `InvalidAccessKeyId.NotFound` / `SignatureDoesNotMatch` | Wrong key or secret in `brain.json`, or the key was disabled |
| Brain exits at start naming a config field | Fix that field; `settings` errors only matter on the first start |
| Region never gets `network_ready` | `GET /api/v1/regions` shows its `stage` and `last_error`, and a `region.setup_failed` event says why; usually a missing permission or the region's VPC quota |
| `image.*` events stuck or failing | The builder type (`builder_instance_type`) has no spot stock in that region; set another, or wait |
| Workers launch but never get `ready` | The `deploy.failed` event links the script's full output; otherwise check the service's health check path and port; `register_timeout_minutes` later the brain releases them |
| No worker launches at all | No online gateway in the region, the budget cap is reached, or no instance type fits `machines` and the slot size: `GET /api/v1/placement/plan` says which |
| Install script fails on the gateway machine | It is not in the region's VPC and security group, has no public IP, or the script is older than 24 hours |
| Client gets `UNAUTHENTICATED` | Wrong client key, or the gateway has not reached the brain yet |
| Client gets `UNAVAILABLE: no ready worker` | The service has no ready worker in that region; see the two rows above |

Upgrading later: [upgrade.md](upgrade.md).
