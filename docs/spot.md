# gleaner spot

`gleaner spot` is a separate, small service: it opens temporary Alibaba Cloud spot
machines (slots) on request and keeps long jobs going across them. It does not use the
brain, gateways or workloads. All state lives in cloud tags, so the service keeps no
database and picks up where it left off after a restart.

```
gleaner spot -config spot.json
```

See `examples/spot/spot.json` for the config and `examples/spot/k8s.yaml` for a
Kubernetes deployment. The same tools are served over MCP at `/mcp` and as REST under
`/v1`, both behind `Authorization: Bearer <token>`.

## Slots

| MCP tool | REST | |
|---|---|---|
| `quote` | `POST /v1/quote` | Cheapest matching offers, with the cloud's interruption rate |
| `new_slot` | `POST /v1/slots` | Launch the cheapest match; returns once ssh answers |
| `list_slots` | `GET /v1/slots` | Live slots, release time, `reclaiming` |
| `extend_slot` | `POST /v1/slots/{name}/extend` | Move the release time |
| `add_services` | `POST /v1/slots/{name}/services` | Connect more cluster services, see below |
| `drop_slot` | `DELETE /v1/slots/{name}` | Flush the volume, release, wait for the volume to detach |

- Every slot has a release time (`ttl_minutes`, 60 to `max_ttl_minutes`), so a forgotten
  slot never runs for long. `max_slots` and `max_spend_per_hour` cap the total.
- `protect` (default true) buys the first hour without reclaims, at roughly 12% more.
- `cpu` and `memory_gib` are minimums. `max_interruption_rate` (0 to 1, as `quote`
  reports it) skips offers the cloud rates above it; offers without a rate are skipped too.
- `os` is `linux` (Ubuntu, root) or `windows` (Server with desktop, `Administrator`, the
  password comes back from `new_slot`). `gpu: true` allows GPU types, including sliced
  vGPU types such as `sgn7i-vws`; Windows slots install the GRID driver at boot.
- Types under 1 GiB of memory (4 GiB on Windows) are skipped unless named.

## Reaching a slot

`CONNECT <slot>:<port>` on the service port opens a TCP tunnel to a live slot, with the
token in `Proxy-Authorization`. Use it from clients whose own route to the slot is slow,
and for RDP, which is only open to `relay_cidrs`. `gleaner forward` turns the tunnel into a
local port:

```
gleaner forward -token-file gleaner.token -listen 127.0.0.1:13389 slot-abc123:3389
```

### Cluster services from a slot

The other direction: a slot reaches a few services next to gleaner, such as a private
registry, without being on that network. Only services listed in the config can be
reached:

```json
"services": {
  "registry": {"target": "10.43.42.252:5000", "slot_port": 5000}
}
```

`new_slot` and `start_job` take `services: ["registry"]`. gleaner keeps an ssh connection
to the slot and asks its sshd for a remote forward, so `127.0.0.1:5000` on the slot leads
to `10.43.42.252:5000` through gleaner. `new_slot` returns once the ports are listening,
and `list_slots` shows them as `services: {"registry": 5000}`. `add_services`
(`POST /v1/slots/{name}/services`) connects more to a live slot.

gleaner only forwards TCP; the service's own login (for example `docker login
127.0.0.1:5000`) is up to the caller. Docker treats `127.0.0.0/8` as an insecure registry,
so plain-HTTP registries work without daemon changes. After a gleaner restart the
forwards come back within a minute.

## Volumes

`new_slot` with `volume: "<name>"` attaches a persistent disk at `/work` (`W:` on
Windows), creating it or restoring it from its snapshot. A volume remembers which OS
formatted it and refuses the other one.

| MCP tool | REST | |
|---|---|---|
| `list_volumes` | `GET /v1/volumes` | attached, idle, hibernating, hibernated, moving |
| `hibernate_volume` | `POST /v1/volumes/{name}/hibernate` | Snapshot, then delete the disk |
| `move_volume` | `POST /v1/volumes/{name}/move` | Copy a hibernated volume to another region |
| `delete_volume` | `DELETE /v1/volumes/{name}` | Delete the disk and its snapshots |

An idle volume hibernates after `hibernate_after_hours`. A disk stays in the zone it was
created in, so slots for it can only launch there.

## Jobs

A job is a long task that should survive reclaims. The caller hands over two scripts:

- `run`: started from the top on every slot; it must continue from what is on the volume.
  Exit 0 means done, anything else means failed (no retry).
- `checkpoint`: called while `run` is still alive when its slot has to go; it must leave
  the volume resumable within 170 s. Afterwards `run`'s processes are killed.

| | `os: linux` (default) | `os: windows` |
|---|---|---|
| scripts | bash, as root | PowerShell, as SYSTEM |
| volume | `/work` | `W:\` |
| job files and logs | `/work/.gleaner/` | `W:\.gleaner\` |
| watchdog | systemd unit `gleaner-job` | scheduled task `gleaner-job` |
| after `checkpoint` | `run`'s process group is killed | `run`'s process tree is killed |

Windows has no SIGINT to send, so a Windows `checkpoint` stops the work itself. Windows
slots also turn off automatic updates, which would reboot them mid-job.

A slot that is lost (or dropped while `run` still writes) does not flush the volume. Write
progress files to a temp file, flush it, then rename it over the old one, and validate what
you read back. On Linux a rename is enough; on NTFS a renamed file that was never flushed
can come back as zeros, so flush it first (`$file.Flush($true)` on a `FileStream`).

| MCP tool | REST |
|---|---|
| `start_job` | `POST /v1/jobs` |
| `job_status` | `GET /v1/jobs/{name}` |
| `list_jobs` | `GET /v1/jobs` |
| `stop_job` | `POST /v1/jobs/{name}/stop` |

The Python client [gleaner-sdk](https://github.com/Alhamdulillah-R/gleaner-sdk) wraps these
and the slot and volume calls.

The job's name is its volume's name. A watchdog on the slot runs the scripts; gleaner
polls it over ssh and moves the job to a new slot with the same volume when:

- the 1 hour protection is about to end (protected jobs only),
- the cloud sends a reclaim notice,
- ssh fails for 3 minutes or the slot disappears (no checkpoint then).

New scripts are drilled first: after 90 s of `run`, gleaner asks for a checkpoint and
resumes on another slot, and the job only starts for real if that works. After a reclaim
or a lost slot, the job avoids that instance type for an hour unless the type was named.
`zone` picks where a new volume goes; `protect: false` skips the protection and relies on
the reclaim notice alone.

A job stops at `done`, `failed`, `deadline`, `over_budget`, `stopped`, or `stalled` when no
slot launches in the volume's zone after three tries. On every stop gleaner posts to the
coin board with the caller's `notify` tag, including the events and the last lines of
`run.log`.

With `hibernate: true` the volume turns into a snapshot as soon as the job stops. Calling
`start_job` again with the same name restores it in the cheapest zone of its region; without
`run` and `checkpoint` it reuses the scripts on the volume. The job's state lived in the
disk's tags, so once the disk is gone the board post is its only record.

Checkpoint scripts for builds should interrupt the compilers as well as make:
`pkill -INT -x make; pkill -INT -x cc1plus`. make alone waits for running compiles to
finish, which takes minutes on large C++ files.
