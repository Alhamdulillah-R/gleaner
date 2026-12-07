# Workloads

A workload is what Gleaner keeps running on the workers: a deploy script, its
environment, and the files it needs.

## The script

Every worker runs the script as root, at boot and on every redeploy. It should:

- start the service so that it listens on `PORT`, or replace the one an earlier deploy
  started (the old one is still running when a redeploy starts);
- exit 0.

A non-zero exit, or running longer than `deploy_timeout_seconds`, is a failure. What the
script prints, up to the last 4 KiB, shows up in the `deploy.failed` event and in the
workload's `deploy_failure`.

The first line picks the interpreter, the same way a shebang does:

| First line | Runs with |
| --- | --- |
| none | `bash` |
| `#!/bin/bash` | bash |
| `#!/usr/bin/make -f` | make, so the script is a Makefile and its first target runs |
| `#!/usr/bin/env python3` | Python 3 |

Anything else installed on the worker works too. Images the brain builds on Alibaba
Cloud have docker, make and python3.

The script should exit once the service is started, not wait for it: use `docker run -d`,
a systemd unit, or `nohup ... &`. The gateway health-checks `health_check.path` on `PORT`
and only sends work once it answers 200.

Environment:

| Variable | Value |
| --- | --- |
| everything in `env` | as set in the workload |
| `PORT` | port the service must listen on |
| `GLEANER_CORES` | vCPUs left after reserving one for the system |
| `GLEANER_SLOTS` | requests this worker takes at once |
| `GLEANER_WORKLOAD` | workload name |
| `GLEANER_REVISION` | revision being deployed |
| `GLEANER_DIR` | a directory the script may keep state in, such as a pid file |
| `GLEANER_ARTIFACTS` | where the workload's `artifacts` are |

## Two ways to configure

**One script per workload.** Put the script in the workload's `script`. Good for a
service that needs special handling.

**A shared script plus env.** Put the script in the settings' `scripts` list, and set the
workload's `script_name` to its name and `script` to `""`. Workloads that share it tell
themselves apart by `env`. Editing the shared script redeploys every workload that uses it.

```bash
#!/bin/bash
set -e
docker load -i "$GLEANER_ARTIFACTS/$IMAGE_FILE"
docker rm -f "$SERVICE" 2>/dev/null || true
docker run -d \
  --name "$SERVICE" \
  --restart unless-stopped \
  -p "$PORT:$CONTAINER_PORT" \
  -e "MAX_SESSIONS=$GLEANER_SLOTS" \
  "$IMAGE"
```

with, for one workload, `"env": {"SERVICE": "turnstile", "IMAGE_FILE": "turnstile.tar.gz",
"IMAGE": "turnstile:latest", "CONTAINER_PORT": "23990"}` and `"artifacts":
["turnstile.tar.gz"]`. [`examples/alicloud/brain.json`](../examples/alicloud/brain.json)
has a complete one.

## Getting the service onto the worker

Either way works; the script decides.

- **Pull it.** `docker login` and `docker pull` from your registry, `git clone`, or
  download a release. Keep credentials in `env`.
- **Upload it to the brain.** Any file: a tar.gz of the service, a zip, or an image saved
  with `docker save myservice:latest | gzip > myservice.tar.gz`.

  ```sh
  curl -X PUT --data-binary @myservice.tar.gz \
    -H "Authorization: Bearer $ADMIN_TOKEN" \
    https://brain.example:17600/api/v1/artifacts/myservice.tar.gz
  ```

  Then list `myservice.tar.gz` in the workload's `artifacts`. Before running the script,
  the worker downloads it from its gateway, checks its SHA-256 and puts it in
  `GLEANER_ARTIFACTS`. The gateway fetches each file from the brain once and keeps it, so
  a region far from the brain downloads it across the internet only once. Files are kept
  on the worker between deploys and only downloaded again when their content changes.
  Gateways delete cached files the brain no longer has.
- **Import it from a registry.** Give the brain the image and, for a private registry,
  a user and a short-lived token; it pulls the image once and stores it as an artifact in
  `docker save` format. Workers then get it like an uploaded file and never talk to the
  registry, so the token can expire.

  ```sh
  curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
    -d '{"image": "registry.cn-hangzhou.aliyuncs.com/team/turnstile:v3", "username": "...", "password": "..."}' \
    https://brain.example:17600/api/v1/artifacts/turnstile.tar/import
  ```

  The image is loaded on the worker both as `.../turnstile:v3` and as `.../turnstile:latest`,
  so a script can always run `<repository>:latest`. Importing the same repository again,
  with any tag, replaces the artifact and rolls the workers. `GET /api/v1/artifacts/imports`
  shows progress.

## Updating

A workload's `revision` is a hash of everything a worker runs: the script (after
resolving `script_name`), `env`, the content of its artifacts, port, health check, deploy
timeout and `generation`. When it changes, the workers update in place, one per group (a
replica on one instance type in one region) at a time:

1. the gateway stops giving the worker new work and waits for its in-flight requests and
   sticky sessions to finish (instance state `updating`);
2. the worker downloads changed artifacts and runs the script for the new revision;
3. once the service answers its health check, the worker takes work again
   (`instance.redeployed`), and the next one starts.

So any of these rolls the workers:

- saving the settings with a changed script, env or artifact list;
- uploading new content under an artifact name a workload uses;
- `POST /api/v1/workloads/{name}/redeploy`, which bumps `generation`: for when the
  script pulls `:latest` and the image behind it changed.

`GET /api/v1/workloads` shows `revision`, `instances` and `up_to_date_instances` for
progress; each instance has the `revision` it runs.

## Logs

**Deploy runs.** Every run of the deploy script on every worker, successful or not, is
recorded with its revision, start and end time, exit code and output, and kept for 7
days, also after the worker is gone. `GET /api/v1/workloads/{name}/deploys` lists them,
`GET /api/v1/deploys/{id}/output` returns what one run printed. Output over 256 KiB keeps
the first 16 KiB and the last 240 KiB.

**Service logs.** Set the workload's `log_command` to a command that prints the service's
log and keeps running. The worker starts it after each successful deploy, with the same
environment as the deploy script, and restarts it when it exits. Its first line can pick
the interpreter like the deploy script.

```bash
docker logs -f --tail 0 "$SERVICE"         # a container started by the script
journalctl -fu myservice -o cat            # a systemd unit
tail -F /var/log/myservice.log             # a log file
```

Workers send what it prints to their gateway every 5 seconds, at most 64 KiB each time;
a service that prints more loses the rest, marked by a `[gleaner] dropped N bytes of log
output` line. The gateway forwards it to the brain, which keeps up to 100 MiB per worker
and deletes it when the worker is released.

- `GET /api/v1/instances/{id}/logs?tail=200` returns the last lines;
- `GET /api/v1/instances/{id}/logs/stream?tail=200` follows them as Server-Sent Events,
  about 5 seconds behind.

## When the script fails

The rollout stops at the first failure:

- the worker that failed is released (`deploy_failed`);
- the other workers keep serving the old revision;
- no worker is launched or redeployed with the failing revision, so a broken script does
  not burn through new instances. Workers lost to reclaims are not replaced either, until
  you fix it;
- the workload's `deploy_failure` and a critical `deploy_failed` alert say which worker
  failed and what the script printed.

A redeployed worker that does not take work again within `deploy_timeout_seconds` plus
the register timeout counts as failed too.

Saving the workload with any change clears the failure and the rollout continues with the
new revision. There is no automatic rollback; to go back, save the previous script or
upload the previous file.
