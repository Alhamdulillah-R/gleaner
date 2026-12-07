# Workloads

A workload is what Gleaner keeps running on the workers: a Python script with a
`deploy()` function, its environment, and the files it needs.

## The script

Every worker runs the script as root with `python3` (standard library only), at boot and
on every redeploy. The script must define `deploy()`:

- start the service so that it listens on `PORT`, or replace the one an earlier deploy
  started (the old one is still running when a redeploy starts);
- return `True`.

Returning anything else, raising, or running longer than `deploy_timeout_seconds` is a
failure. What the script prints, up to the last 4 KiB, shows up in the `deploy.failed`
event and in the workload's `deploy_failure`.

`deploy()` should return once the service is started, not wait for it to exit: use
`docker run -d`, a systemd unit, or a detached process. The gateway health-checks
`health_check.path` on `PORT` and only sends work once it answers 200.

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

Images the brain builds on Alibaba Cloud have docker installed.

## Two ways to configure

**One script per workload.** Put the script in the workload's `script`. Good for a
service that needs special handling.

**A shared script plus env.** Put the script in the settings' `scripts` list, and set the
workload's `script_name` to its name and `script` to `""`. Workloads that share it tell
themselves apart by `env`. Editing the shared script redeploys every workload that uses it.

```python
import os
import subprocess


def deploy():
    name = os.environ["SERVICE"]
    archive = os.path.join(os.environ["GLEANER_ARTIFACTS"], os.environ["IMAGE_FILE"])
    subprocess.run(["docker", "load", "-i", archive], check=True)
    subprocess.run(["docker", "rm", "-f", name], check=False)
    subprocess.run(
        [
            "docker", "run", "-d",
            "--name", name,
            "--restart", "unless-stopped",
            "-p", os.environ["PORT"] + ":" + os.environ["CONTAINER_PORT"],
            "-e", "MAX_SESSIONS=" + os.environ["GLEANER_SLOTS"],
            os.environ["IMAGE"],
        ],
        check=True
    )
    return True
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

  Then list `myservice.tar.gz` in the workload's `artifacts`. Before calling `deploy()`,
  the worker downloads it from its gateway, checks its SHA-256 and puts it in
  `GLEANER_ARTIFACTS`. The gateway fetches each file from the brain once and keeps it, so
  a region far from the brain downloads it across the internet only once. Files are kept
  on the worker between deploys and only downloaded again when their content changes.

## Updating

A workload's `revision` is a hash of everything a worker runs: the script (after
resolving `script_name`), `env`, the content of its artifacts, port, health check, deploy
timeout and `generation`. When it changes, the workers update in place, one per group (a
replica on one instance type in one region) at a time:

1. the gateway stops giving the worker new work and waits for its in-flight requests and
   sticky sessions to finish (instance state `updating`);
2. the worker downloads changed artifacts and runs `deploy()` with the new revision;
3. once the service answers its health check, the worker takes work again
   (`instance.redeployed`), and the next one starts.

So any of these rolls the workers:

- saving the settings with a changed script, env or artifact list;
- uploading new content under an artifact name a workload uses;
- `POST /api/v1/workloads/{name}/redeploy`, which bumps `generation`: for when the
  script pulls `:latest` and the image behind it changed.

`GET /api/v1/workloads` shows `revision`, `instances` and `up_to_date_instances` for
progress; each instance has the `revision` it runs.

## When deploy() fails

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
