# gleaner-client

Call services that Gleaner runs on spot instances, through a gateway, with a
`requests`-like API.

```python
import gleaner

s = gleaner.Session(
    "203.0.113.10:17620",
    workload="solver",
    token="glc_...",            # POST /api/v1/tokens on the brain
    cert_sha256="9f2c...",      # GET /api/v1/gateways, cert_sha256
)

r = s.post("/solve", json={"x": 1}, timeout=30)
r.raise_for_status()
print(r.json(), r.instance_id)
```

A multi-step protocol whose state lives in one worker's memory uses a sticky
session. Every request in it goes to the same worker, which keeps a slot for
it until `close()` or two idle minutes:

```python
with s.sticky() as t:
    sid = t.post("/session", json=...).json()["id"]
    t.get(f"/session/{sid}/next")
    t.delete(f"/session/{sid}")
```

A request is sent at most once; the SDK and the gateway never retry. Failures
raise:

| Exception | Meaning |
| --- | --- |
| `gleaner.Busy` | No slot became free before the timeout. Nothing was sent to a worker. |
| `gleaner.WorkerLost` | The worker a sticky session was on is gone. Start the round over. |
| `gleaner.Unavailable` | The gateway, or the worker mid-request, could not be reached. |
| `gleaner.Timeout` | No response within the timeout. The worker may have handled it. |

HTTP errors from the service are returned as responses; call
`raise_for_status()` to turn them into `gleaner.HTTPError`. Bodies are gzip
compressed on the wire in both directions.
