# Console

The Gleaner console is a web UI for the brain. It lives in its own repository and talks to
the brain only through the HTTP API described in [`api/openapi.yaml`](../api/openapi.yaml).
That file is the contract. Generate the client from it rather than writing request code by
hand, and regenerate when it changes.

The console is never on the request data path. If it is down, nothing else is affected.

## Connecting to the brain

- Base URL: `<brain address>/api/v1`. The user enters the brain address and the admin
  token on first launch.
- Every request sends `Authorization: Bearer <admin token>`. A `401` means the token is
  wrong or missing.
- `EventSource` cannot set headers, so `/events/stream` also accepts `?token=<admin token>`.
- The brain answers CORS preflight for the origins listed in its config file.
- Errors always have the shape `{"error": {"code": "...", "message": "..."}}`. Branch on
  `code`, show `message`.

## Data conventions

- Times are RFC 3339 in UTC. Display them in the browser's time zone.
- Money is a plain number. The currency is in the nearest `currency` field.
- Nullable fields are `null` when the value is not known yet, for example throughput before
  an instance has served traffic. Show a dash, not zero.
- Unknown enum values and unknown fields inside `Event.data` must be tolerated. New event
  types will be added.

## Pages

| Page | Shows | Endpoints |
|---|---|---|
| Overview | Capacity vs target per workload, instance counts by state, spend now / today / this month against caps, month-end projection, active alerts | `GET /overview`, `GET /metrics?name=capacity`, live updates from `/events/stream` |
| Gateways | Each regional gateway: status, last heartbeat, address, capacity, in-flight, workers by state | `GET /gateways`, `GET /gateways/{id}`, `GET /instances?gateway_id=` |
| Instances | Table filterable by region, workload, state. Per row: zone, type, price, state, version, uptime, throughput, p95. Actions: drain, terminate | `GET /instances`, `POST /instances/{id}/drain`, `POST /instances/{id}/terminate` |
| Workloads | Target vs current concurrency, SLA vs measured p95, how the slots are spread over regions and each region's traffic share | `GET /workloads` |
| Placement | Candidate table with price, measured throughput, p95, reclaims per day, effective cost and status. Current plan with current vs desired counts. A what-if panel: edit weights or limits, preview the resulting plan, then save | `GET /placement/candidates`, `GET /placement/plan`, `POST /placement/preview`, `PUT /settings` |
| Events | Timeline, filterable by type, region, instance. Reclaim recoveries show notice → drained → replacement ready, with total seconds and failed requests | `GET /events`, `/events/stream` |
| Cost | Spend by day, region, instance type or workload over a chosen range, with month-end projection | `GET /cost`, `GET /metrics?name=spend_per_hour` |
| Settings | Forms for regions, budget, placement, workloads, images, gateway relay cache. History of changes. Client token management | `GET/PUT /settings`, `GET /settings/history`, `GET /drivers`, `GET /drivers/{driver}/regions/{region}/offerings`, `/tokens` |
| Prices | Every region's spot offerings that pass the filters, cheapest per usable vCPU first, with gateway prices. Rows the brain would not launch show why; buttons add a type or family to the `machines` allow or deny list. A sizing panel takes slot CPU, slot memory and slot count and shows the cheapest machines per chosen region | `GET /drivers/{driver}/price-comparison`, `POST /placement/sizing`, `PUT /settings` |

A pause banner is shown on every page while `paused` is true, with a resume button.
Emergency actions (`pause`, `drain-all`, `terminate-all`) sit in one place, behind a
confirmation where the user types the action name. The brain also requires that name in
the request body.

### The Events page matters most

Each reclaim produces a `recovery.completed` event whose `data` is a `Recovery`: when the
notice arrived, when the old instance finished draining, when its replacement started
taking work, and how many requests had to be retried. A table or chart of recoveries over
days is the main evidence that spot capacity is stable enough to rely on. Give it a
dedicated view: recoveries per day, recovery time distribution, failed requests per
recovery.

## Editing settings

`GET /settings` returns the whole document with a `version`. The form edits a copy and
sends it back with `PUT /settings` carrying the same `version`. A `409` with code
`version_conflict` means someone else saved first: reload and show what changed.

Before saving placement-related changes, offer `POST /placement/preview` with the draft so
the user sees the resulting plan and its hourly cost.

Cloud credentials are never shown or edited in the console. They live in the brain's config.

## Language and layout

- English by default, with a Simplified Chinese translation.
- Overview, Events and Cost must work on a phone. The other pages may assume a desktop.

## Live updates

Open one `EventSource` to `/events/stream` for the whole app and fan events out to pages.
Messages carry no SSE `event` field, so listen with `onmessage` and read the event type
from `data.type`; new event types arrive without any change on the console side.
On reconnect the browser resends `Last-Event-ID` automatically. Pages refetch the affected
resource when a relevant event arrives. For example, an `instance.*` event invalidates the
instance list and the overview.

`GET /events` accepts `since` and `until` (RFC 3339) to bound a time range, for example
the last 30 days of `recovery.completed`.

`Recovery.failed_requests` is `null` while the data plane is not reporting. Show it as
unknown and leave it out of totals; never count it as 0.

## Running a real backend locally

See "Try it locally" in the [README](../README.md). The example brain config allows the
origins `http://localhost:5173`, `http://127.0.0.1:5173`, `http://localhost:4173` and
`http://127.0.0.1:4173`. Instances are reclaimed at random about six times per hour each,
so the Events page fills with real reclaims and recoveries within minutes.
