# Notifications

The brain pushes events to webhooks you list in the settings. It does not talk to any
chat, mail or SMS service itself: point the webhook at a small function of your own, or
at a service that accepts JSON.

```json
"notifications": {
  "webhooks": [
    {
      "name": "ops",
      "url": "https://example.com/gleaner-hook",
      "events": ["gateway.overloaded", "gateway.lost", "budget.cap_hit", "instance.launch_failed", "deploy.failed"],
      "secret": "change-me"
    }
  ]
}
```

- `events` takes event types, prefixes such as `gateway.*`, or `*`. The types are listed
  under `EventType` in [the API](../api/openapi.yaml).
- Each event is a POST with the `Event` JSON as body and the headers `X-Gleaner-Event`,
  `X-Gleaner-Event-Id` and, with a `secret`, `X-Gleaner-Signature: sha256=<hex HMAC-SHA256
  of the body>`.
- Any 2xx is success. Otherwise the brain retries after 2 s, 10 s and 1 min, then drops the
  event for that webhook and raises a `notification_failed` alert, which clears on the
  next success. Delivery is at least once and not ordered; dedupe by `id`.
- `POST /api/v1/notifications/webhooks/{name}/test` sends one `notification.test` event and
  returns whether it arrived.

A receiver that forwards to a chat bot, in Python:

```python
import hashlib, hmac, json, os
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import Request, urlopen

SECRET = os.environ["GLEANER_HOOK_SECRET"].encode()
BOT = os.environ["BOT_URL"]  # any endpoint that takes {"text": ...}

class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        sig = "sha256=" + hmac.new(SECRET, body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, self.headers.get("X-Gleaner-Signature", "")):
            self.send_response(401); self.end_headers(); return
        event = json.loads(body)
        text = f"[{event['severity']}] {event['type']}: {event['message']}"
        urlopen(Request(BOT, json.dumps({"text": text}).encode(), {"Content-Type": "application/json"}), timeout=5)
        self.send_response(204); self.end_headers()

HTTPServer(("0.0.0.0", 8080), Hook).serve_forever()
```
