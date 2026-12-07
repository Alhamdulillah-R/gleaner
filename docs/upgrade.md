# Upgrading Gleaner

Brain, gateway and agent are the same `gleaner` binary in different roles, and the cloud
drivers are compiled into it. Upgrading Gleaner, including adding support for another
cloud, means replacing that binary. You rarely need to: workloads change without it (see
[workloads.md](workloads.md)).

> Gleaner is pre-alpha. Versions are not guaranteed to talk to each other, so upgrade
> everything in one go, at a quiet time.

## 1. Build

```sh
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o gleaner ./cmd/gleaner
sha256sum gleaner
```

## 2. Replace the brain

The brain runs the binary named in its config under `binaries["linux/amd64"]` and also
hands that file to the instances it builds images for and to its gateways. Replace it in
place and restart:

```sh
install -m 755 gleaner /opt/gleaner/bin/gleaner.new
mv /opt/gleaner/bin/gleaner.new /opt/gleaner/bin/gleaner
systemctl restart gleaner-brain
```

The brain reads the new file's SHA-256 at startup. Workers keep serving while it
restarts; only the API and the control loop pause.

## 3. What follows on its own

- **Imported gateways** see they run an older binary than the brain and reinstall it in
  place through the cloud's remote command service (`gateway.updated`). Client traffic
  through that gateway stops for about ten seconds. Gateways started from a config file
  are upgraded by hand.
- **Workers** are replaced: new workers boot from the region's image, find that its
  gleaner is not the brain's, download the brain's from their gateway, check its SHA-256
  and restart into it, which adds a second or two to boot. The old workers are drained and
  released once enough new ones are ready (`rollout.completed`).
- **Images** are not rebuilt for a new gleaner. They are rebuilt only when the rest of
  the image recipe changes (`image.built`, minutes per region, sometimes much longer);
  no worker is launched in that region until the new image is ready.

Follow it in the console's event list or `GET /api/v1/events`.

## 4. Gateways you run yourself

A gateway in an `external` region is not touched by the brain. Copy the same binary to it
and restart it:

```sh
install -m 755 gleaner /opt/gleaner/bin/gleaner.new
mv /opt/gleaner/bin/gleaner.new /opt/gleaner/bin/gleaner
systemctl restart gleaner-gateway
```

Its workers re-register within 15 seconds. Do this right after the brain, before the
workers are replaced.

Check `journalctl -u gleaner-gateway` right after the restart: a newer version may need
new config keys and exits until they are set. For example, a gateway older than the
client TLS endpoint needs `cert_file` and `key_file` in `/etc/gleaner/gateway.json`.
The files do not have to exist; the gateway generates the certificate on first start.

## Rolling back

Same steps with the previous binary.

## Adding a cloud

1. Implement `cloud.Provider` and `cloud.Metadata` in a new package under `cloud/`, and
   register both in its `init()`.
2. Import the package in `cmd/gleaner/main.go`.
3. Build and upgrade as above.
4. Add the driver's credentials and options to `drivers` in the brain config, restart the
   brain, then enable its regions in the settings.
