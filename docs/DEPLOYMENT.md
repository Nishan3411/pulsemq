# Deploying PulseMQ

PulseMQ is one static binary with the dashboard inside. A broker needs a data
directory and two ports: the binary protocol (7150) and HTTP (7160).

**Status of this guide.** The local run, settings through environment variables, backup,
restore, disk replacement and rolling restart were carried out on macOS arm64. The compose cluster was
run on linux/arm64, including the loss and return of one broker. The nginx example has **not been run yet**, and
neither has the image on linux/amd64.

## Local run

```sh
go build -o bin/pulsemq ./cmd/pulsemq
bin/pulsemq cluster          # three brokers, data in .pulsemq, stop with Ctrl-C
bin/pulsemq broker           # or a single broker, data in ./data
```

Without tokens everybody who can connect is an administrator, so a broker without an admin
token refuses to listen on anything but loopback.

## Settings

All settings are environment variables, listed with their defaults in
[`.env.example`](../.env.example). `pulsemq broker -h` shows the matching flags. A
three-broker cluster on three machines needs, on each:

```sh
PULSEMQ_ID=1                              # 2 and 3 on the others
PULSEMQ_LISTEN=0.0.0.0:7150
PULSEMQ_HTTP=127.0.0.1:7160               # behind a proxy on the same machine
PULSEMQ_PEERS=1=10.0.0.1:7150,2=10.0.0.2:7150,3=10.0.0.3:7150
PULSEMQ_DATA_DIR=/var/lib/pulsemq
PULSEMQ_ADMIN_TOKEN_FILE=/etc/pulsemq/admin-token
PULSEMQ_CLIENT_TOKEN_FILE=/etc/pulsemq/client-token
PULSEMQ_CLUSTER_TOKEN_FILE=/etc/pulsemq/cluster-token
```

Generate each token with `openssl rand -hex 32`. A data directory remembers its broker ID and
cluster, and a broker refuses to start on somebody else's.

Use three brokers, or five to survive two failures. Two are worse than one: both must be up.

### Choosing the fsync policy

| `PULSEMQ_FSYNC` | A killed process | A power cut on one broker | A power cut on a majority at once |
|---|---|---|---|
| `always` | nothing lost | nothing lost | nothing lost |
| `interval` (default) | nothing lost | restored from the other replicas | the last ~100 ms of acknowledged messages can be lost |
| `never` | nothing lost | restored from the other replicas | whatever the OS had not written yet |

Pick `always` if the brokers share a power supply and the data matters. On the test laptop it
costs about 97% of the produce throughput (see the README). The process-kill column is covered by the
end-to-end tests; the power-cut columns follow from the design and were not tested with real power cuts.

## Containers

```sh
cp .env.example .env         # fill in the three tokens
docker compose up --build -d
docker compose ps            # health comes from `pulsemq healthcheck`
```

The image is built in stages, runs as uid 65532 without a shell, and keeps its data in `/data`. The
compose file starts three brokers with a named volume each (`data-1` to `data-3`) and publishes
their ports on 127.0.0.1 only. Three containers on one host protect against a crashed process,
not against losing the host.

Clients inside the network use `broker-1:7150,broker-2:7150,broker-3:7150`; from the host,
`127.0.0.1:7150`. A client only talks to addresses it was configured with, so nothing has to be
advertised to it.

## Health, metrics, shutdown

- `GET /healthz` answers as soon as the process serves requests; use it for liveness.
- `GET /readyz` returns 503 until a controller is elected; use it for readiness. Do not restart
  brokers because of it, since that makes an election take longer.
- `GET /metrics` serves Prometheus text and needs the client token if tokens are set.
  `deploy/prometheus.yml` and `deploy/grafana/pulsemq.json` are a start. The queries were checked against
  the metric names and labels of a live broker, but the dashboard was not loaded into a Grafana.
- `SIGTERM` hands leadership to other brokers, flushes, and exits, within 10 seconds. Give the service
  manager more than that (compose uses 20 s).

Worth an alert: `pulsemq_under_replicated_partitions > 0` for some minutes, a growing
`pulsemq_group_lag`, `pulsemq_dlq_pending > 0`, any increase of `pulsemq_corrupt_reads_total` or
`pulsemq_group_expired_unread_total` (messages deleted before a group read them), and disk space.

## TLS

Brokers do not speak TLS.

**Dashboard and HTTP API:** put a reverse proxy in front. With nginx on the same machine:

```nginx
server {
    listen 443 ssl;
    server_name queue.example.com;
    ssl_certificate     /etc/ssl/queue.pem;
    ssl_certificate_key /etc/ssl/queue.key;

    location / {
        proxy_pass http://127.0.0.1:7160;
        proxy_set_header Host 127.0.0.1;   # a loopback broker rejects other names (DNS rebinding)
        proxy_read_timeout 60s;            # polls wait up to 45 seconds
        client_max_body_size 32m;
    }
}
```

**Binary protocol:** the client libraries do not speak TLS either. Tokens and messages cross the
network in clear text, between clients and brokers and between brokers. Keep port 7150 on a private network,
or run it through a tunnel such as WireGuard. Do not expose it to the internet.

## Backup and restore

A consistent copy needs the whole cluster stopped:

```sh
# stop every broker (SIGTERM), then on each machine
tar -C /var/lib/pulsemq -czf pulsemq-broker-1.tgz .
# start the brokers again
```

To restore, stop all brokers, empty every data directory, unpack each broker's own archive into its
directory, and start them. Messages, positions, retry counts and dead letters return to the moment of the
copy. Never restore a single broker of a running cluster from an archive: it would have forgotten votes and
messages it already confirmed.

There is no online backup. A consumer group that writes messages elsewhere is the usual substitute.

## Replacing a broker or its disk

1. Check that the dashboard shows every other replica in sync.
2. Stop the broker. Start it with the same ID and an empty data directory.
3. It copies everything from the others. Wait until everything is in sync before touching another one.

Step 1 matters: an empty broker no longer knows what it confirmed. If a second replica is behind at that
moment, the two together could elect a leader without the newest messages.

After restarts, `pulsemq leaders balance` spreads the leaders over the brokers again. This is not automatic.

## Upgrade

Take a backup. Then, one broker at a time: SIGTERM, replace the binary, start, wait until everything is in sync.
Clients keep running and retry on their own; the rolling-restart test does this under load with no failed send.
That test uses the same version on both sides. This is the first version, so an upgrade between two different
versions has never been done.

## The public site

`site/` is separate from the broker and optional. `npm ci` in both `web` and `site`, then `npm run build` in `site`, writes static
files to `site/out`, which any web server or static host can serve. For a path below the domain, such as GitHub Pages, set
`SITE_BASE=/pulsemq` for the build. It has not been deployed so far. After a change that affects failover, run
`python3 site/scripts/data.py` first, or the page shows old recordings.

## Before real use

PulseMQ is a portfolio project and has not run in production. Before trusting it with data that matters:

- run it for weeks under your own load, with real machine and network failures between separate hosts;
  so far all brokers ran on one laptop;
- decide on TLS or a private network, and rotate the tokens (a change needs a restart of each broker);
- plan the size of the cluster: brokers and replicas cannot be added to a running one;
- set up alerts, disk-space monitoring, off-site backups, and practise a restore;
- have the code reviewed for security by somebody else.
