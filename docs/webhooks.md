# Webhooks to https receivers

A push queue sends to `http` URLs only. Blood's TLS has not been audited, and Blood's own security policy says not to use it in production. To reach an `https` receiver, run a small proxy on the same machine that speaks TLS for Systole:

```text
Systole ── http, inside this machine ──> Caddy ── https ──> receiver
```

The receiver gets the same body and the same `webhook-id`, `webhook-timestamp` and `webhook-signature` headers, so its signature check still works. Caddy checks the receiver's certificate and speaks TLS 1.2 as well as 1.3.

## Set it up

1. Install [Caddy](https://caddyserver.com/docs/install) and save this as `Caddyfile`, with your receiver's host instead of `hooks.example.com`:

   ```caddyfile
   {
   	admin off
   }

   http://127.0.0.1:9000 {
   	bind 127.0.0.1
   	reverse_proxy https://hooks.example.com {
   		header_up Host {http.reverse_proxy.upstream.host}
   		header_up -X-Forwarded-For
   		header_up -X-Forwarded-Host
   		header_up -X-Forwarded-Proto
   	}
   	log
   }
   ```

   `Host` tells the receiver which site you want. If its URL has a port, use `{upstream_hostport}` there. The forwarded headers would only describe your own machine, and some receivers answer `http` in them with a redirect.

2. Start it with `caddy run --config Caddyfile`.

3. Point the queue at the proxy, with the receiver's path:

   ```sh
   curl -X PUT http://127.0.0.1:7717/v1/queues/orders -H 'content-type: application/json' \
     -d '{"push":{"url":"http://127.0.0.1:9000/hooks/orders","secret":"whsec_..."}}'
   ```

For another receiver, add another block with its own port. Keep `bind 127.0.0.1`: anyone who can reach the port can send requests to your receiver from your machine. They can't sign them.

With Docker, let Caddy share Systole's network, and the same file works:

```sh
docker run -d --network container:systole -v "$PWD/Caddyfile:/etc/caddy/Caddyfile:ro" caddy:2
```

## Alerts to Slack and Discord

[Alerts](design.md#alerts-for-people) tell a channel about jobs that failed for good or are held (from 0.3.0, not released yet). Slack and Discord take only `https`, so add a block like the one above with its own port, `hooks.slack.com` or `discord.com` as the host, and the path of your webhook URL in the alert:

```sh
curl -X PUT http://127.0.0.1:7717/v1/alerts/ops -H 'content-type: application/json' \
  -d '{"url":"http://127.0.0.1:9001/services/T000/B000/XXXX","format":"slack","queues":["orders"]}'
curl -X POST http://127.0.0.1:7717/v1/alerts/ops/test
```

Leave `log` out of that block: whoever knows the path can write to your channel. The second command sends a test message and says what went wrong, with the errors below. `GET /v1/alerts` shows what each alert still has to tell and why its last delivery failed.

## When a delivery fails

The job's `error`, and each entry in its `attempts`, say why. They never contain the URL, the secret or anything the receiver sent.

| Error | Meaning |
|---|---|
| `HTTP 404` | The receiver answered with this status. `410` fails the job for good, other errors are retried |
| `HTTP 302 (redirects are not followed)` | Use the final URL |
| `HTTP 502` | From the proxy: it could not reach the receiver, or refused its certificate. Caddy's log says which |
| `host name not found` | Or the DNS server didn't answer. Blood's client can't tell the two apart |
| `connection refused`, `host unreachable`, `could not connect`, `connection lost` | Nothing listens there, or the network is broken |
| `the host has no IPv4 address` | IPv6 is not supported yet |
| `the host resolves to a link-local address, which is not allowed` | Those addresses serve cloud credentials |
| `timed out while connecting` | No connection within 10 seconds |
| `timed out waiting for an answer` | No complete answer within 29 seconds. Answer early, and do slow work afterwards |
| `answer larger than 1 MiB`, `invalid HTTP answer`, `connection closed before the answer ended` | The receiver answered badly |

All but the `HTTP` ones start with `Webhook delivery failed: `. `systole_webhook_deliveries_total` [counts them by kind](metrics.md).

## When a request must not be sent twice

A receiver can do its work and then lose the connection. Systole can't tell that from a request that never arrived, so by default it sends again. For a payment, add the job with `"on_lost": "hold"`. Then such a delivery makes the job `held`, and a person decides after a look at the receiver:

```sh
systole settle 42   # the work was done
systole retry 42    # it was not: send again
systole cancel 42   # leave it
```

- **Held:** `timed out waiting for an answer`, `connection lost`, `connection closed before the answer ended`, `answer larger than 1 MiB`, `invalid HTTP answer`, and `the server stopped before the answer came`. A server that was killed finds out when the lease runs out, and then the error is `lease expired`.
- **Retried as usual:** every status, and everything where nothing was sent, such as `host name not found`, `connection refused` or `timed out while connecting`.

Through a proxy, `HTTP 502` or `504` comes from the proxy, which may have passed the request on. Systole sees a status, so it retries. Let the receiver check `webhook-id` too: it is the same for every delivery of a job.

## With `--allow-unaudited-tls`

For tests, or if you accept the risk, `systole serve --allow-unaudited-tls` sends to `https` URLs itself. It speaks TLS 1.3 only, while many receivers still have 1.2 only. It trusts the roots of the operating system, and there is no setting for others. On Linux those are in `/etc/ssl/certs/ca-certificates.crt`. The Docker image has that file from 0.3.0 on (not released yet). Without it every delivery fails with `this machine has no trusted root certificates`.

More errors are possible then, such as `TLS certificate rejected: expired`, `issued for another host`, `no path to a trusted root`, or `the receiver does not support TLS 1.3`. `apps/systole/tests/tls.mjs` shows which certificates it refuses.
