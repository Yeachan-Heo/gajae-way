# `@gajae-gateway/relay`

Lightweight hosted OAuth + WebSocket relay that lets operators connect Slack to a local `gajae-way` employee with a single browser login (`gajaeway connect slack`) — zero developer portal navigation and zero manual token copying.

## How it works

1. The CLI runs `gajaeway connect slack --relay-url https://relay.example.com`.
2. The relay creates a short-lived device-code pairing session and prints a verification link plus a one-time verification code (`XXXX-XXXX`) in your terminal.
3. You enter that code at `/v1/oauth/slack/verify`, complete Slack OAuth (**Allow**), and the relay signs a restart-safe workspace-scoped `gwrelay_v1.…` token (HMAC-SHA256) and returns the credentials to the waiting CLI. The relay keeps its copy until the CLI has saved the files and deleted the session, or until the session expires after 10 minutes, so a dropped poll response can be retried while the waiting CLI run continues polling. A failed credential write ends that run without deleting the session; a new CLI run starts a new pairing session and cannot retrieve the old credentials. The verification POST binds the browser to the session with an HttpOnly `SameSite=Lax` cookie; the OAuth callback exchanges the code only when that cookie matches and otherwise rejects the request without consuming state.
4. `gajaeway-slack` connects to `/v1/connections/open` → `/v1/ws` using standard Socket Mode envelopes, while posting replies directly to Slack via its workspace `xoxb-…` bot token. Every Slack envelope is delivered to exactly one adapter connection per workspace (the most recently connected live connection), never broadcast to all connections, and only that connection's acknowledgement is accepted. A Slack webhook waits for explicit adapter `{ envelope_id }` acknowledgement before returning HTTP 200; it returns HTTP 503 when no adapter is connected, when the assigned connection disconnects before acknowledging, or when no acknowledgement arrives within the relay ACK timeout (default 2,500ms). Pending deliveries are not queued in memory or retransmitted after a 503.
5. Because relay tokens are HMAC-signed with the required, independent `GAJAEWAY_RELAY_TOKEN_SECRET`, existing workspaces reconnect automatically across single-instance relay restarts and redeploys without re-running OAuth. The relay refuses to start when `GAJAEWAY_RELAY_TOKEN_SECRET` is missing or equals `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET`, so a leaked Slack webhook signing secret cannot be used to forge relay tokens. Rotating the token signing secret invalidates previously issued tokens, so connected workspaces must re-run pairing (`gajaeway connect slack`) after a key change.

> **Deployment note:** Run `@gajae-gateway/relay` as a single stateful WebSocket instance (or pin each workspace's traffic to one instance). Connection tickets, WebSocket connections, pairing sessions, and in-flight webhook waits live in process memory; the relay does not support horizontal replicas.
>
> **Pairing session cap and admission limit:** Each relay instance holds at most 1,024 active pairing sessions; expired sessions are pruned before counting, and new `POST /v1/connect/sessions` requests beyond the cap are rejected with HTTP 429 without evicting existing sessions. Separately, each client address may create 32 pairing sessions per 10 minutes (IPv6 clients are counted per /64); further requests receive HTTP 429 with `Retry-After`. Behind a proxy, set `GAJAEWAY_RELAY_CLIENT_IP_HEADER` to the header in which the proxy reports the client address, such as `x-forwarded-for`. It is required when `GAJAEWAY_RELAY_PUBLIC_URL` is `https://`. For a comma-separated header the relay uses the last entry, so the proxy must append or overwrite it, and clients must not be able to reach the relay without going through the proxy. Requests without a valid address in that header share one limit. An attacker with many addresses can still fill the global cap, so keep abuse controls at the ingress as well.

> **Device-code risk:** The one-time code is displayed only in the operator's terminal. Never enter a code sent to you by someone else: entering another person's code in your browser and approving the Slack OAuth screen delivers the resulting workspace credentials to the terminal session that created that code. The verification page warns operators about this and the browser cookie check blocks approvals that happen outside the browser that entered the code, but it cannot protect a user who deliberately enters someone else's code.

## Deploying your own relay

1. Generate the hosted Slack App Manifest pointing at your relay URL:
   ```sh
   gajaeway setup --slack-manifest --relay-url https://relay.example.com --open
   ```
2. Set environment variables and run:
   ```sh
   export GAJAEWAY_RELAY_PUBLIC_URL="https://relay.example.com"
   export GAJAEWAY_RELAY_TOKEN_SECRET="..."  # required; independent from the Slack signing secret
   export GAJAEWAY_RELAY_SLACK_CLIENT_ID="..."
   export GAJAEWAY_RELAY_SLACK_CLIENT_SECRET="..."
   export GAJAEWAY_RELAY_SLACK_SIGNING_SECRET="..."
   bun packages/relay/src/main.ts
   ```

   `GAJAEWAY_RELAY_TOKEN_SECRET` is required and must differ from `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET`; startup fails otherwise. There is no fallback to the Slack signing secret.

   **Rotation after exposure:** the two secrets protect different trust boundaries and must be rotated separately:
   - **Slack webhook signing secret exposed:** rotate the Slack app signing secret in the Slack app configuration, update `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET` to the new value, and restart the relay. Webhook handlers verify requests with `config.slack.signingSecret`, so rotating only `GAJAEWAY_RELAY_TOKEN_SECRET` leaves a holder of the exposed secret able to forge fresh, timestamp-valid webhook requests for connected workspaces. Relay-token-secret rotation is not remediation for a leaked Slack signing secret.
   - **Relay token secret exposed:** rotate `GAJAEWAY_RELAY_TOKEN_SECRET` and restart the relay. Previously issued relay tokens become invalid, so connected workspaces must re-pair with `gajaeway connect slack`. Rotating `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET` alone does not invalidate relay tokens.
3. Or build with the included [`Dockerfile`](Dockerfile) for Fly.io, Railway, Cloud Run, or any container host. Keep the deployment at one replica; do not put multiple relay replicas behind ordinary load balancing.
