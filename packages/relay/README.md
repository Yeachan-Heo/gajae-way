# `@gajae-gateway/relay`

Lightweight hosted OAuth + WebSocket relay that lets operators connect Slack to a local `gajae-way` employee with a single browser login (`gajaeway connect slack`) — zero developer portal navigation and zero manual token copying.

## How it works

1. The CLI runs `gajaeway connect slack --relay-url https://relay.example.com`.
2. The relay creates a short-lived device-code pairing session and prints a one-time verification code (`XXXX-XXXX`) in your terminal.
3. You enter that code at `/v1/oauth/slack/verify`, complete Slack OAuth (**Allow**), and the relay signs a restart-safe workspace-scoped `gwrelay_v1.…` token (HMAC-SHA256) and hands the credentials once to the waiting CLI.
4. `gajaeway-slack` connects to `/v1/connections/open` → `/v1/ws` using standard Socket Mode envelopes, while posting replies directly to Slack via its workspace `xoxb-…` bot token.
5. Slack webhooks wait for explicit adapter `{ envelope_id }` acknowledgement before returning HTTP 200 (returning HTTP 503 if disconnected or unacknowledged so Slack retries). Because relay tokens are HMAC-signed with `GAJAEWAY_RELAY_TOKEN_SECRET` (defaulting to `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET`), existing workspaces reconnect automatically across single-instance relay restarts without re-running OAuth.

> **Deployment note:** Run `@gajae-gateway/relay` as a single stateful WebSocket instance (or pin workspace traffic to one instance). Connection tickets and active WebSockets live in process memory.

## Deploying your own relay

1. Generate the hosted Slack App Manifest pointing at your relay URL:
   ```sh
   gajaeway setup --slack-manifest --relay-url https://relay.example.com --open
   ```
2. Set environment variables and run:
   ```sh
   export GAJAEWAY_RELAY_PUBLIC_URL="https://relay.example.com"
   export GAJAEWAY_RELAY_SLACK_CLIENT_ID="..."
   export GAJAEWAY_RELAY_SLACK_CLIENT_SECRET="..."
   export GAJAEWAY_RELAY_SLACK_SIGNING_SECRET="..."
   # Optional dedicated token signing secret (defaults to SLACK_SIGNING_SECRET):
   # export GAJAEWAY_RELAY_TOKEN_SECRET="..."
   bun packages/relay/src/main.ts
   ```
3. Or build with the included [`Dockerfile`](Dockerfile) for Fly.io, Railway, Cloud Run, or any container host.
