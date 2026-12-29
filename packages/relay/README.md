# `@gajae-gateway/relay`

Lightweight hosted OAuth + WebSocket relay that lets operators connect Slack to a local `gajae-way` employee with a single browser login (`gajaeway connect slack`) — zero developer portal navigation and zero manual token copying.

## How it works

1. The CLI runs `gajaeway connect slack --relay-url https://relay.example.com`.
2. The relay creates a short-lived pairing session and opens the Slack OAuth login screen.
3. After one click (**Allow**), the relay exchanges the OAuth code, signs a restart-safe workspace-scoped `gwrelay_v1.…` token (HMAC-SHA256), and hands the credentials once to the waiting CLI.
4. `gajaeway-slack` connects to `/v1/connections/open` → `/v1/ws` using standard Socket Mode envelopes, while posting replies directly to Slack via its workspace `xoxb-…` bot token. Every Slack envelope is delivered to exactly one adapter connection per workspace (the most recently connected live connection), never broadcast to all connections; retransmissions stay pinned to that assigned connection, only that connection's acknowledgement is accepted, and failover to another connection happens only after the assignee disconnects. Delivered envelopes stay queued in memory until acknowledged and are retransmitted on a timer and reconnect; count/byte/retention limits reject overflow with HTTP 503. The queue itself is process-local and not persisted across relay restarts.
5. Because relay tokens are HMAC-signed with `GAJAEWAY_RELAY_TOKEN_SECRET` (defaulting to `GAJAEWAY_RELAY_SLACK_SIGNING_SECRET`), existing workspaces reconnect automatically across relay restarts and redeploys without re-running OAuth. Rotating the token signing secret invalidates previously issued tokens, so connected workspaces must re-run pairing (`gajaeway connect slack`) after a key change.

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
