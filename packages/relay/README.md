# `@gajae-gateway/relay`

Lightweight hosted OAuth + WebSocket relay that lets operators connect Slack or Discord to a local `gajae-way` employee with a single browser login (`gajaeway connect slack` / `gajaeway connect discord`) — zero developer portal navigation and zero manual token copying.

## How it works

1. The CLI runs `gajaeway connect slack --relay-url https://relay.example.com`.
2. The relay creates a short-lived pairing session and opens the Slack/Discord OAuth login screen.
3. After one click (**Allow**), the relay exchanges the OAuth code, issues a workspace-scoped `gwrelay_…` token, and hands the credentials once to the waiting CLI.
4. For Slack, `gajaeway-slack` connects to `/v1/connections/open` → `/v1/ws` using standard Socket Mode envelopes, while posting replies directly to Slack via its workspace `xoxb-…` bot token.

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
   # Optional Discord OAuth pairing:
   export GAJAEWAY_RELAY_DISCORD_CLIENT_ID="..."
   export GAJAEWAY_RELAY_DISCORD_CLIENT_SECRET="..."
   bun packages/relay/src/main.ts
   ```
3. Or build with the included [`Dockerfile`](Dockerfile) for Fly.io, Railway, Cloud Run, or any container host.
