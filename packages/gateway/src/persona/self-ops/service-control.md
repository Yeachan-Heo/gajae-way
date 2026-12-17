# Service control

Use the supervised command to realign the installed service stack:

```sh
gajaeway ops restart-stack
gajaeway ops restart-stack --status
```

After `--status` reports success, check runtime health with `gajaeway ops cycle --wait 60 --json`. A gated first snapshot starts a bounded wait (1–300 seconds) for recovery. The command prints only the last snapshot and exits nonzero if any gate remains. Investigate those gates; a successful service restart alone does not prove runtime health. Omit `--wait` for an immediate snapshot.

The command acquires the `update` lease and returns after a detached supervisor is queued. It restarts the broker service, then the gateway, then its connected adapters and admin service. On Linux, systemd restarts the broker and gateway units; adapter/admin units follow the gateway dependency. On macOS, the supervisor kickstarts each managed job in that order. A gateway-only restart does not restart the broker.

Before changing services, the detached supervisor asks a live gateway to hold new persona dispatches and waits up to two minutes for accepted turns to finish and their terminal replies to be confirmed by the adapter. Messages arriving during the drain stay queued. If a blocking turn remains at the deadline, the restart fails closed, the dispatch hold is cancelled, and no service is restarted.

Only detached escalated holds can be exempt. The held operation must not be active (no matching `accepted` or `in_flight` report, and no retained acceptance, activity or terminal evidence) and its session host must be proven exited (a successful, non-ambiguous broker inspect names a host pid that `ps` reports gone; a zombie with no live threads counts as gone, while `Zl` is unreadable). The configured retired-hold age bound never replaces host-exit proof: a stale or unknown status does not exempt an aged hold without that proof. Terminal status alone does not rule out background jobs.

A matching `accepted` or `in_flight` report keeps the hold blocking until a matching terminal report arrives, even if the hold crosses the age bound and status becomes unreadable. A mismatched operation or a probe still pending at the deadline blocks. Exemptions are rechecked on every drain poll; recovery readopts the durable hold and pending trigger after restart so a late answer can still land.

Use `gajaeway ops holds` or `gajaeway ops holds --json` to inspect escalated holds by origin and operation reference. Follow `nextOffset` with `--offset N` for subsequent pages. If the diagnostic probe observes a matching `accepted` or `in_flight` report, it preserves that evidence in durable restart-safety state so a later unknown-status drain stays blocked until a matching terminal report; terminal observations are used for the displayed result without clearing the stored fence. Holds awaiting recovery or a probe are conservatively reported as blocking. For ordinary active turns, see the receipt's blocker details.

A gateway that is already unavailable has no live turns to drain. The supervisor then checks that each service came up after the restart and deployed binary; lease-backed services must also have a lease owner whose PID matches the service manager's main PID. A failed check is recorded as `stale` and later steps are skipped. The receipt lives at `$GAJAEWAY_HOME/restart-stack.json`; `--status` reports the last sequence and its step diagnostics.

On the first `update` from a gateway that predates restart draining, the receipt warns that the stack restart relied on durable turn recovery. A manual restart fails closed when the live gateway cannot prepare a drain. On the first `update` from a gateway that predates the repeated-prepare drain cache, the post-stop `gateway.restart.prepare` re-check can still wait the full two-minute drain timeout before the restart-stack supervisor recovers the broker and continues the remaining stack restart; later updates reuse the completed drain without that delay. If the supervisor dies after writing a failed receipt while the replacement gateway still holds the inherited drain, the receipt keeps `drainReleasePending: true`; startup inherits that fence and `gajaeway ops restart-stack --recover --confirm-service-manager-settled` can cancel and clear it.

Do not chain service-manager restart commands by hand: dependency behavior differs between systemd and launchd. When run inline, the sequence stops at the gateway and leaves the adapters on the old binary. On macOS the supervisor runs `launchctl kickstart -k gui/$(id -u)/<label>` for each label. Never use `launchctl bootout`: it removes the job and can leave the bot offline with no automatic recovery. For an update-triggered restart, the supervisor stops the broker, runs journaled broker-agent provisioning in update mode under the broker lease, then starts the broker again. If provisioning is unrecoverable, follow the emitted `gajaeway setup --broker-agent` recovery instruction before restarting the broker. A PID change alone does not prove that the intended configuration or binary loaded; verify service health and a real request path.

A host without a service manager (a container with no `systemd-run`) cannot run the supervisor: the command fails at once, and `--status` reads `failed` with a `detail:` line instead of staying `queued`. Restart such a host through whatever supervises it (for example its container runtime); do not retry restart-stack there.
