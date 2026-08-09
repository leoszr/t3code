# Pi

T3 Code can run Pi as a provider through Pi's RPC mode.

## Requirements

- Install Pi so the `pi` command is available to the T3 Code server.
- Configure at least one model and its credentials in Pi.
- Add a Pi provider instance in **Settings → Providers**.

Use **Binary path** when Pi is not available as `pi` on the server's `PATH`. Optional launch
arguments are passed to Pi before T3 Code's required RPC arguments.

T3 Code discovers the models available to Pi and shows them as `provider/model` entries. Sessions
are persisted by Pi and can resume after the T3 Code server restarts.

Pi currently supports only **Full access** in T3 Code. Approval-required modes are rejected rather
than silently granting broader access.
