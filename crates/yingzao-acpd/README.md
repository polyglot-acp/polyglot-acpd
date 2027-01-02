# yingzao-acpd

Minimal stateless-disk **Polyglot Yingzao** ACP execution engine speaking the `v2.1` binary-framed envelope protocol over `stdin` / `stdout`.

## Responsibilities
- Spawn and supervise the target ACP CLI child process inside a Win32 Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + IOCP drain) or Unix process group (`setpgid` + `killpg`) so force-killing `yingzao-acpd` or closing `stdin` leaves **zero orphan CLI processes**.
- Adapt ACP NDJSON JSON-RPC 2.0 (`initialize`, `session/new`, `session/load`, `session/prompt`, `session/cancel`, `session/update`, `session/request_permission`) to `v2.1` envelopes (`turn.started`, `evt.live`, `evt.fact`, `hook.opened`, `hook.closed`, `resume.updated`, `turn.ended`).
- Never hold sole copies of durable history, never block reading child `stdout` when host output lags (sheds oldest `evt.live` fragments first), and never wait on `engine.ack` before exiting.
