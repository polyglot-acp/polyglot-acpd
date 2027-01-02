# yingzao-acpd

Minimal stateless-disk **Polyglot Yingzao** ACP execution engine speaking the `v2.1` binary-framed envelope protocol over `stdin` / `stdout`.

## Responsibilities
- **Race-free Windows supervision**: spawns ACP child processes with `CREATE_SUSPENDED | CREATE_NO_WINDOW`, assigns the suspended process to an anonymous Win32 Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + IOCP `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`), refuses to run if Job Object assignment fails, and only then calls `ResumeThread`. Hard-killing `yingzao-acpd` or closing `stdin` terminates the child and all grandchildren with zero orphans.
- **Linux supervision**: places the child in its own process group (`setpgid(0, 0)`, checked) and sets `PR_SET_PDEATHSIG(SIGKILL)`. *(Note: macOS hard-kill parent-death supervision requires a parent-exit watchdog and is not yet claimed.)*
- **Single-FIFO ACP ordering**: one stdout reader delivers notifications, incoming requests, RPC responses, and EOF in exact wire order — eliminating last-delta vs prompt-completion races and `session/load` replay deadlocks.
- **Non-blocking bounded output**: `evt.live` sheds freely when host stdout lags; non-lifecycle facts track explicit `gap` ranges and flush proactively when capacity returns; critical lifecycle facts (`hook.opened`, `turn.ended`, etc.) use a bounded send timeout and tear down cleanly if host stdout is wedged dead.
