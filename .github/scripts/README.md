# `.github/scripts/`

Shared CI helper scripts invoked by workflows under `.github/workflows/`.

## Responsibility Index

- `check-main-skip.js`: Implements the strict 4-condition, fail-open duplicate-test skip gate for `push` runs on `refs/heads/main`.
  - **Callers (upstream):** `.github/workflows/ci.yml` (`spec-validate`, `rust-workspace`, `rust-windows`) via `actions/github-script@v7`.
  - **Callees (downstream):** GitHub REST API (`repos.listPullRequestsAssociatedWithCommit`, `git.getCommit`, `checks.listForRef`, `repos.compareCommitsWithBasehead`).
- `check-main-skip.test.js`: Deterministic unit tests (`node --test`) verifying all four gate conditions, pagination, cache-key matching, and fail-open behavior on API errors.
