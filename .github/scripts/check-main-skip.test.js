'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  GITHUB_COMPARE_MAX_FILES,
  evaluateMainSkip,
  isCacheKeyOrCiFile,
  runMainSkipGate,
} = require('./check-main-skip.js');

const BEFORE_SHA = '1'.repeat(40);
const MAIN_SHA = '2'.repeat(40);
const PR_HEAD_SHA = '3'.repeat(40);
const TREE_SHA = '4'.repeat(40);
const OTHER_TREE_SHA = '5'.repeat(40);
const CHECK_NAME = 'Rust fmt, clippy, test (Linux)';

function makeContext(overrides = {}) {
  return {
    eventName: 'push',
    ref: 'refs/heads/main',
    sha: MAIN_SHA,
    repo: { owner: 'acme', repo: 'demo-app' },
    payload: { before: BEFORE_SHA, after: MAIN_SHA },
    ...overrides,
  };
}

function makeGithub(overrides = {}) {
  return {
    rest: {
      repos: {
        listPullRequestsAssociatedWithCommit: async () => ({
          data: [
            {
              number: 42,
              merged_at: '2026-01-01T00:00:00Z',
              merge_commit_sha: MAIN_SHA,
              base: { ref: 'main' },
              head: { sha: PR_HEAD_SHA },
            },
          ],
        }),
        compareCommitsWithBasehead: async () => ({
          data: {
            status: 'ahead',
            files: [{ filename: 'crates/acpd-core/src/lib.rs' }],
          },
        }),
        ...overrides.repos,
      },
      git: {
        getCommit: async ({ commit_sha }) => {
          if (commit_sha === MAIN_SHA || commit_sha === PR_HEAD_SHA) {
            return { data: { sha: commit_sha, tree: { sha: TREE_SHA } } };
          }
          throw new Error(`unexpected commit_sha: ${commit_sha}`);
        },
        ...overrides.git,
      },
      checks: {
        listForRef: async () => ({
          data: {
            total_count: 1,
            check_runs: [
              {
                id: 1001,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'success',
                app: { slug: 'github-actions' },
              },
            ],
          },
        }),
        ...overrides.checks,
      },
    },
  };
}

test('skips when all four conditions hold', async () => {
  const result = await evaluateMainSkip({
    github: makeGithub(),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(result.skip, true);
  assert.match(result.reason, /PR #42/);
});

test('does not skip on pull_request or non-main ref', async () => {
  const prResult = await evaluateMainSkip({
    github: makeGithub(),
    context: makeContext({ eventName: 'pull_request', ref: 'refs/pull/42/merge' }),
    checkName: CHECK_NAME,
  });
  assert.equal(prResult.skip, false);

  const branchResult = await evaluateMainSkip({
    github: makeGithub(),
    context: makeContext({ ref: 'refs/heads/feat/example' }),
    checkName: CHECK_NAME,
  });
  assert.equal(branchResult.skip, false);
});

test('condition (a): does not skip when no merged PR matches merge_commit_sha', async () => {
  const result = await evaluateMainSkip({
    github: makeGithub({
      repos: {
        listPullRequestsAssociatedWithCommit: async () => ({
          data: [
            {
              number: 42,
              merged_at: null,
              merge_commit_sha: MAIN_SHA,
              base: { ref: 'main' },
              head: { sha: PR_HEAD_SHA },
            },
          ],
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(result.skip, false);
  assert.match(result.reason, /expected 1 merged PR/);
});

test('condition (b): does not skip when tree SHAs differ', async () => {
  const result = await evaluateMainSkip({
    github: makeGithub({
      git: {
        getCommit: async ({ commit_sha }) => ({
          data: {
            sha: commit_sha,
            tree: { sha: commit_sha === MAIN_SHA ? TREE_SHA : OTHER_TREE_SHA },
          },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(result.skip, false);
  assert.match(result.reason, /tree SHA mismatch/);
});

test('condition (c): uses latest check run and rejects skipped/failed/in-progress runs', async () => {
  const failedLatest = await evaluateMainSkip({
    github: makeGithub({
      checks: {
        listForRef: async () => ({
          data: {
            total_count: 2,
            check_runs: [
              {
                id: 1001,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'success',
                app: { slug: 'github-actions' },
              },
              {
                id: 1002,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'failure',
                app: { slug: 'github-actions' },
              },
            ],
          },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(failedLatest.skip, false);

  const skippedRun = await evaluateMainSkip({
    github: makeGithub({
      checks: {
        listForRef: async () => ({
          data: {
            total_count: 1,
            check_runs: [
              {
                id: 1003,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'skipped',
                app: { slug: 'github-actions' },
              },
            ],
          },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(skippedRun.skip, false);

  const rerunSucceeded = await evaluateMainSkip({
    github: makeGithub({
      checks: {
        listForRef: async () => ({
          data: {
            total_count: 2,
            check_runs: [
              {
                id: 1001,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'failure',
                app: { slug: 'github-actions' },
              },
              {
                id: 1002,
                name: CHECK_NAME,
                status: 'completed',
                conclusion: 'success',
                app: { slug: 'github-actions' },
              },
            ],
          },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(rerunSucceeded.skip, true);
});

test('condition (d): does not skip when lockfile, Cargo.toml, build.rs, or .github file changed', async () => {
  const triggerPaths = [
    'Cargo.lock',
    'Cargo.toml',
    'crates/acpd-core/Cargo.toml',
    'crates/acpd-core/build.rs',
    'rust-toolchain.toml',
    '.cargo/config.toml',
    '.github/workflows/ci.yml',
    '.github/scripts/check-main-skip.js',
  ];

  for (const filePath of triggerPaths) {
    assert.equal(isCacheKeyOrCiFile(filePath), true, `expected match for ${filePath}`);
    const result = await evaluateMainSkip({
      github: makeGithub({
        repos: {
          compareCommitsWithBasehead: async () => ({
            data: { status: 'ahead', files: [{ filename: filePath }] },
          }),
        },
      }),
      context: makeContext(),
      checkName: CHECK_NAME,
    });
    assert.equal(result.skip, false, `expected no skip for ${filePath}`);
  }

  assert.equal(isCacheKeyOrCiFile('crates/acpd-core/src/lib.rs'), false);
  assert.equal(isCacheKeyOrCiFile('AGENTS.md'), false);
});

test('condition (d): fails open when compare diff hits 300-file API cap or diverges', async () => {
  const truncated = await evaluateMainSkip({
    github: makeGithub({
      repos: {
        compareCommitsWithBasehead: async () => ({
          data: {
            status: 'ahead',
            files: Array.from({ length: GITHUB_COMPARE_MAX_FILES }, (_, i) => ({
              filename: `crates/acpd-core/src/file_${i}.rs`,
            })),
          },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(truncated.skip, false);
  assert.match(truncated.reason, /300-file API cap/);

  const diverged = await evaluateMainSkip({
    github: makeGithub({
      repos: {
        compareCommitsWithBasehead: async () => ({
          data: { status: 'diverged', files: [] },
        }),
      },
    }),
    context: makeContext(),
    checkName: CHECK_NAME,
  });
  assert.equal(diverged.skip, false);
});

test('fails open to full run on any GitHub API error and writes outputs via runMainSkipGate', async () => {
  const outputs = {};
  const warnings = [];
  const infos = [];
  const core = {
    setOutput: (k, v) => {
      outputs[k] = v;
    },
    warning: (msg) => warnings.push(msg),
    info: (msg) => infos.push(msg),
  };

  const result = await runMainSkipGate({
    github: makeGithub({
      checks: {
        listForRef: async () => {
          throw new Error('HTTP 503 Service Unavailable');
        },
      },
    }),
    context: makeContext(),
    core,
    checkName: CHECK_NAME,
  });

  assert.equal(result.skip, false);
  assert.equal(outputs.skip, 'false');
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /fail-open/);
});
