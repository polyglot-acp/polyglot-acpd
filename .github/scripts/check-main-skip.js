'use strict';

// GitHub REST API documented maximum items per page for list endpoints.
const GITHUB_API_PER_PAGE = 100;
// GitHub REST Compare API truncates the `files` array at 300 entries.
const GITHUB_COMPARE_MAX_FILES = 300;
const SHA_RE = /^[0-9a-f]{40}$/i;
const ZERO_SHA_RE = /^0{40}$/;

// Files whose modification invalidates Cargo / CI caches or alters CI definitions.
// When any of these paths change on `main`, the full job MUST run to populate
// fresh `Swatinem/rust-cache@v2` entries and validate workflow changes.
const CACHE_KEY_OR_CI_PATTERNS = [
  /^\.github\//,
  /(^|\/)(Cargo\.lock|Cargo\.toml|rust-toolchain(\.toml)?|build\.rs)$/,
  /(^|\/)\.cargo\/config(\.toml)?$/,
];

function isCacheKeyOrCiFile(filePath) {
  if (typeof filePath !== 'string' || filePath.length === 0) {
    return false;
  }
  const normalized = filePath.replace(/\\/g, '/');
  return CACHE_KEY_OR_CI_PATTERNS.some((pattern) => pattern.test(normalized));
}

async function listAssociatedPulls(github, { owner, repo, commitSha }) {
  const pulls = [];
  for (let page = 1; ; page += 1) {
    const response = await github.rest.repos.listPullRequestsAssociatedWithCommit({
      owner,
      repo,
      commit_sha: commitSha,
      per_page: GITHUB_API_PER_PAGE,
      page,
    });
    const batch = Array.isArray(response?.data) ? response.data : [];
    pulls.push(...batch);
    if (batch.length < GITHUB_API_PER_PAGE) {
      break;
    }
  }
  return pulls;
}

async function listCheckRunsForRef(github, { owner, repo, ref, checkName }) {
  const runs = [];
  for (let page = 1; ; page += 1) {
    const response = await github.rest.checks.listForRef({
      owner,
      repo,
      ref,
      check_name: checkName,
      per_page: GITHUB_API_PER_PAGE,
      page,
    });
    const data = response?.data || {};
    const batch = Array.isArray(data.check_runs) ? data.check_runs : [];
    runs.push(...batch);
    const totalCount = typeof data.total_count === 'number' ? data.total_count : runs.length;
    if (batch.length < GITHUB_API_PER_PAGE || runs.length >= totalCount) {
      break;
    }
  }
  return runs;
}

/**
 * Evaluates the strict 4-condition fail-open duplicate-test skip gate for `push`
 * runs on `refs/heads/main`.
 *
 * Returns `{ skip: true, reason }` ONLY when ALL four conditions hold:
 *   (a) A unique merged PR into `main` exists with `merge_commit_sha === context.sha`;
 *   (b) The `main` commit Git tree SHA equals the PR head commit Git tree SHA;
 *   (c) The latest `github-actions` check run for `checkName` on the PR head
 *       commit is `completed` with conclusion `success`;
 *   (d) Comparing `before...after` shows `status === "ahead"`, is not truncated
 *       at GitHub's 300-file Compare API cap, and touches no lockfile, Cargo
 *       cache-key input, or `.github/` file.
 *
 * Any mismatch, missing metadata, or API failure fails open (`skip: false`).
 */
async function evaluateMainSkip({ github, context, checkName }) {
  try {
    if (!context || context.eventName !== 'push' || context.ref !== 'refs/heads/main') {
      return { skip: false, reason: 'not a push to refs/heads/main' };
    }
    if (typeof checkName !== 'string' || checkName.trim().length === 0) {
      return { skip: false, reason: 'missing checkName' };
    }

    const owner = context.repo?.owner;
    const repo = context.repo?.repo;
    const sha = context.sha;
    const before = context.payload?.before;
    const after = context.payload?.after;

    if (!owner || !repo || !SHA_RE.test(sha || '')) {
      return { skip: false, reason: 'missing repo coordinates or commit SHA' };
    }
    if (after && after !== sha) {
      return { skip: false, reason: 'payload.after does not match context.sha' };
    }
    if (!SHA_RE.test(before || '') || ZERO_SHA_RE.test(before || '')) {
      return { skip: false, reason: 'missing or zero payload.before SHA' };
    }

    // Condition (a): Locate the unique merged PR whose merge_commit_sha matches this main commit.
    const pulls = await listAssociatedPulls(github, { owner, repo, commitSha: sha });
    const mergedMainPrs = pulls.filter(
      (pr) =>
        Boolean(pr?.merged_at) &&
        pr?.base?.ref === 'main' &&
        pr?.merge_commit_sha === sha &&
        SHA_RE.test(pr?.head?.sha || '')
    );
    if (mergedMainPrs.length !== 1) {
      return {
        skip: false,
        reason: `expected 1 merged PR for ${sha.slice(0, 7)}, found ${mergedMainPrs.length}`,
      };
    }
    const pr = mergedMainPrs[0];
    const prHeadSha = pr.head.sha;

    // Condition (b): Compare Git tree SHAs of the main commit and the PR head commit.
    const [mainCommitRes, prHeadCommitRes] = await Promise.all([
      github.rest.git.getCommit({ owner, repo, commit_sha: sha }),
      github.rest.git.getCommit({ owner, repo, commit_sha: prHeadSha }),
    ]);
    const mainTreeSha = mainCommitRes?.data?.tree?.sha;
    const prHeadTreeSha = prHeadCommitRes?.data?.tree?.sha;
    if (!SHA_RE.test(mainTreeSha || '') || !SHA_RE.test(prHeadTreeSha || '')) {
      return { skip: false, reason: 'unable to resolve Git tree SHAs' };
    }
    if (mainTreeSha !== prHeadTreeSha) {
      return {
        skip: false,
        reason: `tree SHA mismatch: main=${mainTreeSha.slice(0, 7)} vs PR #${pr.number} head=${prHeadTreeSha.slice(0, 7)}`,
      };
    }

    // Condition (c): Verify the same-named GitHub Actions check ran and succeeded on the PR head commit.
    const checkRuns = await listCheckRunsForRef(github, {
      owner,
      repo,
      ref: prHeadSha,
      checkName,
    });
    const matchingRuns = checkRuns
      .filter((run) => run?.name === checkName && run?.app?.slug === 'github-actions')
      .sort((a, b) => (b.id || 0) - (a.id || 0));
    if (matchingRuns.length === 0) {
      return {
        skip: false,
        reason: `check "${checkName}" did not run on PR #${pr.number} head ${prHeadSha.slice(0, 7)}`,
      };
    }
    const latestRun = matchingRuns[0];
    if (latestRun.status !== 'completed' || latestRun.conclusion !== 'success') {
      return {
        skip: false,
        reason: `latest "${checkName}" run (${latestRun.id}) on PR #${pr.number} is status=${latestRun.status}, conclusion=${latestRun.conclusion}`,
      };
    }

    // Condition (d): Ensure no lockfile, Cargo cache-key input, or .github/ file changed in before...after.
    const compareRes = await github.rest.repos.compareCommitsWithBasehead({
      owner,
      repo,
      basehead: `${before}...${sha}`,
    });
    const compare = compareRes?.data;
    if (!compare || compare.status !== 'ahead' || !Array.isArray(compare.files)) {
      return {
        skip: false,
        reason: `unexpected compare status=${compare?.status ?? 'unknown'} for ${before.slice(0, 7)}...${sha.slice(0, 7)}`,
      };
    }
    if (compare.files.length >= GITHUB_COMPARE_MAX_FILES) {
      return {
        skip: false,
        reason: `compare diff reached ${GITHUB_COMPARE_MAX_FILES}-file API cap; cannot prove cache-key files are unchanged`,
      };
    }
    for (const file of compare.files) {
      if (isCacheKeyOrCiFile(file?.filename)) {
        return {
          skip: false,
          reason: `cache-key or CI file changed: ${file.filename}`,
        };
      }
      if (file?.previous_filename && isCacheKeyOrCiFile(file.previous_filename)) {
        return {
          skip: false,
          reason: `cache-key or CI file renamed from: ${file.previous_filename}`,
        };
      }
    }

    return {
      skip: true,
      reason: `skipping duplicate main tests: PR #${pr.number} (${prHeadSha.slice(0, 7)}) has matching tree ${mainTreeSha.slice(0, 7)}, "${checkName}" passed (run ${latestRun.id}), and no cache-key/CI files changed`,
    };
  } catch (err) {
    const message = err && err.message ? err.message : String(err);
    return {
      skip: false,
      reason: `fail-open due to error evaluating main skip gate: ${message}`,
    };
  }
}

async function runMainSkipGate({ github, context, core, checkName }) {
  const result = await evaluateMainSkip({ github, context, checkName });
  if (result.reason.startsWith('fail-open')) {
    core.warning(result.reason);
  } else {
    core.info(result.reason);
  }
  core.setOutput('skip', result.skip ? 'true' : 'false');
  core.setOutput('reason', result.reason);
  return result;
}

module.exports = {
  GITHUB_API_PER_PAGE,
  GITHUB_COMPARE_MAX_FILES,
  evaluateMainSkip,
  isCacheKeyOrCiFile,
  runMainSkipGate,
};
