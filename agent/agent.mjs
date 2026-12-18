#!/usr/bin/env node
// GitLab agent: runs inside the customer's network next to GitLab.
// Nothing has to reach INTO the network: the agent only makes outbound HTTPS calls to the app's web trigger.
//
// What it does
//  1. Relay: receives GitLab webhooks / system hooks on :8080/hook and forwards them in batches.
//     One instance-wide system hook covers every project, and GitLab itself needs no internet access.
//  2. Completes pushes: GitLab puts at most 20 commits in a push hook; the agent fetches the rest.
//  3. Backfill: on first start (and after app reinstall, AGENT_RESYNC=1) sends the last N days of history.
//  4. Reconcile: every few minutes compares branch heads with what it last saw, catching missed hooks.
// Works with any GitLab that has REST API v4 (GitLab 9.0+), at any URL, including a /gitlab sub-path.
//
// Config (env):
//   GITLAB_URL            https://gitlab.example.local/gitlab   (required)
//   GITLAB_TOKEN          token with read_api                     (required)
//   APP_WEBHOOK_URL       web trigger URL from the Jira admin page (required)
//   APP_WEBHOOK_SECRET    secret from the Jira admin page          (required)
//   GITLAB_GROUPS         comma-separated group paths; empty = all projects the token can see
//   HOOK_TOKEN            secret GitLab must send to this agent (X-Gitlab-Token); empty = relay off
//   BACKFILL_DAYS         default 90
//   RECONCILE_MINUTES     default 10 (0 = off)
//   STATE_DIR             default /data
//   MAX_REQ_PER_SEC       cap on requests to the app, default 4 (keeps Jira and Atlassian's usage policy happy)
//   HTTPS_PROXY           honoured by Node 24 fetch when NODE_USE_ENV_PROXY=1

import http from 'node:http';
import { readFileSync, writeFileSync, mkdirSync, renameSync } from 'node:fs';
import { join } from 'node:path';

export const VERSION = '0.3.0';
const KEY_RE = /(?<![A-Za-z0-9_])([A-Z][A-Z_0-9]+-\d+)/;
const ZERO = '0000000000000000000000000000000000000000';
const BATCH_MAX = 50;
const FLUSH_MS = 2000;

export function config(env = process.env) {
  const c = {
    gitlab: (env.GITLAB_URL || '').replace(/\/$/, ''),
    token: env.GITLAB_TOKEN,
    appUrl: env.APP_WEBHOOK_URL,
    appSecret: env.APP_WEBHOOK_SECRET,
    groups: (env.GITLAB_GROUPS || '').split(',').map((s) => s.trim()).filter(Boolean),
    hookToken: env.HOOK_TOKEN || '',
    port: Number(env.PORT || 8080),
    backfillDays: Number(env.BACKFILL_DAYS ?? 90),
    reconcileMinutes: Number(env.RECONCILE_MINUTES ?? 10),
    stateDir: env.STATE_DIR || '/data',
    resync: env.AGENT_RESYNC === '1',
    maxRps: Number(env.MAX_REQ_PER_SEC ?? 4),
  };
  const missing = ['gitlab', 'token', 'appUrl', 'appSecret'].filter((k) => !c[k]);
  if (missing.length) throw new Error(`missing config: ${missing.join(', ')}`);
  return c;
}

const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...extra }));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------- GitLab API ----------------

export function makeGitlab(cfg, fetchImpl = fetch) {
  async function get(path, { all = true } = {}) {
    const out = [];
    const base = `${cfg.gitlab}/api/v4${path}${path.includes('?') ? '&' : '?'}per_page=100`;
    for (let page = 1; page; ) {
      const res = await fetchImpl(`${base}&page=${page}`, { headers: { 'PRIVATE-TOKEN': cfg.token } });
      if (res.status === 429) {
        await sleep((Number(res.headers.get('retry-after')) || 5) * 1000);
        continue;
      }
      if (!res.ok) throw new Error(`GitLab ${res.status} ${path}: ${(await res.text()).slice(0, 200)}`);
      const data = await res.json();
      if (!Array.isArray(data)) return data;
      out.push(...data);
      page = all ? Number(res.headers.get('x-next-page')) || 0 : 0;
    }
    return out;
  }
  return {
    get,
    projects: () =>
      cfg.groups.length
        ? Promise.all(cfg.groups.map((g) => get(`/groups/${encodeURIComponent(g)}/projects?include_subgroups=true&archived=false&simple=true`))).then((l) => l.flat())
        : get('/projects?membership=true&archived=false&simple=true'),
    compare: (id, from, to) => get(`/projects/${id}/repository/compare?from=${from}&to=${to}&straight=true`),
    branches: (id) => get(`/projects/${id}/repository/branches`),
    commits: (id, ref, since) => get(`/projects/${id}/repository/commits?ref_name=${encodeURIComponent(ref)}&since=${since}`),
    mrs: (id, since) => get(`/projects/${id}/merge_requests?updated_after=${since}&state=all`),
    pipelines: (id, since) => get(`/projects/${id}/pipelines?updated_after=${since}&order_by=id&sort=desc`, { all: false }),
    pipeline: (id, pid) => get(`/projects/${id}/pipelines/${pid}`),
    jobs: (id, pid) => get(`/projects/${id}/pipelines/${pid}/jobs?include_retried=false`, { all: false }),
    commit: (id, sha) => get(`/projects/${id}/repository/commits/${sha}`),
    deployments: (id, since) => get(`/projects/${id}/deployments?updated_after=${since}&order_by=updated_at&sort=desc`, { all: false }),
    lastSuccessfulDeploy: (id, env, beforeId) =>
      get(`/projects/${id}/deployments?environment=${encodeURIComponent(env)}&status=success&order_by=id&sort=desc`, { all: false }).then(
        (l) => l.find((d) => d.id < beforeId)
      ),
  };
}

// ---------------- GitLab API objects -> webhook-shaped payloads ----------------

export function projectInfo(p) {
  return {
    id: p.id,
    name: p.name,
    description: p.description,
    web_url: p.web_url,
    avatar_url: p.avatar_url,
    path_with_namespace: p.path_with_namespace,
  };
}

export function apiCommit(c) {
  return {
    id: c.id,
    message: c.message || c.title || '',
    timestamp: c.authored_date || c.created_at,
    url: c.web_url,
    author: { name: c.author_name, email: c.author_email },
    added: [],
    modified: [],
    removed: [],
  };
}

export function pushEvent(project, branch, after, commits, userName) {
  return {
    event: 'Push Hook',
    payload: {
      object_kind: 'push',
      ref: `refs/heads/${branch}`,
      after,
      checkout_sha: after,
      user_name: userName,
      project,
      commits,
      total_commits_count: commits.length,
    },
  };
}

export function mrEvent(project, mr) {
  return {
    event: 'Merge Request Hook',
    payload: {
      object_kind: 'merge_request',
      project,
      user: mr.author && { id: mr.author.id, name: mr.author.name, username: mr.author.username, avatar_url: mr.author.avatar_url },
      reviewers: (mr.reviewers || []).map((r) => ({ id: r.id, name: r.name, username: r.username })),
      object_attributes: {
        id: mr.id,
        iid: mr.iid,
        title: mr.title,
        description: mr.description,
        state: mr.state,
        action: 'update',
        source_branch: mr.source_branch,
        target_branch: mr.target_branch,
        author_id: mr.author?.id,
        created_at: mr.created_at,
        updated_at: mr.updated_at,
        url: mr.web_url,
      },
    },
  };
}

// Only events that can produce Jira data are worth sending.
export function hasKeys(ev) {
  const p = ev.payload;
  if (p.object_kind === 'merge_request') {
    const a = p.object_attributes || {};
    return KEY_RE.test(`${a.title} ${a.description} ${a.source_branch}`);
  }
  if (p.object_kind === 'push') {
    if (/^0+$/.test(p.after || '')) return true; // deletion
    return KEY_RE.test(p.ref || '') || (p.commits || []).some((c) => KEY_RE.test(c.message || ''));
  }
  // Pipelines and deployments: the app decides (keys can come from commits the agent attached).
  return p.object_kind === 'pipeline' || p.object_kind === 'deployment';
}

// ---------------- state ----------------

export function makeState(dir) {
  const file = join(dir, 'state.json');
  let s = { projects: {} };
  try {
    s = JSON.parse(readFileSync(file, 'utf8'));
  } catch {}
  return {
    data: s,
    save() {
      mkdirSync(dir, { recursive: true });
      writeFileSync(`${file}.tmp`, JSON.stringify(s));
      renameSync(`${file}.tmp`, file);
    },
  };
}

// ---------------- sender ----------------

export function makeSender(cfg, fetchImpl = fetch) {
  const queue = [];
  const stats = { sent: 0, batches: 0, throttled: 0, failed: 0 };
  let flushing = false;
  let lastPost = 0;
  const minGap = cfg.maxRps > 0 ? 1000 / cfg.maxRps : 0;

  async function post(events) {
    for (let attempt = 0; ; attempt++) {
      let status = 0;
      const wait = lastPost + minGap - Date.now();
      if (wait > 0) await sleep(wait);
      lastPost = Date.now();
      try {
        const res = await fetchImpl(cfg.appUrl, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-Gitlab-Token': cfg.appSecret, 'X-Gitlab-Event': 'Agent Batch' },
          body: JSON.stringify({ object_kind: 'batch', agent: { version: VERSION, instance: cfg.gitlab }, events }),
        });
        await res.text();
        status = res.status;
        if (res.ok) return true;
        if (status === 401) {
          log('app rejected the secret: update APP_WEBHOOK_SECRET from the Jira admin page');
          return false;
        }
        if (status === 429) stats.throttled++;
      } catch (e) {
        log('send failed', { error: String(e) });
      }
      if (attempt >= 8) return false;
      await sleep(Math.min(60_000, 1000 * 2 ** attempt));
    }
  }

  async function flush() {
    if (flushing) return;
    flushing = true;
    try {
      while (queue.length) {
        const batch = queue.splice(0, BATCH_MAX);
        const ok = await post(batch);
        stats.batches++;
        if (ok) stats.sent += batch.length;
        else stats.failed += batch.length;
      }
    } finally {
      flushing = false;
    }
  }

  return {
    stats,
    queue,
    enqueue(ev) {
      if (!hasKeys(ev)) return;
      queue.push(ev);
      if (queue.length >= BATCH_MAX) flush();
    },
    flush,
  };
}

// ---------------- relay (GitLab -> agent) ----------------

// GitLab push hooks carry at most 20 commits. Fetch the full list when more were pushed.
export async function completePush(gl, payload) {
  const total = payload.total_commits_count ?? 0;
  const have = payload.commits?.length ?? 0;
  if (total <= have || /^0+$/.test(payload.after || '')) return payload;
  // A new branch arrives with before = 000…0: compare against the default branch instead.
  const newBranch = !payload.before || /^0+$/.test(payload.before);
  const from = newBranch ? payload.project?.default_branch : payload.before;
  if (!from) return payload;
  try {
    const cmp = await gl.compare(payload.project_id ?? payload.project.id, from, payload.after);
    return { ...payload, commits: (cmp.commits || []).map(apiCommit), total_commits_count: (cmp.commits || []).length };
  } catch (e) {
    log('could not complete push', { error: String(e) });
    return payload;
  }
}

// Commits a pipeline built: before_sha..sha (the webhook only has the head commit).
export async function enrichPipeline(gl, payload) {
  const a = payload.object_attributes || {};
  if (!a.before_sha || /^0+$/.test(a.before_sha) || a.before_sha === a.sha) return payload;
  try {
    const cmp = await gl.compare(payload.project.id, a.before_sha, a.sha);
    return { ...payload, _commits: (cmp.commits || []).slice(0, 500).map((c) => ({ id: c.id, message: c.message || c.title })) };
  } catch {
    return payload;
  }
}

// Commits since the previous successful deployment to the same environment (what Jira calls "issues in this deployment").
export async function enrichDeployment(gl, payload) {
  const sha = payload.sha || (payload.commit_url || '').split('/').pop();
  if (!sha || !payload.environment) return payload;
  try {
    const prev = await gl.lastSuccessfulDeploy(payload.project.id, payload.environment, payload.deployment_id);
    if (!prev?.sha || prev.sha === sha) return { ...payload, _commits: [{ id: sha, message: payload.commit_title || '' }] };
    const cmp = await gl.compare(payload.project.id, prev.sha, sha);
    return { ...payload, _commits: (cmp.commits || []).slice(0, 500).map((c) => ({ id: c.id, message: c.message || c.title })) };
  } catch {
    return payload;
  }
}

export function makeRelay(cfg, gl, sender) {
  return http.createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, version: VERSION, ...sender.stats, queued: sender.queue.length }));
    }
    if (req.method !== 'POST' || !req.url.startsWith('/hook')) {
      res.writeHead(404);
      return res.end();
    }
    if (!cfg.hookToken || req.headers['x-gitlab-token'] !== cfg.hookToken) {
      res.writeHead(401);
      return res.end();
    }
    let body = '';
    req.on('data', (d) => (body += d));
    req.on('end', async () => {
      res.writeHead(200);
      res.end('{}'); // answer fast so GitLab does not disable the hook
      let payload;
      try {
        payload = JSON.parse(body);
      } catch {
        return;
      }
      // System hooks use event_name and the same shapes for push / merge_request.
      const kind = payload.object_kind || payload.event_name;
      if (kind === 'push') sender.enqueue({ event: 'Push Hook', payload: await completePush(gl, { ...payload, object_kind: 'push' }) });
      else if (kind === 'merge_request') sender.enqueue({ event: 'Merge Request Hook', payload });
      else if (kind === 'pipeline') sender.enqueue({ event: 'Pipeline Hook', payload: await enrichPipeline(gl, payload) });
      else if (kind === 'deployment') sender.enqueue({ event: 'Deployment Hook', payload: await enrichDeployment(gl, payload) });
    });
  });
}

// ---------------- backfill + reconcile (agent -> GitLab API) ----------------

// GitLab bumps last_activity_at on pushes/MRs (throttled to about once an hour), so between full
// reconciles a project whose last_activity_at did not move is skipped: 1 API call per 100 projects
// instead of 4+ per project. Every FULL_RECONCILE_EVERY-th run checks every project anyway.
export const FULL_RECONCILE_EVERY = 6;

export async function syncProject(gl, sender, state, p, sinceIso, { full = true } = {}) {
  const project = projectInfo(p);
  const prev = state.data.projects[p.id] || { branches: {} };
  const firstTime = !state.data.projects[p.id];
  if (!full && !firstTime && p.last_activity_at && prev.lastActivity === p.last_activity_at) return 'skipped';
  const branches = await gl.branches(p.id);
  const now = {};
  const seen = new Set();

  for (const b of branches) {
    now[b.name] = b.commit.id;
    const old = prev.branches[b.name];
    if (old === b.commit.id) continue;
    // First sync: branches untouched inside the backfill window are only remembered.
    if (firstTime && new Date(b.commit.committed_date || b.commit.created_at) < new Date(sinceIso)) continue;
    let commits;
    if (old) {
      const cmp = await gl.compare(p.id, old, b.commit.id).catch(() => null);
      commits = cmp?.commits?.map(apiCommit);
    }
    if (!commits) commits = (await gl.commits(p.id, b.name, sinceIso)).map(apiCommit).reverse();
    // The same commits show up on many branches; send each once, but always keep the branch head.
    commits = commits.filter((c) => !seen.has(c.id) || c.id === b.commit.id);
    commits.forEach((c) => seen.add(c.id));
    if (!commits.length) commits = [apiCommit(b.commit)];
    // One push event per 20 commits, like GitLab's own hooks.
    for (let i = 0; i < commits.length; i += 20) {
      const chunk = commits.slice(i, i + 20);
      const last = i + 20 >= commits.length;
      sender.enqueue(pushEvent(project, b.name, last ? b.commit.id : chunk.at(-1).id, chunk, b.commit.author_name));
    }
  }
  if (!firstTime) {
    for (const name of Object.keys(prev.branches)) {
      if (!(name in now)) sender.enqueue(pushEvent(project, name, ZERO, [], 'agent'));
    }
  }
  for (const mr of await gl.mrs(p.id, prev.mrsSince || sinceIso)) sender.enqueue(mrEvent(project, mr));
  await syncCiCd(gl, sender, p, project, prev.mrsSince || sinceIso);

  state.data.projects[p.id] = { branches: now, mrsSince: new Date(Date.now() - 60_000).toISOString(), lastActivity: p.last_activity_at };
}

// Pipelines and deployments changed since the last sync. Capped per project so a first sync of a busy
// project does not flood Jira: history is useful, but only the recent runs matter on an issue.
export const CI_PER_PROJECT = 20;

export async function syncCiCd(gl, sender, p, project, sinceIso) {
  const pipelines = (await gl.pipelines(p.id, sinceIso).catch(() => [])).slice(0, CI_PER_PROJECT).reverse();
  for (const pl of pipelines) {
    const [full, head, jobs] = await Promise.all([
      gl.pipeline(p.id, pl.id).catch(() => pl),
      gl.commit(p.id, pl.sha).catch(() => null),
      gl.jobs(p.id, pl.id).catch(() => []),
    ]);
    sender.enqueue(
      pipelineEvent(project, full, head, jobs)
    );
  }
  const deployments = (await gl.deployments(p.id, sinceIso).catch(() => [])).slice(0, CI_PER_PROJECT).reverse();
  for (const d of deployments) {
    sender.enqueue({ event: 'Deployment Hook', payload: await enrichDeployment(gl, deploymentPayload(project, d)) });
  }
}

export function pipelineEvent(project, pl, head, jobs) {
  return {
    event: 'Pipeline Hook',
    payload: {
      object_kind: 'pipeline',
      project,
      object_attributes: {
        id: pl.id,
        iid: pl.iid,
        ref: pl.ref,
        sha: pl.sha,
        before_sha: pl.before_sha,
        status: pl.status,
        created_at: pl.created_at,
        finished_at: pl.finished_at || pl.updated_at,
        url: pl.web_url,
      },
      commit: head ? { id: head.id, message: head.message } : undefined,
      builds: (jobs || []).map((j) => ({ id: j.id, name: j.name, stage: j.stage, status: j.status })),
    },
  };
}

export function deploymentPayload(project, d) {
  return {
    object_kind: 'deployment',
    project,
    deployment_id: d.id,
    status: d.status,
    status_changed_at: d.updated_at,
    ref: d.ref,
    sha: d.sha,
    short_sha: (d.sha || '').slice(0, 8),
    commit_title: d.deployable?.commit?.title || '',
    commit_url: `${project.web_url}/-/commit/${d.sha}`,
    deployable_url: d.deployable?.web_url,
    environment: d.environment?.name,
    environment_slug: d.environment?.slug,
    environment_tier: d.environment?.tier,
  };
}

export async function syncAll(cfg, gl, sender, state) {
  const since = new Date(Date.now() - cfg.backfillDays * 864e5).toISOString();
  const projects = await gl.projects();
  const t0 = Date.now();
  const before = JSON.stringify(state.data);
  const failedBefore = sender.stats.failed;
  const run = (state.runs = (state.runs || 0) + 1);
  const full = run === 1 || run % FULL_RECONCILE_EVERY === 0;
  let skipped = 0;
  for (const p of projects) {
    try {
      if ((await syncProject(gl, sender, state, p, since, { full })) === 'skipped') skipped++;
    } catch (e) {
      log('project sync failed', { project: p.path_with_namespace, error: String(e) });
    }
    if (sender.queue.length >= BATCH_MAX) await sender.flush();
  }
  await sender.flush();
  if (sender.stats.failed > failedBefore) {
    // Something did not reach the app: keep the old state so the next sync sends it again.
    state.data.projects = JSON.parse(before).projects;
    log('sync incomplete, will retry', { failed: sender.stats.failed - failedBefore });
  } else state.save();
  log('sync done', { projects: projects.length, full, skipped, seconds: Math.round((Date.now() - t0) / 1000), ...sender.stats });
}

// ---------------- main ----------------

async function main() {
  const cfg = config();
  const gl = makeGitlab(cfg);
  const sender = makeSender(cfg);
  const state = makeState(cfg.stateDir);
  if (cfg.resync) state.data.projects = {};

  // Always listen: /health for Docker, /hook only works when HOOK_TOKEN is set.
  makeRelay(cfg, gl, sender).listen(cfg.port, () => log('listening', { port: cfg.port, relay: Boolean(cfg.hookToken) }));
  setInterval(() => sender.flush(), FLUSH_MS);
  log('agent start', { version: VERSION, gitlab: cfg.gitlab, groups: cfg.groups });
  await syncAll(cfg, gl, sender, state);
  if (cfg.reconcileMinutes > 0) {
    for (;;) {
      await sleep(cfg.reconcileMinutes * 60_000);
      await syncAll(cfg, gl, sender, state).catch((e) => log('sync failed', { error: String(e) }));
    }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => {
    log('fatal', { error: String(e) });
    process.exit(1);
  });
}
