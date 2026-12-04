// Scheduled incremental collection of your X likes and bookmarks (patch on top of
// upstream; see docs/INCREMENTAL.md). Each tick runs the existing Auto Fast walk
// (graphql-batch.ts) over the newest feed pages, once per source, sequentially.
// Posts not yet observed for that source are written as ONE immutable JSON file
// under Chrome's Downloads/xclipper-incremental/. A post is marked observed only
// after Chrome reports that file `complete`; an interrupted file leaves its posts
// unobserved so the next tick collects them again.
//
// Chrome's own alarm wakes the MV3 service worker, so this works while Chrome is
// running and the machine is awake. Nothing here talks to a server other than X.

import { graphqlBatchProgress, runGraphqlBatchExport, type ObservedPost } from './graphql-batch';
import { startFileDownload } from './batch-sink';
import { hasAccess } from './x-session';
import { sanitizeFilePath } from './security';

export type IncrementalSource = 'likes' | 'bookmarks';
export const INCREMENTAL_SOURCES: readonly IncrementalSource[] = ['likes', 'bookmarks'];

export const ALARM_NAME = 'xclipper-incremental';
export const OUTPUT_FOLDER = 'xclipper-incremental';
export const DEFAULT_INTERVAL_MINUTES = 60;
export const MIN_INTERVAL_MINUTES = 15;
export const MAX_INTERVAL_MINUTES = 1440;
// Feed pages walked per source per tick (about 20 posts a page). Recent-sized on
// purpose: an hourly tick reads the newest ~200 posts, not the whole history.
export const INCREMENTAL_MAX_PAGES = 10;
// How long a tick waits for Chrome to finish writing its file before recording
// the file as still pending (reconciled on the next tick).
const SETTLE_TIMEOUT_MS = 60_000;
// A lock older than this belonged to a worker that died mid-run.
const LOCK_STALE_MS = 30 * 60_000;

const SETTINGS_KEY = 'xclipper_incremental_settings';
const SEEN_KEY = 'xclipper_incremental_seen';
const PENDING_KEY = 'xclipper_incremental_pending';
const LAST_KEY = 'xclipper_incremental_last';
const GAP_KEY = 'xclipper_incremental_gap';
const LOCK_KEY = 'xclipper_incremental_lock';

export interface IncrementalSettings {
  enabled: boolean;
  intervalMinutes: number;
}

export type RunStatus =
  | 'done'
  | 'rate-limited'
  | 'auth-expired'
  | 'needs-capture'
  | 'permission-missing'
  | 'write-failed'
  | 'error'
  | 'busy';

export interface SourceRun {
  source: IncrementalSource;
  startedAt: string;
  finishedAt: string;
  status: RunStatus;
  // Posts written to the file this tick (observations, not X's like/bookmark events).
  exported: number;
  // Posts the walk met that were already observed for this source.
  alreadySeen: number;
  file?: string;
  // The file was still being written when the tick ended; its posts count as
  // observed only once Chrome completes it.
  pendingWrite?: boolean;
  // The walk read its whole page budget with no already-observed post in it.
  windowFull?: boolean;
  // The source has posts older than its last window that no tick has observed.
  gap?: boolean;
  error?: string;
}

interface PendingWrite {
  source: IncrementalSource;
  downloadId: number;
  file: string;
  ids: string[];
}

type SeenMap = Partial<Record<IncrementalSource, string[]>>;

// ─── Pure helpers ───────────────────────────────────────────────────

export function clampInterval(raw: unknown): number {
  const n = typeof raw === 'number' && Number.isFinite(raw) ? Math.round(raw) : DEFAULT_INTERVAL_MINUTES;
  return Math.min(MAX_INTERVAL_MINUTES, Math.max(MIN_INTERVAL_MINUTES, n));
}

// Immutable, unique, sortable: the source and the observation time, plus a random
// suffix so two files written in the same millisecond never share a name.
export function observationFileName(source: IncrementalSource, observedAt: Date, suffix: string): string {
  const stamp = observedAt.toISOString().replace(/[:.]/g, '-');
  return `${OUTPUT_FOLDER}/${source}-${stamp}-${suffix}.json`;
}

// One file per tick and source. Each record keeps the upstream Document as-is (the
// AST the existing renderers consume), plus the fields a consumer needs to tell
// sources and times apart. sourceEventAt is null: the feed response carries no
// like or bookmark timestamp, and we do not invent one.
export function buildObservationFile(source: IncrementalSource, observedAt: string, posts: ObservedPost[]): string {
  return JSON.stringify(
    {
      generator: 'xclipper-incremental',
      schema: 1,
      source,
      observedAt,
      count: posts.length,
      records: posts.map((p) => ({
        source,
        tweetId: p.doc.metadata.tweetId,
        observedAt,
        postedAt: p.doc.metadata.date,
        sourceEventAt: null,
        document: p.doc,
      })),
    },
    null,
    2
  );
}

// Upstream's feed errors (graphql-batch swallows them into `feedError`): auth
// failure and rate limit stop the whole pass; anything else is a plain error.
export function classifyFeedError(err: unknown): RunStatus {
  const msg = err instanceof Error ? err.message : String(err);
  if (/No X auth captured|X GraphQL responded (401|403)\b/.test(msg)) return 'auth-expired';
  if (/X GraphQL responded 429\b|X GraphQL error/.test(msg)) return 'rate-limited';
  return 'error';
}

export function mergeSeen(seen: string[], ids: string[]): string[] {
  const set = new Set(seen);
  for (const id of ids) set.add(id);
  return [...set];
}

// ─── Storage ────────────────────────────────────────────────────────

async function getKey<T>(key: string): Promise<T | undefined> {
  return (await chrome.storage.local.get(key))[key] as T | undefined;
}

export async function loadIncrementalSettings(): Promise<IncrementalSettings> {
  const raw = await getKey<Partial<IncrementalSettings>>(SETTINGS_KEY);
  return { enabled: raw?.enabled === true, intervalMinutes: clampInterval(raw?.intervalMinutes) };
}

async function loadSeen(source: IncrementalSource): Promise<string[]> {
  const map = (await getKey<SeenMap>(SEEN_KEY)) ?? {};
  return Array.isArray(map[source]) ? map[source] : [];
}

async function addSeen(source: IncrementalSource, ids: string[]): Promise<void> {
  const map = (await getKey<SeenMap>(SEEN_KEY)) ?? {};
  map[source] = mergeSeen(map[source] ?? [], ids);
  await chrome.storage.local.set({ [SEEN_KEY]: map });
}

async function loadPending(): Promise<PendingWrite[]> {
  return (await getKey<PendingWrite[]>(PENDING_KEY)) ?? [];
}

async function savePending(list: PendingWrite[]): Promise<void> {
  await chrome.storage.local.set({ [PENDING_KEY]: list });
}

async function loadGap(): Promise<Partial<Record<IncrementalSource, boolean>>> {
  return (await getKey<Partial<Record<IncrementalSource, boolean>>>(GAP_KEY)) ?? {};
}

async function setGap(source: IncrementalSource, gap: boolean): Promise<void> {
  const map = await loadGap();
  map[source] = gap;
  await chrome.storage.local.set({ [GAP_KEY]: map });
}

async function recordLast(run: SourceRun): Promise<void> {
  const map = (await getKey<Partial<Record<IncrementalSource, SourceRun>>>(LAST_KEY)) ?? {};
  map[run.source] = run;
  await chrome.storage.local.set({ [LAST_KEY]: map });
}

// Lock: one tick at a time, across alarm and manual runs. A stale lock (the
// worker died mid-run) is taken over after LOCK_STALE_MS.
async function acquireLock(): Promise<boolean> {
  const cur = await getKey<{ startedAt?: number }>(LOCK_KEY);
  if (cur?.startedAt && Date.now() - cur.startedAt < LOCK_STALE_MS) return false;
  await chrome.storage.local.set({ [LOCK_KEY]: { startedAt: Date.now() } });
  return true;
}

// ─── Downloads ──────────────────────────────────────────────────────

export type Settlement = 'complete' | 'interrupted' | 'in_progress';

// Resolves with the download's final state, or 'in_progress' after timeoutMs. A
// download Chrome has forgotten counts as interrupted.
export function settleDownload(downloadId: number, timeoutMs: number): Promise<Settlement> {
  return new Promise((resolve) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (s: Settlement): void => {
      chrome.downloads.onChanged.removeListener(onChanged);
      clearTimeout(timer);
      resolve(s);
    };
    const onChanged = (d: chrome.downloads.DownloadDelta): void => {
      if (d.id !== downloadId) return;
      const s = d.state?.current;
      if (s === 'complete' || s === 'interrupted') finish(s);
    };
    chrome.downloads.onChanged.addListener(onChanged);
    timer = setTimeout(() => finish('in_progress'), timeoutMs);
    // Listen before asking, so a state change between the two is not missed.
    chrome.downloads.search({ id: downloadId }).then(
      (items) => {
        const s = items[0]?.state;
        if (s === 'complete' || s === 'interrupted') finish(s);
        else if (items.length === 0) finish('interrupted');
      },
      () => finish('interrupted')
    );
  });
}

// Pending files from earlier ticks (or an earlier worker life): complete ones
// make their posts observed, interrupted ones are dropped so they are collected
// again, and still-running ones stay pending.
async function reconcilePending(): Promise<void> {
  const remaining: PendingWrite[] = [];
  for (const p of await loadPending()) {
    const s = await settleDownload(p.downloadId, 0);
    if (s === 'complete') await addSeen(p.source, p.ids);
    else if (s === 'in_progress') remaining.push(p);
  }
  await savePending(remaining);
}

// ─── One tick ───────────────────────────────────────────────────────

function randomSuffix(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(4)), (b) => b.toString(16).padStart(2, '0')).join('');
}

export interface TickOptions {
  // Tests shorten the wait for Chrome to finish a file.
  settleTimeoutMs?: number;
}

async function collectSource(source: IncrementalSource, settleTimeoutMs: number): Promise<SourceRun> {
  const startedAt = new Date().toISOString();
  const finish = (fields: Partial<SourceRun> & Pick<SourceRun, 'status'>): SourceRun => ({
    source,
    startedAt,
    finishedAt: new Date().toISOString(),
    exported: 0,
    alreadySeen: 0,
    ...fields,
  });

  try {
    if (!(await hasAccess())) {
      return finish({
        status: 'permission-missing',
        error: 'webRequest access is not granted. Open the XClipper popup and choose Auto Fast once.',
      });
    }

    const pendingIds = (await loadPending()).filter((p) => p.source === source).flatMap((p) => p.ids);
    const seenList = await loadSeen(source);
    const seen = new Set([...seenList, ...pendingIds]);
    // A baseline exists once any post has been observed for this source. Before
    // that, the first walk is simply the start of the record, not a gap.
    const hadBaseline = seen.size > 0;

    let written: { file: string; pending: boolean } | undefined;
    let writeError: string | undefined;
    const deliver = async (posts: ObservedPost[]): Promise<void> => {
      try {
        const observedAt = new Date();
        const file = observationFileName(source, observedAt, randomSuffix());
        const started = await startFileDownload({
          url: 'data:application/json;charset=utf-8,' + encodeURIComponent(buildObservationFile(source, observedAt.toISOString(), posts)),
          filename: sanitizeFilePath(file),
          saveAs: false,
        });
        if ('error' in started) throw new Error(started.error);
        const ids = posts.flatMap((p) => p.ids);
        const s = await settleDownload(started.downloadId, settleTimeoutMs);
        if (s === 'complete') {
          await addSeen(source, ids);
          written = { file, pending: false };
        } else if (s === 'in_progress') {
          const pending = await loadPending();
          await savePending([...pending, { source, downloadId: started.downloadId, file, ids }]);
          written = { file, pending: true };
        } else {
          throw new Error('Chrome interrupted the file; its posts stay uncollected and the next tick retries them');
        }
      } catch (err) {
        writeError = err instanceof Error ? err.message : String(err);
        throw err;
      }
    };

    const result = await runGraphqlBatchExport({
      source,
      expandThreads: false,
      incremental: { seen, maxPages: INCREMENTAL_MAX_PAGES, deliver },
    });

    if (!result) {
      return finish({
        status: writeError ? 'write-failed' : 'needs-capture',
        error: writeError ?? graphqlBatchProgress().error ?? 'The run did not complete.',
      });
    }

    if (result.windowFull && hadBaseline) await setGap(source, true);
    const gap = (await loadGap())[source] === true;

    let status: RunStatus = 'done';
    let error: string | undefined;
    if (result.feedError !== undefined) {
      status = classifyFeedError(result.feedError);
      error = result.feedError instanceof Error ? result.feedError.message : String(result.feedError);
    } else if (result.rateLimited) {
      status = 'rate-limited';
      error = 'X rate-limited the expansion of some posts; they will be collected again next tick.';
    }

    return finish({
      status,
      exported: result.exported,
      alreadySeen: result.skipped,
      file: written?.file,
      pendingWrite: written?.pending,
      windowFull: result.windowFull,
      gap,
      error,
    });
  } catch (err) {
    return finish({ status: 'error', error: err instanceof Error ? err.message : String(err) });
  }
}

// One scheduled pass: likes, then bookmarks. An auth or rate-limit failure is
// account-wide, so it ends the pass rather than hammering the other source.
export async function runIncrementalCollection(opts: TickOptions = {}): Promise<SourceRun[]> {
  const settleTimeoutMs = opts.settleTimeoutMs ?? SETTLE_TIMEOUT_MS;
  const busy = (source: IncrementalSource): SourceRun => {
    const now = new Date().toISOString();
    return { source, startedAt: now, finishedAt: now, status: 'busy', exported: 0, alreadySeen: 0 };
  };
  if (graphqlBatchProgress().status === 'running' || !(await acquireLock())) {
    return INCREMENTAL_SOURCES.map(busy);
  }
  const runs: SourceRun[] = [];
  try {
    // Settle earlier files first, so their posts are seen before any walk starts.
    await reconcilePending();
    for (const source of INCREMENTAL_SOURCES) {
      const run = await collectSource(source, settleTimeoutMs);
      runs.push(run);
      await recordLast(run);
      if (run.status === 'auth-expired' || run.status === 'rate-limited') break;
    }
  } finally {
    await chrome.storage.local.remove(LOCK_KEY);
  }
  return runs;
}

// ─── Schedule ───────────────────────────────────────────────────────

// Keeps the Chrome alarm in line with the stored settings. Chrome keeps alarms
// across restarts; this also re-creates one that is missing, and runs on every
// worker start, so scheduling survives a browser restart without a popup visit.
export async function syncAlarm(): Promise<void> {
  const s = await loadIncrementalSettings();
  const existing = await chrome.alarms.get(ALARM_NAME);
  if (!s.enabled) {
    if (existing) await chrome.alarms.clear(ALARM_NAME);
    return;
  }
  if (existing?.periodInMinutes === s.intervalMinutes) return;
  await chrome.alarms.create(ALARM_NAME, { periodInMinutes: s.intervalMinutes });
}

export async function setIncrementalSettings(patch: Partial<IncrementalSettings>): Promise<IncrementalSettings> {
  const current = await loadIncrementalSettings();
  const next = {
    enabled: patch.enabled ?? current.enabled,
    intervalMinutes: clampInterval(patch.intervalMinutes ?? current.intervalMinutes),
  };
  await chrome.storage.local.set({ [SETTINGS_KEY]: next });
  await syncAlarm();
  return next;
}

export async function incrementalStatus(): Promise<{
  settings: IncrementalSettings;
  alarm: chrome.alarms.Alarm | undefined;
  last: Partial<Record<IncrementalSource, SourceRun>>;
  gap: Partial<Record<IncrementalSource, boolean>>;
  pendingWrites: number;
  seenCounts: Record<IncrementalSource, number>;
}> {
  const seen = (await getKey<SeenMap>(SEEN_KEY)) ?? {};
  return {
    settings: await loadIncrementalSettings(),
    alarm: await chrome.alarms.get(ALARM_NAME),
    last: (await getKey<Partial<Record<IncrementalSource, SourceRun>>>(LAST_KEY)) ?? {},
    gap: await loadGap(),
    pendingWrites: (await loadPending()).length,
    seenCounts: {
      likes: (seen.likes ?? []).length,
      bookmarks: (seen.bookmarks ?? []).length,
    },
  };
}

// After a backfill covers the older posts, clear the gap flag for that source.
export async function acknowledgeGap(source: IncrementalSource): Promise<void> {
  await setGap(source, false);
}

export function initIncremental(): void {
  chrome.alarms.onAlarm.addListener((alarm) => {
    if (alarm.name === ALARM_NAME) void runIncrementalCollection();
  });
  void syncAlarm();
  // DevTools helpers, like xclipperFastBatch. Not a popup UI, on purpose.
  (globalThis as Record<string, unknown>).xclipperIncremental = {
    enable: (intervalMinutes?: number) => setIncrementalSettings({ enabled: true, intervalMinutes }),
    disable: () => setIncrementalSettings({ enabled: false }),
    status: incrementalStatus,
    runNow: runIncrementalCollection,
    acknowledgeGap,
  };
}
