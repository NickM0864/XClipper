// Scheduled incremental collection of your X likes and bookmarks (patch on top of
// upstream; see docs/INCREMENTAL.md). Each tick runs the existing Auto Fast walk
// (graphql-batch.ts) over the newest feed pages, once per source, sequentially.
// Posts not yet observed for that source are written as ONE immutable JSON file
// under Chrome's Downloads/xclipper-incremental/. A post is marked observed only
// after Chrome reports that file `complete`; an interrupted file leaves its posts
// unobserved so the next tick collects them again.
//
// Two additions sit beside the walk (docs/INCREMENTAL.md): a small per-tick trickle
// that re-fetches TweetDetail for captured bookmarks so self-threads are complete,
// and a resumable one-time backfill of the whole bookmark feed and a likes window.
//
// Chrome's own alarm wakes the MV3 service worker, so this works while Chrome is
// running and the machine is awake. Nothing here talks to a server other than X.

import {
  completeThreads,
  graphqlBatchProgress,
  holdBatchEngine,
  holdWasCancelled,
  runGraphqlBatchExport,
  type ObservedPost,
} from './graphql-batch';
import { eventTimeFromSortIndex, TICK_EVENT_MAX_AGE_MS } from '../graphql/timeline';
import { startFileDownload } from './batch-sink';
import { clearAuthAndTemplate, hasAccess, recaptureSourceInBackground } from './x-session';
import { sanitizeFilePath } from './security';
import type { Document } from '../ast/types';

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
const THREADQ_KEY = 'xclipper_incremental_threadq';
const THREADS_LAST_KEY = 'xclipper_incremental_threads_last';
const BACKFILL_KEY = 'xclipper_incremental_backfill';

// Bookmarks whose self-thread is re-fetched per tick. Each is one TweetDetail call
// (plus an article's embeds), paced; X's per-account budget is ~150 calls.
export const DEFAULT_THREADS_PER_TICK = 10;
export const MAX_THREADS_PER_TICK = 50;
// Backfill reads the feed in segments of this many pages (about 20 posts a page),
// one file per segment, so no file grows without bound and a stop loses little.
export const BACKFILL_SEGMENT_PAGES = 10;
export const BACKFILL_BOOKMARK_MAX_PAGES = 500;
export const BACKFILL_LIKES_MAX_PAGES = 50;
const DONE_CAP = 5000;
export const MAX_THREAD_ATTEMPTS = 5;
const BACKFILL_SEGMENT_PAUSE_MS = 3000;

export const CAPTURE_ENGINE_FAST = 'auto-fast';
export const CAPTURE_ENGINE_FULL_DETAIL = 'auto-full-detail';
export const CAPTURE_ENGINE_BACKFILL = 'auto-fast-backfill';

export interface IncrementalSettings {
  enabled: boolean;
  intervalMinutes: number;
  // 0 turns the thread trickle off.
  threadsPerTick: number;
}

export type RunStatus =
  | 'done'
  | 'rate-limited'
  | 'auth-expired'
  | 'needs-capture'
  | 'permission-missing'
  | 'write-failed'
  | 'error'
  | 'cancelled'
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
  // Backfill segments: where the next segment starts, and whether the feed ran out.
  frontier?: string | null;
  feedEnded?: boolean;
  error?: string;
}

interface PendingWrite {
  source: IncrementalSource;
  downloadId: number;
  file: string;
  ids: string[];
  // A thread-completion file: on completion its ids leave the thread queue.
  completesThreads?: boolean;
}

export type ThreadComplete = true | false | 'unknown';

// One bookmark waiting for its thread to be re-fetched. firstObservedAt and
// sourceEventAt carry over from the first observation (null when it predates this).
interface ThreadQueueEntry {
  id: string;
  firstObservedAt: string | null;
  sourceEventAt: string | null;
  // Failed fetches that said nothing about the post. At MAX_THREAD_ATTEMPTS the entry
  // is parked: kept, skipped, and shown in status(), never deleted.
  attempts?: number;
  parked?: boolean;
  lastError?: string;
}
interface ThreadQueue {
  entries: ThreadQueueEntry[];
  done: string[];
  // Bookmarks observed before the queue existed were queued once.
  seeded: boolean;
}

export interface ThreadRun {
  startedAt: string;
  status: RunStatus;
  attempted: number;
  completed: number;
  gone: number;
  failed?: number;
  parked?: number;
  remaining: number;
  file?: string;
  error?: string;
}

// A post handed to the file builder: the walk's ObservedPost plus what a
// re-observation carries over from the first one.
export interface ObservationPost extends ObservedPost {
  firstObservedAt?: string | null;
  sourceEventAt?: string | null;
  threadComplete?: ThreadComplete;
}

export interface BackfillState {
  // Cursor of the next page to read (null = the top of the feed).
  cursor: string | null;
  pages: number;
  maxPages: number;
  exported: number;
  done: boolean;
  startedAt: string;
  updatedAt: string;
}
type BackfillMap = Partial<Record<IncrementalSource, BackfillState>>;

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

// A post is known complete only if the capture went through TweetDetail already:
// a thread or an article. A lone tweet from a feed page may be the head of a
// self-thread that Auto Fast did not expand, so its state is 'unknown'.
export function deriveThreadComplete(doc: Document): ThreadComplete {
  return doc.metadata.type === 'tweet' ? 'unknown' : true;
}

// Event time for a post just observed. A tick reads the newest posts, so its event
// must be recent; backfill reaches old events and has no lower bound.
export function deriveEventAt(p: ObservedPost, observedAt: string, engine: string): string | null {
  return eventTimeFromSortIndex(p.sortIndex, p.doc.metadata.date, observedAt, {
    tweetId: p.doc.metadata.tweetId,
    ...(engine === CAPTURE_ENGINE_BACKFILL ? {} : { maxAgeMs: TICK_EVENT_MAX_AGE_MS }),
  });
}

// One file per tick and source. Each record keeps the upstream Document as-is (the
// AST the existing renderers consume), plus the fields a consumer needs to tell
// sources and times apart. Schema stays 1: every field below was added, none changed.
//   firstObservedAt  when this extension first saw the post for this source
//   sourceEventAt    when the user liked/bookmarked it, only if the feed's sortIndex
//                    decodes to a plausible time (eventTimeFromSortIndex); else null
//   threadComplete   true | false | 'unknown' (see deriveThreadComplete)
//   captureEngine    which path produced the document
// A later file may re-observe a tweetId with a completed thread; consumers take the
// record with threadComplete:true, else the earliest.
export function buildObservationFile(
  source: IncrementalSource,
  observedAt: string,
  posts: ObservationPost[],
  captureEngine: string = CAPTURE_ENGINE_FAST
): string {
  return JSON.stringify(
    {
      generator: 'xclipper-incremental',
      schema: 1,
      source,
      observedAt,
      count: posts.length,
      records: posts.map((p) => {
        const postedAt = p.doc.metadata.date;
        const sourceEventAt =
          p.sourceEventAt !== undefined ? p.sourceEventAt : deriveEventAt(p, observedAt, captureEngine);
        return {
          source,
          tweetId: p.doc.metadata.tweetId,
          observedAt,
          firstObservedAt: p.firstObservedAt ?? observedAt,
          postedAt,
          sourceEventAt,
          threadComplete: p.threadComplete ?? deriveThreadComplete(p.doc),
          captureEngine,
          document: p.doc,
        };
      }),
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

export function clampThreads(raw: unknown): number {
  const n = typeof raw === 'number' && Number.isFinite(raw) ? Math.round(raw) : DEFAULT_THREADS_PER_TICK;
  return Math.min(MAX_THREADS_PER_TICK, Math.max(0, n));
}

export function mergeSeen(seen: string[], ids: string[]): string[] {
  const set = new Set(seen);
  for (const id of ids) set.add(id);
  return [...set];
}

// ─── Thread queue (pure) ────────────────────────────────────────────

export function emptyThreadQueue(): ThreadQueue {
  return { entries: [], done: [], seeded: false };
}

// Queue posts whose thread is not known complete. Never re-queues a post that is
// already queued or was completed (or found gone) before.
export function enqueueThreads(
  q: ThreadQueue,
  items: { id: string; firstObservedAt: string | null; sourceEventAt: string | null }[]
): ThreadQueue {
  const known = new Set([...q.entries.map((e) => e.id), ...q.done]);
  const entries = [...q.entries];
  for (const it of items) {
    if (known.has(it.id)) continue;
    known.add(it.id);
    entries.push({ id: it.id, firstObservedAt: it.firstObservedAt, sourceEventAt: it.sourceEventAt });
  }
  return { ...q, entries };
}

// The next n queued entries, oldest first, skipping ids a pending file already covers.
export function nextThreadBatch(q: ThreadQueue, n: number, exclude: ReadonlySet<string> = new Set()): ThreadQueueEntry[] {
  return q.entries.filter((e) => !e.parked && !exclude.has(e.id)).slice(0, Math.max(0, n));
}

// Counts a failed fetch against each id; at the cap the entry is parked, not removed.
export function failThreads(q: ThreadQueue, failed: { id: string; error: string }[]): ThreadQueue {
  const byId = new Map(failed.map((f) => [f.id, f.error]));
  return {
    ...q,
    entries: q.entries.map((e) => {
      const error = byId.get(e.id);
      if (error === undefined) return e;
      const attempts = (e.attempts ?? 0) + 1;
      return { ...e, attempts, lastError: error, parked: attempts >= MAX_THREAD_ATTEMPTS };
    }),
  };
}

export function unparkThreads(q: ThreadQueue): ThreadQueue {
  return { ...q, entries: q.entries.map((e) => (e.parked ? { ...e, parked: false, attempts: 0 } : e)) };
}

// Settled ids leave the queue and are remembered (bounded, oldest evicted).
export function settleThreads(q: ThreadQueue, settledIds: string[]): ThreadQueue {
  const gone = new Set(settledIds);
  return {
    ...q,
    entries: q.entries.filter((e) => !gone.has(e.id)),
    done: [...q.done, ...settledIds].slice(-DONE_CAP),
  };
}

// ─── Storage ────────────────────────────────────────────────────────

async function getKey<T>(key: string): Promise<T | undefined> {
  return (await chrome.storage.local.get(key))[key] as T | undefined;
}

export async function loadIncrementalSettings(): Promise<IncrementalSettings> {
  const raw = await getKey<Partial<IncrementalSettings>>(SETTINGS_KEY);
  return {
    enabled: raw?.enabled === true,
    intervalMinutes: clampInterval(raw?.intervalMinutes),
    threadsPerTick: clampThreads(raw?.threadsPerTick),
  };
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

async function loadThreadQueue(): Promise<ThreadQueue> {
  const raw = await getKey<Partial<ThreadQueue>>(THREADQ_KEY);
  return {
    entries: Array.isArray(raw?.entries) ? raw.entries : [],
    done: Array.isArray(raw?.done) ? raw.done : [],
    seeded: raw?.seeded === true,
  };
}

async function saveThreadQueue(q: ThreadQueue): Promise<void> {
  await chrome.storage.local.set({ [THREADQ_KEY]: q });
}

async function loadBackfill(): Promise<BackfillMap> {
  return (await getKey<BackfillMap>(BACKFILL_KEY)) ?? {};
}

async function saveBackfill(map: BackfillMap): Promise<void> {
  await chrome.storage.local.set({ [BACKFILL_KEY]: map });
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
    if (s === 'complete') {
      await addSeen(p.source, p.ids);
      if (p.completesThreads) await saveThreadQueue(settleThreads(await loadThreadQueue(), p.ids));
    } else if (s === 'in_progress') remaining.push(p);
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
  // Tests drop the pause between thread fetches and between backfill segments.
  pauseMs?: number;
}

// Writes one observation file and reports how Chrome settled it. Throws when the
// file cannot start or Chrome interrupts it, so the caller marks nothing observed.
async function writeObservation(
  source: IncrementalSource,
  posts: ObservationPost[],
  engine: string,
  settleTimeoutMs: number
): Promise<{ file: string; downloadId: number; settled: 'complete' | 'in_progress'; observedAt: string }> {
  const observedAt = new Date();
  const file = observationFileName(source, observedAt, randomSuffix());
  const started = await startFileDownload({
    url: 'data:application/json;charset=utf-8,' + encodeURIComponent(buildObservationFile(source, observedAt.toISOString(), posts, engine)),
    filename: sanitizeFilePath(file),
    saveAs: false,
  });
  if ('error' in started) throw new Error(started.error);
  const settled = await settleDownload(started.downloadId, settleTimeoutMs);
  if (settled === 'interrupted') {
    throw new Error('Chrome interrupted the file; its posts stay uncollected and the next tick retries them');
  }
  return { file, downloadId: started.downloadId, settled, observedAt: observedAt.toISOString() };
}

type CollectMode = { kind: 'tick' } | { kind: 'backfill'; startCursor: string | null; maxPages: number };

async function collectSource(source: IncrementalSource, settleTimeoutMs: number, mode: CollectMode = { kind: 'tick' }): Promise<SourceRun> {
  const startedAt = new Date().toISOString();
  const finish = (fields: Partial<SourceRun> & Pick<SourceRun, 'status'>): SourceRun => ({
    source,
    startedAt,
    finishedAt: new Date().toISOString(),
    exported: 0,
    alreadySeen: 0,
    ...fields,
  });
  const backfill = mode.kind === 'backfill';
  const engine = backfill ? CAPTURE_ENGINE_BACKFILL : CAPTURE_ENGINE_FAST;

  try {
    if (!(await hasAccess())) {
      return finish({
        status: 'permission-missing',
        error: 'webRequest access is not granted. Open the XClipper popup and choose Auto Fast once.',
      });
    }

    const pendingIds = (await loadPending()).filter((p) => p.source === source).flatMap((p) => p.ids);
    const seenList = await loadSeen(source);
    // The same seen set serves ticks and backfill, so a post is written once.
    const seen = new Set([...seenList, ...pendingIds]);
    // A baseline exists once any post has been observed for this source. Before
    // that, the first walk is simply the start of the record, not a gap.
    const hadBaseline = seen.size > 0;

    let written: { file: string; pending: boolean } | undefined;
    let writeError: string | undefined;
    const deliver = async (posts: ObservedPost[]): Promise<void> => {
      try {
        const w = await writeObservation(source, posts, engine, settleTimeoutMs);
        const ids = posts.flatMap((p) => p.ids);
        if (w.settled === 'complete') {
          await addSeen(source, ids);
          written = { file: w.file, pending: false };
        } else {
          const pending = await loadPending();
          await savePending([...pending, { source, downloadId: w.downloadId, file: w.file, ids }]);
          written = { file: w.file, pending: true };
        }
        // A bookmark whose thread is not known complete waits for the trickle.
        if (source === 'bookmarks') {
          const now = w.observedAt; // the file's own time, so firstObservedAt matches it
          const items = posts
            .filter((p) => deriveThreadComplete(p.doc) !== true)
            .map((p) => ({
              id: p.doc.metadata.tweetId,
              firstObservedAt: now,
              sourceEventAt: deriveEventAt(p, now, engine),
            }));
          await saveThreadQueue(enqueueThreads(await loadThreadQueue(), items));
        }
      } catch (err) {
        writeError = err instanceof Error ? err.message : String(err);
        throw err;
      }
    };

    const runOnce = () =>
      runGraphqlBatchExport({
        source,
        expandThreads: false,
        incremental: {
          seen,
          maxPages: backfill ? mode.maxPages : INCREMENTAL_MAX_PAGES,
          deliver,
          ...(backfill ? { deep: { startCursor: mode.startCursor } } : {}),
        },
      });

    let result = await runOnce();

    // Bounded self-heal (max 1 attempt per source per tick): if templates or auth
    // are missing/stale after a cold start or X queryId/ct0 rotation, quietly
    // re-capture in one background tab and retry once.
    const needsRecapture =
      (!result && !writeError) ||
      (result?.feedError !== undefined && classifyFeedError(result.feedError) === 'auth-expired');
    if (needsRecapture) {
      const op = source === 'bookmarks' ? 'Bookmarks' : 'Likes';
      if (result?.feedError !== undefined) {
        await clearAuthAndTemplate(op);
      }
      const recaptured = await recaptureSourceInBackground(source);
      if (recaptured) {
        result = await runOnce();
      }
    }

    if (!result) {
      return finish({
        status: writeError ? 'write-failed' : 'needs-capture',
        error: writeError ?? graphqlBatchProgress().error ?? 'The run did not complete.',
      });
    }

    if (!backfill && result.windowFull && hadBaseline) await setGap(source, true);
    const gap = (await loadGap())[source] === true;

    let status: RunStatus = 'done';
    let error: string | undefined;
    if (result.cancelled) {
      status = 'cancelled';
      error = 'Cancelled; progress was not advanced.';
    } else if (result.feedError !== undefined) {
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
      frontier: result.frontier,
      feedEnded: result.feedEnded,
      error,
    });
  } catch (err) {
    return finish({ status: 'error', error: err instanceof Error ? err.message : String(err) });
  }
}

// ─── Poll receipts ──────────────────────────────────────────────────

export type ReceiptStatus =
  | 'done'
  | 'rate-limited'
  | 'auth'
  | 'permission-missing'
  | 'preconditions-missing'
  | 'error'
  | 'busy';

export function receiptStatus(s: RunStatus): ReceiptStatus {
  switch (s) {
    case 'done':
    case 'rate-limited':
    case 'permission-missing':
    case 'busy':
      return s;
    case 'auth-expired':
      return 'auth';
    case 'needs-capture':
      return 'preconditions-missing';
    default:
      return 'error'; // write-failed, cancelled, error
  }
}

function extensionVersion(): string {
  try {
    return chrome.runtime.getManifest().version;
  } catch {
    return 'unknown';
  }
}

// One small immutable file per source per tick (or backfill segment), written even
// when nothing was new, so a gap in receipts means the collector did not run. It is
// written after the source's export file is acknowledged complete: a receipt implies
// the batch it reports has landed. A file still being written (pendingWrite) defers
// the receipt, since it could not yet make that promise. A failed write reports
// exported 0, because nothing landed. Record-file schema is untouched; receipts have
// no `records`, and their names start with `receipt-` rather than a source.
export async function writeReceipt(
  run: SourceRun,
  mode: 'tick' | 'backfill',
  settleTimeoutMs: number
): Promise<string | undefined> {
  if (run.pendingWrite) return undefined;
  try {
    const q = await loadThreadQueue();
    const landed = run.status !== 'write-failed';
    const at = new Date();
    const file = `${OUTPUT_FOLDER}/receipt-${run.source}-${at.toISOString().replace(/[:.]/g, '-')}-${randomSuffix()}.json`;
    const body = {
      generator: 'xclipper-incremental',
      kind: 'receipt',
      schema: 1,
      source: run.source,
      mode,
      startedAt: run.startedAt,
      finishedAt: run.finishedAt,
      writtenAt: at.toISOString(),
      status: receiptStatus(run.status),
      ...(run.error ? { error: run.error } : {}),
      exported: landed ? run.exported : 0,
      alreadySeen: run.alreadySeen,
      exportFile: landed ? (run.file ?? null) : null,
      cursorPresent: !!run.frontier,
      pendingWrites: (await loadPending()).length,
      threads: {
        queued: q.entries.filter((e) => !e.parked).length,
        done: q.done.length,
        parked: q.entries.filter((e) => e.parked).length,
      },
      extensionVersion: extensionVersion(),
    };
    const started = await startFileDownload({
      url: 'data:application/json;charset=utf-8,' + encodeURIComponent(JSON.stringify(body, null, 2)),
      filename: sanitizeFilePath(file),
      saveAs: false,
    });
    if ('error' in started) return undefined;
    await settleDownload(started.downloadId, settleTimeoutMs);
    return file;
  } catch {
    return undefined; // a receipt must never fail the run it describes
  }
}

// ─── Thread trickle ─────────────────────────────────────────────────

// Re-fetches TweetDetail for up to `limit` queued bookmarks (Auto Full's detail
// path, one at a time, paced) and writes the completed documents as one new
// immutable file. A rate-limit answer ends it at once and the rest stay queued.
export async function runThreadTrickle(limit: number, settleTimeoutMs: number, pauseMs?: number): Promise<ThreadRun> {
  const startedAt = new Date().toISOString();
  const run = (f: Partial<ThreadRun> & Pick<ThreadRun, 'status'>): ThreadRun => ({
    startedAt,
    attempted: 0,
    completed: 0,
    gone: 0,
    remaining: 0,
    ...f,
  });
  const record = async (r: ThreadRun): Promise<ThreadRun> => {
    await chrome.storage.local.set({ [THREADS_LAST_KEY]: r });
    return r;
  };
  try {
    let q = await loadThreadQueue();
    if (!q.seeded) {
      // First run after the queue was introduced: bookmarks observed earlier were
      // captured by Auto Fast, so their threads are unknown. Queue them once.
      q = enqueueThreads(
        { ...q, seeded: true },
        (await loadSeen('bookmarks')).map((id) => ({ id, firstObservedAt: null, sourceEventAt: null }))
      );
      await saveThreadQueue(q);
    }
    const active = (x: ThreadQueue): number => x.entries.filter((e) => !e.parked).length;
    const parkedCount = (x: ThreadQueue): number => x.entries.filter((e) => e.parked).length;
    if (limit <= 0 || active(q) === 0) {
      return await record(run({ status: 'done', remaining: active(q), parked: parkedCount(q) }));
    }
    if (!(await hasAccess())) return await record(run({ status: 'permission-missing', remaining: active(q), parked: parkedCount(q) }));

    const inFlight = new Set((await loadPending()).filter((p) => p.completesThreads).flatMap((p) => p.ids));
    const batch = nextThreadBatch(q, limit, inFlight);
    const res = await completeThreads(batch.map((e) => e.id), pauseMs);
    const base = { attempted: batch.length, completed: res.completed.length, gone: res.gone.length };
    const status: RunStatus = res.authExpired
      ? 'auth-expired'
      : res.needsCapture
        ? 'needs-capture'
        : res.rateLimited
          ? 'rate-limited'
          : 'done';

    let file: string | undefined;
    let error: string | undefined;
    let settledIds = [...res.gone];
    if (res.completed.length > 0) {
      const meta = new Map(batch.map((e) => [e.id, e]));
      const posts: ObservationPost[] = res.completed.map((c) => ({
        doc: c.doc,
        ids: [...new Set([c.id, c.doc.metadata.tweetId])],
        threadComplete: true,
        firstObservedAt: meta.get(c.id)?.firstObservedAt ?? null,
        sourceEventAt: meta.get(c.id)?.sourceEventAt ?? null,
      }));
      try {
        const w = await writeObservation('bookmarks', posts, CAPTURE_ENGINE_FULL_DETAIL, settleTimeoutMs);
        file = w.file;
        const ids = res.completed.map((c) => c.id);
        if (w.settled === 'complete') settledIds = [...settledIds, ...ids];
        else await savePending([...(await loadPending()), { source: 'bookmarks', downloadId: w.downloadId, file: w.file, ids, completesThreads: true }]);
      } catch (err) {
        // Nothing leaves the queue: the next tick fetches these again.
        error = err instanceof Error ? err.message : String(err);
        file = undefined;
        settledIds = [...res.gone];
      }
    }
    q = failThreads(settleThreads(await loadThreadQueue(), settledIds), res.failed);
    await saveThreadQueue(q);
    // A failure that says nothing about the post is shown, never swallowed.
    let finalStatus: RunStatus = error ? 'write-failed' : status;
    if (!error && res.failed.length > 0 && finalStatus === 'done') {
      finalStatus = 'error';
      error =
        `${res.failed.length} thread fetch(es) failed and stay queued (${res.failed[0].error})` +
        (res.stoppedOnFailures ? '; stopped after repeated failures, the TweetDetail request may be stale' : '') +
        (parkedCount(q) > 0 ? `; ${parkedCount(q)} parked after ${MAX_THREAD_ATTEMPTS} attempts` : '');
    }
    return await record(
      run({ ...base, failed: res.failed.length, parked: parkedCount(q), status: finalStatus, file, error, remaining: active(q) })
    );
  } catch (err) {
    return await record(run({ status: 'error', error: err instanceof Error ? err.message : String(err) }));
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
    const runs = INCREMENTAL_SOURCES.map(busy);
    for (const r of runs) await writeReceipt(r, 'tick', settleTimeoutMs);
    return runs;
  }
  const runs: SourceRun[] = [];
  try {
    // Settle earlier files first, so their posts are seen before any walk starts.
    await reconcilePending();
    for (const source of INCREMENTAL_SOURCES) {
      const run = await collectSource(source, settleTimeoutMs);
      runs.push(run);
      await recordLast(run);
      await writeReceipt(run, 'tick', settleTimeoutMs);
      if (run.status === 'auth-expired' || run.status === 'rate-limited') break;
    }
    // The trickle spends TweetDetail budget, so it runs only when the walks were not
    // stopped by auth or a rate limit, and after them so new posts come first.
    if (!runs.some((r) => r.status === 'auth-expired' || r.status === 'rate-limited')) {
      await runThreadTrickle((await loadIncrementalSettings()).threadsPerTick, settleTimeoutMs, opts.pauseMs);
    }
  } finally {
    await chrome.storage.local.remove(LOCK_KEY);
  }
  return runs;
}

// ─── Backfill ───────────────────────────────────────────────────────

export interface BackfillOptions extends TickOptions {
  // Pages (about 20 posts each) to read per source. Bookmarks default to the whole
  // feed (a generous ceiling); likes default to a window of about 1000 posts.
  bookmarkPages?: number;
  likesPages?: number;
  segmentPages?: number;
  // Forget saved backfill progress and start again from the top of the feed.
  restart?: boolean;
  sources?: IncrementalSource[];
}

export interface BackfillReport {
  source: IncrementalSource;
  status: RunStatus | 'already-done';
  exported: number;
  pages: number;
  done: boolean;
  error?: string;
}

// One-time, resumable Resume-style backfill: bookmarks to the end of the feed, then
// a window of likes, into the same archive and record shape as the hourly tick. It
// reads the feed from the top in paced segments of BACKFILL_SEGMENT_PAGES pages (one
// file each), shares the per-source seen set with the ticks (a post is never written
// twice), and keeps its own cursor, so manual Resume runs are untouched. A segment
// that hits an error or rate limit does not advance the cursor: calling backfill()
// again repeats that segment (already-written posts are skipped) and goes on. When a
// source finishes, its gap flag is cleared: the backfill started at the top of the
// feed, so nothing newer than its window is unobserved.
export async function runBackfill(opts: BackfillOptions = {}): Promise<BackfillReport[]> {
  const settleTimeoutMs = opts.settleTimeoutMs ?? SETTLE_TIMEOUT_MS;
  const pauseMs = opts.pauseMs ?? BACKFILL_SEGMENT_PAUSE_MS;
  const segmentPages = Math.max(1, opts.segmentPages ?? BACKFILL_SEGMENT_PAGES);
  const budgets: Record<IncrementalSource, number> = {
    bookmarks: opts.bookmarkPages ?? BACKFILL_BOOKMARK_MAX_PAGES,
    likes: opts.likesPages ?? BACKFILL_LIKES_MAX_PAGES,
  };
  const sources = (opts.sources ?? ['bookmarks', 'likes']).filter((x) => INCREMENTAL_SOURCES.includes(x));
  if (graphqlBatchProgress().status === 'running' || !(await acquireLock())) {
    return sources.map((source) => ({ source, status: 'busy' as const, exported: 0, pages: 0, done: false }));
  }
  const reports: BackfillReport[] = [];
  // Held for the whole run, including the pauses between segments, so a manual
  // export cannot start in a gap; Cancel during a pause is seen via holdWasCancelled.
  holdBatchEngine(true);
  try {
    await reconcilePending();
    for (const source of sources) {
      const map = await loadBackfill();
      const now = new Date().toISOString();
      let state: BackfillState =
        !opts.restart && map[source]
          ? map[source]
          : { cursor: null, pages: 0, maxPages: budgets[source], exported: 0, done: false, startedAt: now, updatedAt: now };
      if (state.done) {
        reports.push({ source, status: 'already-done', exported: state.exported, pages: state.pages, done: true });
        continue;
      }
      let stop: SourceRun | undefined;
      while (!state.done) {
        const pages = Math.min(segmentPages, state.maxPages - state.pages);
        const run = await collectSource(source, settleTimeoutMs, { kind: 'backfill', startCursor: state.cursor, maxPages: pages });
        await recordLast(run);
        await writeReceipt(run, 'backfill', settleTimeoutMs);
        if (run.status !== 'done') {
          stop = run;
          break;
        }
        const ended = run.feedEnded === true || !run.frontier;
        state = {
          ...state,
          cursor: run.frontier ?? null,
          pages: state.pages + pages,
          exported: state.exported + run.exported,
          done: ended || state.pages + pages >= state.maxPages,
          updatedAt: new Date().toISOString(),
        };
        await saveBackfill({ ...(await loadBackfill()), [source]: state });
        await chrome.storage.local.set({ [LOCK_KEY]: { startedAt: Date.now() } }); // still alive
        if (state.done) await acknowledgeGap(source);
        else if (pauseMs > 0) await new Promise((r) => setTimeout(r, pauseMs));
        if (!state.done && holdWasCancelled()) {
          stop = { ...run, status: 'cancelled', error: 'Cancelled; backfill progress kept, call backfill() to continue.' };
          break;
        }
      }
      reports.push({ source, status: stop?.status ?? 'done', exported: state.exported, pages: state.pages, done: state.done, error: stop?.error });
      // Auth or rate-limit failures are account-wide: leave the other source for later.
      if (stop && stop.status !== 'done') break; // errors are account-wide; a cancel stops everything
    }
  } finally {
    holdBatchEngine(false);
    await chrome.storage.local.remove(LOCK_KEY);
  }
  return reports;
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
    threadsPerTick: clampThreads(patch.threadsPerTick ?? current.threadsPerTick),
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
  threads: { queued: number; parked: number; done: number; last: ThreadRun | undefined };
  backfill: BackfillMap;
  seenCounts: Record<IncrementalSource, number>;
}> {
  const seen = (await getKey<SeenMap>(SEEN_KEY)) ?? {};
  return {
    settings: await loadIncrementalSettings(),
    alarm: await chrome.alarms.get(ALARM_NAME),
    last: (await getKey<Partial<Record<IncrementalSource, SourceRun>>>(LAST_KEY)) ?? {},
    gap: await loadGap(),
    pendingWrites: (await loadPending()).length,
    threads: {
      queued: (await loadThreadQueue()).entries.filter((e) => !e.parked).length,
      parked: (await loadThreadQueue()).entries.filter((e) => e.parked).length,
      done: (await loadThreadQueue()).done.length,
      last: await getKey<ThreadRun>(THREADS_LAST_KEY),
    },
    backfill: await loadBackfill(),
    seenCounts: {
      likes: (seen.likes ?? []).length,
      bookmarks: (seen.bookmarks ?? []).length,
    },
  };
}

// Clears the gap flag for a source (runBackfill does this when it finishes).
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
    // Set how many bookmarks per tick get their thread completed (0 = off).
    setThreadsPerTick: (n: number) => setIncrementalSettings({ threadsPerTick: n }),
    // One-time backfill; safe to call again to resume. See docs/INCREMENTAL.md.
    backfill: runBackfill,
    // Re-arm bookmarks whose thread fetch failed too often and were parked.
    unparkThreads: async () => saveThreadQueue(unparkThreads(await loadThreadQueue())),
  };
}
