import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

// Thread completion trickle, backfill and like/bookmark event time for the
// incremental collector. Same stubbing as incremental.test.ts: X's session, the
// download sink and Chrome storage/downloads are in-memory; the walk is the real
// graphql-batch loop. Synthetic: it proves the logic, not that X behaves as the
// fixtures (see the owner checklist in docs/INCREMENTAL.md).

vi.mock('../src/background/x-session', () => ({
  templates: {},
  authedFetchJson: vi.fn(),
  classify: vi.fn(() => 'permanent'),
  clearAuthAndTemplate: vi.fn(async () => {}),
  GraphqlError: class extends Error {},
  hasAccess: vi.fn(async () => true),
  recaptureSourceInBackground: vi.fn(async () => false),
  requestGraphqlAccess: async () => true,
  restoreSession: async () => {},
  startCapturing: () => {},
}));

vi.mock('../src/shared/settings', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../src/shared/settings')>();
  return { ...actual, loadSettings: vi.fn(async () => ({ ...actual.DEFAULT_SETTINGS })) };
});

vi.mock('../src/shared/review-prompt', () => ({ recordExport: async () => {} }));

vi.mock('../src/background/batch-sink', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../src/background/batch-sink')>();
  return { ...actual, startFileDownload: vi.fn(), writeFiles: vi.fn(), writeJsonManifest: vi.fn(), writeCombined: vi.fn() };
});

const { authedFetchJson, classify, templates } = await import('../src/background/x-session');
const { startFileDownload } = await import('../src/background/batch-sink');
const inc = await import('../src/background/incremental');
const { eventTimeFromSortIndex } = await import('../src/graphql/timeline');

const BOOKMARKS_URL = 'https://x.com/i/api/graphql/q/Bookmarks?variables=%7B%7D';
const LIKES_URL = 'https://x.com/i/api/graphql/q/Likes?variables=%7B%7D';
const TWEETDETAIL_URL = 'https://x.com/i/api/graphql/q/TweetDetail?variables=%7B%7D';

const POSTED = 'Wed Oct 10 20:19:24 +0000 2018';
function tweet(id: string, handle = 'bob') {
  return {
    rest_id: id,
    core: { user_results: { result: { legacy: { name: handle, screen_name: handle } } } },
    legacy: { id_str: id, created_at: POSTED, full_text: `post ${id}`, entities: {} },
  };
}

// A feed page. `sortIndexes` (parallel to ids) puts a sortIndex on each entry.
function feed(ids: string[], next: string | null, sortIndexes: string[] = []): unknown {
  const entries: unknown[] = ids.map((id, i) => ({
    entryId: `tweet-${id}`,
    ...(sortIndexes[i] ? { sortIndex: sortIndexes[i] } : {}),
    content: { entryType: 'TimelineTimelineItem', itemContent: { itemType: 'TimelineTweet', tweet_results: { result: tweet(id) } } },
  }));
  if (next) entries.push({ entryId: `cursor-bottom-${next}`, content: { cursorType: 'Bottom', value: next } });
  return { data: { favorite_timeline: { timeline: { instructions: [{ type: 'TimelineAddEntries', entries }] } } } };
}

// A TweetDetail conversation: the focal tweet plus its self-thread continuation.
function detail(ids: string[]): unknown {
  const entries = ids.map((id) => ({
    entryId: `tweet-${id}`,
    content: { entryType: 'TimelineTimelineItem', itemContent: { tweet_results: { result: tweet(id) } } },
  }));
  return { data: { threaded_conversation_with_injections_v2: { instructions: [{ type: 'TimelineAddEntries', entries }] } } };
}

// Feed pages keyed by the request's cursor ('' = top); TweetDetail answered by `onDetail`.
let detailCalls: string[];
function serve(pages: Record<string, unknown>, onDetail: (focal: string) => unknown = (id) => detail([id])): void {
  vi.mocked(authedFetchJson).mockImplementation(async (url: string) => {
    const vars = JSON.parse(new URL(url).searchParams.get('variables') ?? '{}') as { cursor?: string; focalTweetId?: string };
    if (url.includes('/TweetDetail')) {
      detailCalls.push(vars.focalTweetId ?? '');
      return onDetail(vars.focalTweetId ?? '');
    }
    if (!url.includes('/Likes') && !url.includes('/Bookmarks')) throw new Error('not found');
    const page = pages[vars.cursor ?? ''];
    if (page === undefined) throw new Error(`no page for cursor ${vars.cursor}`);
    return page;
  });
}

function files(prefix: string): { filename: string; body: { records: Record<string, unknown>[]; [k: string]: unknown } }[] {
  return vi
    .mocked(startFileDownload)
    .mock.calls.map(([opts]) => {
      const url = (opts as { url: string }).url;
      return { filename: (opts as { filename: string }).filename, body: JSON.parse(decodeURIComponent(url.slice(url.indexOf(',') + 1))) };
    })
    .filter((f) => f.filename.includes(prefix) && !f.filename.includes('/receipt-'));
}

let store: Record<string, unknown>;
let downloadId: number;

beforeEach(() => {
  store = {};
  downloadId = 100;
  detailCalls = [];
  const g = globalThis as unknown as { chrome: Record<string, Record<string, unknown>> };
  g.chrome.runtime.getPlatformInfo = vi.fn(async () => ({}));
  g.chrome.storage.local = {
    get: async (key: string) => (key in store ? { [key]: store[key] } : {}),
    set: async (items: Record<string, unknown>) => void Object.assign(store, items),
    remove: async (keys: string | string[]) => {
      for (const k of Array.isArray(keys) ? keys : [keys]) delete store[k];
    },
  };
  g.chrome.downloads = {
    search: vi.fn(async ({ id }: { id: number }) => [{ id, state: 'complete' }]),
    onChanged: { addListener: vi.fn(), removeListener: vi.fn() },
  };
  g.chrome.alarms = { get: vi.fn(async () => undefined), create: vi.fn(), clear: vi.fn(), onAlarm: { addListener: vi.fn() } };
  vi.mocked(startFileDownload).mockReset();
  vi.mocked(startFileDownload).mockImplementation(async () => ({ downloadId: ++downloadId }));
  vi.mocked(classify).mockReset();
  vi.mocked(classify).mockReturnValue('permanent');
  templates.Likes = LIKES_URL;
  templates.Bookmarks = BOOKMARKS_URL;
  templates.TweetDetail = TWEETDETAIL_URL;
});

afterEach(() => {
  vi.mocked(authedFetchJson).mockReset();
  delete templates.Likes;
  delete templates.Bookmarks;
  delete templates.TweetDetail;
});

const NO_PAUSE = { pauseMs: 0 };

describe('sourceEventAt from the feed sortIndex', () => {
  // A snowflake-shaped id for 2026-12-01T12:00:00Z.
  const MS = Date.parse('2026-12-01T12:00:00Z');
  const SORT = ((BigInt(MS) - 1288834974657n) << 22n).toString();
  const OBSERVED = '2026-12-02T00:00:00.000Z';
  const POSTED_ISO = '2026-11-30T00:00:00.000Z';

  it('decodes the snowflake time when plausible for the post', () => {
    expect(eventTimeFromSortIndex(SORT, POSTED_ISO, OBSERVED)).toBe('2026-12-01T12:00:00.000Z');
  });

  it('stays null for a missing, non-numeric or short sortIndex', () => {
    expect(eventTimeFromSortIndex(undefined, POSTED_ISO, OBSERVED)).toBeNull();
    expect(eventTimeFromSortIndex('abc', POSTED_ISO, OBSERVED)).toBeNull();
    expect(eventTimeFromSortIndex('12345', POSTED_ISO, OBSERVED)).toBeNull();
  });

  it('rejects a time before the post existed or after it was observed', () => {
    expect(eventTimeFromSortIndex(SORT, '2026-12-01T13:00:00.000Z', OBSERVED)).toBeNull();
    expect(eventTimeFromSortIndex(SORT, POSTED_ISO, '2026-12-01T00:00:00.000Z')).toBeNull();
  });

  it('treats a sortIndex equal to the tweet id time as post-time leakage', () => {
    const id = SORT; // pretend the tweet id itself is this snowflake
    expect(eventTimeFromSortIndex(SORT, POSTED_ISO, OBSERVED, { tweetId: id })).toBeNull();
    const near = (BigInt(SORT) + (1000n << 22n)).toString(); // 1 s later: still within tolerance
    expect(eventTimeFromSortIndex(near, POSTED_ISO, OBSERVED, { tweetId: id })).toBeNull();
    const far = (BigInt(SORT) + (60_000n << 22n)).toString();
    expect(eventTimeFromSortIndex(far, POSTED_ISO, OBSERVED, { tweetId: id })).not.toBeNull();
  });

  it('applies a recency window for ticks but not for backfill', () => {
    const old = '2026-12-01T12:00:00.000Z';
    expect(eventTimeFromSortIndex(SORT, POSTED_ISO, '2027-02-01T00:00:00.000Z', { maxAgeMs: 30 * 86400_000 })).toBeNull();
    expect(eventTimeFromSortIndex(SORT, POSTED_ISO, '2027-02-01T00:00:00.000Z')).toBe(old);
  });

  it('writes sourceEventAt and firstObservedAt, and null when the feed has no sortIndex', async () => {
    const now = Date.now();
    const sort = ((BigInt(now - 60_000) - 1288834974657n) << 22n).toString();
    serve({ '': feed(['1', '2'], null, [sort, ''] ) });
    await inc.runIncrementalCollection(NO_PAUSE);
    const [f] = files('bookmarks-');
    const [a, b] = f.body.records;
    expect(typeof a.sourceEventAt).toBe('string');
    expect(Math.abs(Date.parse(a.sourceEventAt as string) - (now - 60_000))).toBeLessThan(1000);
    expect(b.sourceEventAt).toBeNull();
    expect(a.firstObservedAt).toBe(a.observedAt);
    expect(a.captureEngine).toBe('auto-fast');
    expect(a.threadComplete).toBe('unknown');
  });
});

describe('thread queue (pure)', () => {
  it('queues each post once and never re-queues a settled one', () => {
    let q = inc.emptyThreadQueue();
    q = inc.enqueueThreads(q, [{ id: '1', firstObservedAt: 't', sourceEventAt: null }, { id: '2', firstObservedAt: 't', sourceEventAt: null }]);
    q = inc.enqueueThreads(q, [{ id: '1', firstObservedAt: 'later', sourceEventAt: null }]);
    expect(q.entries.map((e) => e.id)).toEqual(['1', '2']);
    expect(q.entries[0].firstObservedAt).toBe('t');
    q = inc.settleThreads(q, ['1']);
    q = inc.enqueueThreads(q, [{ id: '1', firstObservedAt: 'x', sourceEventAt: null }]);
    expect(q.entries.map((e) => e.id)).toEqual(['2']);
  });

  it('takes the oldest n, skipping ids already covered by a pending file', () => {
    const q = inc.enqueueThreads(inc.emptyThreadQueue(), ['1', '2', '3', '4'].map((id) => ({ id, firstObservedAt: null, sourceEventAt: null })));
    expect(inc.nextThreadBatch(q, 2).map((e) => e.id)).toEqual(['1', '2']);
    expect(inc.nextThreadBatch(q, 2, new Set(['1'])).map((e) => e.id)).toEqual(['2', '3']);
    expect(inc.nextThreadBatch(q, 0)).toEqual([]);
  });

  it('clamps threadsPerTick', () => {
    expect(inc.clampThreads(undefined)).toBe(10);
    expect(inc.clampThreads(-3)).toBe(0);
    expect(inc.clampThreads(9999)).toBe(inc.MAX_THREADS_PER_TICK);
  });
});

describe('thread trickle', () => {
  it('re-fetches queued bookmarks and writes the full thread as a new immutable file', async () => {
    serve({ '': feed(['11'], null) }, (id) => detail([id, '12', '13']));
    const runs = await inc.runIncrementalCollection(NO_PAUSE);
    expect(runs.every((r) => r.status === 'done')).toBe(true);

    const bm = files('bookmarks-');
    expect(bm).toHaveLength(2); // the Auto Fast observation, then the completed thread
    const [fast, full] = bm.map((f) => f.body);
    expect(fast.records[0].threadComplete).toBe('unknown');
    const rec = full.records[0] as { threadComplete: unknown; captureEngine: unknown; tweetId: unknown; firstObservedAt: unknown; document: { body: { tweets?: unknown[] }; metadata: { type: string } } };
    expect(rec.threadComplete).toBe(true);
    expect(rec.captureEngine).toBe('auto-full-detail');
    expect(rec.tweetId).toBe('11');
    expect(rec.document.metadata.type).toBe('thread');
    expect(rec.document.body.tweets).toHaveLength(3);
    expect(rec.firstObservedAt).toBe((fast.records[0] as { observedAt: string }).observedAt);
    expect(bm[0].filename).not.toBe(bm[1].filename);
    expect(full.schema).toBe(1);
    expect(full.generator).toBe('xclipper-incremental');

    // The queue is drained: another tick fetches nothing more.
    detailCalls.length = 0;
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual([]);
    expect((await inc.incrementalStatus()).threads.queued).toBe(0);
  });

  it('honours the per-tick budget and resumes the rest on the next tick', async () => {
    await inc.setIncrementalSettings({ threadsPerTick: 2 });
    serve({ '': feed(['1', '2', '3', '4', '5'], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual(['1', '2']);
    expect((await inc.incrementalStatus()).threads.queued).toBe(3);

    detailCalls.length = 0;
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual(['3', '4']);
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual(['3', '4', '5']);
    expect((await inc.incrementalStatus()).threads.queued).toBe(0);
  });

  it('does nothing when threadsPerTick is 0', async () => {
    await inc.setIncrementalSettings({ threadsPerTick: 0 });
    serve({ '': feed(['1'], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual([]);
    expect(files('bookmarks-')).toHaveLength(1);
  });

  it('seeds bookmarks observed before the queue existed, once', async () => {
    store['xclipper_incremental_seen'] = { bookmarks: ['7', '8'] };
    serve({ '': feed([], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual(['7', '8']);
    const recs = files('bookmarks-').flatMap((f) => f.body.records);
    expect(recs.map((r) => r.tweetId)).toEqual(['7', '8']);
    expect(recs[0].firstObservedAt).toBeTruthy();
  });

  it('stops at the first rate-limit answer, writes what it has and keeps the rest queued', async () => {
    serve({ '': feed(['1', '2', '3'], null) }, (id) => {
      if (id === '2') throw new Error('X GraphQL responded 429');
      return detail([id]);
    });
    vi.mocked(classify).mockImplementation((err) => (String((err as Error).message).includes('429') ? 'rate-limit' : 'permanent'));
    const runs = await inc.runIncrementalCollection(NO_PAUSE);
    expect(runs.every((r) => r.status === 'done')).toBe(true);

    const st = await inc.incrementalStatus();
    expect(st.threads.last?.status).toBe('rate-limited');
    expect(st.threads.last?.completed).toBe(1);
    expect(st.threads.queued).toBe(2); // '2' and '3' wait for a later tick
    expect(detailCalls.filter((c) => c === '3')).toHaveLength(0); // never asked past the limit
    const full = files('bookmarks-')[1].body.records;
    expect(full.map((r) => r.tweetId)).toEqual(['1']);
  }, 20_000);

  it('drops a post only on a tombstone in a 200 response, and writes no record for it', async () => {
    serve({ '': feed(['1'], null) }, () => ({
      data: {
        threaded_conversation_with_injections_v2: {
          instructions: [
            {
              type: 'TimelineAddEntries',
              entries: [
                { content: { entryType: 'TimelineTimelineItem', itemContent: { tweet_results: { result: { __typename: 'TweetTombstone' } } } } },
              ],
            },
          ],
        },
      },
    }));
    await inc.runIncrementalCollection(NO_PAUSE);
    const st = await inc.incrementalStatus();
    expect(st.threads.queued).toBe(0);
    expect(st.threads.parked).toBe(0);
    expect(st.threads.last?.gone).toBe(1);
    expect(files('bookmarks-')).toHaveLength(1);
  });

  it('keeps a post queued when the fetch fails without proof it is gone (404, bad shape)', async () => {
    serve({ '': feed(['1', '2'], null) }, (id) => {
      if (id === '1') throw new Error('X GraphQL responded 404');
      return { data: {} }; // shape changed: no conversation at all
    });
    await inc.runIncrementalCollection(NO_PAUSE);
    const st = await inc.incrementalStatus();
    expect(st.threads.queued).toBe(2);
    expect(st.threads.last?.gone).toBe(0);
    expect(st.threads.last?.failed).toBe(2);
    expect(st.threads.last?.status).toBe('error');
    expect(st.threads.last?.error).toMatch(/stay queued/);
    expect(files('bookmarks-')).toHaveLength(1);
  });

  it('stops after repeated failures and parks, never deletes, a post at the attempt cap', async () => {
    serve({ '': feed(['1', '2', '3', '4', '5'], null) }, () => {
      throw new Error('X GraphQL responded 400');
    });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual(['1', '2', '3']); // stopped after 3 in a row
    for (let i = 1; i < inc.MAX_THREAD_ATTEMPTS; i++) await inc.runIncrementalCollection(NO_PAUSE);
    const st = await inc.incrementalStatus();
    expect(st.threads.parked).toBe(3);
    expect(st.threads.queued).toBe(2);
    expect(st.threads.last?.error).toMatch(/parked/);
    // Parked items are skipped, and can be re-armed.
    detailCalls.length = 0;
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls.every((c) => c === '4' || c === '5')).toBe(true);
    const q = inc.unparkThreads((await import('../src/background/incremental')).emptyThreadQueue());
    expect(q.entries).toEqual([]);
  });

  it('keeps everything queued when the thread file cannot be written', async () => {
    serve({ '': feed(['1'], null) });
    let bookmarkFiles = 0; // the first bookmarks file lands, the thread file fails
    vi.mocked(startFileDownload).mockImplementation(async (o) => {
      const f = (o as { filename: string }).filename;
      if (f.includes('/bookmarks-') && ++bookmarkFiles > 1) return { error: 'disk full' };
      return { downloadId: ++downloadId };
    });
    await inc.runIncrementalCollection(NO_PAUSE);
    const st = await inc.incrementalStatus();
    expect(st.threads.queued).toBe(1);
    expect(st.threads.last?.status).toBe('write-failed');
  });

  it('is not run after an auth failure or rate limit in the walk', async () => {
    serve({ '': feed(['1'], null) });
    vi.mocked(authedFetchJson).mockImplementation(async (url: string) => {
      if (url.includes('/TweetDetail')) detailCalls.push('x');
      throw new Error('X GraphQL responded 401');
    });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(detailCalls).toEqual([]);
  });
});

describe('backfill', () => {
  const pages = {
    '': feed(['1', '2'], 'c1'),
    c1: feed(['3', '4'], 'c2'),
    c2: feed(['5'], null),
  };

  it('reads the whole bookmark feed in segments into the same record shape', async () => {
    serve(pages);
    const reports = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    expect(reports).toEqual([expect.objectContaining({ source: 'bookmarks', status: 'done', exported: 5, done: true })]);
    const fs = files('bookmarks-');
    expect(fs).toHaveLength(3);
    const recs = fs.flatMap((f) => f.body.records);
    expect(recs.map((r) => r.tweetId)).toEqual(['1', '2', '3', '4', '5']);
    expect(recs.every((r) => r.captureEngine === 'auto-fast-backfill' && r.schema === undefined)).toBe(true);
    expect(Object.keys(recs[0]).sort()).toEqual(
      ['captureEngine', 'document', 'firstObservedAt', 'observedAt', 'postedAt', 'source', 'sourceEventAt', 'threadComplete', 'tweetId'].sort()
    );
    expect(fs[0].body.schema).toBe(1);
    // The tick's own queue picks the backfilled bookmarks up too.
    expect((await inc.incrementalStatus()).threads.queued).toBe(5);
  });

  it('shares the seen set: posts the hourly tick already wrote are not written again', async () => {
    serve(pages);
    await inc.runIncrementalCollection({ ...NO_PAUSE, ...{} }); // tick: top page only (feed ends via cursor walk)
    const tickIds = files('bookmarks-').flatMap((f) => f.body.records).map((r) => r.tweetId);
    vi.mocked(startFileDownload).mockClear();
    await inc.runBackfill({ ...NO_PAUSE, sources: ['bookmarks'] });
    const backfilled = files('bookmarks-').flatMap((f) => f.body.records).map((r) => r.tweetId);
    for (const id of backfilled) expect(tickIds).not.toContain(id);
    // Nothing is duplicated between the two, and a second backfill call is a no-op.
    const again = await inc.runBackfill({ ...NO_PAUSE, sources: ['bookmarks'] });
    expect(again[0].status).toBe('already-done');
  });

  it('does not advance past a failed segment, and a repeat call resumes it', async () => {
    let broken = true;
    vi.mocked(authedFetchJson).mockImplementation(async (url: string) => {
      const c = JSON.parse(new URL(url).searchParams.get('variables') ?? '{}').cursor ?? '';
      if (c === 'c1' && broken) throw new Error('X GraphQL responded 429');
      return (pages as Record<string, unknown>)[c];
    });
    const first = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    expect(first[0]).toMatchObject({ status: 'rate-limited', done: false });
    expect((await inc.incrementalStatus()).backfill.bookmarks?.cursor).toBe('c1');

    broken = false;
    const second = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    expect(second[0]).toMatchObject({ status: 'done', done: true });
    const ids = files('bookmarks-').flatMap((f) => f.body.records).map((r) => r.tweetId);
    expect(ids.sort()).toEqual(['1', '2', '3', '4', '5']);
  });

  it('limits likes to a window of pages and leaves the manual Resume cursor alone', async () => {
    store['xclipper_fast_resume'] = { likes: 'manual-cursor' };
    serve(pages);
    const reports = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, likesPages: 2, sources: ['likes'] });
    expect(reports[0]).toMatchObject({ source: 'likes', done: true, exported: 4, pages: 2 });
    expect(files('likes-').flatMap((f) => f.body.records).map((r) => r.tweetId)).toEqual(['1', '2', '3', '4']);
    expect(store['xclipper_fast_resume']).toEqual({ likes: 'manual-cursor' });
  });

  it('clears the gap flag once a source is covered, and keeps it while the backfill is unfinished', async () => {
    store['xclipper_incremental_gap'] = { bookmarks: true };
    serve(pages);
    await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, bookmarkPages: 1, sources: ['bookmarks'] });
    // Page budget reached: the requested window is covered, so the flag clears.
    expect((await inc.incrementalStatus()).gap.bookmarks).toBe(false);

    store['xclipper_incremental_gap'] = { bookmarks: true };
    delete store['xclipper_incremental_backfill'];
    vi.mocked(authedFetchJson).mockRejectedValue(new Error('X GraphQL responded 401'));
    await inc.runBackfill({ ...NO_PAUSE, sources: ['bookmarks'] });
    expect((await inc.incrementalStatus()).gap.bookmarks).toBe(true);
  });

  it('never marks done or clears the gap when the user cancels mid-backfill', async () => {
    store['xclipper_incremental_gap'] = { bookmarks: true };
    const { graphqlBatchRoutes } = await import('../src/background/graphql-batch');
    serve(pages);
    // Cancel as soon as the first feed page is being read.
    const orig = vi.mocked(authedFetchJson).getMockImplementation()!;
    vi.mocked(authedFetchJson).mockImplementation(async (url: string) => {
      graphqlBatchRoutes.FAST_BATCH_CANCEL!.handle({} as never, {} as never);
      return orig(url);
    });
    const r = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    expect(r[0]).toMatchObject({ status: 'cancelled', done: false });
    const st = await inc.incrementalStatus();
    expect(st.backfill.bookmarks?.done ?? false).toBe(false);
    expect(st.gap.bookmarks).toBe(true);
    // A later call continues rather than reporting already-done.
    serve(pages);
    const again = await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    expect(again[0]).toMatchObject({ status: 'done', done: true });
  });

  it('holds the engine against a manual export for the whole backfill, pauses included', async () => {
    const { graphqlBatchRoutes } = await import('../src/background/graphql-batch');
    serve(pages);
    let manual: unknown;
    const run = inc.runBackfill({ segmentPages: 1, pauseMs: 50, sources: ['bookmarks'] });
    await new Promise((r) => setTimeout(r, 70)); // inside an inter-segment pause or a segment
    manual = graphqlBatchRoutes.FAST_BATCH_START!.handle({ source: 'bookmarks' } as never, {} as never);
    await run;
    expect(manual).toMatchObject({ success: false });
    // Released afterwards: a later backfill is not blocked.
    serve(pages);
    const again = await inc.runBackfill({ ...NO_PAUSE, restart: true, sources: ['likes'] });
    expect(again[0].status).toBe('done');
  });

  it('refuses to run while a tick holds the lock', async () => {
    store['xclipper_incremental_lock'] = { startedAt: Date.now() };
    serve(pages);
    const r = await inc.runBackfill({ ...NO_PAUSE, sources: ['bookmarks'] });
    expect(r[0].status).toBe('busy');
    expect(files('')).toHaveLength(0);
  });
});

describe('poll receipts', () => {
  const receipts = (): Record<string, unknown>[] =>
    vi
      .mocked(startFileDownload)
      .mock.calls.filter(([o]) => (o as { filename: string }).filename.includes('/receipt-'))
      .map(([o]) => {
        const url = (o as { url: string }).url;
        return JSON.parse(decodeURIComponent(url.slice(url.indexOf(',') + 1)));
      });

  it('writes one receipt per source per tick, even with 0 new posts', async () => {
    serve({ '': feed(['1'], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    vi.mocked(startFileDownload).mockClear();
    await inc.runIncrementalCollection(NO_PAUSE);
    const r = receipts();
    expect(r.map((x) => x.source)).toEqual(['likes', 'bookmarks']);
    expect(r[0]).toMatchObject({ kind: 'receipt', schema: 1, mode: 'tick', status: 'done', exported: 0, alreadySeen: 1, exportFile: null });
    expect(r[0]).toHaveProperty('threads');
    expect(r[0]).toHaveProperty('pendingWrites');
    expect(r[0]).toHaveProperty('extensionVersion');
    expect(r[0]).not.toHaveProperty('records');
  });

  it('is written only after the export file completed, and names it', async () => {
    serve({ '': feed(['1', '2'], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    const calls = vi.mocked(startFileDownload).mock.calls.map(([o]) => (o as { filename: string }).filename);
    const dataIdx = calls.findIndex((f) => f.includes('/likes-'));
    const receiptIdx = calls.findIndex((f) => f.includes('/receipt-likes-'));
    expect(dataIdx).toBeGreaterThanOrEqual(0);
    expect(receiptIdx).toBeGreaterThan(dataIdx);
    const likes = receipts().find((x) => x.source === 'likes')!;
    expect(likes.exported).toBe(2);
    expect(likes.exportFile).toBe(calls[dataIdx]);
  });

  it('maps statuses: auth, permission-missing, preconditions-missing, rate-limited', async () => {
    const { hasAccess } = await import('../src/background/x-session');
    vi.mocked(hasAccess).mockResolvedValueOnce(false);
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(receipts()[0].status).toBe('permission-missing');

    vi.mocked(startFileDownload).mockClear();
    vi.mocked(authedFetchJson).mockRejectedValue(new Error('X GraphQL responded 401'));
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(receipts()[0].status).toBe('auth');

    vi.mocked(startFileDownload).mockClear();
    delete templates.Likes;
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(receipts()[0].status).toBe('preconditions-missing');

    expect(inc.receiptStatus('auth-expired')).toBe('auth');
    expect(inc.receiptStatus('write-failed')).toBe('error');
  });

  it('writes a busy receipt and a backfill-segment receipt, and defers while a file is still in progress', async () => {
    store['xclipper_incremental_lock'] = { startedAt: Date.now() };
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(receipts().map((x) => x.status)).toEqual(['busy', 'busy']);
    delete store['xclipper_incremental_lock'];

    vi.mocked(startFileDownload).mockClear();
    serve({ '': feed(['1'], 'c1'), c1: feed(['2'], null) });
    await inc.runBackfill({ ...NO_PAUSE, segmentPages: 1, sources: ['bookmarks'] });
    const r = receipts();
    expect(r).toHaveLength(2);
    expect(r.every((x) => x.mode === 'backfill' && x.source === 'bookmarks')).toBe(true);
    expect(r[0].cursorPresent).toBe(true);

    expect(await inc.writeReceipt({ source: 'likes', startedAt: 'a', finishedAt: 'b', status: 'done', exported: 3, alreadySeen: 0, pendingWrite: true }, 'tick', 0)).toBeUndefined();
  });

  it('reports exported 0 when the batch did not land', async () => {
    vi.mocked(startFileDownload).mockImplementation(async (o) => {
      const f = (o as { filename: string }).filename;
      return f.includes('/receipt-') ? { downloadId: ++downloadId } : { error: 'disk full' };
    });
    serve({ '': feed(['1'], null) });
    await inc.runIncrementalCollection(NO_PAUSE);
    expect(receipts()[0]).toMatchObject({ status: 'error', exported: 0, exportFile: null });
  });
});
