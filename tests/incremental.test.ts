import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

// Scheduled incremental collection with X's session, settings, the download
// sink, and Chrome's storage/downloads/alarms APIs all stubbed in memory. The
// walk itself is the real graphql-batch run loop. These are synthetic tests: they
// prove the logic, not that X or Chrome behaves as stubbed (see docs/INCREMENTAL.md).

vi.mock('../src/background/x-session', () => ({
  templates: {},
  authedFetchJson: vi.fn(),
  classify: () => 'permanent',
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

const { authedFetchJson, clearAuthAndTemplate, hasAccess, recaptureSourceInBackground, templates } = await import(
  '../src/background/x-session'
);
const { startFileDownload } = await import('../src/background/batch-sink');
const { clampInterval, classifyFeedError, observationFileName, runIncrementalCollection, syncAlarm, setIncrementalSettings } =
  await import('../src/background/incremental');
const { EXPORTED_LEDGER_KEY } = await import('../src/shared/export-ledger');

const LIKES_URL = 'https://x.com/i/api/graphql/q/Likes?variables=%7B%7D';
const BOOKMARKS_URL = 'https://x.com/i/api/graphql/q/Bookmarks?variables=%7B%7D';
const TWEETDETAIL_URL = 'https://x.com/i/api/graphql/q/TweetDetail?variables=%7B%7D';

function tweet(id: string) {
  return {
    rest_id: id,
    core: { user_results: { result: { legacy: { name: 'Bob', screen_name: 'bob' } } } },
    legacy: { id_str: id, created_at: 'Wed Oct 10 20:19:24 +0000 2018', full_text: `post ${id}`, entities: {} },
  };
}

// One feed page; `next` adds the bottom cursor that lets the walk continue.
function feed(ids: string[], next: string | null): unknown {
  const entries: unknown[] = ids.map((id) => ({
    entryId: `tweet-${id}`,
    content: { entryType: 'TimelineTimelineItem', itemContent: { itemType: 'TimelineTweet', tweet_results: { result: tweet(id) } } },
  }));
  if (next) entries.push({ entryId: `cursor-bottom-${next}`, content: { cursorType: 'Bottom', value: next } });
  return { data: { favorite_timeline: { timeline: { instructions: [{ type: 'TimelineAddEntries', entries }] } } } };
}

// Every page the walk asks for, in order. Calls beyond the list repeat the last page.
function serveFeed(pages: unknown[]): void {
  let n = 0;
  vi.mocked(authedFetchJson).mockImplementation(async (url: string) => {
    if (!url.includes('/Likes') && !url.includes('/Bookmarks')) throw new Error('not found');
    return pages[Math.min(n++, pages.length - 1)];
  });
}

// Decode the JSON observation file the run handed to chrome.downloads.
function writtenFiles(): { filename: string; body: Record<string, unknown> }[] {
  return vi.mocked(startFileDownload).mock.calls.filter(([o]) => !(o as { filename: string }).filename.includes('/receipt-')).map(([opts]) => {
    const url = (opts as { url: string }).url;
    const json = decodeURIComponent(url.slice(url.indexOf(',') + 1));
    return { filename: (opts as { filename: string }).filename, body: JSON.parse(json) };
  });
}

let store: Record<string, unknown>;
let searchState: (id: number) => string | undefined;
let downloadId: number;

beforeEach(() => {
  store = {};
  downloadId = 100;
  searchState = () => 'complete';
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
    search: vi.fn(async ({ id }: { id: number }) => {
      const s = searchState(id);
      return s ? [{ id, state: s }] : [];
    }),
    onChanged: { addListener: vi.fn(), removeListener: vi.fn() },
  };
  g.chrome.alarms = {
    get: vi.fn(async () => undefined),
    create: vi.fn(async () => {}),
    clear: vi.fn(async () => true),
    onAlarm: { addListener: vi.fn() },
  };
  vi.mocked(startFileDownload).mockReset();
  vi.mocked(startFileDownload).mockImplementation(async () => ({ downloadId: ++downloadId }));
  vi.mocked(hasAccess).mockResolvedValue(true);
  vi.mocked(recaptureSourceInBackground).mockReset();
  vi.mocked(recaptureSourceInBackground).mockResolvedValue(false);
  vi.mocked(clearAuthAndTemplate).mockReset();
  vi.mocked(clearAuthAndTemplate).mockResolvedValue(undefined);
  templates.Likes = LIKES_URL;
  templates.Bookmarks = BOOKMARKS_URL;
  templates.TweetDetail = TWEETDETAIL_URL;
});

afterEach(() => {
  vi.useRealTimers();
  vi.mocked(authedFetchJson).mockReset();
  delete templates.Likes;
  delete templates.Bookmarks;
  delete templates.TweetDetail;
});

describe('pure helpers', () => {
  it('clamps the interval to a sane range and defaults the rest to 60 minutes', () => {
    expect(clampInterval(undefined)).toBe(60);
    expect(clampInterval(5)).toBe(15);
    expect(clampInterval(90)).toBe(90);
    expect(clampInterval(99999)).toBe(1440);
    expect(clampInterval(Number.NaN)).toBe(60);
  });

  it('names each observation file uniquely and without colons or dots', () => {
    const at = new Date('2026-12-04T17:30:00.123Z');
    const a = observationFileName('likes', at, 'aaaa');
    const b = observationFileName('likes', at, 'bbbb');
    expect(a).not.toBe(b);
    expect(a).toBe('xclipper-incremental/likes-2026-12-04T17-30-00-123Z-aaaa.json');
  });

  it('classifies feed failures so auth and rate limits stop the pass', () => {
    expect(classifyFeedError(new Error('No X auth captured yet — open x.com'))).toBe('auth-expired');
    expect(classifyFeedError(new Error('X GraphQL responded 401'))).toBe('auth-expired');
    expect(classifyFeedError(new Error('X GraphQL responded 429'))).toBe('rate-limited');
    expect(classifyFeedError(new Error('X GraphQL error: Something went wrong'))).toBe('rate-limited');
    expect(classifyFeedError(new Error('network down'))).toBe('error');
  });
});

describe('runIncrementalCollection', () => {
  it('writes one JSON file per source with source, ids, and the upstream document', async () => {
    serveFeed([feed(['1', '2'], null)]);
    const runs = await runIncrementalCollection({ pauseMs: 0 });

    const likes = runs.find((r) => r.source === 'likes');
    expect(likes?.status).toBe('done');
    expect(likes?.exported).toBe(2);
    const [file] = writtenFiles().filter((f) => f.filename.includes('likes-'));
    expect(file.filename).toMatch(/^xclipper-incremental\/likes-.*\.json$/);
    const records = file.body.records as { source: string; tweetId: string; sourceEventAt: unknown; document: { metadata: { tweetId: string } } }[];
    expect(records.map((r) => r.tweetId)).toEqual(['1', '2']);
    expect(records[0].source).toBe('likes');
    expect(records[0].sourceEventAt).toBeNull();
    expect(records[0].document.metadata.tweetId).toBe('1');
  });

  it('exports nothing on a second run with no new content', async () => {
    serveFeed([feed(['1', '2'], null)]);
    await runIncrementalCollection({ pauseMs: 0 });
    vi.mocked(startFileDownload).mockClear();

    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs.find((r) => r.source === 'likes')?.exported).toBe(0);
    expect(runs.find((r) => r.source === 'likes')?.alreadySeen).toBe(2);
    expect(writtenFiles()).toHaveLength(0);
  });

  it('keeps a tweet liked and bookmarked as a separate observation for each source', async () => {
    serveFeed([feed(['7', '8'], null)]);
    const runs = await runIncrementalCollection({ pauseMs: 0 });

    expect(runs.map((r) => [r.source, r.exported])).toEqual([
      ['likes', 2],
      ['bookmarks', 2],
    ]);
    const bySource = Object.fromEntries(
      writtenFiles().map((f) => [(f.body as { source: string }).source, (f.body.records as { tweetId: string }[]).map((r) => r.tweetId)])
    );
    expect(bySource).toEqual({ likes: ['7', '8'], bookmarks: ['7', '8'] });
  });

  it('does not touch the global export ledger that manual exports use', async () => {
    store[EXPORTED_LEDGER_KEY] = ['1', '2'];
    serveFeed([feed(['1', '2'], null)]);
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs.find((r) => r.source === 'likes')?.exported).toBe(2);
  });

  it('does not mark posts observed when Chrome interrupts the file, so the next tick retries them', async () => {
    serveFeed([feed(['1', '2'], null)]);
    searchState = () => 'interrupted';
    const failed = await runIncrementalCollection({ pauseMs: 0 });
    expect(failed.find((r) => r.source === 'likes')?.status).toBe('write-failed');

    searchState = () => 'complete';
    const retried = await runIncrementalCollection({ pauseMs: 0 });
    expect(retried.find((r) => r.source === 'likes')?.exported).toBe(2);
  });

  it('does not mark posts observed when the file cannot even start', async () => {
    serveFeed([feed(['1'], null)]);
    vi.mocked(startFileDownload).mockResolvedValueOnce({ error: 'disk full' });
    const failed = await runIncrementalCollection({ pauseMs: 0 });
    expect(failed.find((r) => r.source === 'likes')?.status).toBe('write-failed');

    const retried = await runIncrementalCollection({ pauseMs: 0 });
    expect(retried.find((r) => r.source === 'likes')?.exported).toBe(1);
  });

  it('marks posts observed only after a slow file completes on a later tick', async () => {
    serveFeed([feed(['1'], null)]);
    searchState = () => 'in_progress';
    const first = await runIncrementalCollection({ settleTimeoutMs: 0 });
    expect(first.find((r) => r.source === 'likes')).toMatchObject({ exported: 1, pendingWrite: true });

    // Chrome finishes the file; the next tick reconciles it before walking.
    searchState = () => 'complete';
    vi.mocked(startFileDownload).mockClear();
    const second = await runIncrementalCollection({ pauseMs: 0 });
    expect(second.find((r) => r.source === 'likes')?.exported).toBe(0);
    expect(writtenFiles()).toHaveLength(0);
  });

  it('stops the pass on expired authentication and does not start bookmarks', async () => {
    vi.mocked(authedFetchJson).mockRejectedValue(new Error('X GraphQL responded 401'));
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({ source: 'likes', status: 'auth-expired' });
    expect(authedFetchJson).not.toHaveBeenCalledWith(BOOKMARKS_URL);
  });

  it('stops the pass on a rate limit and reports it', async () => {
    vi.mocked(authedFetchJson).mockRejectedValue(new Error('X GraphQL responded 429'));
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs).toHaveLength(1);
    expect(runs[0].status).toBe('rate-limited');
  });

  it('reports a missing permission without fetching anything', async () => {
    vi.mocked(hasAccess).mockResolvedValue(false);
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs.map((r) => r.status)).toEqual(['permission-missing', 'permission-missing']);
    expect(authedFetchJson).not.toHaveBeenCalled();
  });

  it('refuses to overlap a tick that is still running', async () => {
    let release = (): void => {};
    let calls = 0;
    // The first feed request hangs; later ones answer at once so the pass can end.
    vi.mocked(authedFetchJson).mockImplementation(() => {
      if (++calls > 1) return Promise.resolve(feed([], null));
      return new Promise((resolve) => (release = () => resolve(feed([], null))));
    });
    const first = runIncrementalCollection({ pauseMs: 0 });
    await vi.waitFor(() => expect(authedFetchJson).toHaveBeenCalled());
    const second = await runIncrementalCollection({ pauseMs: 0 });
    expect(second.every((r) => r.status === 'busy')).toBe(true);
    release();
    await first;
  });

  it('flags a gap when the walk fills its window with posts it has never seen', async () => {
    store.xclipper_incremental_seen = { likes: ['old-1'] };
    // Ten pages of fresh posts, with no already-observed post in the window.
    const pages = Array.from({ length: 10 }, (_, i) => feed([`n${i}a`, `n${i}b`], `c${i}`));
    serveFeed(pages);
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    const likes = runs.find((r) => r.source === 'likes');
    expect(likes?.windowFull).toBe(true);
    expect(likes?.gap).toBe(true);
  });

  it('does not flag a gap on the first run, which only starts the record', async () => {
    const pages = Array.from({ length: 10 }, (_, i) => feed([`n${i}a`], `c${i}`));
    serveFeed(pages);
    const runs = await runIncrementalCollection({ pauseMs: 0 });
    expect(runs.find((r) => r.source === 'likes')?.gap).toBe(false);
  });
});

describe('schedule', () => {
  it('creates the alarm when enabled and clears it when disabled', async () => {
    const g = globalThis as unknown as { chrome: { alarms: Record<string, ReturnType<typeof vi.fn>> } };
    await setIncrementalSettings({ enabled: true, intervalMinutes: 30 });
    expect(g.chrome.alarms.create).toHaveBeenCalledWith('xclipper-incremental', { periodInMinutes: 30 });

    g.chrome.alarms.get.mockResolvedValue({ name: 'xclipper-incremental', periodInMinutes: 30 });
    await setIncrementalSettings({ enabled: false });
    expect(g.chrome.alarms.clear).toHaveBeenCalledWith('xclipper-incremental');
  });

  it('re-creates a missing alarm on worker start, so scheduling survives a restart', async () => {
    const g = globalThis as unknown as { chrome: { alarms: Record<string, ReturnType<typeof vi.fn>> } };
    store.xclipper_incremental_settings = { enabled: true, intervalMinutes: 60 };
    g.chrome.alarms.get.mockResolvedValue(undefined);
    await syncAlarm();
    expect(g.chrome.alarms.create).toHaveBeenCalledWith('xclipper-incremental', { periodInMinutes: 60 });
  });
});

describe('restart resilience & bounded auto-recapture', () => {
  it('self-heals when a template is missing by recapturing once in a background tab and retrying', async () => {
    delete templates.Bookmarks;
    serveFeed([feed(['b1'], null)]);
    vi.mocked(recaptureSourceInBackground).mockImplementation(async (src) => {
      if (src === 'bookmarks') {
        templates.Bookmarks = BOOKMARKS_URL;
        return true;
      }
      return false;
    });

    const runs = await runIncrementalCollection({ sources: ['bookmarks'], pauseMs: 0 });
    expect(vi.mocked(recaptureSourceInBackground)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(recaptureSourceInBackground)).toHaveBeenCalledWith('bookmarks');
    expect(runs[0].status).toBe('done');
    expect(runs[0].exported).toBe(1);
  });

  it('self-heals on stale 401 auth by clearing auth/template, recapturing once, and retrying', async () => {
    let calls = 0;
    vi.mocked(authedFetchJson).mockImplementation(async () => {
      calls += 1;
      if (calls === 1) throw new Error('X GraphQL responded 401');
      return feed(['l1'], null);
    });
    vi.mocked(recaptureSourceInBackground).mockResolvedValueOnce(true);

    const runs = await runIncrementalCollection({ sources: ['likes'], pauseMs: 0 });
    expect(vi.mocked(clearAuthAndTemplate)).toHaveBeenCalledWith('Likes');
    expect(vi.mocked(recaptureSourceInBackground)).toHaveBeenCalledTimes(1);
    expect(runs[0].status).toBe('done');
    expect(runs[0].exported).toBe(1);
  });

  it('caps recapture at 1 attempt per source and reports honest auth-expired when user is logged out', async () => {
    vi.mocked(authedFetchJson).mockRejectedValue(new Error('X GraphQL responded 401'));
    vi.mocked(recaptureSourceInBackground).mockResolvedValue(false);

    const runs = await runIncrementalCollection({ sources: ['bookmarks'], pauseMs: 0 });
    expect(vi.mocked(recaptureSourceInBackground)).toHaveBeenCalledTimes(1);
    expect(runs[0].status).toBe('auth-expired');
  });
});


describe('no credentials in exports', () => {
  it('keeps auth headers and cookies out of the observation file', async () => {
    serveFeed([feed(['1'], null)]);
    await runIncrementalCollection({ pauseMs: 0 });
    const text = JSON.stringify(writtenFiles().map((f) => f.body));
    expect(text).not.toMatch(/authorization|x-csrf-token|ct0|auth_token|Bearer /i);
  });
});
