import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

// completeThreads with the REAL x-session (classify, authedFetchJson, HttpError):
// only global fetch and chrome are stubbed. Guards against a stale TweetDetail
// request being mistaken for "post is gone" (the silent-drop failure).

vi.mock('../src/shared/settings', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../src/shared/settings')>();
  return { ...actual, loadSettings: vi.fn(async () => ({ ...actual.DEFAULT_SETTINGS })) };
});
vi.mock('../src/shared/review-prompt', () => ({ recordExport: async () => {} }));

const session = await import('../src/background/x-session');
const { completeThreads, tweetDetailPostIsGone } = await import('../src/background/graphql-batch');

const TD_URL = 'https://x.com/i/api/graphql/q/TweetDetail?variables=%7B%7D';
const tweet = (id: string) => ({
  rest_id: id,
  core: { user_results: { result: { legacy: { name: 'Bob', screen_name: 'bob' } } } },
  legacy: { id_str: id, created_at: 'Wed Oct 10 20:19:24 +0000 2018', full_text: `post ${id}`, entities: {} },
});
const conversation = (result: unknown) => ({
  data: {
    threaded_conversation_with_injections_v2: {
      instructions: [
        { type: 'TimelineAddEntries', entries: [{ content: { entryType: 'TimelineTimelineItem', itemContent: { tweet_results: { result } } } }] },
      ],
    },
  },
});

let respond: (id: string) => { status: number; body: unknown };

beforeEach(() => {
  const g = globalThis as unknown as { chrome: Record<string, Record<string, unknown>> };
  g.chrome.runtime.getPlatformInfo = vi.fn(async () => ({}));
  g.chrome.storage.session = { set: vi.fn(async () => {}), get: vi.fn(async () => ({})) };
  // Feed X's own capture listener a request carrying auth, as Chrome would.
  let listener: ((d: unknown) => void) | undefined;
  g.chrome.webRequest = {
    onBeforeSendHeaders: { addListener: (fn: (d: unknown) => void) => void (listener = fn) },
    OnBeforeSendHeadersOptions: {},
  };
  session.startCapturing();
  listener?.({
    url: TD_URL,
    requestHeaders: [
      { name: 'authorization', value: 'Bearer t' },
      { name: 'x-csrf-token', value: 'c' },
    ],
  });
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) => {
      const id = JSON.parse(new URL(url).searchParams.get('variables') ?? '{}').focalTweetId as string;
      const { status, body } = respond(id);
      return { ok: status >= 200 && status < 300, status, json: async () => body };
    })
  );
});
afterEach(() => vi.unstubAllGlobals());

describe('completeThreads with the real classify', () => {
  it('does not call a post gone on 400/404 or an unreadable shape', async () => {
    for (const status of [400, 404, 410]) {
      respond = () => ({ status, body: {} });
      const r = await completeThreads(['1'], 0);
      expect(r.gone).toEqual([]);
      expect(r.failed).toHaveLength(1);
    }
    respond = () => ({ status: 200, body: { data: { unexpected: true } } });
    const r = await completeThreads(['1', '2'], 0);
    expect(r.gone).toEqual([]);
    expect(r.failed.map((f) => f.id)).toEqual(['1', '2']);
  });

  it('stops after 3 consecutive failures instead of burning the batch', async () => {
    const asked: string[] = [];
    respond = (id) => (asked.push(id), { status: 404, body: {} });
    const r = await completeThreads(['1', '2', '3', '4', '5'], 0);
    expect(asked).toEqual(['1', '2', '3']);
    expect(r.stoppedOnFailures).toBe(true);
  });

  it('treats 429 as rate-limit and 401/403 as auth, dropping nothing', async () => {
    respond = () => ({ status: 429, body: {} });
    expect(await completeThreads(['1'], 0)).toMatchObject({ rateLimited: true, gone: [], failed: [] });
    respond = () => ({ status: 403, body: {} });
    expect(await completeThreads(['1'], 0)).toMatchObject({ authExpired: true, gone: [], failed: [] });
  });

  it('marks gone only for a tombstone in place of the requested post', async () => {
    respond = () => ({ status: 200, body: conversation({ __typename: 'TweetTombstone' }) });
    expect(await completeThreads(['1'], 0)).toMatchObject({ gone: ['1'], failed: [] });
    expect(tweetDetailPostIsGone(conversation(tweet('1')), '1')).toBe(false);
    // A tombstone beside the requested post (e.g. a deleted reply) is not "gone".
    const both = conversation(tweet('1'));
    expect(tweetDetailPostIsGone(both, '2')).toBe(false);
  });

  it('completes a normal response', async () => {
    respond = (id) => ({ status: 200, body: conversation(tweet(id)) });
    const r = await completeThreads(['7'], 0);
    expect(r.completed.map((c) => c.id)).toEqual(['7']);
  });
});
