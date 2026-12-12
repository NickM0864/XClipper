import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import {
  __resetSessionForTest,
  authedFetchJson,
  clearAuthAndTemplate,
  recaptureSourceInBackground,
  restoreSession,
  startCapturing,
  templates,
} from '../src/background/x-session';

type HeaderListener = (details: { url: string; requestHeaders?: { name: string; value?: string }[] }) => unknown;

describe('x-session Chrome restart resilience', () => {
  let sessionStore: Record<string, unknown>;
  let localStore: Record<string, unknown>;
  let listener: HeaderListener | null;
  let tabsCreate: ReturnType<typeof vi.fn>;
  let tabsRemove: ReturnType<typeof vi.fn>;
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    __resetSessionForTest();
    sessionStore = {};
    localStore = {};
    listener = null;
    tabsCreate = vi.fn(async () => ({ id: 42 }));
    tabsRemove = vi.fn(async () => {});
    fetchMock = vi.fn(async () => ({ ok: true, status: 200, json: async () => ({ ok: true }) }));
    vi.stubGlobal('fetch', fetchMock);

    const makeArea = (backing: Record<string, unknown>) => ({
      get: async (keys: string | string[]) => {
        const list = Array.isArray(keys) ? keys : [keys];
        const out: Record<string, unknown> = {};
        for (const k of list) if (k in backing) out[k] = backing[k];
        return out;
      },
      set: async (items: Record<string, unknown>) => void Object.assign(backing, items),
      remove: async (keys: string | string[]) => {
        for (const k of Array.isArray(keys) ? keys : [keys]) delete backing[k];
      },
    });

    const g = globalThis as unknown as { chrome: Record<string, unknown> };
    g.chrome = {
      storage: {
        session: makeArea(sessionStore),
        local: makeArea(localStore),
      },
      permissions: {
        contains: vi.fn(async () => true),
        request: vi.fn(async () => true),
      },
      webRequest: {
        OnBeforeSendHeadersOptions: { EXTRA_HEADERS: 'extraHeaders' },
        onBeforeSendHeaders: {
          addListener: vi.fn((fn: HeaderListener) => {
            listener = fn;
          }),
        },
      },
      tabs: {
        create: tabsCreate,
        remove: tabsRemove,
      },
    };
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    __resetSessionForTest();
  });

  it('persists auth + templates to chrome.storage.local and survives a full Chrome restart (session wiped)', async () => {
    startCapturing();
    expect(listener).not.toBeNull();

    const bookmarksUrl = 'https://x.com/i/api/graphql/abc123/Bookmarks?variables=%7B%7D';
    listener!({
      url: bookmarksUrl,
      requestHeaders: [
        { name: 'Authorization', value: 'Bearer PUBLIC_WEB_TOKEN' },
        { name: 'X-Csrf-Token', value: 'ct0-csrf-123' },
      ],
    });

    expect(localStore.fastBatchAuth).toEqual({ authorization: 'Bearer PUBLIC_WEB_TOKEN', csrf: 'ct0-csrf-123' });
    expect(localStore.fastBatchTemplates).toEqual({ Bookmarks: bookmarksUrl });

    // Simulate full Chrome restart: wipe in-memory state AND chrome.storage.session!
    __resetSessionForTest();
    for (const k of Object.keys(sessionStore)) delete sessionStore[k];
    expect(templates.Bookmarks).toBeUndefined();

    await restoreSession();
    expect(templates.Bookmarks).toBe(bookmarksUrl);
    await expect(authedFetchJson(bookmarksUrl)).resolves.toEqual({ ok: true });
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('recaptureSourceInBackground opens one unactivated tab, captures fresh headers/template, and always closes it', async () => {
    const bookmarksUrl = 'https://x.com/i/api/graphql/newQ/Bookmarks?variables=%7B%7D';
    tabsCreate.mockImplementationOnce(async () => {
      // Simulate X firing its Bookmarks GraphQL request while the background tab loads
      setTimeout(() => {
        listener?.({
          url: bookmarksUrl,
          requestHeaders: [
            { name: 'authorization', value: 'Bearer PUBLIC_WEB_TOKEN' },
            { name: 'x-csrf-token', value: 'ct0-fresh-999' },
          ],
        });
      }, 15);
      return { id: 77 };
    });

    const ok = await recaptureSourceInBackground('bookmarks', 1000);
    expect(ok).toBe(true);
    expect(tabsCreate).toHaveBeenCalledWith({ url: 'https://x.com/i/bookmarks', active: false });
    expect(tabsRemove).toHaveBeenCalledWith(77);
    expect(templates.Bookmarks).toBe(bookmarksUrl);
  });

  it('recaptureSourceInBackground closes the tab and returns false on timeout (e.g. logged out)', async () => {
    const ok = await recaptureSourceInBackground('likes', 60);
    expect(ok).toBe(false);
    expect(tabsCreate).toHaveBeenCalledWith({ url: 'https://x.com/i/history/likes', active: false });
    expect(tabsRemove).toHaveBeenCalledWith(42);
  });

  it('clearAuthAndTemplate evicts stale auth and specific template from both session and local storage', async () => {
    startCapturing();
    const bookmarksUrl = 'https://x.com/i/api/graphql/oldQ/Bookmarks?variables=%7B%7D';
    const likesUrl = 'https://x.com/i/api/graphql/oldL/Likes?variables=%7B%7D';
    listener!({
      url: bookmarksUrl,
      requestHeaders: [
        { name: 'authorization', value: 'Bearer T' },
        { name: 'x-csrf-token', value: 'stale-csrf' },
      ],
    });
    listener!({ url: likesUrl, requestHeaders: [] });

    await clearAuthAndTemplate('Bookmarks');
    expect(templates.Bookmarks).toBeUndefined();
    expect(templates.Likes).toBe(likesUrl);
    expect(localStore.fastBatchAuth).toBeUndefined();
    expect(sessionStore.fastBatchAuth).toBeUndefined();
  });
});
