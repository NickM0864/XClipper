// X session auth + authed transport for Auto Full/Auto Fast (ADR 0003). We never ask for
// a password or a paid API key: with the opt-in `webRequest` permission granted,
// we observe the auth headers the browser ALREADY sends on the user's own x.com
// GraphQL requests, remember the request templates, and replay them ourselves.
//
// This is the impure edge (webRequest, fetch, permissions, storage); graphql-batch
// orchestrates on top of it. `templates` is exported live — captureHeaders keeps
// it current and the orchestrator reads it to know which requests it can replay.

const GRAPHQL_FILTER = '*://x.com/i/api/graphql/*';
const GRAPHQL_ORIGINS = ['*://x.com/*'];
const log = (...args: unknown[]): void => console.log('[xclipper fast-batch]', ...args);

interface XAuth {
  authorization: string;
  csrf: string;
}

// Last seen auth headers + the most recent timeline request URLs (each carries
// the rotating query-id + `features`, so replaying the observed request is
// robust to X changing them). Persisted to BOTH chrome.storage.session and
// chrome.storage.local so they survive both MV3 service-worker restarts AND
// full Chrome browser restarts (X's persistent auth_token/ct0 cookies already
// survive restarts in Chrome's profile). Never written to export files.
const SESSION_AUTH_KEY = 'fastBatchAuth';
const SESSION_TEMPLATES_KEY = 'fastBatchTemplates';
let auth: XAuth | null = null;
export const templates: Record<string, string> = {};
let listening = false;

type CaptureWaiter = () => void;
const captureWaiters = new Set<CaptureWaiter>();

function notifyCaptureWaiters(): void {
  for (const fn of [...captureWaiters]) fn();
}

function persistStorage(items: Record<string, unknown>): void {
  if (chrome.storage?.session?.set) void chrome.storage.session.set(items);
  if (chrome.storage?.local?.set) void chrome.storage.local.set(items);
}

function captureHeaders(
  details: chrome.webRequest.OnBeforeSendHeadersDetails
): chrome.webRequest.BlockingResponse | undefined {
  const headers = details.requestHeaders ?? [];
  const get = (name: string): string | undefined =>
    headers.find((h) => h.name.toLowerCase() === name)?.value;
  const authorization = get('authorization');
  const csrf = get('x-csrf-token');
  let changed = false;
  if (authorization && csrf && (auth?.authorization !== authorization || auth?.csrf !== csrf)) {
    auth = { authorization, csrf };
    persistStorage({ [SESSION_AUTH_KEY]: auth });
    changed = true;
  }

  const op = details.url.match(
    /\/graphql\/[^/]+\/(Bookmarks|Likes|UserOriginalsTimeline|UserTweets|UserRepostsTimeline|TweetDetail)\b/
  )?.[1];
  if (op && templates[op] !== details.url) {
    templates[op] = details.url;
    persistStorage({ [SESSION_TEMPLATES_KEY]: { ...templates } });
    changed = true;
  }
  if (changed) notifyCaptureWaiters();
  return undefined; // observe-only; never block/modify
}

async function readStorage(
  area: chrome.storage.StorageArea | undefined,
  keys: string[]
): Promise<Record<string, unknown>> {
  if (!area?.get) return {};
  try {
    const maybe = area.get(keys) as unknown;
    if (maybe && typeof (maybe as Promise<Record<string, unknown>>).then === 'function') {
      return (await (maybe as Promise<Record<string, unknown>>)) ?? {};
    }
    return {};
  } catch {
    return await new Promise<Record<string, unknown>>((resolve) => {
      try {
        area.get(keys, (r) => resolve((r as Record<string, unknown>) ?? {}));
      } catch {
        resolve({});
      }
    });
  }
}

// Reload captured auth + request templates from session storage (primary) and
// local storage (persistent fallback across Chrome restarts) into memory.
// Awaited before a run so the precondition check sees them immediately.
export async function restoreSession(): Promise<void> {
  const keys = [SESSION_AUTH_KEY, SESSION_TEMPLATES_KEY];
  const fromSession = await readStorage(chrome.storage?.session, keys);
  const fromLocal = await readStorage(chrome.storage?.local, keys);

  const savedAuth = (fromSession[SESSION_AUTH_KEY] ?? fromLocal[SESSION_AUTH_KEY]) as XAuth | undefined;
  if (!auth && savedAuth?.authorization && savedAuth?.csrf) {
    auth = savedAuth;
    if (!fromSession[SESSION_AUTH_KEY] && chrome.storage?.session?.set) {
      void chrome.storage.session.set({ [SESSION_AUTH_KEY]: auth });
    }
  }

  const localTemplates = fromLocal[SESSION_TEMPLATES_KEY] as Record<string, string> | undefined;
  const sessionTemplates = fromSession[SESSION_TEMPLATES_KEY] as Record<string, string> | undefined;
  let hydrated = false;
  if (sessionTemplates) {
    for (const k of Object.keys(sessionTemplates)) templates[k] ??= sessionTemplates[k];
  }
  if (localTemplates) {
    for (const k of Object.keys(localTemplates)) {
      if (!templates[k]) {
        templates[k] = localTemplates[k];
        hydrated = true;
      }
    }
  }
  if (hydrated && chrome.storage?.session?.set) {
    void chrome.storage.session.set({ [SESSION_TEMPLATES_KEY]: { ...templates } });
  }
}

export async function clearAuthAndTemplate(op?: string): Promise<void> {
  auth = null;
  if (op) delete templates[op];
  const removals = op ? [] : [SESSION_AUTH_KEY];
  if (chrome.storage?.session?.remove) {
    await chrome.storage.session.remove([SESSION_AUTH_KEY]);
    if (op) await chrome.storage.session.set({ [SESSION_TEMPLATES_KEY]: { ...templates } });
  }
  if (chrome.storage?.local?.remove) {
    await chrome.storage.local.remove(removals.length ? removals : [SESSION_AUTH_KEY]);
    if (op) await chrome.storage.local.set({ [SESSION_TEMPLATES_KEY]: { ...templates } });
  }
}

const SOURCE_RECAPTURE_CONFIG: Record<'likes' | 'bookmarks', { url: string; op: string }> = {
  bookmarks: { url: 'https://x.com/i/bookmarks', op: 'Bookmarks' },
  likes: { url: 'https://x.com/i/history/likes', op: 'Likes' },
};

// Bounded self-heal: open one unactivated background tab to X so Chrome's real
// logged-in session fires the GraphQL request, capture fresh auth + queryId via
// webRequest, and always close the tab in finally. Requires no extra manifest permission.
export async function recaptureSourceInBackground(
  source: 'likes' | 'bookmarks',
  timeoutMs = 8_000
): Promise<boolean> {
  if (!chrome.tabs?.create || !chrome.tabs?.remove) return false;
  if (!(await hasAccess())) return false;
  startCapturing();

  const { url, op } = SOURCE_RECAPTURE_CONFIG[source];
  const isReady = (): boolean => Boolean(auth?.authorization && auth?.csrf && templates[op]);

  let tabId: number | undefined;
  try {
    const captured = new Promise<boolean>((resolve) => {
      let settled = false;
      const done = (ok: boolean): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        captureWaiters.delete(check);
        resolve(ok);
      };
      const check = (): void => {
        if (isReady()) done(true);
      };
      const timer = setTimeout(() => done(isReady()), Math.max(50, timeoutMs));
      captureWaiters.add(check);
    });

    const tab = await chrome.tabs.create({ url, active: false });
    tabId = tab?.id;
    return await captured;
  } catch {
    return false;
  } finally {
    if (tabId !== undefined) {
      await chrome.tabs.remove(tabId).catch(() => {});
    }
  }
}

export function startCapturing(): void {
  if (listening) return;
  // extraHeaders so the auth/csrf headers are reliably readable in Chrome MV3.
  // Firefox has no such option (it exposes the headers anyway) and throws on it.
  const extra = chrome.webRequest.OnBeforeSendHeadersOptions?.EXTRA_HEADERS;
  chrome.webRequest.onBeforeSendHeaders.addListener(
    captureHeaders,
    { urls: [GRAPHQL_FILTER], types: ['xmlhttprequest'] },
    extra ? ['requestHeaders', extra] : ['requestHeaders']
  );
  listening = true;
  log('capturing X GraphQL auth headers');
}

export async function hasAccess(): Promise<boolean> {
  return chrome.permissions.contains({ permissions: ['webRequest'], origins: GRAPHQL_ORIGINS });
}

// Request access through Chrome's optional-permission prompt. Resolves true
// once granted; registers the capture listener on success.
export async function requestGraphqlAccess(): Promise<boolean> {
  const granted =
    (await hasAccess()) ||
    (await chrome.permissions.request({ permissions: ['webRequest'], origins: GRAPHQL_ORIGINS }));
  if (granted) startCapturing();
  return granted;
}

// Replay a captured GraphQL request with the observed session auth. Cookies ride
// along via credentials:'include' + the x.com host permission; the csrf header
// must match the ct0 cookie, which is why we reuse the captured one.
class HttpError extends Error {
  constructor(readonly status: number) {
    super(`X GraphQL responded ${status}`);
  }
}

export async function authedFetchJson(url: string): Promise<unknown> {
  if (!auth) {
    throw new Error('No X auth captured yet — open x.com (e.g. /i/history) once, then retry');
  }
  const res = await fetch(url, {
    method: 'GET',
    headers: {
      authorization: auth.authorization,
      'x-csrf-token': auth.csrf,
      'x-twitter-active-user': 'yes',
      'x-twitter-auth-type': 'OAuth2Session',
      'content-type': 'application/json',
    },
    credentials: 'include',
  });
  if (!res.ok) throw new HttpError(res.status);
  return res.json();
}

// X returns rate-limit / "Something went wrong" as a GraphQL errors envelope
// (HTTP 200) just as often as a 429 — both mean "back off".
export class GraphqlError extends Error {
  constructor(messages: string[]) {
    super(`X GraphQL error: ${messages.join('; ')}`);
  }
}

export type ErrorKind = 'rate-limit' | 'transient' | 'permanent';

// 429 and GraphQL error envelopes mean the account is being throttled — stop
// spending the TweetDetail budget. 5xx / network blips are transient (retry). A
// 4xx (deleted/protected tweet) or a mapping miss is permanent (keep the root).
export function classify(err: unknown): ErrorKind {
  if (err instanceof HttpError) return err.status === 429 ? 'rate-limit' : err.status >= 500 ? 'transient' : 'permanent';
  if (err instanceof GraphqlError) return 'rate-limit';
  if (err instanceof TypeError) return 'transient'; // fetch network failure
  return 'permanent';
}

// Test-only helper to simulate a cold Chrome restart (cleared in-memory state + listener).
export function __resetSessionForTest(): void {
  auth = null;
  for (const k of Object.keys(templates)) delete templates[k];
  listening = false;
  captureWaiters.clear();
}
