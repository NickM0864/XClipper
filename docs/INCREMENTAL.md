# Scheduled incremental collection of likes and bookmarks

This patch adds an hourly, unattended collector on top of XClipper's Auto Fast
engine. It writes the posts you newly liked or bookmarked as immutable JSON files.
Nothing here talks to X except the existing Auto Fast calls, and no new backend or
dependency is added.

## 1. Upstream architecture assessment

Source inspected at upstream commit `6bf05ef` (v2.8.11). Each answer traces the
actual path, not the documentation.

1. **Invoking Auto Fast without the popup.** `runGraphqlBatchExport` in
   `src/background/graphql-batch.ts` is the engine, and the popup calls it through
   `FAST_BATCH_START`. It runs unattended once the optional `webRequest` grant
   exists. `requestGraphqlAccess()` only prompts when the grant is missing, and a
   prompt needs a user gesture, so the scheduler checks `hasAccess()` first and
   reports `permission-missing` instead of prompting.
2. **Authenticated session in background execution.** `src/background/x-session.ts`
   observes the auth and CSRF headers Chrome already sends on your x.com GraphQL
   requests (observe-only `onBeforeSendHeaders`). It persists them, plus the captured
   request templates, to `chrome.storage.session`. That survives service-worker
   suspension through `restoreSession()`, but **Chrome clears session storage when
   the browser closes**. After a browser restart, one visit to x.com (the Likes or
   Bookmarks page) must re-capture the session before the first tick succeeds. A tick
   before that reports `needs-capture` or `auth-expired`.
3. **Recent and Resume with persistent dedup.** Recent walks from the top. Resume
   keeps a saved per-source cursor (`xclipper_fast_resume`). Both dedup against the
   global export ledger (`xclipper_batch_exported`). That ledger is capped at 5000
   ids and evicts the oldest first (`src/shared/export-ledger.ts`, `LEDGER_CAP`), so
   very old posts can be exported again after eviction.
4. **Source-specific or shared dedup.** **Shared.** The ledger stores bare tweet ids
   with no source, so a like suppresses the bookmark observation of the same tweet.
   This is why the scheduler does not use the global ledger (see section 3).
5. **What "success" means.** Upstream treats a download as done when Chrome reports
   it finished **or interrupted**. `startFileDownload` calls `onEnd` on both states
   (`src/background/batch-sink.ts`, around line 191), and `markDone` then writes the
   ledger. So a manual export whose file was interrupted is recorded as exported and
   never retried. The scheduler does not share this path: it marks posts observed only
   after Chrome reports `complete`. The manual-export bug is **not** changed by this
   patch, to keep the upstream behavior untouched. It is a candidate upstream fix.
6. **Surviving service-worker suspension and restarts.** A run is in memory. A
   20-second `chrome.runtime.getPlatformInfo()` keepalive runs while it is in flight
   (`KEEPALIVE_MS`). The manual ledger is saved every 2 seconds during a run
   (`PROGRESS_SAVE_MS`). A browser restart kills an in-flight run; nothing resumes it.
   The scheduler's own state (seen-sets, pending files, alarm) is in
   `chrome.storage.local` and `chrome.alarms`, which survive restarts.

## 2. What the patch does

| Piece | Where | Behavior |
|---|---|---|
| Hourly tick | `src/background/incremental.ts` | `chrome.alarms` named `xclipper-incremental`, default 60 min, clamped to 15–1440. |
| Per-tick walk | `src/background/graphql-batch.ts` (`incremental` option) | The existing Auto Fast walk: pagination, auth replay, rate-limit stop, TweetDetail for articles and replies. Each source reads up to 10 feed pages (about 200 posts). |
| Sources | same | `likes`, then `bookmarks`, sequentially. An auth or rate-limit failure ends the pass. |
| Output | `Downloads/xclipper-incremental/<source>-<UTC time>-<random>.json` | One immutable file per source per tick. Names never repeat, so nothing is overwritten. |
| Overlap | `incremental.ts` | A storage lock plus the in-memory run flag. A tick that finds a run in flight returns `busy`. A lock older than 30 minutes is taken over. |
| Thread trickle | `incremental.ts` (`runThreadTrickle`), `graphql-batch.ts` (`completeThreads`) | After the walks, up to `threadsPerTick` (default 10, 0 = off, max 50) queued bookmarks are re-fetched through TweetDetail, the Auto Full path, one at a time with a 1.5 s pause. Section 9. |
| Backfill | `xclipperIncremental.backfill()` | One-time, resumable. Section 5. |
| Status | `xclipperIncremental.status()` | Settings, last run per source, pending writes, seen counts, gap flag, thread queue, backfill progress. |

The patch adds no popup UI. Control is through DevTools on the service worker, the
same way upstream exposes `xclipperFastBatch`.

### Record format

Each file is one JSON object:

```json
{
  "generator": "xclipper-incremental",
  "schema": 1,
  "source": "likes",
  "observedAt": "2026-12-04T17:30:00.123Z",
  "count": 2,
  "records": [
    {
      "source": "likes",
      "tweetId": "2046902326657749114",
      "observedAt": "2026-12-04T17:30:00.123Z",
      "firstObservedAt": "2026-12-04T17:30:00.123Z",
      "postedAt": "…the post's own created_at, as upstream maps it…",
      "sourceEventAt": null,
      "threadComplete": "unknown",
      "captureEngine": "auto-fast",
      "document": { "version": 1, "metadata": { "…": "…" }, "body": { "…": "…" } }
    }
  ]
}
```

- `document` is upstream's content AST, unchanged. It already carries the author,
  text, quoted posts, thread, article, and media. No new tweet schema is introduced.
- `source` is `likes` or `bookmarks`. A post in both sources appears once in each
  file, so both associations are kept.
- `observedAt` is when this file was written. `firstObservedAt` is when the collector
  first saw the post for this source (equal to `observedAt` except in a thread-completion
  file, which carries the original value).
- `sourceEventAt` is when you liked or bookmarked the post, **when it can be derived**,
  else `null` (section 8). `firstObservedAt` is the proxy that always exists.
- `threadComplete` is `true` when the document came through a TweetDetail fetch
  (a thread, an article, or a thread-completion file), `"unknown"` for a lone tweet
  from a feed page (it may be the head of a self-thread Auto Fast did not expand), and
  `false` is reserved for a fetch that proved truncation (not produced today).
- `captureEngine` is `auto-fast`, `auto-fast-backfill` or `auto-full-detail`.
- Schema stays `1`: these fields were added, none changed or removed. A tweetId can
  appear in more than one file (first observation, later a completed thread). Consumers
  should take the record with `threadComplete: true` if there is one, else the earliest.
- No authorization header, CSRF token, cookie, or session value is written. A test
  asserts this on every export.

### Safety properties

- **Observed means written.** A post is added to `seen` only after Chrome reports
  its file `complete`. An interrupted file, or one that never started, leaves its
  posts unobserved, so the next tick collects them again.
- **Slow files survive restarts.** If Chrome is still writing after 60 seconds, the
  file is kept as a pending write. The next tick checks Chrome's state: complete
  marks the posts observed, interrupted returns them to the queue.
- **Gap flag, not silent loss.** A tick reads a fixed window of about 200 posts. If
  that window contains no post already observed and the source had a baseline, the
  older posts beyond it may be unobserved. The source is then flagged `gap: true`.
  The flag stays set until you clear it with `acknowledgeGap` (section 5). A first
  run never raises the flag, since it only starts the record.
- **Rate limits and expired sessions stop the pass.** The status is `rate-limited`
  or `auth-expired`, and the remaining sources are skipped. Nothing retries inside
  the tick.

## 3. Install and enable

Build from this branch:

```bash
cd ~/repos/xclipper
npm ci
npm run build:chrome        # writes dist/
```

1. In Chrome, open `chrome://extensions`, turn on Developer mode, and choose **Load
   unpacked** on `dist/`. (Use **Update** after a rebuild.)
2. Open the XClipper popup and choose **Auto Fast** once, so Chrome grants the
   optional `webRequest` permission for x.com.
3. Open `https://x.com/i/history/likes` and `https://x.com/i/bookmarks` once each,
   and scroll a little, so both feeds are captured.
4. Open the service worker's DevTools (`chrome://extensions` → XClipper → *service
   worker*) and run:

```js
await xclipperIncremental.enable(60)   // hourly; any value 15–1440
await xclipperIncremental.runNow()     // optional: run a pass now and see the result
await xclipperIncremental.status()     // last run per source, gap flag, pending writes
await xclipperIncremental.disable()    // clear the alarm
```

Chrome must be running and the computer awake, as the requirement states. The alarm
is re-created on every service-worker start, so it survives a browser restart. The
first tick after a restart still needs step 3 if the browser cleared the session.

## 4. Windows delivery

The Downloads folder for the default profile is `%USERPROFILE%\Downloads`, and the
export files land in `Downloads\xclipper-incremental\`.

**Route chosen: scripted transfer.** The NTFS junction route was **not verified**:
this VM cannot create or test a junction on the Windows side. The scripted route is
the fallback the requirements name, and it needs no changes to SMB or to Chrome's
download preferences.

`tools/windows/Sync-XClipperExports.ps1` copies each completed `*.json` into a
staging folder on the same volume (default `C:\ProgramData\xclipper\staging`), checks
the size, and renames it into `C:\x_event_log`. The rename is atomic, so readers never
see a partial file. Files already in the share are never overwritten, and the
Downloads copy is deleted only after the size matches.

Install (Windows PowerShell 5.1 or PowerShell 7, as your user):

```powershell
New-Item -ItemType Directory -Force C:\xclipper | Out-Null
Copy-Item .\tools\windows\Sync-XClipperExports.ps1 C:\xclipper\
schtasks /Create /TN "XClipper export sync" /SC MINUTE /MO 15 `
  /TR "powershell.exe -NoProfile -ExecutionPolicy Bypass -File C:\xclipper\Sync-XClipperExports.ps1" `
  /F
schtasks /Run /TN "XClipper export sync"     # first pass now
```

The log is at `%LOCALAPPDATA%\xclipper\sync.log`. The task runs while you are logged
in. Check the Ubuntu side with `ls /mnt/x_event_log`. Test first with
`-Source` / `-Destination` pointed at scratch folders.

## 5. Backfill of history

The hourly collector starts from now. To load older posts into the same archive, run the
built-in backfill from the service worker's DevTools console:

```js
await xclipperIncremental.backfill()                          // bookmarks (whole feed), then likes (a window)
await xclipperIncremental.backfill({ likesPages: 100 })       // a wider likes window (~20 posts a page)
await xclipperIncremental.backfill({ sources: ['bookmarks'] }) // one source only
await xclipperIncremental.backfill({ restart: true })         // forget progress, start from the top
```

It is a Resume-mode walk (deep, paced at 250 ms a page) with these properties:

- **Same archive, same record shape.** Files land in `Downloads/xclipper-incremental/`
  as `<source>-<time>-<random>.json`, one per segment of 10 pages (about 200 posts),
  with `captureEngine: "auto-fast-backfill"`. Bookmarks run to the end of the feed (a
  ceiling of 500 pages); likes stop after `likesPages` (default 50, about 1000 posts).
- **Shares the seen set.** A post the hourly tick already wrote, or an earlier segment
  wrote, is skipped, so no post is written twice. (Earlier versions of this patch said
  the opposite; that applied only to upstream's separate Resume run, which is unchanged.)
- **Own cursor.** Progress is stored under `xclipper_incremental_backfill`, not in
  upstream's Resume cursor (`xclipper_fast_resume`), so manual Resume runs are not
  disturbed. Manual Resume also keeps its separate export ledger.
- **Resumable.** A segment that hits a rate limit, expired session or write failure does
  not advance the cursor and the call returns the status. Call `backfill()` again later
  (minutes after a rate limit); it repeats that segment, skipping what was written, and
  continues. A finished source reports `already-done`.
- **Exclusive.** It takes the same lock as a tick, so a tick during a backfill returns
  `busy`, and a backfill during a tick returns `busy`. It also holds the Auto Full/Fast
  engine for the whole run, including the pauses between segments, so a popup or DevTools
  manual export is refused ("already in progress") until it ends.
- **Cancel.** Cancel (popup or `FAST_BATCH_CANCEL`) stops the backfill with status
  `cancelled`, even if pressed during a pause. It never marks a source done or clears
  the gap flag; only a true feed end (empty cursor, or a page short of the budget with no
  error and no cancel) or the likes window limit does. Call `backfill()` again to continue. Keep Chrome open; the service
  worker is kept alive while it runs. Progress: `(await xclipperIncremental.status()).backfill`.
- **Gap flag.** The walk starts at the top, so nothing newer than its window is
  unobserved. When a source finishes (feed end, or the likes window), its gap flag is
  cleared automatically. For likes this means likes older than the window are
  intentionally not captured; widen `likesPages` to take more. A backfill stopped by an
  error leaves the flag alone. `acknowledgeGap(source)` is still available by hand.
- Backfilled bookmarks join the thread queue (section 9) like any other.

For a very large history you can still use upstream's popup Resume mode; its files go to
`Downloads\xclipper-batch-<time>\`, outside the incremental folder and its dedup.

## 6. Rebase on upstream

The patch touches four existing files, and only at the places listed:

| File | Change |
|---|---|
| `src/background/graphql-batch.ts` | `ObservedPost` / `IncrementalCapture` types, the `incremental` option, the ledger and save guards, `pagesRead` and `sawKnown` counters, `feedError` capture, and one `if (incremental)` block before step 4. `graphqlBatchProgress()` export. |
| `src/background/background.ts` | one import and one `initIncremental()` call. |
| `tests/setup.ts` | one `alarms` stub line in the chrome shim. |
| `docs/INCREMENTAL.md`, `tools/windows/…` | new. |

New module: `src/background/incremental.ts`. New tests: `tests/incremental.test.ts`.

```bash
git remote add upstream https://github.com/zendegani/XClipper.git   # once
git fetch upstream
git rebase upstream/main                 # expect conflicts only in graphql-batch.ts
npx tsc --noEmit && npx vitest run       # 601 passed is the reference at 6bf05ef + patch
```

When `graphql-batch.ts` conflicts, keep upstream's structure and re-apply the
`incremental` hooks: they sit next to `ledger`, `saveProgress`, `superStream`,
`maxPages`, `openFeed`/`consume`, `take`, and step 4. The tests in
`tests/incremental.test.ts` fail if the hooks are wrong, so a bad rebase shows up.

## 7. Verification

### Automated (synthetic)

- `npx tsc --noEmit`: clean.
- `npx vitest run`: **633 passed, 9 skipped** (upstream 582 + 19 collector tests + thread/backfill/event-time tests in `tests/incremental-threads.test.ts` and `tests/thread-complete-real-classify.test.ts`, the latter using the real `classify`). Two unhandled errors from `tests/message-routes.test.ts` stub storage also occur on the base commit. The 9 skipped
  were skipped upstream.
- `npm run build:chrome`: builds.
- Mutation checks, to confirm the tests catch the defects they name:
  - Marking an interrupted file as observed: `does not mark posts observed when Chrome
    interrupts the file` fails.
  - Ignoring the incremental seen-set: 3 tests fail.

What the 19 tests cover: the file contents and source fields; no duplicate records on a
second run with no new content; a tweet in both likes and bookmarks keeps both
observations; the global manual ledger is not read; interrupted and unstartable files
are retried; a slow file is reconciled on a later tick; auth expiry and rate limits stop
the pass; missing permission makes no fetch; overlapping ticks return `busy`; the gap
flag is raised only after a baseline; alarm create and clear; no credentials in any
export.

These tests use mocked X responses and a mocked Chrome storage, downloads, and alarms
API. They prove the logic. They do **not** prove that X returns what the mocks return,
nor that Chrome behaves exactly as stubbed.

### Real runtime: not completed

I tried to load the built extension in the VM's Google Chrome 156 to check that the
service worker starts and the helpers answer. The service worker never started, and
extension pages were blocked (`ERR_BLOCKED_BY_CLIENT`). **The untouched upstream build
behaves the same way in this harness**, so the cause is the harness, not this patch.
This check is **not done**.

### Authenticated X and Windows: not verified

Not run from here, and they need you:

- Enable and tick against your real session (section 3). Expected: `status()` shows
  `done` for likes and bookmarks, and `Downloads\xclipper-incremental\` gets `.json`
  files.
- Like or bookmark a post during normal browsing, then check the next tick's file and
  `/mnt/x_event_log`.
- Browser restart: confirm the alarm is still there after restart
  (`await chrome.alarms.get('xclipper-incremental')`) and whether the first tick needs
  a re-capture.
- Windows: run the sync script once with a sample file and confirm it appears in the
  share and the Downloads copy is removed.

## 8. Event time: `sourceEventAt` and `firstObservedAt`

**Finding.** The Likes and Bookmarks GraphQL responses carry no "liked at" or "bookmarked
at" field that this code reads or that any fixture in the repo contains (no fixture in
`tests/fixtures` has a `sortIndex`). Each timeline entry does have the field `sortIndex`
(`entryId`, `sortIndex`, `content`). X orders the feed by it, and for these feeds it is
a numeric string in Snowflake layout, the same as a tweet id.

**What is implemented.** `parseTimelinePage` (`src/graphql/timeline.ts`) remembers each
entry's `sortIndex` against its tweet object (module entries share the module's value).
`eventTimeFromSortIndex` decodes the millisecond timestamp
(`(sortIndex >> 22) + 1288834974657`) and returns it as an ISO time **only if** it is a
15-20 digit number, is not earlier than the post's `postedAt` (minus 5 minutes) and is not
later than the observation time (plus 5 minutes). Otherwise `sourceEventAt` is `null`.
`firstObservedAt` is always written.

**Reliability, stated plainly.**
- That `sortIndex` is a Snowflake minted when the like or bookmark was placed in your
  feed is my knowledge of how X's feeds behave. It is **not confirmed here**: this VM has
  no captured Likes or Bookmarks response, and the unit tests use synthetic sortIndex
  values. The plausibility window rejects values that are clearly not times, but it cannot
  prove a plausible value is the like time. Treat `sourceEventAt` as unverified until the
  owner check below passes.
- Two extra guards: if the decoded time equals the tweet id's own Snowflake time (within
  2 s) it is treated as post-time leakage and set to null; and for an hourly tick the
  event must lie within 30 days before the observation (backfill has no lower bound, as
  its events are old by design).
- For a backfilled post it should be the real historical like or bookmark time (the point
  of the field); `observedAt` is meaningless there.
- The first page of a tick is newest-first, so the value should fall between `postedAt`
  and `observedAt` and decrease down the feed. If your live files show `sourceEventAt`
  null on every record, X's `sortIndex` is not a Snowflake for that feed and `firstObservedAt`
  is the only proxy.

## 8b. Poll receipts

Every tick, and every backfill segment, writes one small immutable receipt per source,
even when nothing was new, into the same folder: `receipt-<source>-<UTC time>-<random>.json`.
The Windows sync script copies it like any other `*.json`. Record files and their schema
are unchanged; a receipt has no `records` (consumers reading `records` should skip files
named `receipt-*`).

```json
{
  "generator": "xclipper-incremental", "kind": "receipt", "schema": 1,
  "source": "likes", "mode": "tick",
  "startedAt": "…", "finishedAt": "…", "writtenAt": "…",
  "status": "done",
  "exported": 0, "alreadySeen": 12, "exportFile": null,
  "cursorPresent": true, "pendingWrites": 0,
  "threads": { "queued": 4, "done": 30, "parked": 0 },
  "extensionVersion": "2.8.11"
}
```

- `status` is `done`, `rate-limited`, `auth`, `permission-missing`,
  `preconditions-missing` (no session or request captured yet), `error` (including write
  failures and cancels, with `error` text) or `busy` (another run held the lock).
- **A receipt implies its batch landed.** It is written only after the source's export
  file was acknowledged complete by Chrome. `exportFile` names it. If the write failed,
  `exported` is 0 and `exportFile` null. If Chrome was still writing the file when the tick
  ended (`pendingWrite`), no receipt is written for that tick; the next tick's receipt
  covers it once the file is reconciled.
- `cursorPresent` is whether the feed walk ended with a next-page cursor (older posts exist).
- A gap in receipt times means the collector did not run (Chrome closed, machine asleep,
  alarm disabled). A receipt with 0 exported means it ran and found nothing new.
- Receipt writing never fails the run it describes.

## 9. Complete threads for bookmarks

Auto Fast skips self-thread expansion, so a bookmarked thread's captured record may hold
only its first post. The trickle fixes that without a burst:

1. When a bookmark file is written, each bookmark that is not already a thread or article
   (`threadComplete` would be `"unknown"`) is added to a persisted queue
   (`xclipper_incremental_threadq`). On the first run after upgrade, bookmarks observed
   earlier (the seen set) are queued once as well, with `firstObservedAt: null`.
2. After the likes and bookmarks walks, if neither stopped on auth or a rate limit, up to
   `threadsPerTick` queued bookmarks (oldest first) go through the same TweetDetail fetch
   Auto Full uses, one at a time, 1.5 s apart. Set the budget with
   `await xclipperIncremental.setThreadsPerTick(n)`; 0 turns it off.
3. The completed documents are written as one **new immutable file**
   (`bookmarks-<time>-<random>.json`, `captureEngine: "auto-full-detail"`,
   `threadComplete: true`, same record shape). The original record is not edited. Carried
   over: `firstObservedAt`, and `sourceEventAt` when it was derived.
4. A post leaves the queue only after Chrome reports its file complete. A write failure
   or an interrupted file leaves it queued, a slow file is reconciled on the next tick.
5. A rate-limit answer from X stops the trickle immediately (what it already fetched is
   still written) and the rest stay queued; it is not retried within the tick. A post is
   dropped (no record) **only on positive evidence**: a 200 response whose conversation
   holds a `TweetTombstone`/`TweetUnavailable` in place of the requested post. Every other
   failure (400/404 from a stale query id, a changed response shape, a mapping exception)
   says nothing about the post: it stays queued with an attempt count, the run stops after
   3 failures in a row, and the tick's `threads.last` shows `status: "error"` with the
   message. At 5 attempts an entry is **parked** (kept, skipped, counted in
   `status().threads.parked`, with `lastError` in the queue); `xclipperIncremental.unparkThreads()`
   re-arms them, for example after you revisit x.com so a fresh TweetDetail request is
   captured. A 401/403 stops the run and drops nothing.
6. Likes are not completed (spec scope is bookmarks); their `threadComplete` stays
   `"unknown"`.

A lone tweet that has no thread is still written once with `threadComplete: true`,
because the fetch confirmed it. The cost is a few redundant records for the seeded
backlog; the budget bounds them. `status().threads` shows `queued`, `done` and the last
run (`attempted`, `completed`, `gone`, `remaining`, `status`).

## 10. Owner checklist (live verification)

None of the following has been run: it needs your logged-in Chrome on Windows and X's
real responses. The VM has neither.

1. Rebuild (`npm run build:chrome`), reload the unpacked extension in `chrome://extensions`,
   and visit your Bookmarks page once (this re-captures the session and a TweetDetail
   request; open any one post if `needs-capture` appears).
2. In the service worker DevTools: `await xclipperIncremental.runNow()`, then
   `await xclipperIncremental.status()`. Expect likes/bookmarks `done`,
   `threads.last.status` `done` and `threads.queued` falling by up to 10 per tick.
3. In `/mnt/x_event_log` after the sync: new `bookmarks-*.json` files whose records have
   `captureEngine: "auto-full-detail"` and `threadComplete: true`; for a known bookmarked
   thread, the record's `document.body.tweets` has all of its posts. Count them:
   `jq -r '.records[]|select(.threadComplete==true)|.tweetId' bookmarks-*.json | sort -u | wc -l`.
4. Event time: `jq -r '.records[]|[.postedAt,.sourceEventAt,.observedAt]|@tsv'` on a fresh
   likes file. Confirm `sourceEventAt` is non-null, between `postedAt` and `observedAt`,
   and matches roughly when you liked a post you remember. If all are null, see section 8.
5. Backfill: `await xclipperIncremental.backfill()`; leave Chrome open. Afterwards
   `status().backfill` shows `done: true` for bookmarks and likes and `status().gap` is
   false. Expect files with `captureEngine: "auto-fast-backfill"`: bookmark records
   about equal to your bookmark count (the Bookmarks page), likes about 1000. If it
   reports `rate-limited`, wait several minutes and call `backfill()` again.
6. No duplicates: `jq -r '.records[]|select(.captureEngine!="auto-full-detail")|.tweetId'`
   over all `bookmarks-*.json` should have no repeated id (the same for likes).
7. Manual Resume is untouched: run a popup Auto Fast Resume once and confirm it still
   continues from its own cursor.

## 11. Remaining uncertainties

- **Likes and bookmarks timestamps.** `sourceEventAt` is derived from the entry
  `sortIndex` when it decodes plausibly; that inference is unverified against live X
  (section 8).
- **Session after restart.** Session storage is cleared by Chrome on browser close, so
  one x.com visit is needed before the first tick. A persisted-auth variant would store
  the bearer and CSRF values on disk, which I did not add.
- **Window size.** Ten pages (about 200 posts) per source per hour. A burst of more than
  about 200 new likes in one hour raises the gap flag rather than losing posts quietly.
- **Rate limits.** The per-tick request count is 20 feed requests plus TweetDetail for
  new articles and replies. Whether X's limits hold at hourly cadence over days is
  unknown until it runs live.
- **Manual-export bug.** Upstream marks interrupted downloads as exported (section 1,
  item 5). Not changed here, since it affects the manual path.
- **Windows script.** Written against PowerShell 5.1 semantics, but not run on
  Windows. Its first run is the test.
