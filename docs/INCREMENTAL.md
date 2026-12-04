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
| Status | `xclipperIncremental.status()` | Settings, last run per source, pending writes, seen counts, gap flag. |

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
      "postedAt": "…the post's own created_at, as upstream maps it…",
      "sourceEventAt": null,
      "document": { "version": 1, "metadata": { "…": "…" }, "body": { "…": "…" } }
    }
  ]
}
```

- `document` is upstream's content AST, unchanged. It already carries the author,
  text, quoted posts, thread, article, and media. No new tweet schema is introduced.
- `source` is `likes` or `bookmarks`. A post in both sources appears once in each
  file, so both associations are kept.
- `observedAt` is when the collector saw the post. `sourceEventAt` is **always
  `null`**: the feed responses this patch reads carry no like or bookmark timestamp,
  and none is invented. If a future X response carries one, it should populate that
  field.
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
  The flag stays set until you clear it with `acknowledgeGap` (section 6). A first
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

The collector starts from now, not from your full history. For older posts, use
upstream's existing Auto Fast **Resume** mode, which walks the feed deep and saves
its own cursor:

1. In the popup's Auto Fast controls, pick the source (likes or bookmarks), choose the
   Resume fetch mode, and set the batch format to JSON (the popup labels may differ
   slightly; the setting is upstream's batch format). Run it, and repeat until it
   reports no new posts. Checked in code only, not in the popup UI.
2. Its files go to `Downloads\xclipper-batch-<time>\` (`data.json`, or one file per
   post). They are not in the incremental folder, so the sync script does not pick
   them up. Copy them into `C:\x_event_log` yourself, or extend the script's `-Source`.
3. Overlap: a backfill post that the collector later sees again is written **once more**
   in the incremental archive, because the backfill does not share the collector's
   seen-set. This is a known duplicate across archives, not a duplicate within one.
   Dedupe on `tweetId` plus `source` downstream if you need a single record.
4. After a backfill that reaches the end of the feed, clear the gap flag:
   `await xclipperIncremental.acknowledgeGap('likes')` (and `'bookmarks'`).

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
- `npx vitest run`: **601 passed, 9 skipped** (upstream 582 + 19 new). The 9 skipped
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

## 8. Remaining uncertainties

- **Likes and bookmarks timestamps.** Not available in the feed response this reads,
  so `sourceEventAt` is `null`. The like or bookmark time may still be recoverable from
  another X response; that is unverified.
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
