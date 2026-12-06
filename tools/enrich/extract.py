"""Pure functions: load/merge captured records, walk the AST for links and media, classify URLs."""
from __future__ import annotations

import glob
import json
import os
import re
from datetime import datetime
from urllib.parse import parse_qs, urlparse, urlunparse, urlencode

SOURCE_NAMES = {"bookmarks": "bookmark", "likes": "like"}
URL_RE = re.compile(r"https?://[^\s<>\"')\]]+")
ARXIV_RE = re.compile(
    r"arxiv\.org/(?:abs|pdf|html)/((?:\d{4}\.\d{4,5}|[a-z\-]+(?:\.[A-Za-z]{2})?/\d{7}))(?:v\d+)?(?:\.pdf)?",
    re.I)
DOI_RE = re.compile(r"^/(10\.\d{4,9}/\S+)$")
GH_RESERVED = {"sponsors", "orgs", "settings", "topics", "marketplace", "features", "about", "login",
               "pricing", "explore", "notifications", "collections", "events", "apps", "enterprise",
               "search", "trending", "readme", "security", "site", "new", "organizations"}
VIDEO_HOSTS = {"youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be", "vimeo.com",
               "www.vimeo.com", "video.twimg.com"}
X_HOSTS = {"x.com", "www.x.com", "twitter.com", "www.twitter.com", "mobile.twitter.com", "t.co_never"}
STATUS_RE = re.compile(r"/status/(\d+)")


# ---------------------------------------------------------------- loading / merging
EVENT_WINDOW_SECONDS = 600
BATCH_FRACTION = 0.8
BATCH_MIN_VALUES = 5


def _ts(v):
    try:
        return datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp()
    except (AttributeError, ValueError):
        return None


def batch_artifact(values) -> bool:
    """True when >=80% of the non-null values lie inside one 10-minute span (not a real event time)."""
    ts = sorted(t for t in (_ts(v) for v in values) if t is not None)
    if len(ts) < BATCH_MIN_VALUES:
        return False
    best, j = 0, 0
    for i in range(len(ts)):
        while ts[i] - ts[j] > EVENT_WINDOW_SECONDS:
            j += 1
        best = max(best, i - j + 1)
    return best / len(ts) >= BATCH_FRACTION


def event_time_verdict(rec: dict):
    """(accepted_value|None, reason|None) for one capture record's sourceEventAt."""
    v = rec.get("sourceEventAt")
    if not v:
        return None, None
    if rec.get("_eventBatchArtifact"):
        return None, "batch_artifact: >=80% of this file's sourceEventAt values fall within 10 minutes"
    t, o = _ts(v), _ts(rec.get("observedAt"))
    if t is None:
        return None, "unparseable"
    if o is not None and abs(t - o) <= EVENT_WINDOW_SECONDS:
        return None, "within_10_minutes_of_observedAt"
    return v, None


def load_captures(dirpath: str) -> list[dict]:
    """Return capture records (with `_file`) from every *.json except manifest.json."""
    out = []
    for path in sorted(glob.glob(os.path.join(dirpath, "*.json"))):
        if os.path.basename(path) == "manifest.json":
            continue
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict) or data.get("kind") == "receipt" or data.get("generator") != "xclipper-incremental":
            continue
        artifact = batch_artifact(r.get("sourceEventAt") for r in data.get("records", []))
        for rec in data.get("records", []):
            rec = dict(rec)
            rec["_eventBatchArtifact"] = artifact
            rec["_file"] = os.path.basename(path)
            rec["_schema"] = data.get("schema")
            out.append(rec)
    return out


def load_receipts(dirpath: str) -> dict:
    """Latest poll receipt per source; receipt contents are treated as data only."""
    latest = {"bookmark": None, "like": None}
    for path in sorted(glob.glob(os.path.join(dirpath, "*.json"))):
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict) or data.get("kind") != "receipt":
            continue
        source = SOURCE_NAMES.get(data.get("source"), data.get("source"))
        if source not in ("bookmark", "like"):
            continue
        finished = data.get("finishedAt") or data.get("observedAt") or ""
        if latest[source] is None or finished >= (latest[source].get("finishedAt") or ""):
            latest[source] = {"status": data.get("status"), "finishedAt": data.get("finishedAt"),
                              "exported": data.get("exported")}
    return latest


def _capture_field(rec: dict, name: str):
    """Field set by the capture engine: record top level, else document top level or metadata."""
    for holder in (rec, rec.get("document") or {}, (rec.get("document") or {}).get("metadata") or {}):
        if isinstance(holder, dict) and holder.get(name) is not None:
            return holder[name]
    return None


def merge_records(captures: list[dict]) -> dict[str, dict]:
    """Merge duplicate tweetIds. Document comes from the most recent observation."""
    by_id: dict[str, list[dict]] = {}
    for rec in captures:
        by_id.setdefault(str(rec["tweetId"]), []).append(rec)
    merged = {}
    for tid, recs in by_id.items():
        recs = sorted(recs, key=lambda r: (r.get("observedAt") or "", r["_file"]))
        latest = recs[-1]
        # capture-provided fields: newest observation carrying them wins and also supplies the document
        carriers = [r for r in recs if _capture_field(r, "threadComplete") is not None]
        tc_rec = carriers[-1] if carriers else None
        doc_rec = tc_rec or latest
        eng = [r for r in recs if _capture_field(r, "captureEngine")]
        sources = sorted({SOURCE_NAMES.get(r["source"], r["source"]) for r in recs})
        verdicts = [(r, *event_time_verdict(r)) for r in recs]
        evs = [v for _, v, _ in verdicts if v]
        raw = [{"value": r["sourceEventAt"], "observedAt": r.get("observedAt"), "file": r["_file"],
                "accepted": reason is None, "reason": reason or "kept"}
               for r, v, reason in verdicts if r.get("sourceEventAt")]
        merged[tid] = {
            "tweetId": tid,
            "document": doc_rec["document"],
            "threadComplete": (True if tc_rec and _capture_field(tc_rec, "threadComplete") is True and
                               _capture_field(tc_rec, "captureEngine") == "auto-full-detail" else None),
            "captureEngine": _capture_field(eng[-1], "captureEngine") if eng else None,
            "postedAt": latest.get("postedAt"),
            "sources": sources,
            "firstObservedAt": min(r["observedAt"] for r in recs if r.get("observedAt")) if any(
                r.get("observedAt") for r in recs) else None,
            "sourceEventAt": min(evs) if evs else None,
            "sourceEventAtRaw": raw,
            "observations": [{"source": SOURCE_NAMES.get(r["source"], r["source"]),
                              "observedAt": r.get("observedAt"), "file": r["_file"]} for r in recs],
            "captureSchema": latest.get("_schema"),
        }
    return merged


# ---------------------------------------------------------------- AST walk
def normalize_media_url(url: str) -> str:
    return url


def _walk(node, path, links, media, seen_tweets):
    if isinstance(node, list):
        for i, v in enumerate(node):
            _walk(v, path, links, media, seen_tweets)
        return
    if not isinstance(node, dict):
        return
    t = node.get("type")
    if t == "entity":  # mention / hashtag / cashtag: x.com search or profile URLs, not content
        return
    if t == "tweet" and node.get("tweetId"):
        seen_tweets.append({"tweetId": str(node["tweetId"]), "via": "/".join(path)})
    if t == "link" and node.get("url"):
        links.append({"url": node["url"], "via": "/".join(path + ["link"])})
    elif t == "linkCard" and node.get("url"):
        links.append({"url": node["url"], "via": "/".join(path + ["linkCard"])})
        if node.get("imageUrl"):
            media.append({"url": node["imageUrl"], "kind": "card_image", "via": "/".join(path + ["linkCard"])})
    elif t == "text" and isinstance(node.get("value"), str):
        for m in URL_RE.findall(node["value"]):
            links.append({"url": m.rstrip(".,;:!?"), "via": "/".join(path + ["text"])})
    elif t == "image" and node.get("url"):
        media.append({"url": node["url"], "kind": "image", "via": "/".join(path + ["image"])})
    if node.get("kind") in ("image", "video", "gif") and node.get("url") and t is None:
        media.append({"url": node["url"], "kind": node["kind"], "via": "/".join(path + ["media"])})
        if node.get("posterUrl"):
            media.append({"url": node["posterUrl"], "kind": "poster", "via": "/".join(path + ["media"])})
    for k, v in node.items():
        if k in ("avatarUrl", "author", "engagement"):
            continue
        if isinstance(v, (dict, list)):
            _walk(v, path + [k], links, media, seen_tweets)


def extract_refs(document: dict, own_tweet_id: str | None = None):
    """Return (links, media, nested_tweets), each de-duplicated by URL / tweetId, order preserved."""
    links, media, tweets = [], [], []
    _walk(document, [], links, media, tweets)

    def dedup(items, key):
        out = []
        index = {}
        for it in items:
            if it[key] in index:
                v = index[it[key]]["vias"]
                if it["via"] not in v:
                    v.append(it["via"])
                continue
            it = dict(it, vias=[it["via"]])
            index[it[key]] = it
            out.append(it)
        return out

    tweets = [t for t in dedup(tweets, "tweetId") if t["tweetId"] != own_tweet_id]
    links = dedup(links, "url")
    if own_tweet_id:  # drop self-link to the post itself
        links = [l for l in links if not (STATUS_RE.search(l["url"]) and
                                          STATUS_RE.search(l["url"]).group(1) == own_tweet_id)]
    return links, dedup(media, "url"), tweets


# ---------------------------------------------------------------- classification
def host_of(url: str) -> str:
    return (urlparse(url).hostname or "").lower()


def is_tco(url: str) -> bool:
    return host_of(url) == "t.co"


def github_repo(url: str):
    p = urlparse(url)
    if (p.hostname or "").lower() not in ("github.com", "www.github.com"):
        return None
    seg = [s for s in p.path.split("/") if s]
    if len(seg) < 2 or seg[0].lower() in GH_RESERVED:
        return None
    return seg[0], re.sub(r"\.git$", "", seg[1])


def arxiv_id(url: str):
    m = ARXIV_RE.search(url)
    return m.group(1) if m else None


def doi_of(url: str):
    p = urlparse(url)
    if (p.hostname or "").lower() in ("doi.org", "dx.doi.org"):
        m = DOI_RE.match(p.path)
        if m:
            return m.group(1)
    return None


def classify(url: str, content_type: str | None = None) -> str:
    """x | github | arxiv | pdf | web | video"""
    host = host_of(url)
    path = urlparse(url).path.lower()
    if host in X_HOSTS:
        return "x"
    if host in ("github.com", "www.github.com"):
        return "github"
    if arxiv_id(url):
        return "arxiv"
    if host in VIDEO_HOSTS or path.endswith((".mp4", ".mov", ".webm")) or (content_type or "").startswith("video/"):
        return "video"
    if path.endswith(".pdf") or (content_type or "").split(";")[0].strip() == "application/pdf":
        return "pdf"
    return "web"


def x_status_id(url: str):
    if host_of(url) in X_HOSTS:
        m = STATUS_RE.search(urlparse(url).path)
        return m.group(1) if m else None
    return None


def best_image_url(url: str) -> list[str]:
    """Candidate URLs for pbs.twimg.com media, largest first (orig, then as captured)."""
    p = urlparse(url)
    if (p.hostname or "").lower() == "pbs.twimg.com" and p.path.startswith("/media/"):
        q = parse_qs(p.query)
        q["name"] = ["orig"]
        orig = urlunparse(p._replace(query=urlencode({k: v[0] for k, v in q.items()})))
        return [orig, url] if orig != url else [url]
    return [url]
