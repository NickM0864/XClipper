"""Orchestration: merge captures, resolve/enrich unique URLs once, write versioned records + report."""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

from . import ENRICH_TOOL_VERSION, extract, net, sources
from .store import Store, atomic_write, now_iso

VOLATILE = {"fetchedAt", "enrichedAt", "enrichSeq"}


def _strip(o):
    if isinstance(o, dict):
        return {k: _strip(v) for k, v in o.items() if k not in VOLATILE}
    if isinstance(o, list):
        return [_strip(v) for v in o]
    return o


# ---------------------------------------------------------------- per-URL link enrichment
def resolve_link(store: Store, url: str) -> dict:
    """Resolve one URL (t.co or direct), classify, and fetch per kind. Cached when successful."""
    cached = store.cache_get("links", url, ("rawSha", "textSha"))
    if cached is not None and not cached.get("errors"):
        return cached
    out = {"url": url, "tco": url if extract.is_tco(url) else None, "finalUrl": url, "kind": None,
           "httpStatus": None, "fetchedAt": now_iso(), "title": None, "textSha": None, "rawSha": None,
           "errors": []}
    cur = url
    if extract.is_tco(url):
        res = net.fetch(url, 65536, stop_after_first_hop=True)
        out["httpStatus"] = res["status"]
        if res["finalUrl"] != url:
            cur = out["finalUrl"] = res["finalUrl"]
            out["resolved"] = True
        else:
            out["resolved"] = False
            out["errors"].append({"stage": "tco", "url": url, "error": res["error"] or "no_redirect"})
            out["kind"] = "web"
            return _done(store, url, out)
    kind = extract.classify(cur)
    sid = extract.x_status_id(cur)
    if kind == "x":
        out["kind"] = "x"
        out["status"] = "deferred_x_session"
        if sid:
            out["xStatusId"] = sid
        return _done(store, url, out)
    if kind == "video":
        out["kind"] = "video"
        out["status"] = "video_not_downloaded"
        return _done(store, url, out)
    if kind == "github" and extract.github_repo(cur):
        out["kind"] = "github"
        out["repo"] = "/".join(extract.github_repo(cur))
        return _done(store, url, out)  # repo data attached in assemble via repo cache
    if kind == "arxiv":
        out["kind"] = "arxiv"
        out["arxivId"] = extract.arxiv_id(cur)
        return _done(store, url, out)
    res = net.fetch(cur, sources.PDF_CAP, accept="text/html,application/pdf,*/*;q=0.8")
    out["finalUrl"] = res["finalUrl"]
    out["httpStatus"] = res["status"]
    out["contentType"] = res.get("contentType")
    kind2 = extract.classify(res["finalUrl"], res.get("contentType"))
    if kind2 == "x":
        out["kind"], out["status"] = "x", "deferred_x_session"
        return _done(store, url, out)
    if kind2 == "github" and extract.github_repo(res["finalUrl"]):
        out["kind"], out["repo"] = "github", "/".join(extract.github_repo(res["finalUrl"]))
        return _done(store, url, out)
    if kind2 == "arxiv":
        out["kind"], out["arxivId"] = "arxiv", extract.arxiv_id(res["finalUrl"])
        return _done(store, url, out)
    out["kind"] = kind2
    base = (res.get("contentType") or "").split(";")[0].strip().lower()
    limit = sources.PDF_CAP if kind2 == "pdf" else sources.WEB_CAP
    if res["body"] is not None and len(res["body"]) > limit:
        out["errors"].append({"stage": "fetch", "url": cur, "error": f"size_cap_exceeded:>{limit}"})
    elif res["error"] and not res["body"]:
        out["errors"].append({"stage": "fetch", "url": cur, "error": res["error"]})
    elif res["error"]:  # http error but with body: keep status, record error, do not store error page
        out["errors"].append({"stage": "fetch", "url": cur, "error": res["error"]})
    elif kind2 == "video":
        out["status"] = "video_not_downloaded"
    else:
        sources.process_body(store, res, kind2, out, out["errors"])
    d = extract.doi_of(url if extract.doi_of(url) else cur)
    if d:
        out["doi"] = d
    return _done(store, url, out)


def _done(store, url, out):
    if not out["errors"]:
        store.cache_put("links", url, out)
    return out


def get_repo(store, full):
    c = store.cache_get("repos", full.lower(), ("readmeSha", "treeSha"))
    if c is not None and not c.get("errors"):
        return c
    r = sources.enrich_repo(store, *full.split("/", 1))
    if not r["errors"]:
        store.cache_put("repos", full.lower(), r)
    return r


def get_paper(store, pid):
    c = store.cache_get("papers", pid, ("pdfSha", "textSha"))
    if c is not None and not c.get("errors"):
        return c
    p = sources.enrich_arxiv(store, pid[6:]) if pid.startswith("arxiv:") else sources.enrich_doi(pid[4:])
    if not p["errors"]:
        store.cache_put("papers", pid, p)
    return p


def get_media(store, url, kind, download_video=False):
    if kind == "video" and not download_video:
        return {"url": url, "kind": kind, "status": "not_downloaded", "errors": []}
    c = store.cache_get("media", url, ("sha",))
    if c is not None and not c.get("errors"):
        return c
    m = sources.fetch_media(store, url, extract.best_image_url(url) if kind != "video" else [url], kind)
    if not m["errors"]:
        store.cache_put("media", url, m)
    return m


# ---------------------------------------------------------------- assembly
def build_payload(m: dict, link_res: dict, repos: dict, papers: dict, media_res: dict, links, media, tweets, doc):
    body = doc.get("body", {})
    meta = doc.get("metadata", {})
    errors = []
    out_links, out_repos, out_papers, out_media = [], {}, {}, []
    for l in links:
        r = link_res[l["url"]]
        e = {k: r.get(k) for k in ("tco", "finalUrl", "kind", "httpStatus", "fetchedAt", "title", "textSha", "rawSha")}
        if not e["tco"]:
            e["tco"] = None
        e["url"], e["via"] = l["url"], l["vias"]
        for k in ("status", "xStatusId", "repo", "arxivId", "doi", "contentType", "bytes", "resolved"):
            if r.get(k) is not None:
                e[k] = r[k]
        out_links.append(e)
        errors += r.get("errors", [])
        if r.get("repo"):
            rp = repos[r["repo"].lower()]
            e["repoFullName"] = rp.get("fullName")
            out_repos[rp["fullName"].lower()] = rp
            errors += rp.get("errors", [])
        pid = f"arxiv:{r['arxivId']}" if r.get("arxivId") else (f"doi:{r['doi']}" if r.get("doi") else None)
        if pid and pid in papers:
            out_papers[pid] = papers[pid]
            errors += papers[pid].get("errors", [])
    for md in media:
        mr = media_res[md["url"]]
        e = {k: mr.get(k) for k in ("url", "kind", "sha", "bytes", "width", "height", "contentType", "fetchedAt")}
        if mr.get("status"):
            e["status"] = mr["status"]
        e["via"] = md["vias"]
        out_media.append(e)
        errors += mr.get("errors", [])

    def pick(r, keys):
        return {k: r.get(k) for k in keys if k in r}
    repo_keys = ("fullName", "headSha", "stars", "license", "readmeSha", "treeSha", "gitTreeSha", "defaultBranch",
                 "description", "pushedAt", "treeTruncated", "treeEntries", "fetchedAt")
    paper_keys = ("id", "title", "authors", "abstract", "published", "pdfSha", "textSha", "fetchedAt")
    btype = body.get("type")
    quoted = []
    if btype == "thread":
        quoted = [t["quotedTweet"] for t in body.get("tweets", []) if t.get("quotedTweet")]
    elif body.get("quotedTweet"):
        quoted = [body["quotedTweet"]]
    tc = m.get("threadComplete")
    if tc is None:
        tc = "unknown"
    content = {"ast": doc.get("body"), "threadComplete": tc,
               "quoted": quoted}
    if doc.get("context") is not None:
        content["context"] = doc["context"]
    if btype == "article":
        content["article"] = {"title": meta.get("title"), "banner": body.get("banner")}
    return {
        "post": {"id": m["tweetId"], "url": meta.get("sourceUrl"), "author": {
            "handle": (meta.get("author") or {}).get("handle"), "name": (meta.get("author") or {}).get("name")},
            "postedAt": m.get("postedAt") or meta.get("date"), "engagement": meta.get("engagement"),
            "type": meta.get("type") or btype},
        "interest": {"sources": m["sources"], "firstObservedAt": m["firstObservedAt"],
                     "sourceEventAt": m["sourceEventAt"], "observations": m["observations"]},
        "content": content,
        "links": out_links,
        "repos": [pick(r, repo_keys) for r in out_repos.values()],
        "papers": [pick(p, paper_keys) for p in out_papers.values()],
        "media": out_media,
        "nestedPosts": tweets,
        "provenance": {"captureEngine": m.get("captureEngine") or "xclipper-incremental", "captureVersion": f"schema {m['captureSchema']}",
                       "enrichVersion": ENRICH_TOOL_VERSION, "errors": errors,
                       "sourceEventAtRaw": m.get("sourceEventAtRaw", [])},
    }


def write_record(root: str, tid: str, payload: dict) -> str:
    """Append-only versioning: new version only when content (ignoring timestamps) changed."""
    path = os.path.join(root, "records", f"{tid}.json")
    old = None
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            old = json.load(fh)
    if old:
        cur = {k: v for k, v in old.items() if k != "history"}
        if _strip({k: v for k, v in cur.items()}) == _strip(payload):
            return "unchanged"
        seq = cur.get("enrichSeq", 1) + 1
        history = old.get("history", []) + [cur]
        status = "new_version"
    else:
        seq, history, status = 1, [], "created"
    rec = dict(payload)
    rec["enrichSeq"], rec["enrichedAt"] = seq, now_iso()
    rec["history"] = history
    atomic_write(path, json.dumps(rec, indent=1, sort_keys=True, ensure_ascii=False).encode())
    return status


# ---------------------------------------------------------------- run
def run(input_dir: str, out_root: str, workers: int = 6, limit: int | None = None, log=print,
        download_video: bool = False) -> dict:
    t0 = time.time()
    store = Store(out_root)
    merged = extract.merge_records(extract.load_captures(input_dir))
    ids = sorted(merged)[:limit] if limit else sorted(merged)
    refs = {}
    for tid in ids:
        links, media, tweets = extract.extract_refs(merged[tid]["document"], tid)
        refs[tid] = (links, media, tweets)
    urls = sorted({l["url"] for v in refs.values() for l in v[0]})
    media_urls = {}
    for v in refs.values():
        for md in v[1]:
            media_urls.setdefault(md["url"], md["kind"])
    log(f"{len(ids)} posts, {len(urls)} unique links, {len(media_urls)} unique media")
    with ThreadPoolExecutor(workers) as ex:
        link_res = dict(zip(urls, ex.map(lambda u: resolve_link(store, u), urls)))
        repo_names = sorted({r["repo"].lower() for r in link_res.values() if r.get("repo")})
        pids = sorted({f"arxiv:{r['arxivId']}" for r in link_res.values() if r.get("arxivId")} |
                      {f"doi:{r['doi']}" for r in link_res.values() if r.get("doi")})
        with ThreadPoolExecutor(3) as gx:
            repos = dict(zip(repo_names, gx.map(lambda n: get_repo(store, n), repo_names)))
        papers = dict(zip(pids, ex.map(lambda p: get_paper(store, p), pids)))
        mlist = sorted(media_urls)
        media_res = dict(zip(mlist, ex.map(lambda u: get_media(store, u, media_urls[u], download_video), mlist)))
    statuses = {"created": 0, "new_version": 0, "unchanged": 0}
    payloads = {}
    for tid in ids:
        links, media, tweets = refs[tid]
        payload = build_payload(merged[tid], link_res, repos, papers, media_res, links, media, tweets,
                                merged[tid]["document"])
        payloads[tid] = payload
        statuses[write_record(out_root, tid, payload)] += 1
    report = make_report(payloads, statuses, t0, extract.load_receipts(input_dir))
    atomic_write(os.path.join(out_root, "report.json"), json.dumps(report, indent=1).encode())
    return report


def make_report(payloads: dict, statuses: dict, t0: float, receipts=None) -> dict:
    kinds, tco_total, tco_ok = {}, 0, 0
    gh = [0, 0]; ax = [0, 0]; img = [0, 0]; failures = []
    for tid, p in payloads.items():
        for l in p["links"]:
            kinds[l["kind"]] = kinds.get(l["kind"], 0) + 1
            if l.get("tco"):
                tco_total += 1
                tco_ok += 1 if l.get("resolved") else 0
        rp = {r["fullName"].lower(): r for r in p["repos"]}
        for l in p["links"]:
            if l.get("repo"):
                gh[0] += 1
                r = rp.get((l.get("repoFullName") or l["repo"]).lower(), {})
                gh[1] += 1 if r.get("readmeSha") else 0
            if l.get("arxivId"):
                ax[0] += 1
                pp = next((x for x in p["papers"] if x["id"] == f"arxiv:{l['arxivId']}"), {})
                ax[1] += 1 if pp.get("textSha") else 0
        for m in p["media"]:
            if m["kind"] in ("image", "gif", "poster", "card_image"):
                img[0] += 1
                img[1] += 1 if m.get("sha") else 0
        for e in p["provenance"]["errors"]:
            failures.append({"tweetId": tid, **e})
    material_types = ("tco_link", "web", "github_repo", "paper", "x_link", "image", "video", "quoted_linked_x_post")
    denoms = {s: {k: {"expected": 0, "fetched": 0, "deferred": 0, "failed": 0}
                  for k in material_types} for s in ("bookmark", "like")}

    def add(source, kind, fetched=False, deferred=False):
        if kind not in material_types:
            return
        d = denoms[source][kind]
        d["expected"] += 1
        d["fetched" if fetched else "deferred" if deferred else "failed"] += 1

    for p in payloads.values():
        for source in p.get("interest", {}).get("sources", ("bookmark", "like")):
            for l in p["links"]:
                kind = l.get("kind")
                cat = {"github": "github_repo", "arxiv": "paper", "pdf": "paper", "x": "x_link",
                       "web": "web"}.get(kind)
                content_fetched = bool(l.get("textSha") or l.get("rawSha"))
                if cat:
                    fetched = content_fetched
                    if kind == "github":
                        rp = next((r for r in p["repos"] if r.get("fullName", "").lower() ==
                                   (l.get("repoFullName") or l.get("repo", "")).lower()), {})
                        fetched = bool(rp.get("readmeSha"))
                    elif kind in ("arxiv", "pdf"):
                        pp = next((x for x in p["papers"] if x.get("textSha")), {})
                        fetched = bool(pp.get("textSha"))
                    content_fetched = fetched
                    add(source, cat, fetched, l.get("status") == "deferred_x_session")
                if l.get("tco"):
                    add(source, "tco_link", content_fetched, l.get("status") == "deferred_x_session")
            for m in p["media"]:
                if m.get("kind") in ("image", "gif", "poster", "card_image"):
                    add(source, "image", bool(m.get("sha")))
                elif m.get("kind") == "video":
                    add(source, "video", bool(m.get("sha")), m.get("status") == "not_downloaded")
            for post in p.get("nestedPosts", []):
                add(source, "quoted_linked_x_post", bool(post.get("tweetId")), False)
    return {
        "generatedAt": now_iso(), "enrichVersion": ENRICH_TOOL_VERSION, "elapsedSeconds": round(time.time() - t0),
        "records": len(payloads), "recordWrites": statuses, "linksByKind": kinds,
        "tco": {"total": tco_total, "resolved": tco_ok, "rate": round(tco_ok / tco_total, 4) if tco_total else None},
        "githubRepoLinks": {"total": gh[0], "withReadme": gh[1]},
        "arxivLinks": {"total": ax[0], "withPaperText": ax[1]},
        "images": {"total": img[0], "stored": img[1]},
        "mediaTotal": sum(len(p["media"]) for p in payloads.values()),
        "denominators": denoms, "receipts": receipts or {},
        "failureCount": len(failures), "failures": failures,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description="Enrich captured X likes/bookmarks (deterministic, read-only).")
    ap.add_argument("--input", default="/mnt/x_event_log")
    ap.add_argument("--output", default="~/data/x-enriched")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--limit", type=int)
    ap.add_argument("--download-video", action="store_true", help="also download video.twimg.com mp4 bytes (off by default)")
    a = ap.parse_args(argv)
    rep = run(a.input, os.path.expanduser(a.output), a.workers, a.limit, download_video=a.download_video)
    print(json.dumps({k: v for k, v in rep.items() if k != "failures"}, indent=1))
    print(f"{rep['failureCount']} failures; see report.json")
    return 0
