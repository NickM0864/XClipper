"""Per-kind enrichment: github (via gh api), arxiv/doi/pdf papers, web pages, media. Read-only."""
from __future__ import annotations

import json
import subprocess
import xml.etree.ElementTree as ET
from urllib.parse import quote

from . import net
from .extract import arxiv_id
from .store import Store, now_iso

WEB_CAP = 5 * 1024 * 1024
PDF_CAP = 60 * 1024 * 1024
MEDIA_CAP = 250 * 1024 * 1024


# ---------------------------------------------------------------- pdf text
def pdf_text(data: bytes):
    """(text|None, error|None). Parsed in-process by MuPDF; nothing in the file is executed."""
    try:
        import pymupdf  # type: ignore
    except ImportError:
        return None, "pdf_text_unavailable:pymupdf_not_installed"
    try:
        with pymupdf.open(stream=data, filetype="pdf") as doc:
            pages = [pg.get_text("text") for pg in doc]
        text = "\n\n".join(pages).strip()
        return (text, None) if text else (None, "pdf_text_empty")
    except Exception as e:  # noqa: BLE001
        return None, f"pdf_text_failed:{type(e).__name__}:{str(e)[:120]}"


# ---------------------------------------------------------------- link bodies
def process_body(store: Store, res: dict, kind: str, out: dict, errors: list):
    """Store raw + text blobs for a fetched web/pdf response into `out`."""
    body, ctype = res["body"], (res.get("contentType") or "")
    if body is None:
        return
    out["rawSha"] = store.put(body)
    out["bytes"] = len(body)
    base = ctype.split(";")[0].strip().lower()
    if kind == "pdf" or base == "application/pdf":
        text, err = pdf_text(body)
        if err:
            errors.append({"stage": "pdf_text", "url": res["finalUrl"], "error": err})
        if text:
            out["textSha"] = store.put(text.encode())
    elif base in ("text/html", "application/xhtml+xml", "") or base.startswith("text/"):
        html = net.decode_html(body, ctype)
        if base.startswith("text/") and base != "text/html":
            out["textSha"] = store.put(html.encode())
        else:
            title, text = net.readable_text(html)
            out["title"] = title or None
            if text:
                out["textSha"] = store.put(text.encode())
            else:
                errors.append({"stage": "readable_text", "url": res["finalUrl"], "error": "empty_text"})


# ---------------------------------------------------------------- github
def _gh(args: list[str], raw=False, timeout=60):
    cmd = ["gh", "api"] + (["-H", "Accept: application/vnd.github.raw"] if raw else []) + args
    p = subprocess.run(cmd, capture_output=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or p.stdout).decode("utf-8", "replace").strip()[:200])
    return p.stdout if raw else json.loads(p.stdout)


def enrich_repo(store: Store, owner: str, name: str) -> dict:
    full = f"{owner}/{name}"
    r = {"fullName": full, "fetchedAt": now_iso(), "errors": []}
    try:
        meta = _gh([f"repos/{owner}/{name}"])
    except Exception as e:  # noqa: BLE001
        r["errors"].append({"stage": "github_meta", "repo": full, "error": str(e)})
        return r
    full = meta["full_name"]
    r.update(fullName=full, stars=meta.get("stargazers_count"), defaultBranch=meta.get("default_branch"),
             license=(meta.get("license") or {}).get("spdx_id"), description=meta.get("description"),
             pushedAt=meta.get("pushed_at"), archived=meta.get("archived"), fork=meta.get("fork"))
    br = meta.get("default_branch")
    try:
        r["headSha"] = _gh([f"repos/{full}/commits/{quote(br)}", "-q", ".sha"] if False else
                           [f"repos/{full}/commits/{quote(br)}"])["sha"]
    except Exception as e:  # noqa: BLE001
        r["errors"].append({"stage": "github_head", "repo": full, "error": str(e)})
    try:
        readme = _gh([f"repos/{full}/readme"], raw=True)
        r["readmeSha"] = store.put(readme)
    except Exception as e:  # noqa: BLE001
        r["errors"].append({"stage": "github_readme", "repo": full, "error": str(e)})
    if r.get("headSha"):
        try:
            tree = _gh([f"repos/{full}/git/trees/{r['headSha']}?recursive=1"], timeout=120)
            paths = [t["path"] + ("/" if t["type"] == "tree" else "") for t in tree.get("tree", [])]
            r["gitTreeSha"] = tree.get("sha")
            r["treeTruncated"] = bool(tree.get("truncated"))
            r["treeSha"] = store.put("\n".join(paths).encode())
            r["treeEntries"] = len(paths)
        except Exception as e:  # noqa: BLE001
            r["errors"].append({"stage": "github_tree", "repo": full, "error": str(e)})
    return r


# ---------------------------------------------------------------- papers
_ATOM = "{http://www.w3.org/2005/Atom}"


def enrich_arxiv(store: Store, aid: str) -> dict:
    p = {"id": f"arxiv:{aid}", "fetchedAt": now_iso(), "errors": []}
    m = net.fetch(f"https://export.arxiv.org/api/query?id_list={quote(aid)}", 1_000_000)
    if m["body"] and not m["error"]:
        try:
            e = ET.fromstring(m["body"]).find(_ATOM + "entry")
            p["title"] = " ".join((e.findtext(_ATOM + "title") or "").split()) or None
            p["authors"] = [a.findtext(_ATOM + "name") for a in e.findall(_ATOM + "author")]
            p["abstract"] = " ".join((e.findtext(_ATOM + "summary") or "").split()) or None
            p["published"] = e.findtext(_ATOM + "published")
        except Exception as ex:  # noqa: BLE001
            p["errors"].append({"stage": "arxiv_meta", "paper": aid, "error": f"parse:{ex}"})
    else:
        p["errors"].append({"stage": "arxiv_meta", "paper": aid, "error": m["error"] or "no_body"})
    pdf = net.fetch(f"https://arxiv.org/pdf/{aid}", PDF_CAP, accept="application/pdf")
    if pdf["body"] and not pdf["error"]:
        p["pdfSha"] = store.put(pdf["body"])
        text, err = pdf_text(pdf["body"])
        if text:
            p["textSha"] = store.put(text.encode())
        if err:
            p["errors"].append({"stage": "arxiv_pdf_text", "paper": aid, "error": err})
    else:
        p["errors"].append({"stage": "arxiv_pdf", "paper": aid, "error": pdf["error"] or "no_body"})
    return p


def enrich_doi(doi: str) -> dict:
    p = {"id": f"doi:{doi}", "fetchedAt": now_iso(), "errors": []}
    m = net.fetch(f"https://api.crossref.org/works/{quote(doi)}", 2_000_000, accept="application/json")
    if m["body"] and not m["error"]:
        try:
            w = json.loads(m["body"])["message"]
            p["title"] = (w.get("title") or [None])[0]
            p["authors"] = [" ".join(filter(None, [a.get("given"), a.get("family")])) for a in w.get("author", [])]
        except Exception as ex:  # noqa: BLE001
            p["errors"].append({"stage": "doi_meta", "paper": doi, "error": f"parse:{ex}"})
    else:
        p["errors"].append({"stage": "doi_meta", "paper": doi, "error": m["error"] or "no_body"})
    return p


# ---------------------------------------------------------------- media
def fetch_media(store: Store, url: str, candidates: list[str], kind: str) -> dict:
    m = {"url": url, "kind": kind, "fetchedAt": now_iso(), "errors": []}
    last = None
    for cand in candidates:
        res = net.fetch(cand, MEDIA_CAP, accept="image/*,video/*,*/*")
        if res["body"] and not res["error"]:
            m["sha"] = store.put(res["body"])
            m["bytes"] = len(res["body"])
            m["fetchedFrom"] = cand
            m["contentType"] = res.get("contentType")
            m["width"], m["height"] = net.image_size(res["body"]) if kind != "video" else (None, None)
            return m
        last = f"{cand}: {res['error'] or 'no_body'}"
    m["errors"].append({"stage": "media", "url": url, "error": last})
    return m
