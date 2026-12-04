"""HTTP fetching with SSRF guard, caps and politeness; readable-text extraction; image sizes."""
from __future__ import annotations

import ipaddress
import re
import socket
import struct
import threading
import time
import urllib.error
import urllib.request
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse

USER_AGENT = "x-archive-enricher/1.0 (read-only research archiver)"
TIMEOUT = 25
_host_locks: dict[str, threading.Semaphore] = {}
_host_guard = threading.Lock()


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def _host_sem(host: str) -> threading.Semaphore:
    with _host_guard:
        return _host_locks.setdefault(host, threading.Semaphore(2))


def _check_public(host: str):
    for info in socket.getaddrinfo(host, None):
        ip = ipaddress.ip_address(info[4][0])
        if (not ip.is_global or ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
                or ip.is_reserved):
            raise ValueError(f"blocked_non_public_address:{ip}")


def fetch(url: str, max_bytes: int, max_hops: int = 8, accept: str = "*/*", stop_after_first_hop=False):
    """GET following redirects manually. Never raises.
    Returns dict: finalUrl, status, contentType, body (bytes|None), hops[], error|None."""
    hops, cur = [], url
    res = {"finalUrl": url, "status": None, "contentType": None, "body": None, "hops": hops, "error": None}
    for _ in range(max_hops + 1):
        p = urlparse(cur)
        if p.scheme not in ("http", "https") or not p.hostname:
            res["error"] = f"unsupported_url:{cur[:120]}"
            return res
        try:
            _check_public(p.hostname)
        except Exception as e:  # noqa: BLE001
            res["error"] = f"dns_or_blocked:{e}"
            return res
        req = urllib.request.Request(cur, headers={"User-Agent": USER_AGENT, "Accept": accept})
        sem = _host_sem(p.hostname)
        with sem:
            try:
                resp = _opener.open(req, timeout=TIMEOUT)
                status, headers = resp.status, resp.headers
                try:
                    body = resp.read(max_bytes + 1)
                finally:
                    resp.close()
                res.update(finalUrl=cur, status=status, contentType=headers.get("Content-Type"))
                if len(body) > max_bytes:
                    res["error"] = f"size_cap_exceeded:>{max_bytes}"
                    return res
                res["body"] = body
                m = re.search(rb'<meta[^>]+http-equiv=["\']?refresh["\']?[^>]+url=([^"\'>\s]+)', body[:4096], re.I)
                if m and urlparse(cur).hostname == "t.co" and len(body) < 4096:
                    nxt = urljoin(cur, m.group(1).decode("latin1"))
                    hops.append({"url": cur, "status": status, "to": nxt})
                    cur = nxt
                    res["body"] = None
                    if stop_after_first_hop:
                        res.update(finalUrl=cur)
                        return res
                    continue
                return res
            except urllib.error.HTTPError as e:
                headers = e.headers
                status = e.code
                if status in (301, 302, 303, 307, 308) and headers.get("Location"):
                    nxt = urljoin(cur, headers["Location"])
                    hops.append({"url": cur, "status": status, "to": nxt})
                    cur = nxt
                    res.update(finalUrl=cur, status=status)
                    if stop_after_first_hop:
                        return res
                    time.sleep(0.05)
                    continue
                res.update(finalUrl=cur, status=status, contentType=headers.get("Content-Type"),
                           error=f"http_{status}")
                try:
                    res["body"] = e.read(max_bytes + 1)[:max_bytes]
                except Exception:  # noqa: BLE001
                    pass
                return res
            except Exception as e:  # noqa: BLE001
                res["error"] = f"{type(e).__name__}:{str(e)[:150]}"
                return res
    res["error"] = "too_many_redirects"
    return res


def decode_html(body: bytes, content_type: str | None) -> str:
    cs = None
    m = re.search(r"charset=([\w\-]+)", content_type or "", re.I)
    if m:
        cs = m.group(1)
    else:
        m = re.search(rb'<meta[^>]+charset=["\']?([\w\-]+)', body[:4096], re.I)
        if m:
            cs = m.group(1).decode("ascii", "ignore")
    for enc in (cs, "utf-8"):
        if enc:
            try:
                return body.decode(enc)
            except (LookupError, UnicodeDecodeError):
                pass
    return body.decode("utf-8", "replace")


# ---------------------------------------------------------------- readable text
_SKIP = {"script", "style", "noscript", "svg", "template", "iframe", "form", "head", "button", "select"}
_CHROME = {"nav", "header", "footer", "aside"}
_BLOCK = {"p", "div", "br", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6", "tr", "table", "section",
          "article", "main", "pre", "blockquote", "hr", "figure", "figcaption", "dd", "dt"}


class _Readable(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title = ""
        self.og_title = ""
        self.in_title = False
        self.skip = 0
        self.chrome = 0
        self.main_depth = 0
        self.all_parts: list[str] = []      # all text outside skipped tags and chrome
        self.main_parts: list[str] = []     # text inside <article>/<main>
        self._stack: list[str] = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "title":
            self.in_title = True
        if tag == "meta" and (a.get("property") == "og:title") and a.get("content"):
            self.og_title = a["content"].strip()
        if tag in _SKIP:
            self.skip += 1
        if tag in _CHROME:
            self.chrome += 1
        if tag in ("article", "main"):
            self.main_depth += 1
        if tag in _BLOCK:
            self._emit("\n")

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False
        if tag in _SKIP and self.skip:
            self.skip -= 1
        if tag in _CHROME and self.chrome:
            self.chrome -= 1
        if tag in ("article", "main") and self.main_depth:
            self.main_depth -= 1
        if tag in _BLOCK:
            self._emit("\n")

    def _emit(self, s):
        if not self.skip and not self.chrome:
            self.all_parts.append(s)
            if self.main_depth:
                self.main_parts.append(s)

    def handle_data(self, data):
        if self.in_title:
            self.title += data
            return
        if not self.skip and not self.chrome:
            self._emit(data)


def _tidy(parts) -> str:
    text = "".join(parts)
    text = re.sub(r"[ \t\r\f\v ]+", " ", text)
    text = re.sub(r" ?\n ?", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def readable_text(html: str) -> tuple[str, str]:
    """Return (title, text). Prefers <article>/<main> content when it has substance."""
    p = _Readable()
    try:
        p.feed(html)
        p.close()
    except Exception:  # noqa: BLE001
        pass
    main, full = _tidy(p.main_parts), _tidy(p.all_parts)
    text = main if len(main) >= 500 else full
    title = re.sub(r"\s+", " ", p.title).strip() or p.og_title
    return title, text


# ---------------------------------------------------------------- image dimensions
def image_size(data: bytes):
    """(width, height) for PNG/JPEG/GIF/WebP, else (None, None)."""
    try:
        if data[:8] == b"\x89PNG\r\n\x1a\n":
            return struct.unpack(">II", data[16:24])
        if data[:6] in (b"GIF87a", b"GIF89a"):
            return struct.unpack("<HH", data[6:10])
        if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            if data[12:16] == b"VP8 ":
                w, h = struct.unpack("<HH", data[26:30])
                return w & 0x3FFF, h & 0x3FFF
            if data[12:16] == b"VP8L":
                b = struct.unpack("<I", data[21:25])[0]
                return (b & 0x3FFF) + 1, ((b >> 14) & 0x3FFF) + 1
            if data[12:16] == b"VP8X":
                return (int.from_bytes(data[24:27], "little") + 1, int.from_bytes(data[27:30], "little") + 1)
        if data[:2] == b"\xff\xd8":
            i = 2
            while i < len(data) - 9:
                if data[i] != 0xFF:
                    i += 1
                    continue
                marker = data[i + 1]
                if marker in (0xD8, 0x01) or 0xD0 <= marker <= 0xD7:
                    i += 2
                    continue
                seg = struct.unpack(">H", data[i + 2:i + 4])[0]
                if 0xC0 <= marker <= 0xCF and marker not in (0xC4, 0xC8, 0xCC):
                    h, w = struct.unpack(">HH", data[i + 5:i + 9])
                    return w, h
                i += 2 + seg
    except Exception:  # noqa: BLE001
        pass
    return None, None
