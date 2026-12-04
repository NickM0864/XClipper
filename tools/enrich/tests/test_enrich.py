import json
import os
import tempfile
import unittest
from unittest import mock

from enrich import extract, pipeline, net

FIX = os.path.join(os.path.dirname(__file__), "fixtures")


def captures():
    return extract.load_captures(FIX)


class Extraction(unittest.TestCase):
    def test_manifest_ignored_and_loaded(self):
        caps = captures()
        self.assertTrue(caps)
        self.assertTrue(all(c["_file"] != "manifest.json" for c in caps))

    def test_ast_links_media_and_quoted(self):
        m = extract.merge_records(captures())
        doc = m["2128511684197183957"]["document"]
        links, media, tweets = extract.extract_refs(doc, "2128511684197183957")
        self.assertTrue(any(l["via"].endswith("linkCard") and l["url"].startswith("https://t.co/") for l in links))
        self.assertTrue(tweets, "quoted tweet should be listed as a nested post")
        # entities (mentions/hashtags) are not links
        self.assertFalse(any("x.com/search" in l["url"] or "/hashtag/" in l["url"] for l in links))
        # avatars are not media
        self.assertFalse(any("profile_images" in x["url"] for x in media))

    def test_video_and_poster_media(self):
        m = extract.merge_records(captures())
        _, media, _ = extract.extract_refs(m["2128192595906244653"]["document"], "2128192595906244653")
        kinds = {x["kind"] for x in media}
        self.assertIn("video", kinds)
        self.assertIn("poster", kinds)

    def test_thread_nested_tweets(self):
        m = extract.merge_records(captures())
        _, _, tweets = extract.extract_refs(m["1580373432478232577"]["document"], "1580373432478232577")
        self.assertGreater(len(tweets), 0)

    def test_plain_text_urls_and_self_link_dropped(self):
        doc = {"body": {"type": "tweet", "text": [
            {"type": "text", "value": "see https://github.com/a/b, and https://x.com/u/status/5"}]}}
        links, _, _ = extract.extract_refs(doc, "5")
        self.assertEqual([l["url"] for l in links], ["https://github.com/a/b"])


class Merge(unittest.TestCase):
    def test_duplicate_tweet_ids_merge_sources(self):
        caps = captures()
        ids = [c["tweetId"] for c in caps]
        dup = next(i for i in ids if ids.count(i) > 1)
        merged = extract.merge_records(caps)
        self.assertEqual(len(merged), len(set(ids)))
        self.assertEqual(merged[dup]["sources"], ["bookmark", "like"])
        self.assertGreaterEqual(len(merged[dup]["observations"]), 2)


class Classify(unittest.TestCase):
    def test_kinds(self):
        c = extract.classify
        self.assertEqual(c("https://x.com/a/status/1"), "x")
        self.assertEqual(c("https://x.com/i/article/9"), "x")
        self.assertEqual(c("https://github.com/o/r"), "github")
        self.assertEqual(c("https://arxiv.org/abs/2401.01234v2"), "arxiv")
        self.assertEqual(c("https://arxiv.org/pdf/2401.01234"), "arxiv")
        self.assertEqual(c("https://example.com/p.pdf"), "pdf")
        self.assertEqual(c("https://example.com/download", "application/pdf"), "pdf")
        self.assertEqual(c("https://youtu.be/abc"), "video")
        self.assertEqual(c("https://video.twimg.com/x/y.mp4?tag=1"), "video")
        self.assertEqual(c("https://example.com/post"), "web")

    def test_github_repo_and_ids(self):
        self.assertEqual(extract.github_repo("https://github.com/o/r/tree/main/x"), ("o", "r"))
        self.assertIsNone(extract.github_repo("https://github.com/sponsors/x"))
        self.assertIsNone(extract.github_repo("https://github.com/o"))
        self.assertEqual(extract.arxiv_id("https://arxiv.org/abs/2401.01234v2"), "2401.01234")
        self.assertEqual(extract.doi_of("https://doi.org/10.1000/xyz123"), "10.1000/xyz123")

    def test_largest_image_variant(self):
        c = extract.best_image_url("https://pbs.twimg.com/media/AB?format=jpg&name=large")
        self.assertIn("name=orig", c[0])
        self.assertEqual(len(c), 2)

    def test_readable_text_and_image_size(self):
        title, text = net.readable_text(
            "<html><head><title>T</title><script>x=1</script></head><body><nav>menu</nav><p>Hello <b>world</b></p></body></html>")
        self.assertEqual(title, "T")
        self.assertEqual(text, "Hello world")
        png = b"\x89PNG\r\n\x1a\n" + b"\0\0\0\rIHDR" + (30).to_bytes(4, "big") + (20).to_bytes(4, "big")
        self.assertEqual(net.image_size(png), (30, 20))


def fake_fetch(url, max_bytes, **kw):
    if "t.co" in url:
        return {"finalUrl": "https://example.com/page", "status": 301, "contentType": None, "body": None, "hops": [],
                "error": None}
    if "pbs.twimg.com" in url or "video.twimg.com" in url:
        png = b"\x89PNG\r\n\x1a\n" + b"\0\0\0\rIHDR" + (4).to_bytes(4, "big") + (3).to_bytes(4, "big")
        return {"finalUrl": url, "status": 200, "contentType": "image/png", "body": png, "hops": [], "error": None}
    return {"finalUrl": url, "status": 200, "contentType": "text/html",
            "body": b"<html><title>Ex</title><p>body text</p></html>", "hops": [], "error": None}


class Idempotency(unittest.TestCase):
    @staticmethod
    def read_all(out, files):
        res = {}
        for f in files:
            with open(os.path.join(out, "records", f)) as fh:
                res[f] = fh.read()
        return res

    def run_once(self, out):
        with mock.patch.object(net, "fetch", side_effect=fake_fetch) as f:
            rep = pipeline.run(FIX, out, workers=2, log=lambda *_: None)
        return rep, f.call_count

    def test_rerun_keeps_ids_blobs_and_does_not_refetch(self):
        with tempfile.TemporaryDirectory() as out:
            rep1, n1 = self.run_once(out)
            self.assertGreater(n1, 0)
            self.assertEqual(rep1["recordWrites"]["created"], rep1["records"])
            files = sorted(os.listdir(os.path.join(out, "records")))
            blobs = sorted(os.listdir(os.path.join(out, "blobs")))
            before = self.read_all(out, files)
            rep2, n2 = self.run_once(out)
            self.assertEqual(n2, 0, "second run must hit the cache, not the network")
            self.assertEqual(rep2["recordWrites"]["unchanged"], rep2["records"])
            self.assertEqual(files, sorted(os.listdir(os.path.join(out, "records"))))
            self.assertEqual(blobs, sorted(os.listdir(os.path.join(out, "blobs"))))
            self.assertEqual(before, self.read_all(out, files))

    def test_changed_input_appends_version(self):
        with tempfile.TemporaryDirectory() as out:
            self.run_once(out)
            tid = "2128511684197183957"
            p = os.path.join(out, "records", tid + ".json")
            with open(p) as fh:
                rec = json.load(fh)
            self.assertEqual(rec["enrichSeq"], 1)
            self.assertEqual(rec["content"]["threadComplete"], "unknown")
            payload = {k: v for k, v in rec.items() if k not in ("history", "enrichSeq", "enrichedAt")}
            payload["interest"] = dict(payload["interest"], sources=["bookmark"])
            self.assertEqual(pipeline.write_record(out, tid, payload), "new_version")
            with open(p) as fh:
                rec2 = json.load(fh)
            self.assertEqual(rec2["enrichSeq"], 2)
            self.assertEqual(rec2["post"]["id"], tid)
            self.assertEqual(len(rec2["history"]), 1)

    def test_failure_recorded_not_dropped(self):
        def bad(url, max_bytes, **kw):
            r = fake_fetch(url, max_bytes, **kw)
            if "example.com" in r["finalUrl"]:
                return {**r, "status": 503, "body": None, "error": "http_503"}
            return r
        with tempfile.TemporaryDirectory() as out:
            with mock.patch.object(net, "fetch", side_effect=bad):
                rep = pipeline.run(FIX, out, workers=2, log=lambda *_: None)
            self.assertGreater(rep["failureCount"], 0)
            self.assertEqual(len(os.listdir(os.path.join(out, "records"))), rep["records"])


if __name__ == "__main__":
    unittest.main()
