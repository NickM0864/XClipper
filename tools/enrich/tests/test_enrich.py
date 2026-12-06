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


class Ssrf(unittest.TestCase):
    def test_cgnat_and_private_blocked(self):
        for ip in ("100.106.216.55", "100.64.0.1", "10.0.0.1", "127.0.0.1", "169.254.1.1", "192.168.1.1", "::1"):
            with mock.patch.object(net.socket, "getaddrinfo", return_value=[(0, 0, 0, "", (ip, 0))]):
                with self.assertRaises(ValueError, msg=ip):
                    net._check_public("h.example")
        with mock.patch.object(net.socket, "getaddrinfo", return_value=[(0, 0, 0, "", ("93.184.216.34", 0))]):
            net._check_public("h.example")


class CaptureFields(unittest.TestCase):
    def rec(self, observed, extra=None, text="x"):
        r = {"source": "bookmarks", "tweetId": "9", "observedAt": observed, "postedAt": "2026-01-01T00:00:00.000Z",
             "sourceEventAt": None, "_file": observed, "_schema": 1,
             "document": {"version": 1, "metadata": {"type": "tweet", "sourceUrl": "https://x.com/a/status/9"},
                          "body": {"type": "tweet", "tweetId": "9", "text": [{"type": "text", "value": text}]}}}
        r.update(extra or {})
        return r

    def test_capture_thread_complete_wins_for_single_tweet(self):
        old = self.rec("2026-12-01T00:00:00Z")
        new = self.rec("2026-12-02T00:00:00Z", {"threadComplete": True, "captureEngine": "auto-full-detail"})
        m = extract.merge_records([old, new])["9"]
        p = pipeline.build_payload(m, {}, {}, {}, {}, [], [], [], m["document"])
        self.assertIs(p["content"]["threadComplete"], True)
        self.assertEqual(p["provenance"]["captureEngine"], "auto-full-detail")
        # a later observation without the field must not erase it
        later = self.rec("2026-12-03T00:00:00Z")
        m = extract.merge_records([old, new, later])["9"]
        self.assertIs(m["threadComplete"], True)

    def test_fallbacks(self):
        m = extract.merge_records([self.rec("2026-12-01T00:00:00Z")])["9"]
        p = pipeline.build_payload(m, {}, {}, {}, {}, [], [], [], m["document"])
        self.assertEqual(p["content"]["threadComplete"], "unknown")
        self.assertEqual(p["provenance"]["captureEngine"], "xclipper-incremental")

    def test_thread_body_shape_is_not_completeness_evidence(self):
        r = self.rec("2026-12-01T00:00:00Z")
        r["document"]["body"] = {"type": "thread", "tweets": [{"tweetId": "9"}]}
        m = extract.merge_records([r])
        p = pipeline.build_payload(m["9"], {}, {}, {}, {}, [], [], [], m["9"]["document"])
        self.assertEqual(p["content"]["threadComplete"], "unknown")

    def test_thread_complete_requires_auto_full_detail_receipt(self):
        r = self.rec("2026-12-01T00:00:00Z", {"threadComplete": True, "captureEngine": "other"})
        m = extract.merge_records([r])
        self.assertIsNone(m["9"]["threadComplete"])

    def test_all_vias_kept(self):
        doc = {"body": {"type": "tweet", "text": [{"type": "text", "value": "https://a.example/x"}],
                        "linkCard": {"type": "linkCard", "url": "https://a.example/x"}}}
        links, _, _ = extract.extract_refs(doc)
        self.assertEqual(len(links), 1)
        self.assertEqual(len(links[0]["vias"]), 2)


class ReportMetric(unittest.TestCase):
    def test_readme_counted_per_link(self):
        p = {"links": [{"kind": "github", "repo": "a/b", "repoFullName": "a/b"},
                       {"kind": "github", "repo": "c/d", "repoFullName": "c/d"}],
             "repos": [{"fullName": "a/b", "readmeSha": "x"}, {"fullName": "c/d"}],
             "papers": [], "media": [], "provenance": {"errors": []}}
        rep = pipeline.make_report({"1": p}, {}, 0)
        self.assertEqual(rep["githubRepoLinks"], {"total": 2, "withReadme": 1})

    def test_denominators_count_deferred_and_usable_only(self):
        p = {"interest": {"sources": ["bookmark", "like"]},
             "links": [{"kind": "x", "status": "deferred_x_session"},
                       {"kind": "web", "textSha": None, "rawSha": "blob"},
                       {"kind": "web", "textSha": None, "rawSha": None}],
             "repos": [], "papers": [], "media": [{"kind": "video", "status": "not_downloaded"}],
             "nestedPosts": [], "provenance": {"errors": []}}
        d = pipeline.make_report({"1": p}, {}, 0)["denominators"]
        self.assertEqual(d["bookmark"]["x_link"], {"expected": 1, "fetched": 0, "deferred": 1, "failed": 0})
        self.assertEqual(d["like"]["web"], {"expected": 2, "fetched": 1, "deferred": 0, "failed": 1})
        self.assertEqual(d["bookmark"]["video"]["deferred"], 1)

    def test_receipts_latest_by_source_and_skip_receipt_records(self):
        with tempfile.TemporaryDirectory() as td:
            for name, source, stamp, status in (("a", "likes", "2026-01-01T00:00:00Z", "ok"),
                                                ("b", "likes", "2026-01-02T00:00:00Z", "empty")):
                with open(os.path.join(td, name + ".json"), "w") as f:
                    json.dump({"kind": "receipt", "source": source, "status": status,
                               "finishedAt": stamp, "exported": 0, "records": [{"tweetId": "bad"}]}, f)
            self.assertEqual(extract.load_captures(td), [])
            self.assertEqual(extract.load_receipts(td)["like"]["status"], "empty")


class EventTime(unittest.TestCase):
    D = os.path.join(os.path.dirname(__file__), "fixtures_events")

    def test_real_like_batch_pattern_is_discarded(self):
        # real capture where sourceEventAt ~= fetch time for every record, whatever postedAt is
        caps = extract.load_captures(self.D)
        self.assertEqual(len(caps), 8)
        merged = extract.merge_records(caps)
        for m in merged.values():
            self.assertIsNone(m["sourceEventAt"])
            self.assertEqual(len(m["sourceEventAtRaw"]), 1)
            self.assertFalse(m["sourceEventAtRaw"][0]["accepted"])
            self.assertIn("batch_artifact", m["sourceEventAtRaw"][0]["reason"])

    def test_within_10_min_of_observed_discarded_but_real_one_kept(self):
        base = {"source": "bookmarks", "_file": "f", "_eventBatchArtifact": False,
                "observedAt": "2026-12-04T20:27:00.000Z"}
        self.assertEqual(extract.event_time_verdict(dict(base, sourceEventAt="2026-12-04T20:20:00.000Z"))[0], None)
        self.assertEqual(extract.event_time_verdict(dict(base, sourceEventAt="2026-12-01T09:00:00.000Z"))[0],
                         "2026-12-01T09:00:00.000Z")
        self.assertIsNone(extract.event_time_verdict(dict(base, sourceEventAt=None))[0])

    def test_batch_detection_needs_clustering(self):
        spread = [f"2026-12-0{d}T10:00:00.000Z" for d in range(1, 7)]
        self.assertFalse(extract.batch_artifact(spread))
        clustered = ["2026-12-04T20:27:00.000Z"] * 9 + ["2026-11-01T00:00:00.000Z"]
        self.assertTrue(extract.batch_artifact(clustered))
        self.assertFalse(extract.batch_artifact(["2026-12-04T20:27:00.000Z"]))  # too few to call a batch

    def test_payload_carries_raw_under_provenance(self):
        m = extract.merge_records(extract.load_captures(self.D))
        m = next(iter(m.values()))
        p = pipeline.build_payload(m, {}, {}, {}, {}, [], [], [], m["document"])
        self.assertIsNone(p["interest"]["sourceEventAt"])
        self.assertEqual(p["provenance"]["sourceEventAtRaw"][0]["accepted"], False)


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

    def test_video_not_downloaded_by_default(self):
        with tempfile.TemporaryDirectory() as out:
            self.run_once(out)
            for f in os.listdir(os.path.join(out, "records")):
                with open(os.path.join(out, "records", f)) as fh:
                    for md in json.load(fh)["media"]:
                        if md["kind"] == "video":
                            self.assertIsNone(md["sha"])
                            self.assertEqual(md["status"], "not_downloaded")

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
