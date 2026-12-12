"""Pronunciation dictionary tests: PLS streaming parser, reading engine,
chunked upload semantics, re-recording queue, restart recovery and memory
bounding."""

import random
import sys
import tempfile
import threading
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from radio_play.config import normalize_config
from radio_play.lexicon import (
    LexiconParseError,
    LexiconStreamParser,
    apply_reading,
)
from radio_play.session import Session, SessionError


def make_session(roles=None, voices=None, tmpdir=None):
    cfg = normalize_config({
        "voices": voices or ["v1", "v2", "v3", "v4"],
        "roles": roles or ["甲", "乙", "丙"],
    })
    tmpdir = tmpdir or tempfile.mkdtemp(prefix="rp-lex-")
    return Session("t", cfg, Path(tmpdir) / "t.db"), tmpdir


PLS_TWO = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<lexicon version="1.0" '
    'xmlns="http://www.w3.org/2005/01/pronunciation-lexicon" xml:lang="zh-CN">'
    '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
    '<lexeme><grapheme>台词</grapheme><alias>台辞</alias></lexeme>'
    '</lexicon>'
)


class CollectSink:
    def __init__(self):
        self.entries = []

    def on_lexeme(self, grapheme, alias):
        self.entries.append((grapheme, alias))


def pls_entries(xml_text):
    root = ET.fromstring(xml_text)
    out = []
    for lex in root.findall("{*}lexeme"):
        g = lex.find("{*}grapheme")
        a = lex.find("{*}alias")
        out.append((g.text, a.text))
    return out


class ReadingEngineTests(unittest.TestCase):
    def test_basic_replacement(self):
        self.assertEqual(
            apply_reading("单于来了", [("单于", "蝉于")]), "蝉于来了"
        )

    def test_longest_wins_at_same_start(self):
        self.assertEqual(
            apply_reading("abcdef", [("ab", "X"), ("abcd", "Y")]), "Yef"
        )

    def test_earliest_start_wins_for_overlap(self):
        # "ab" starts at 0, "bc" starts at 1 -> ab replaced, bc skipped.
        self.assertEqual(
            apply_reading("abc", [("bc", "Q"), ("ab", "P")]), "Pc"
        )

    def test_alias_is_not_rescanned(self):
        self.assertEqual(apply_reading("aa", [("a", "ab")]), "abab")
        # Alias introducing another dictionary word must stay literal.
        self.assertEqual(
            apply_reading("xy", [("x", "ab"), ("ab", "Z")]), "aby"
        )

    def test_overlapping_occurrences_each_keep_their_start(self):
        self.assertEqual(apply_reading("aaaa", [("aa", "B")]), "BB")
        self.assertEqual(apply_reading("aaa", [("aa", "B")]), "Ba")

    def test_repeated_and_empty(self):
        self.assertEqual(apply_reading("x-x-x", [("x", "Y")]), "Y-Y-Y")
        self.assertEqual(apply_reading("abc", []), "abc")
        self.assertEqual(apply_reading("没有命中", [("zzz", "Q")]), "没有命中")


class LexiconParserTests(unittest.TestCase):
    def _parse(self, data, scheme="whole"):
        sink = CollectSink()
        parser = LexiconStreamParser(sink)
        if scheme == "whole":
            parser.feed(data)
        elif scheme == "bytewise":
            for b in data:
                parser.feed(bytes([b]))
        elif scheme.startswith("fixed-"):
            size = int(scheme.split("-")[1])
            for i in range(0, len(data), size):
                parser.feed(data[i:i + size])
        parser.finish()
        return sink.entries

    def test_chunk_schemes_match_reference(self):
        data = PLS_TWO.encode("utf-8")
        expected = pls_entries(PLS_TWO)
        schemes = ["whole", "bytewise"] + [f"fixed-{k}" for k in range(1, 10)]
        rnd = random.Random(123)
        for trial in range(40):
            cuts = sorted({0, len(data)} | {
                rnd.randrange(len(data) + 1) for _ in range(rnd.randint(1, 12))
            })
            sink = CollectSink()
            parser = LexiconStreamParser(sink)
            for a, b in zip(cuts, cuts[1:]):
                parser.feed(data[a:b])
            parser.finish()
            self.assertEqual(sink.entries, expected)
        for scheme in schemes:
            self.assertEqual(self._parse(data, scheme), expected, scheme)

    def test_every_cut_point_two_chunks(self):
        data = PLS_TWO.encode("utf-8")
        expected = pls_entries(PLS_TWO)
        for cut in range(1, len(data)):
            sink = CollectSink()
            parser = LexiconStreamParser(sink)
            parser.feed(data[:cut])
            parser.feed(data[cut:])
            parser.finish()
            self.assertEqual(sink.entries, expected, f"cut={cut}")

    def test_lexemes_stream_out_before_finish(self):
        sink = CollectSink()
        parser = LexiconStreamParser(sink)
        first = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
        ).encode()
        parser.feed(first)
        self.assertEqual(sink.entries, [("单于", "蝉于")])
        parser.feed(b"</lexicon>")
        parser.finish()
        self.assertEqual(sink.entries, [("单于", "蝉于")])

    def test_grammar_violations(self):
        cases = [
            '<root><lexeme><grapheme>a</grapheme><alias>b</alias></lexeme></root>',
            '<lexicon><other/></lexicon>',
            '<lexicon><lexeme><grapheme>a</grapheme></lexeme></lexicon>',
            '<lexicon><lexeme><alias>b</alias></lexeme></lexicon>',
            '<lexicon><lexeme><grapheme>   </grapheme><alias>b</alias></lexeme></lexicon>',
            '<lexicon><lexeme><grapheme>a</grapheme><alias>b</alias>'
            '<phoneme>p</phoneme></lexeme></lexicon>',
            '<lexicon><lexeme><grapheme>a</grapheme><grapheme>c</grapheme>'
            '<alias>b</alias></lexeme></lexicon>',
            '<lexicon>裸文本</lexicon>',
        ]
        for xml in cases:
            sink = CollectSink()
            parser = LexiconStreamParser(sink)
            with self.assertRaises(LexiconParseError) as cm:
                parser.feed(xml.encode("utf-8"))
                parser.finish()
            self.assertEqual(cm.exception.code, "LEX_GRAMMAR_ERROR", xml)

    def test_truncation_and_missing_root(self):
        sink = CollectSink()
        parser = LexiconStreamParser(sink)
        with self.assertRaises(LexiconParseError) as cm:
            parser.feed("<lexicon><lexeme>".encode())
            parser.finish()
        self.assertEqual(cm.exception.code, "LEX_TRUNCATED")

        parser = LexiconStreamParser(CollectSink())
        with self.assertRaises(LexiconParseError) as cm:
            parser.finish()
        self.assertEqual(cm.exception.code, "LEX_TRUNCATED")

    def test_namespace_prefix_tolerated(self):
        xml = (
            '<pls:lexicon xmlns:pls="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<pls:lexeme><pls:grapheme>甲</pls:grapheme>'
            '<pls:alias>乙</pls:alias></pls:lexeme></pls:lexicon>'
        )
        self.assertEqual(self._parse(xml.encode()), [("甲", "乙")])

    def test_empty_lexicon_is_valid(self):
        self.assertEqual(
            self._parse(b'<?xml version="1.0"?><lexicon xmlns="x"/>'), []
        )


def claimed_session(lines):
    sess, _ = make_session(roles=["甲", "乙"], voices=["v1", "v2"])
    parts = ["<play>"]
    for role, text in lines:
        parts.append(f'<line role="{role}">{text}</line>')
    parts.append("</play>")
    sess.feed("".join(parts).encode("utf-8"))
    sess.finish()
    sess.assign("甲", "v1")
    sess.assign("乙", "v2")
    claimed = []
    while True:
        line = sess.claim()["line"]
        if line is None:
            break
        claimed.append(line)
    return sess, claimed


class DictionaryWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.sess, _ = claimed_session([
            ("甲", "单于入朝，拜见大单于。"),
            ("乙", "普通台词不变。"),
            ("甲", "又是单于。"),
        ])

    def tearDown(self):
        self.sess.close()

    def _upload(self, pls_text, chunk=None):
        data = pls_text.encode("utf-8")
        if chunk is None:
            self.sess.dict_feed(data)
        else:
            for i in range(0, len(data), chunk):
                self.sess.dict_feed(data[i:i + chunk])
        return self.sess.dict_finish()

    def test_claim_keeps_text_and_adds_reading(self):
        sess, claimed = claimed_session([("甲", "单于")])
        self.assertEqual(claimed[0]["text"], "单于")
        self.assertEqual(claimed[0]["reading"], "单于")
        self.assertEqual(claimed[0]["reading_text"], "单于")
        self.assertEqual(claimed[0]["spoken_text"], "单于")
        sess.close()

    def test_upload_preview_and_swap(self):
        # During the upload the active dictionary stays empty.
        data = PLS_TWO.encode("utf-8")
        for b in data:
            self.sess.dict_feed(bytes([b]))
            state = self.sess.dict_state()
            self.assertTrue(state["uploading"])
            self.assertEqual(state["active_entries"], 0)
        preview = self.sess.dict_preview()
        self.assertEqual(preview["dictionary"], "staging")
        self.assertEqual([i["seq"] for i in preview["items"]], [1, 2, 3])
        first = preview["items"][0]
        self.assertEqual(first["old_reading"], "单于入朝，拜见大单于。")
        self.assertEqual(first["new_reading"], "蝉于入朝，拜见大蝉于。")

        result = self.sess.dict_finish()
        self.assertTrue(result["committed"])
        self.assertEqual(result["entry_count"], 2)
        self.assertEqual(result["pending_rerecord"], 3)
        state = self.sess.dict_state()
        self.assertFalse(state["uploading"])
        self.assertEqual(state["active_entries"], 2)
        self.assertEqual(state["pending_rerecord"], 3)

    def test_last_write_wins_within_one_upload(self):
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '<lexeme><grapheme>单于</grapheme><alias>婵娟</alias></lexeme>'
            '</lexicon>'
        )
        result = self._upload(pls)
        self.assertEqual(result["entry_count"], 1)
        rows = self.sess.store.conn.execute(
            "SELECT grapheme, alias FROM dict_active"
        ).fetchall()
        self.assertEqual(
            [(r["grapheme"], r["alias"]) for r in rows], [("单于", "婵娟")]
        )

    def test_chunking_does_not_change_result(self):
        rnd = random.Random(7)
        data = PLS_TWO.encode("utf-8")
        reference = None
        for trial in range(30):
            sess, _ = claimed_session([("甲", "单于台词")])
            cuts = sorted({0, len(data)} | {
                rnd.randrange(len(data) + 1) for _ in range(rnd.randint(1, 10))
            })
            for a, b in zip(cuts, cuts[1:]):
                sess.dict_feed(data[a:b])
            result = sess.dict_finish()
            preview = sess.dict_preview()
            current = (
                result["entry_count"],
                [(i["seq"], i["new_reading"]) for i in preview["items"]],
            )
            if reference is None:
                reference = current
            else:
                self.assertEqual(current, reference)
            sess.close()

    def test_rerecord_claim_order_and_payload(self):
        self._upload(PLS_TWO)
        r1 = self.sess.rerecord_claim()["line"]
        self.assertEqual(r1["seq"], 1)
        self.assertEqual(r1["voice"], "v1")
        self.assertEqual(r1["old_reading"], "单于入朝，拜见大单于。")
        self.assertEqual(r1["new_reading"], "蝉于入朝，拜见大蝉于。")
        self.assertEqual(r1["reading"], r1["new_reading"])
        r2 = self.sess.rerecord_claim()["line"]
        self.assertEqual((r2["seq"], r2["voice"]), (2, "v2"))
        self.assertEqual(r2["new_reading"], "普通台辞不变。")
        r3 = self.sess.rerecord_claim()["line"]
        self.assertEqual(r3["seq"], 3)
        empty = self.sess.rerecord_claim()
        self.assertIsNone(empty["line"])
        self.assertEqual(empty["reason"], "NO_RERECORD_PENDING")
        row = self.sess.store.get_line(1)
        self.assertEqual(row["last_reading"], "蝉于入朝，拜见大蝉于。")
        self.assertEqual(row["rerecord_count"], 1)

    def test_preview_only_includes_changed_delivered_lines(self):
        sess, _ = claimed_session([
            ("甲", "含单于的句子"),
            ("乙", "完全无关"),
            ("甲", "再来一次单于"),
        ])
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        sess.dict_feed(pls.encode())
        sess.dict_finish()
        preview = sess.dict_preview(limit=100)
        self.assertEqual([i["seq"] for i in preview["items"]], [1, 3])
        sess.close()

    def test_unclaimed_lines_never_previewed(self):
        sess, _ = make_session(roles=["甲"], voices=["v1"])
        sess.feed(
            '<play><line role="甲">单于一</line>'
            '<line role="甲">单于二</line></play>'.encode()
        )
        sess.finish()
        sess.assign("甲", "v1")
        sess.claim()  # only seq 1 delivered; seq 2 stays pending
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        sess.dict_feed(pls.encode())
        sess.dict_finish()
        preview = sess.dict_preview()
        self.assertEqual([i["seq"] for i in preview["items"]], [1])
        first = sess.rerecord_claim()["line"]
        self.assertEqual(first["seq"], 1)
        self.assertIsNone(sess.rerecord_claim()["line"])
        sess.close()

    def test_pagination_keyset(self):
        lines = [("甲", f"第{i}句单于" if i % 2 else f"第{i}句普通")
                 for i in range(1, 21)]
        sess, _ = claimed_session(lines)
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        sess.dict_feed(pls.encode())
        sess.dict_finish()
        expected = [i for i in range(1, 21) if i % 2]
        seen, after, pages = [], 0, 0
        while True:
            pv = sess.dict_preview(after_seq=after, limit=3)
            pages += 1
            if not pv["items"]:
                break
            seen.extend(i["seq"] for i in pv["items"])
            if pv["next_after_seq"] is None:
                break
            after = pv["next_after_seq"]
        self.assertEqual(seen, expected)
        self.assertGreater(pages, 1)
        # One-shot view agrees.
        self.assertEqual(
            [i["seq"] for i in sess.dict_preview(limit=1000)["items"]],
            expected,
        )
        sess.close()

    def test_error_discards_only_current_upload(self):
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        self._upload(pls)
        self.assertEqual(self.sess.dict_state()["active_entries"], 1)
        with self.assertRaises(SessionError) as cm:
            self.sess.dict_feed(
                '<lexicon><lexeme><grapheme>x</grapheme></lexeme></lexicon>'.encode()
            )
            self.sess.dict_finish()
        self.assertEqual(cm.exception.code, "LEX_GRAMMAR_ERROR")
        state = self.sess.dict_state()
        self.assertFalse(state["uploading"])
        self.assertEqual(state["active_entries"], 1)
        self.assertEqual(state["staging_entries"], 0)
        # A fresh upload still works.
        result = self._upload(
            '<lexicon xmlns="x"><lexeme><grapheme>a</grapheme>'
            '<alias>b</alias></lexeme></lexicon>'
        )
        self.assertEqual(result["entry_count"], 1)

    def test_finish_without_upload_rejected(self):
        with self.assertRaises(SessionError) as cm:
            self.sess.dict_finish()
        self.assertEqual(cm.exception.code, "DICT_NO_UPLOAD")
        self.assertEqual(cm.exception.status, 400)

    def test_cancel_keeps_active_dictionary(self):
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        self._upload(pls)
        self.sess.dict_feed(
            '<lexicon xmlns="x"><lexeme><grapheme>zz</grapheme>'
            '<alias>qq</alias></lexeme>'.encode()
        )
        self.assertTrue(self.sess.dict_state()["uploading"])
        self.sess.dict_cancel()
        state = self.sess.dict_state()
        self.assertFalse(state["uploading"])
        self.assertEqual(state["staging_entries"], 0)
        self.assertEqual(state["active_entries"], 1)

    def test_upload_uses_old_dictionary_until_swap(self):
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        self._upload(pls)
        # Drain the re-recording queue so readings are current again.
        while self.sess.rerecord_claim()["line"] is not None:
            pass
        # Open a second, not-yet-finished upload with a different alias.
        self.sess.dict_feed(
            '<lexicon xmlns="x"><lexeme><grapheme>单于</grapheme>'
            '<alias>禅鱼</alias></lexeme>'.encode()
        )
        # Rerecord still reads the committed dictionary -> nothing pending.
        self.assertIsNone(self.sess.rerecord_claim()["line"])
        # Preview reflects the staging dictionary.
        preview = self.sess.dict_preview()
        self.assertEqual(preview["dictionary"], "staging")
        self.assertTrue(preview["items"])
        self.sess.dict_cancel()

    def test_swap_to_identity_reopens_queue(self):
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        self._upload(pls)
        while self.sess.rerecord_claim()["line"] is not None:
            pass
        identity = (
            '<lexicon xmlns="x"><lexeme><grapheme>单于</grapheme>'
            '<alias>单于</alias></lexeme></lexicon>'
        )
        self._upload(identity)
        # Stored readings contain 蝉于; the new reading is the original text.
        preview = self.sess.dict_preview()
        self.assertTrue(preview["items"])

    def test_concurrent_rerecord_each_line_once(self):
        lines = [("甲", f"第{i}句单于内容") for i in range(1, 201)]
        sess, _ = claimed_session(lines)
        pls = (
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>'
            '</lexicon>'
        )
        sess.dict_feed(pls.encode())
        sess.dict_finish()
        total = sess.dict_preview(limit=1000)["total"]
        taken = []
        lock = threading.Lock()
        barrier = threading.Barrier(16)

        def worker():
            barrier.wait()
            while True:
                line = sess.rerecord_claim()["line"]
                if line is None:
                    return
                with lock:
                    taken.append(line["seq"])

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
            self.assertFalse(t.is_alive())
        self.assertEqual(len(taken), total)
        self.assertEqual(len(set(taken)), total)
        self.assertEqual(sorted(taken), list(range(1, total + 1)))
        sess.close()


class RestartDictionaryTests(unittest.TestCase):
    def test_active_dict_survives_and_staging_is_discarded(self):
        tmp = tempfile.mkdtemp(prefix="rp-lex-restart-")
        db = Path(tmp) / "s.db"
        cfg = normalize_config({"voices": ["v1"], "roles": ["甲"]})
        s1 = Session("s", cfg, db)
        s1.feed('<play><line role="甲">单于好</line></play>'.encode())
        s1.finish()
        s1.assign("甲", "v1")
        self.assertEqual(s1.claim()["line"]["reading"], "单于好")
        s1.dict_feed(
            '<lexicon xmlns="x"><lexeme><grapheme>单于</grapheme>'
            '<alias>蝉于</alias></lexeme>'.encode()
        )  # intentionally not finished
        s1.close()

        s2 = Session("s", cfg, db)
        try:
            self.assertFalse(s2.uploading)
            self.assertEqual(s2.store.staging_count(), 0)
            self.assertEqual(s2.store.active_count(), 0)
            s2.dict_feed(
                '<lexicon xmlns="x"><lexeme><grapheme>单于</grapheme>'
                '<alias>蝉于</alias></lexeme></lexicon>'.encode()
            )
            s2.dict_finish()
        finally:
            s2.close()

        s3 = Session("s", cfg, db)
        try:
            self.assertEqual(s3.store.active_count(), 1)
            line = s3.rerecord_claim()["line"]
            self.assertEqual(line["new_reading"], "蝉于好")
            self.assertEqual(line["voice"], "v1")
            self.assertIsNone(s3.rerecord_claim()["line"])
        finally:
            s3.close()


class MemoryBoundedDictionaryTests(unittest.TestCase):
    def test_many_entries_and_lines_keep_bounded_working_set(self):
        sess, _ = make_session(roles=["甲"], voices=["v1"])
        try:
            # 6000 delivered lines spooled to SQLite.
            sess.feed(b"<play>")
            block = ""
            for i in range(6000):
                block += f'<line role="甲">句{i}单于填充内容abcdef</line>'
                if len(block) >= 4096:
                    sess.feed(block.encode())
                    block = ""
            if block:
                sess.feed(block.encode())
            sess.feed(b"</play>")
            sess.finish()
            sess.assign("甲", "v1")
            while sess.claim()["line"] is not None:
                pass

            # 3000 distinct entries, streamed in fixed chunks.  Every line
            # contains 单于, so one extra entry makes all of them change.
            head = ('<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">')
            tail = "</lexicon>"
            body = '<lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>' + "".join(
                f'<lexeme><grapheme>词{i:04d}</grapheme><alias>替{i:04d}</alias></lexeme>'
                for i in range(3000)
            )
            data = (head + body + tail).encode("utf-8")
            for i in range(0, len(data), 4096):
                sess.dict_feed(data[i:i + 4096])
            result = sess.dict_finish()
            self.assertEqual(result["entry_count"], 3001)

            # The session retains neither a line list nor a dictionary map.
            self.assertFalse(hasattr(sess, "_lines"))
            self.assertFalse(hasattr(sess, "_dict_cache"))
            # Preview and rerecord still work over the spooled data.
            preview = sess.dict_preview(after_seq=0, limit=50)
            self.assertEqual(len(preview["items"]), 50)
            self.assertEqual(preview["total"], 6000)
            first = sess.rerecord_claim()["line"]
            self.assertIsNotNone(first)
            self.assertEqual(first["new_reading"], first["text"].replace("单于", "蝉于"))
            self.assertEqual(sess.store.active_count(), 3001)
        finally:
            sess.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
