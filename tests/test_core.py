"""Core tests: streaming parser equivalence, assignment solver, session
claim semantics, locking, rejection and concurrency."""

import json
import os
import random
import resource
import sys
import tempfile
import threading
import time
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from radio_play.assignment import determined_voices, feasible
from radio_play.config import normalize_config
from radio_play.parser import PlayParseError, PlayStreamParser
from radio_play.session import Session, SessionError


def make_session(roles=None, voices=None, tmpdir=None):
    cfg = normalize_config({
        "voices": voices or ["v1", "v2", "v3", "v4"],
        "roles": roles or ["甲", "乙", "丙"],
    })
    tmpdir = tmpdir or tempfile.mkdtemp(prefix="rp-test-")
    return Session("t", cfg, Path(tmpdir) / "t.db")


SCRIPT_RICH = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<play>\n'
    '  <line role="甲">你好，世界！&amp; 欢迎 &#20013;文 &#x6587;。</line>\n'
    '  <line role="乙">a &lt; b &gt; c &quot;q&quot; &apos;x&apos;</line>\n'
    '  <line role="丙">中间&#12290;句号，以及 split 边界测试 🎉</line>\n'
    '  <line role="甲">第二句甲：tag 拆分 &lt;line&gt; 不算嵌套</line>\n'
    '</play>\n'
)


def reference_lines(xml_text):
    root = ET.fromstring(xml_text)
    assert root.tag == "play"
    return [(ln.get("role"), ln.text or "") for ln in root.findall("line")]


def feed_with_scheme(session, data: bytes, scheme: str, seed: int = 0):
    if scheme == "whole":
        session.feed(data)
    elif scheme == "bytewise":
        for b in data:
            session.feed(bytes([b]))
    elif scheme.startswith("fixed"):
        size = int(scheme.split("-")[1])
        for i in range(0, len(data), size):
            session.feed(data[i:i + size])
    elif scheme == "random" or scheme.startswith("random-"):
        rnd = random.Random(seed if seed else (hash(scheme) & 0xFFFF))
        cuts = {0, len(data)}
        for _ in range(rnd.randint(1, 12)):
            cuts.add(rnd.randrange(len(data) + 1))
        cuts = sorted(cuts)
        for i in range(len(cuts) - 1):
            session.feed(data[cuts[i]:cuts[i + 1]])
    else:
        raise AssertionError(scheme)
    session.finish()


class ParserEquivalenceTests(unittest.TestCase):
    def test_all_chunk_schemes_match_whole(self):
        expected = reference_lines(SCRIPT_RICH)
        data = SCRIPT_RICH.encode("utf-8")
        schemes = ["whole", "bytewise"] + [f"fixed-{k}" for k in range(1, 9)]
        rnd = random.Random(42)
        for trial in range(60):
            schemes.append(f"random-{trial}")
        for scheme in schemes:
            sess = make_session()
            try:
                feed_with_scheme(sess, data, scheme, seed=hash(scheme) & 0xFFFF)
                rows = sess.store.list_lines(limit=1000)
                got = [(r["role"], r["text"]) for r in rows]
                self.assertEqual(got, expected, f"scheme {scheme} mismatch")
                self.assertEqual(sess.snapshot()["status"], "finished")
            finally:
                sess.close()

    def test_every_offset_split_exhaustive_small_doc(self):
        xml = '<play><line role="甲">ab&amp;c&#65;</line><line role="乙">x</line></play>'
        data = xml.encode("utf-8")
        expected = reference_lines(xml)
        # Split into exactly two chunks at every possible boundary.
        for cut in range(1, len(data)):
            sess = make_session()
            try:
                sess.feed(data[:cut])
                sess.feed(data[cut:])
                sess.finish()
                got = [(r["role"], r["text"]) for r in sess.store.list_lines(limit=100)]
                self.assertEqual(got, expected, f"cut={cut}")
            finally:
                sess.close()

    def test_entity_and_utf8_split_inside_tokens(self):
        # Craft cuts guaranteed inside a multibyte char and an entity.
        xml = "<play><line role=\"甲\">&#20013;&#x6587;&amp;</line></play>"
        data = xml.encode("utf-8")
        # find the entity bytes and the 中 character
        idx_zhong = data.index("&#20013;".encode()) + 2  # inside digits
        idx_utf8 = data.index("中".encode()) if "中".encode() in data else None
        # The numeric entity is ASCII; also add raw multibyte via another doc
        xml2 = '<play><line role="甲">中文字</line></play>'
        d2 = xml2.encode()
        raw = "中".encode()
        at = d2.index(raw) + 1  # split the 3-byte sequence after byte 1
        for cut in [idx_zhong, at, at + 1]:
            sess = make_session()
            try:
                sess.feed(data[:cut]) if cut < len(data) else None
                if cut < len(data):
                    sess.feed(data[cut:])
                sess.finish()
                row = sess.store.list_lines(limit=1)[0]
                self.assertEqual(row["text"], "中文&")
            finally:
                sess.close()
            sess2 = make_session()
            try:
                sess2.feed(d2[:at])
                sess2.feed(d2[at:at + 1])
                sess2.feed(d2[at + 1:])
                sess2.finish()
                self.assertEqual(sess2.store.list_lines(limit=1)[0]["text"], "中文字")
            finally:
                sess2.close()

    def test_bad_xml_marks_error_but_keeps_closed_lines(self):
        xml = '<play><line role="甲">已闭合的第一句</line><line role="乙">截断'
        sess = make_session()
        try:
            sess.feed(xml.encode())
            with self.assertRaises(SessionError) as cm:
                sess.finish()
            self.assertEqual(cm.exception.code, "XML_TRUNCATED")
            self.assertEqual(sess.status, "error")
            rows = sess.store.list_lines(limit=10)
            self.assertEqual([r["seq"] for r in rows], [1])
            self.assertEqual(rows[0]["text"], "已闭合的第一句")
            # Claims still work under the error state.
            sess.assign("甲", "v1")
            res = sess.claim()
            self.assertEqual(res["line"]["seq"], 1)
            self.assertEqual(res["line"]["voice"], "v1")
            # Further ingestion is refused.
            with self.assertRaises(SessionError) as cm2:
                sess.feed(b"<x/>")
            self.assertEqual(cm2.exception.status, 409)
        finally:
            sess.close()

    def test_malformed_entity_stops_receiving(self):
        sess = make_session()
        try:
            sess.feed('<play><line role="甲">ok</line><line role="乙">'.encode())
            with self.assertRaises(SessionError) as cm:
                sess.feed(b"&bogus;</line></play>")
            self.assertEqual(cm.exception.code, "XML_PARSE_ERROR")
            self.assertEqual(sess.status, "error")
            self.assertEqual(sess.store.counts()["closed"], 1)
        finally:
            sess.close()

    def test_domain_violations_rejected(self):
        for bad, code_fragment in [
            ("<root><line role='甲'>x</line></root>", "play"),
            ("<play><p role='甲'>x</p></play>", "line"),
            ("<play><line>x</line></play>", "role"),
            ("<play><line role='甲'>x<nested/></line></play>", "嵌套"),
            ("<play>裸文本</play>", "line"),
        ]:
            sess = make_session()
            try:
                with self.assertRaises(SessionError) as cm:
                    sess.feed(bad.encode())
                    sess.finish()
                self.assertIn(code_fragment, cm.exception.message)
            finally:
                sess.close()


class SolverTests(unittest.TestCase):
    def test_no_pins_with_extra_voices_is_ambiguous(self):
        cfg = normalize_config({"voices": ["v1", "v2", "v3", "v4"],
                                "roles": ["甲", "乙", "丙"]})
        det, ok = determined_voices(
            [r["role"] for r in cfg["roles"]],
            [v["id"] for v in cfg["voices"]],
            {r["role"]: r["voices"] for r in cfg["roles"]}, {},
        )
        self.assertTrue(ok)
        self.assertTrue(all(v is None for v in det.values()))

    def test_matching_forces_last_role(self):
        roles = ["甲", "乙", "丙"]
        voices = ["v1", "v2", "v3"]
        allowed = {r: voices for r in roles}
        forced = {"甲": "v1", "乙": "v2"}
        det, ok = determined_voices(roles, voices, allowed, forced)
        self.assertTrue(ok)
        self.assertEqual(det["甲"], "v1")
        self.assertEqual(det["乙"], "v2")
        self.assertEqual(det["丙"], "v3")  # only residual voice

    def test_shared_voice_pin_infeasible(self):
        roles = ["甲", "乙"]
        voices = ["v1", "v2"]
        allowed = {r: voices for r in roles}
        self.assertFalse(feasible(roles, voices, allowed,
                                  {"甲": "v1", "乙": "v1"}))
        self.assertTrue(feasible(roles, voices, allowed,
                                {"甲": "v1", "乙": "v2"}))

    def test_subset_candidates_and_hall_style_force(self):
        # 甲 only v1; 乙 only v1/v2; 丙 only v2/v3.
        roles = ["甲", "乙", "丙"]
        voices = ["v1", "v2", "v3"]
        allowed = {"甲": ["v1"], "乙": ["v1", "v2"], "丙": ["v2", "v3"]}
        self.assertTrue(feasible(roles, voices, allowed, {}))
        det, ok = determined_voices(roles, voices, allowed, {})
        self.assertTrue(ok)
        self.assertEqual(det["甲"], "v1")  # singleton candidate
        # With 甲=v1, 乙 must take v2 (v1 gone), then 丙=v3.
        self.assertEqual(det["乙"], "v2")
        self.assertEqual(det["丙"], "v3")

    def test_pin_can_make_completion_impossible(self):
        # Two roles, two voices; pin 甲=v1 then pin 乙=v1 must be rejected
        # by the session layer (solver says infeasible).
        sess = make_session(roles=["甲", "乙"], voices=["v1", "v2"])
        try:
            sess.assign("甲", "v1")
            with self.assertRaises(SessionError) as cm:
                sess.assign("乙", "v1")
            self.assertEqual(cm.exception.code, "NO_FEASIBLE_ASSIGNMENT")
            # State unchanged: 乙 still unpinned.
            snap = sess.snapshot()
            yi = next(r for r in snap["roles"] if r["role"] == "乙")
            self.assertIsNone(yi["pin"])
            self.assertEqual(next(r for r in snap["roles"] if r["role"] == "甲")["pin"], "v1")
            # A valid distinct pin works.
            sess.assign("乙", "v2")
        finally:
            sess.close()


class ClaimSemanticsTests(unittest.TestCase):
    def _script_session(self, xml=None, **kw):
        sess = make_session(**kw)
        xml = xml or (
            '<play>'
            '<line role="甲">甲-1</line>'
            '<line role="乙">乙-1</line>'
            '<line role="甲">甲-2</line>'
            '<line role="丙">丙-1</line>'
            '</play>'
        )
        sess.feed(xml.encode())
        sess.finish()
        return sess

    def test_nothing_claimable_before_designation(self):
        sess = self._script_session()
        try:
            res = sess.claim()
            self.assertIsNone(res["line"])
            self.assertEqual(res["reason"], "NO_SETTLED_ROLE_LINE")
        finally:
            sess.close()

    def test_earliest_claimable_not_earliest_overall(self):
        # 甲 pinned -> seq1 and seq3 claimable; seq2 (乙) blocks nothing
        # because claim picks the earliest *claimable*.
        sess = self._script_session()
        try:
            sess.assign("甲", "v1")
            first = sess.claim()["line"]
            self.assertEqual((first["seq"], first["role"], first["voice"], first["text"]),
                             (1, "甲", "v1", "甲-1"))
            second = sess.claim()["line"]
            self.assertEqual((second["seq"], second["text"]), (3, "甲-2"))
            # 甲 now locked; its lines are done; 乙/丙 still ambiguous with
            # 4 voices and only one pin.
            self.assertIsNone(sess.claim()["line"])
            # Pin 乙 and 丙 explicitly -> remaining lines in seq order.
            sess.assign("乙", "v2")
            sess.assign("丙", "v3")
            third = sess.claim()["line"]
            self.assertEqual(third["seq"], 2)
            self.assertEqual(third["role"], "乙")
            fourth = sess.claim()["line"]
            self.assertEqual((fourth["seq"], fourth["role"], fourth["voice"]),
                             (4, "丙", "v3"))
            drained = sess.claim()
            self.assertIsNone(drained["line"])
            self.assertEqual(drained["reason"], "ALL_LINES_DELIVERED")
            snap = sess.snapshot()
            self.assertEqual(snap["stats"]["delivered_lines"], 4)
        finally:
            sess.close()

    def test_out_of_order_eligibility(self):
        # seq1 is role 甲 (ambiguous: with 4 voices and 2 pins, 甲 may take
        # v1 or v4); seq2 乙 and seq3 丙 are pinned/settled.  The first
        # claim must therefore return seq2, then seq3, and only later seq1
        # once 甲 is designated.
        sess = make_session(roles=["甲", "乙", "丙"],
                            voices=["v1", "v2", "v3", "v4"])
        try:
            sess.feed(
                ('<play>'
                 '<line role="甲">甲 first but still ambiguous</line>'
                 '<line role="乙">乙 settled second</line>'
                 '<line role="丙">丙 settled third</line>'
                 '</play>').encode("utf-8")
            )
            sess.finish()
            sess.assign("乙", "v2")
            sess.assign("丙", "v3")
            first = sess.claim()["line"]
            self.assertEqual((first["seq"], first["role"], first["voice"]),
                             (2, "乙", "v2"))
            second = sess.claim()["line"]
            self.assertEqual((second["seq"], second["role"], second["voice"]),
                             (3, "丙", "v3"))
            self.assertIsNone(sess.claim()["line"])  # seq1 甲 still ambiguous
            sess.assign("甲", "v1")
            third = sess.claim()["line"]
            self.assertEqual((third["seq"], third["role"], third["voice"]),
                             (1, "甲", "v1"))
            self.assertIsNone(sess.claim()["line"])
        finally:
            sess.close()

    def test_claim_freezes_matching_forced_role(self):
        # 3 roles / 3 voices: pin 甲=v1, 乙=v2 -> 丙 uniquely v3 without pin.
        sess = make_session(roles=["甲", "乙", "丙"], voices=["v1", "v2", "v3"])
        try:
            sess.feed('<play><line role="丙">丙的台词</line></play>'.encode())
            sess.finish()
            sess.assign("甲", "v1")
            sess.assign("乙", "v2")
            snap = sess.snapshot()
            bing = next(r for r in snap["roles"] if r["role"] == "丙")
            self.assertEqual(bing["determined_voice"], "v3")
            self.assertIsNone(bing["pin"])
            line = sess.claim()["line"]
            self.assertEqual((line["seq"], line["role"], line["voice"], line["text"]),
                             (1, "丙", "v3", "丙的台词"))
            # Lock materialised: director cannot move 丙 now.
            with self.assertRaises(SessionError) as cm:
                sess.assign("丙", "v1")
            self.assertEqual(cm.exception.code, "ROLE_LOCKED")
            with self.assertRaises(SessionError) as cm2:
                sess.revoke("丙")
            self.assertEqual(cm2.exception.code, "ROLE_LOCKED")
            # Re-assigning the same locked voice is idempotent.
            ok = sess.assign("丙", "v3")
            self.assertFalse(ok["changed"])
        finally:
            sess.close()

    def test_revoke_restores_ambiguity(self):
        sess = self._script_session()
        try:
            sess.assign("甲", "v1")
            self.assertEqual(sess.snapshot()["roles"][0]["determined_voice"], "v1")
            res = sess.revoke("甲")
            self.assertTrue(res["changed"])
            det, _ = determined_voices(
                list(sess.roles), sess.voice_ids,
                sess._allowed_map_locked(), sess._forced_locked())
            self.assertIsNone(det["甲"])
            self.assertIsNone(sess.claim()["line"])
        finally:
            sess.close()

    def test_concurrent_claims_each_line_once(self):
        n_lines = 240
        sess = make_session(roles=["甲", "乙"], voices=["v1", "v2"])
        try:
            parts = ["<play>"]
            for i in range(1, n_lines + 1):
                role = "甲" if i % 2 else "乙"
                parts.append(f'<line role="{role}">台词{i}</line>')
            parts.append("</play>")
            sess.feed("".join(parts).encode())
            sess.finish()
            sess.assign("甲", "v1")
            sess.assign("乙", "v2")

            delivered = []
            lock = threading.Lock()
            barrier = threading.Barrier(16)

            def worker():
                barrier.wait()
                while True:
                    res = sess.claim()
                    line = res["line"]
                    if line is None:
                        return
                    with lock:
                        delivered.append((line["seq"], line["voice"]))

            threads = [threading.Thread(target=worker) for _ in range(16)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)
                self.assertFalse(t.is_alive())

            seqs = [s for s, _ in delivered]
            self.assertEqual(sorted(seqs), list(range(1, n_lines + 1)))
            self.assertEqual(len(set(seqs)), n_lines)
            # Every delivered line used the role's frozen voice.
            for seq, voice in delivered:
                role = "甲" if seq % 2 else "乙"
                self.assertEqual(voice, {"甲": "v1", "乙": "v2"}[role])
            self.assertEqual(sess.store.counts()["delivered"], n_lines)
        finally:
            sess.close()

    def test_concurrent_assign_and_claim_serializable(self):
        n_lines = 120
        sess = make_session(roles=["甲", "乙", "丙"], voices=["v1", "v2", "v3", "v4"])
        try:
            parts = ["<play>"]
            roles_cycle = ["甲", "乙", "丙"]
            for i in range(1, n_lines + 1):
                parts.append(f'<line role="{roles_cycle[i % 3]}">L{i}</line>')
            parts.append("</play>")
            sess.feed("".join(parts).encode())
            sess.finish()
            sess.assign("甲", "v1")

            results = []
            rlock = threading.Lock()
            stop = threading.Event()

            def claimer():
                while not stop.is_set():
                    res = sess.claim()
                    if res["line"]:
                        with rlock:
                            results.append((res["line"]["seq"], res["line"]["role"],
                                             res["line"]["voice"]))

            def director():
                # Random legal-ish designations; infeasible ones must be
                # rejected without corrupting state.
                import itertools
                ops = list(itertools.product(["甲", "乙", "丙"],
                                              ["v1", "v2", "v3", "v4"]))
                rnd = random.Random(7)
                rnd.shuffle(ops)
                for role, voice in ops * 3:
                    if stop.is_set():
                        break
                    try:
                        sess.assign(role, voice)
                    except SessionError:
                        pass
                    time.sleep(0.0005)

            ct = threading.Thread(target=claimer)
            dt = threading.Thread(target=director)
            ct.start(); dt.start()
            time.sleep(2.0)
            stop.set()
            dt.join(timeout=10)
            # Claim until drained.
            deadline = time.time() + 10
            while time.time() < deadline:
                if sess.claim()["line"] is None:
                    break
            stop.set()
            ct.join(timeout=10)

            seqs = [r[0] for r in results]
            self.assertEqual(len(seqs), len(set(seqs)), "a line was delivered twice")
            # Invariant: all lines of one role share its final locked voice.
            by_role: dict[str, set[str]] = {}
            for _, role, voice in results:
                by_role.setdefault(role, set()).add(voice)
            for role, voices_used in by_role.items():
                lock_voice = sess.roles[role]["lock"]
                self.assertEqual(voices_used, {lock_voice})
        finally:
            sess.close()

    def test_reset_clears_session(self):
        sess = self._script_session()
        try:
            sess.assign("甲", "v1")
            sess.claim()
            self.assertEqual(sess.store.counts()["delivered"], 1)
            sess.reset()
            self.assertEqual(sess.store.counts(), {"closed": 0, "delivered": 0})
            self.assertEqual(sess.claim()["line"], None)
            snap = sess.snapshot()
            self.assertEqual(snap["status"], "receiving")
            self.assertIsNone(next(r for r in snap["roles"] if r["role"] == "甲")["pin"])
        finally:
            sess.close()


class RestartRecoveryTests(unittest.TestCase):
    def test_seq_and_locks_recovered_from_spool(self):
        tmp = tempfile.mkdtemp(prefix="rp-recover-")
        db = Path(tmp) / "s.db"
        cfg = normalize_config({"voices": ["v1", "v2"],
                                 "roles": ["甲", "乙"]})
        s1 = Session("s", cfg, db)
        s1.feed('<play><line role="甲">第一句</line></play>'.encode("utf-8"))
        s1.finish()
        s1.assign("甲", "v1")
        line = s1.claim()["line"]
        self.assertEqual(line["seq"], 1)
        s1.close()

        # Reopen the same spool (simulates container restart with volume).
        s2 = Session("s", cfg, db)
        try:
            self.assertEqual(s2.seq_counter, 1)
            self.assertEqual(s2.roles["甲"]["lock"], "v1")
            # The delivered line is never sent again.
            self.assertIsNone(s2.claim()["line"])
            # New lines continue numbering at seq 2 and inherit the lock,
            # so a fresh 甲 line is immediately claimable at voice v1.
            s2.feed('<play><line role="甲">重启后的第二句</line></play>'.encode())
            s2.finish()
            again = s2.claim()["line"]
            self.assertEqual((again["seq"], again["role"], again["voice"], again["text"]),
                             (2, "甲", "v1", "重启后的第二句"))
            # Lock still blocks changing the role voice.
            with self.assertRaises(SessionError) as cm:
                s2.assign("甲", "v2")
            self.assertEqual(cm.exception.code, "ROLE_LOCKED")
        finally:
            s2.close()


class MemoryBoundedTests(unittest.TestCase):
    def test_many_lines_spooled_without_growth_of_in_memory_index(self):
        n = 8000
        tmp = tempfile.mkdtemp(prefix="rp-mem-")
        sess = make_session(tmpdir=tmp)
        try:
            sess.feed(b"<play>")
            block = bytearray()
            for i in range(1, n + 1):
                line = f'<line role="甲">第{i}句台词内容，固定长度填充 abcdefghijklmnop</line>'
                block.extend(line.encode("utf-8"))
                # Feed in fixed ~4 KiB chunks to exercise chunk boundaries.
                if len(block) >= 4096:
                    sess.feed(bytes(block))
                    block.clear()
            if block:
                sess.feed(bytes(block))
            sess.feed(b"</play>")
            sess.finish()
            self.assertEqual(sess.store.counts()["closed"], n)
            # The session itself keeps no per-line payload list.
            self.assertFalse(hasattr(sess, "_lines"))
            # Claim works after the large backlog.
            sess.assign("甲", "v1")
            first = sess.claim()["line"]
            self.assertEqual(first["seq"], 1)
        finally:
            sess.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
