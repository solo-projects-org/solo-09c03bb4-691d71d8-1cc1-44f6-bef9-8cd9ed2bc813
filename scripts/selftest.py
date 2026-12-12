#!/usr/bin/env python3
"""Black-box end-to-end scenario for a running radio-play claim service.

Usage:
    python3 scripts/selftest.py [BASE_URL]

Default BASE_URL is http://127.0.0.1:8080 (the Docker Compose port).

It walks the whole product story over HTTP:
  * opening voice/role catalogue;
  * chunked (random splits) ingestion AND byte-by-byte ingestion on an
    isolated session, proving identical results;
  * claim-before-designation returns nothing;
  * director designation / rejection of impossible assignment / lock after
    a role has delivered a line;
  * earliest-claimable ordering with decoded entities/Chinese text;
  * isolated session creation and the no-solution rejection rule.

Exit code 0 means every check passed.
"""

import json
import random
import sys
import time
import urllib.error
import urllib.request

DEFAULT_BASE = "http://127.0.0.1:8080"
FAILURES = []
CHECKS = 0


def check(name, condition, detail=""):
    global CHECKS
    CHECKS += 1
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append((name, detail))


class Client:
    def __init__(self, base):
        self.base = base.rstrip("/")

    def _request(self, method, path, body=None, raw=None, expect=None):
        url = self.base + path
        data = None
        headers = {}
        if raw is not None:
            data = raw
            headers["Content-Type"] = "application/octet-stream"
        elif body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                status = resp.status
                payload = resp.read()
        except urllib.error.HTTPError as exc:
            status = exc.code
            payload = exc.read()
        parsed = json.loads(payload.decode("utf-8")) if payload else {}
        if expect is not None:
            check(f"{method} {path} -> {expect}", status == expect,
                  f"got {status}: {payload[:300]!r}")
        return status, parsed

    def get(self, path, expect=200):
        return self._request("GET", path, expect=expect)

    def post(self, path, body=None, expect=200):
        return self._request("POST", path, body=body or {}, expect=expect)

    def put(self, path, body=None, expect=200):
        return self._request("PUT", path, body=body or {}, expect=expect)

    def delete(self, path, expect=200):
        return self._request("DELETE", path, expect=expect)

    def feed_chunks(self, path, xml_text, scheme="random", seed=1234):
        data = xml_text.encode("utf-8")
        if scheme == "whole":
            chunks = [data]
        elif scheme == "byte":
            chunks = [bytes([b]) for b in data]
        else:
            rnd = random.Random(seed)
            cuts = {0, len(data)}
            pos = 0
            while pos < len(data):
                pos += rnd.randint(1, 16)
                cuts.add(min(pos, len(data)))
            cuts = sorted(cuts)
            chunks = [data[cuts[i]:cuts[i + 1]] for i in range(len(cuts) - 1)]
        for chunk in chunks:
            status, _ = self._request("POST", path + "/feed" if not path.endswith("/feed") else path,
                                       raw=chunk)
            if status != 200:
                raise RuntimeError(f"feed chunk failed: {status}")
        self.post(path + "/finish" if not path.endswith("/finish") else path)


SCRIPT = """<?xml version="1.0" encoding="UTF-8"?>
<play>
  <line role="甲">甲：今天试音的人真多，&amp; 热闹。</line>
  <line role="乙">乙：导演，我的音色确定了吗？&#20013;</line>
  <line role="甲">甲：我先来一句，你好。</line>
  <line role="丙">丙：那我先等通知。</line>
  <line role="乙">乙：好的，没问题。</line>
</play>
"""

EXPECTED_AFTER_JIA = [
    (1, "甲", "v1", "甲：今天试音的人真多，& 热闹。"),
    (3, "甲", "v1", "甲：我先来一句，你好。"),
]
EXPECTED_REST = [
    (2, "乙", "v2", "乙：导演，我的音色确定了吗？中"),
    (4, "丙", "v3", "丙：那我先等通知。"),
    (5, "乙", "v2", "乙：好的，没问题。"),
]


def drain_claims(cli, path_claim, max_n=20):
    out = []
    for _ in range(max_n):
        _, res = cli.get(path_claim)
        line = res.get("line")
        if line is None:
            return out, res
        out.append((line["seq"], line["role"], line["voice"], line["text"]))
    raise RuntimeError("claim did not drain")


def run_main_scenario(cli):
    print("\n== 默认会话：随机分块接收 + 完整领稿流程 ==")
    cli.post("/api/reset")
    _, root = cli.get("/")
    opening = root["session"]
    check("开场给出音色目录", [v["id"] for v in opening["voices"]] == ["v1", "v2", "v3", "v4"])
    check("开场给出各角色可选音色",
          opening["role_voices"].get("甲") == ["v1", "v2", "v3", "v4"]
          and set(opening["role_voices"]) == {"甲", "乙", "丙"})

    cli.feed_chunks("/api", SCRIPT, scheme="random", seed=20261212)
    _, state = cli.get("/api/state")
    check("随机分块后闭合 5 句", state["stats"]["closed_lines"] == 5,
          str(state["stats"]))
    check("收尾状态 finished", state["status"] == "finished", state.get("error"))

    _, res = cli.get("/api/claim")
    check("未指定音色时无可领句", res["line"] is None
          and res["reason"] == "NO_SETTLED_ROLE_LINE", str(res)[:200])

    cli.post("/api/assign", {"role": "甲", "voice": "v1"})
    got, tail = drain_claims(cli, "/api/claim")
    check("甲确定后按序领出 seq1/seq3 且实体已解码", got == EXPECTED_AFTER_JIA,
          f"got={got}")
    check("甲领过稿后再次领取为空", tail["line"] is None)

    status, err = cli.post("/api/assign", {"role": "甲", "voice": "v2"}, expect=409)
    check("已领稿角色换音色被拒 ROLE_LOCKED",
          err["error"]["code"] == "ROLE_LOCKED", str(err)[:200])
    status, err = cli.post("/api/revoke", {"role": "甲"}, expect=409)
    check("已领稿角色撤销指定被拒 ROLE_LOCKED",
          err["error"]["code"] == "ROLE_LOCKED", str(err)[:200])

    cli.post("/api/assign", {"role": "乙", "voice": "v2"})
    cli.post("/api/assign", {"role": "丙", "voice": "v3"})
    got, tail = drain_claims(cli, "/api/claim")
    check("其余句按最靠前可领顺序返回（2,4,5）", got == EXPECTED_REST, f"got={got}")
    check("全部领完后为空", tail["line"] is None)
    _, state = cli.get("/api/state")
    check("统计：已领 5 / 共 5", state["stats"]["delivered_lines"] == 5
          and state["stats"]["closed_lines"] == 5)


def run_bytewise_equivalence(cli):
    print("\n== 隔离会话：逐字节发送，结果与整块一致 ==")
    _, created = cli.post("/api/sessions", {
        "voices": ["v1", "v2", "v3", "v4"],
        "roles": ["甲", "乙", "丙"],
    }, expect=201)
    sid = created["session"]["session_id"]
    base = f"/api/sessions/{sid}"
    cli.feed_chunks(base, SCRIPT, scheme="byte")
    _, state = cli.get(base + "/state")
    check("逐字节发送闭合 5 句", state["stats"]["closed_lines"] == 5)
    cli.post(base + "/assign", {"role": "甲", "voice": "v1"})
    got_jia, _ = drain_claims(cli, base + "/claim")
    cli.post(base + "/assign", {"role": "乙", "voice": "v2"})
    cli.post(base + "/assign", {"role": "丙", "voice": "v3"})
    got_rest, _ = drain_claims(cli, base + "/claim")
    check("逐字节结果与随机分块/整块语义完全一致",
          got_jia == EXPECTED_AFTER_JIA and got_rest == EXPECTED_REST,
          f"{got_jia} | {got_rest}")


def run_feasibility_session(cli):
    print("\n== 配法无解时拒绝并保持原状 ==")
    _, created = cli.post("/api/sessions", {
        "voices": ["w1", "w2"],
        "roles": [{"role": "A", "voices": ["w1", "w2"]},
                  {"role": "B", "voices": ["w1", "w2"]}],
    }, expect=201)
    sid = created["session"]["session_id"]
    base = f"/api/sessions/{sid}"
    cli.post(base + "/assign", {"role": "A", "voice": "w1"})
    status, err = cli.post(base + "/assign", {"role": "B", "voice": "w1"}, expect=409)
    check("两个角色共用同一音色被拒", err["error"]["code"] == "NO_FEASIBLE_ASSIGNMENT",
          str(err)[:200])
    _, state = cli.get(base + "/state")
    b = next(r for r in state["roles"] if r["role"] == "B")
    check("被拒后 B 仍无指定（原状保持）", b["pin"] is None)
    cli.post(base + "/assign", {"role": "B", "voice": "w2"})
    check("改为不冲突音色后成功", True)

    # Truncation on this session must surface XML_TRUNCATED while closed
    # lines remain claimable.
    cli._request("POST", base + "/feed",
                 raw='<play><line role="A">幸存句</line><line role="B">断'.encode())
    _, err = cli.post(base + "/finish", {}, expect=400)
    check("收尾截断报错 XML_TRUNCATED", err["error"]["code"] == "XML_TRUNCATED",
          str(err)[:200])
    # A was already pinned w1 and locked? Not yet claimed; pin remains.
    _, res = cli.get(base + "/claim")
    line = res.get("line")
    check("出错后已闭合台词仍可按规则领取",
          line is not None and line["text"] == "幸存句" and line["voice"] == "w1",
          str(res)[:200])


def wait_for_health(base, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base.rstrip("/") + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.5)
    return False


def main(argv):
    base = argv[1] if len(argv) > 1 else DEFAULT_BASE
    print(f"Self-test target: {base}")
    if not wait_for_health(base):
        print("服务未就绪：/healthz 不可达")
        return 2
    cli = Client(base)
    run_main_scenario(cli)
    run_bytewise_equivalence(cli)
    run_feasibility_session(cli)
    print(f"\n==== {CHECKS - len(FAILURES)}/{CHECKS} checks passed ====")
    if FAILURES:
        for name, detail in FAILURES:
            print(f"FAILED: {name} {detail}")
        return 1
    print("ALL SELF-TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
