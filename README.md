# 广播剧流式领稿 API（radio-play-claim）

广播剧导演仍在试音，语音合成端希望**先领取音色已经确定的台词**。
本服务接收模型分块输出的 UTF-8 XML 剧本，维护「角色 ↔ 音色」的一一配法，
在导演随时指定/撤销的过程中，只把**已闭合且该角色音色在所有可行配法中都唯一**
的台词按原序号顺序发给合成端；并发操作等价于串行，每句只发一次。

此外，服务按会话维护一本**发音词典**：导演可分块上传 UTF-8 PLS XML
（如把「单于」改读「蝉于」），上传中即可分页预览受影响的已领句，收尾成功后
整本替换词典，合成端再通过补录接口按序号逐句领走带新朗读稿的台词。

纯 Python 标准库实现（`http.server` + `xml.parsers.expat` + `sqlite3`），
无第三方依赖，可用 Docker Compose 一键启动。

---

## 1. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| 分块接收 UTF-8 XML，`<play>` 下 `<line role="甲">台词</line>` | `radio_play/parser.py` 基于 expat 的增量解析，字节块任意切分（含多字节 UTF-8、标签名、属性、实体跨块） |
| 开场给出各角色可选音色，每人一种、不能共用 | `GET /api/state`（别名 `/api/opening`、`/api/voices`）返回 `voices` 目录与 `role_voices`；配法是角色到音色的**覆盖全部角色的单射匹配** |
| 导演随时指定/撤销；无解拒绝并保持原状 | `POST /api/assign`、`POST /api/revoke`；每次指定后用二分图匹配校验全局可行性，失败返回 `409 NO_FEASIBLE_ASSIGNMENT` 并回滚 |
| 合成端随时领稿 | `GET/POST /api/claim`，非阻塞返回一句；支持 `?wait=` 长轮询 |
| 只领已闭合且音色在所有可行配法中相同的台词 | 每条角色的候选音色通过「逐边强制 + 可行性匹配」求其在全部可行配法中的可能集合；恰有一个才视为已定 |
| 每次取最靠前的可领句，返回原序号、角色、音色、解码台词 | 台词按文档顺序编号 `seq`；领取时 `ORDER BY seq` 取最早满足条件者；expat 已解码 XML 实体与 UTF-8 |
| 领过台词的角色不能再换音色 | 领取瞬间把该角色当前确定音色固化为不可变 `lock`；此后 assign/revoke 一律 `409 ROLE_LOCKED` |
| 并发改配与领取等效串行、每句只发一次 | 每个会话一把条件锁，所有状态迁移在锁内完成；领取用 `UPDATE ... WHERE delivered=0` 条件更新 + rowcount 校验 |
| 逐字节/拆开标签实体与整块一致 | 增量解析等价性由 28 个单测 + 57 项黑盒自检覆盖（逐字节、每一切点、随机切分对比 `ElementTree` 整块结果） |
| XML 出错或收尾截断即报错停收；已闭合台词仍可领取 | 解析错误置会话 `error` 状态，后续喂入返回 409；已闭合行落库，claim 不受影响 |
| 块长/句长固定时内存不随积压句数增长 | 闭合台词写入 SQLite 磁盘队列（页缓存限 2 MiB），解析器只保留当前句；10 万句压测 RSS 稳定在 ~25 MiB（2 万→10 万句增长 0.1 MiB） |
| 按会话维护发音词典，初始为空，分块上传 UTF-8 PLS XML | `POST /api/dict/feed`（expat 增量解析，字节块任意切分）+ `POST /api/dict/finish`；活动/暂存两套词典落 SQLite，每会话独立 |
| 每个 lexeme 一对非空 grapheme/alias，同词取最后一条 | PLS 语法校验（缺元素、空值、嵌套、裸文本一律 400）；暂存表按 grapheme 主键 upsert |
| 别名替换原词；重叠起点靠前优先、同起点最长优先、别名不再替换 | `radio_play/lexicon.py::apply_reading`，单句按位置建最长匹配表 |
| 每闭合一个 lexeme 即可分页预览补录清单 | 上传中按**暂存**词典实时预览；只列读稿有变的已领句，给 seq 与新旧读稿，keyset 分页 |
| 上传期间仍按旧词典领稿/补录；收尾成功才整本替换 | claim/rerecord 只读**活动**词典；`dict/finish` 在单事务内整表替换并重建补录队列，出错/截断只丢弃本次上传 |
| 补录每次领走序号最小的待补句，返回 seq、原音色、新读稿 | `POST /api/rerecord/claim` 走持久化 `rerecord_queue`（SQLite 主键表），按 seq 弹出 |
| 逐字节/任意切分与整块一致；内存不随句数或词条数增长 | 3000 词条 + 6000 句压测：上传 0.04s、预览 0.02s、补录取空 6s，RSS 全流程 ~25 MiB 持平 |
| Docker Compose 启动 | 根目录 `Dockerfile` + `docker-compose.yml`，健康检查内置 |

---

## 2. 快速开始

### 方式 A：Docker Compose（推荐）

```bash
docker compose up --build -d
docker compose ps            # 健康状态
curl http://127.0.0.1:8080/healthz
```

服务监听容器内 `8080`，宿主机映射 `${PORT:-8080}`（可 `PORT=9000 docker compose up`）。
SQLite 队列位于命名卷 `radio-data:/app/data`。

### 方式 B：本地直接运行（Python 3.11+，仅标准库）

```bash
python3 run.py                         # 监听 0.0.0.0:8080
# 或
python3 -m radio_play.server --port 8080 --spool-dir ./data
```

### 自定义角色与音色

编辑 `config.json`（Compose 已把它复制进镜像并通过 `RADIO_CONFIG` 指向），
或挂载自己的配置并设置 `RADIO_CONFIG=/path/config.json`；
也可用环境变量 `RADIO_VOICES=v1,v2,v3`、`RADIO_ROLES=甲,乙` 快速覆盖。

```json
{
  "voices": [
    { "id": "v1", "label": "音色 A（清亮女声）" },
    { "id": "v2", "label": "音色 B（沉稳男声）" }
  ],
  "roles": [
    { "role": "甲", "voices": ["v1", "v2"] },
    { "role": "乙", "voices": ["v1", "v2"] }
  ]
}
```

- `voices[].id` 是 API 中使用的稳定标识；`label` 仅用于展示。
- 角色可省略 `voices`，表示可选全部音色。
- 配置在启动/建会话时即校验「存在一一配法」，否则启动失败或建会话返回 `400 INVALID_CONFIG`。
- 剧本中出现配置外的新角色时，会自动注册并允许使用全部音色（角色表是固定演员表的补充）。

---

## 3. API 契约

所有响应均为 `application/json; charset=utf-8`。错误体形如
`{"error": {"code": "...", "message": "...", ...}}`。

不带会话前缀的路由操作**默认会话 `default`**；同样的动作都可加前缀
`/api/sessions/<sid>` 操作隔离会话（`POST /api/sessions` 可建会话，body 为可选配置）。

### 3.1 开场状态

```
GET /api/state            # 别名：/api/opening  /api/voices  /api/roles
```

返回（节选）：

```json
{
  "session_id": "default",
  "status": "receiving",          // receiving | finished | error
  "error": null,
  "feasible": true,
  "voices": [{"id": "v1", "label": "音色 A（清亮女声）"}, "..."],
  "role_voices": {"甲": ["v1", "v2", "v3", "v4"], "乙": ["..."], "丙": ["..."]},
  "roles": [
    {
      "role": "甲",
      "candidate_voices": ["v1", "v2", "v3", "v4"],
      "pin": null,                // 导演当前指定
      "locked_voice": null,       // 领稿后固化的音色（不可改）
      "determined_voice": null,   // 所有可行配法中唯一的音色；null=仍未定
      "settled": false,
      "line_count": 12,
      "delivered_count": 3,
      "pending_count": 9
    }
  ],
  "stats": {"received_bytes": 1234, "closed_lines": 40,
            "delivered_lines": 7, "pending_lines": 33, "claimable_pending": 0}
}
```

`GET /` 返回端点目录 + 默认会话快照，便于自动发现。

### 3.2 流式送入剧本

两种等价方式：

**分块追加（推荐，模型侧每产出一块就 POST 一次）：**

```
POST /api/feed
Content-Type: application/octet-stream
Body: <本块的原始 UTF-8 字节>      # 一块可以是 1 个字节，也可以切断标签/实体
```

每块在服务端立即增量解析；响应为最新会话快照。块边界无任何要求。

**单请求流式上传（服务端边读边解析，读完自动收尾）：**

```
POST /api/script
Content-Type: application/xml
Body: 整段 XML（支持 Content-Length 或 Transfer-Encoding: chunked）
```

**显式收尾：**

```
POST /api/finish
```

收尾时 expat flush 并校验：缺少 `</play>`、`<line>` 未闭合、标签不匹配等
截断/XML 错误返回 `400`（`code=XML_TRUNCATED` 或 `XML_PARSE_ERROR`），
会话进入 `error` 并停止收数（之后 feed/finish 返回 `409`）；
**此前已闭合的台词保留，仍可正常领取**。

### 3.3 导演指定 / 撤销

```
POST /api/assign
{"role": "甲", "voice": "v1"}
```

- 成功 `200`：`{"ok": true, "role": "甲", "voice": "v1", "changed": true, "locked": false, "session": {...}}`
- 未知角色会自动登记；未知音色 `404 UNKNOWN_VOICE`；角色候选不含该音色 `422 VOICE_NOT_ALLOWED`
- 指定后不存在可行配法（例如把两个角色指到同一音色、或使剩余角色无法匹配）：
  `409 NO_FEASIBLE_ASSIGNMENT`，**本次指定回滚，状态不变**
- 角色已有台词被领过：`409 ROLE_LOCKED`（指定别的音色或撤销均被拒；重复指定同一锁定音色幂等成功）

```
POST /api/revoke
{"role": "甲"}
```

撤销导演指定；已领稿角色返回 `409 ROLE_LOCKED`；角色无指定时幂等返回 `changed:false`。

REST 别名：`PUT /api/roles/<role>/voice`（body `{"voice":"v1"}`）、
`DELETE /api/roles/<role>/voice`；会话级路径为
`/api/sessions/<sid>/roles/<role>/voice`。

### 3.4 合成端领稿

```
GET  /api/claim?wait=0          # wait>0 时长轮询，最多 30 秒，有可领句立即返回
POST /api/claim                 # body 可选 {"wait": 0}
```

有可领句时（每次最多一句，取序号最小者）：

```json
{
  "ok": true,
  "line": {
    "seq": 1, "original_seq": 1, "index": 1,
    "role": "甲",
    "voice": "v1", "voice_id": "v1", "voice_label": "音色 A（清亮女声）",
    "text": "甲：今天试音的人真多，& 热闹。"
  }
}
```

`text` 是**解码后的台词**（`&amp;`→`&`、`&#20013;`→`中` 等）。

暂无可领句时 HTTP `200`：

```json
{"ok": true, "line": null, "reason": "NO_SETTLED_ROLE_LINE", "session": {...}}
```

`reason` 取值：`NO_CLOSED_LINE`（还没有闭合句）、
`NO_SETTLED_ROLE_LINE`（有闭合句但相关角色音色尚未在所有配法中确定）、
`ALL_LINES_DELIVERED`（全部领完）、`NO_FEASIBLE_ASSIGNMENT`（当前配法无解）。

领稿的原子性：在会话锁内计算确定性 → 选最早可领行 →
`UPDATE lines SET delivered=1 ... WHERE seq=? AND delivered=0`，
rowcount 必须为 1；随后把该角色音色固化为锁。并发领取不会重复发送。

### 3.5 发音词典与补录（PLS）

导演要把「单于」改读「蝉于」，但不想手工翻找要补录的台词。服务按会话维护一本
发音词典：**初始为空**，以分块 UTF-8 PLS XML 上传，收尾成功后整本替换。

**词典结构（PLS 子集）：**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<lexicon version="1.0"
         xmlns="http://www.w3.org/2005/01/pronunciation-lexicon"
         xml:lang="zh-CN">
  <lexeme>
    <grapheme>单于</grapheme>
    <alias>蝉于</alias>
  </lexeme>
</lexicon>
```

- 根元素必须是 `lexicon`（容忍命名空间前缀，如 `pls:lexicon`）；其下只能有
  `lexeme`；每个 `lexeme` 必须且只能含一对**非空** `grapheme` 与 `alias`，
  更深的嵌套、重复子元素、裸文本均报 `400 LEX_GRAMMAR_ERROR`。
- 同一个 `grapheme` 出现多次时，**最后一条生效**（暂存表按 grapheme 主键 upsert）。
- 替换规则：用别名整体替换原词；多个匹配重叠时**起点靠前的优先**，同一取点
  **最长的优先**；别名产出的文本不再参与后续替换。

**分块上传（块边界任意，可逐字节）：**

```
POST /api/dict/feed          # body 即一个 UTF-8 XML 字节块（同 /api/feed 的分块语义）
POST /api/dict/finish        # 收尾：解析通过才整本替换活动词典
POST /api/dict/cancel        # 可选：丢弃本次上传，活动词典不变
GET  /api/dict/state         # 活动/暂存词条数、上传进度、待补句数
```

- 首个 `dict/feed` 自动开启一次新上传并清空上次残留的暂存数据；每个 `</lexeme>`
  闭合即落 SQLite 暂存表，立即可用于预览。
- **上传期间一切领取仍按旧的活动词典进行**（包括 `/api/claim` 与补录）；预览随
  暂存词条实时更新。
- `dict/finish` 成功时在**单事务**内清空旧活动词典并拷入暂存词典（整本替换、
  对外只有旧/新两个可见状态），随后重建补录队列；XML 错误或截断返回
  `400 LEX_PARSE_ERROR / LEX_TRUNCATED`，**只丢弃本次上传**，活动词典不变。
- 没有进行中的上传就 `finish` 返回 `400 DICT_NO_UPLOAD`；进程重启会清掉未收尾
  的暂存数据，活动词典与补录队列保留（队列在启动时按活动词典自动对账重建）。

**分页预览补录清单：**

```
GET /api/dict/preview?after_seq=0&limit=100     # 别名：/api/dict/changes
```

只列**已领取且新读稿与旧读稿不同**的句子（未领句永远不出现）。旧读稿以该句
**最近一次领取（含补录）**时记录的读稿为准；上传中 `dictionary="staging"`，
收尾后为 `"active"`。响应：

```json
{
  "dictionary": "active",
  "after_seq": 0, "limit": 100,
  "next_after_seq": 7,          // 下一页游标；无更多时为 null
  "has_more": true, "total": 13,
  "items": [
    {
      "seq": 3,
      "old_reading": "单于入朝，拜见大单于。",
      "new_reading": "蝉于入朝，拜见大蝉于。",
      "text": "单于入朝，拜见大单于。",
      "role": "甲"
    }
  ]
}
```

**补录领取：**

```
POST /api/rerecord/claim        # 别名 /api/rerecord（也支持 GET、?wait= 长轮询）
```

每次领走**序号最小**的待补句，返回 `seq`、**原音色** `voice`、旧读稿与新读稿：

```json
{
  "ok": true,
  "line": {
    "seq": 3, "role": "甲", "voice": "v1",
    "text": "单于入朝，拜见大单于。",
    "old_reading": "单于入朝，拜见大单于。",
    "new_reading": "蝉于入朝，拜见大蝉于。",
    "reading": "蝉于入朝，拜见大蝉于。"
  }
}
```

领取后该句的「最近读稿」更新为新读稿并移出补录队列；只有**下一次词典替换**再次
改变其读稿时才会重新入队。队列取空返回
`{"line": null, "reason": "NO_RERECORD_PENDING"}`。

> `/api/claim` 的原有契约不变，仍返回解码原文 `text`；在有词典时额外附带
> `reading`（等同 `reading_text` / `spoken_text`）作为该句的朗读稿，词典为空时
> 与 `text` 完全相同。

### 3.6 观察与维护

```
GET  /api/lines?status=all|pending|delivered&after_seq=0&limit=100
GET  /api/lines/<seq>
POST /api/reset                 # 清空默认会话的台词/指定/锁/错误，恢复 receiving
GET  /api/sessions              # 列出隔离会话
POST /api/sessions              # 建隔离会话，body 可选 {"voices": [...], "roles": [...]}
GET  /api/sessions/<sid>/state
GET  /healthz
```

---

## 4. 音色确定性是怎么算的

设角色集合 `R`、音色目录 `V`，每个角色有候选集 `A_r ⊆ V`；
当前硬约束 `F` = 导演 `pin` 与领稿固化 `lock` 的并集（lock 优先）。

1. **可行性**：强制边先占位（校验候选合法、强制音色不重复），
   剩余角色与剩余音色做二分图增广匹配（Kuhn），覆盖全部角色即有解。
2. **某角色的可能音色集**：对 `A_r` 中每个音色 `v`，临时加入 `r→v` 再做可行性判定；
   可行的 `v` 构成该角色在**所有可行配法**中可能使用的音色集合。
3. 集合恰有一个元素 `v` ⇒ 该角色音色已定 ⇒ 其所有未领闭合句进入可领集合；
   否则继续等待导演指定（或等待匹配约束自然收窄，例如 3 角色 3 音色、
   甲=v1、乙=v2 时丙被唯一逼到 v3）。
4. 一旦该角色的某句被领取，把当时的确定音色写入 `lock`，
   等价于新增一条不可撤销硬约束——这正是「领过台词的角色不能再换音色」，
   也保证已录音色不会因后续改配而漂移。

典型节奏（默认配置 甲乙丙 + v1..v4）：初始无人确定；导演 `甲→v1` 后
甲的句子可领（哪怕序号不是 1 的句子夹在中间，仍按「最靠前的可领句」返回）；
若角色数等于音色数且其余角色被 pin 满，未指定角色也会被匹配唯一逼定。

---

## 5. 流式与内存设计

- 解析器是 expat 的增量包装：`Parse(chunk, False)` 可接受任意字节切分，
  多字节 UTF-8、跨块标签名/属性/实体引用均由 expat 内部缓冲正确拼接；
  收尾 `Parse(b"", True)` 暴露截断。解析器不构建文档树，
  单句文本只在 `_ActiveLine.parts` 中累积（上限即「最长句长」）。
- 每条 `</line>` 闭合后立即把 `(seq, role, text)` 写入 SQLite
  （`data/<session>.db`，WAL、2 MiB 缓存），内存中不保留台词列表；
  领取只做单行/索引点查。因此在块长与最长句长固定时，进程内存与积压句数无关。
- 发音词典同样落盘：活动词典 `dict_active`、上传暂存 `dict_staging`、补录队列
  `rerecord_queue` 均为 SQLite 表。增量 PLS 解析器只保留当前 lexeme；暂存写入
  按固定 256 条批量提交，队列按固定 512 行分页重建，因此内存也不随词条数或
  待补句数增长。补录领取是队列表的索引弹出（最低 seq），不再扫描全部台词。
- HTTP 层以 64 KiB 循环读取请求体，支持 `Content-Length` 与
  `Transfer-Encoding: chunked`；`/api/script` 边收边解析，不缓存整段剧本。
- 压测：`scripts/memory_check.py 100000`（固定 8 KiB 块、约 90 字节/句）：
  2 万句时 VmRSS 25.1 MiB，10 万句时 25.2 MiB，增长 0.1 MiB；词典阶段
  （千级词条 + 全量补录队列）RSS 增长约 1 MiB，结论 PASS。

---

## 6. 并发模型

- 每个 `Session` 持有一个 `threading.Condition`（底层可重入锁）；
  所有 feed/finish/assign/revoke/claim/reset 与快照都在该锁内完成，
  因此「并发改配 + 领取」与任意串行交错等价（linearizable）。
- HTTP 服务为 `ThreadingHTTPServer`（每连接一线程，daemon）。
- 跨进程的额外保护由 SQLite 条件更新承担；当前单服务进程模型下锁已足够。
- 解析回调在持锁状态下触发，不会出现「行已闭合但状态未更新」的窗口。

---

## 7. 测试与自检

```bash
# 单元/集成测试（57 个，含解析等价性、求解器、顺序/锁定/并发、重启恢复、
# PLS 词典分块/预览/补录/有界内存、HTTP）
python3 -m unittest discover -s tests -p "test_*.py" -v

# 先启动服务（8080），再跑 92 项黑盒场景自检（含完整发音词典/补录流程）
python3 run.py &
python3 scripts/selftest.py http://127.0.0.1:8080

# 内存有界性压测（会自行在 18091 端口拉起临时服务；含词典阶段 RSS 采样）
python3 scripts/memory_check.py 100000
```

`tests/test_core.py` 的解析等价性把同一剧本按整块、逐字节、
固定 1..8 字节块、60 组随机切点喂入，与 `xml.etree.ElementTree` 整块解析结果逐句比对；
`tests/test_dictionary.py` 对同一 PLS 文档做逐字节、每一切点与 40 组随机切分的
等价性校验，并覆盖同词末条优先、别名不二次替换、重叠规则、补录分页/并发/重启恢复；
`tests/test_http.py` 用真实 HTTP 覆盖逐字节 POST、chunked 上传、
409/400 错误路径、会话隔离与长轮询。

---

## 8. 手工 curl 走查

```bash
BASE=http://127.0.0.1:8080

# 1) 开场：角色与可选音色
curl -s $BASE/api/state | python3 -m json.tool | less

# 2) 分块喂剧本（这里用整块；实际可把文件切成任意小块逐块 POST /api/feed）
curl -s -X POST $BASE/api/feed --data-binary @script.xml -H 'Content-Type: application/xml'
curl -s -X POST $BASE/api/finish

# 3) 未定音色，领不到
curl -s $BASE/api/claim

# 4) 导演指定
curl -s -X POST $BASE/api/assign -H 'Content-Type: application/json' \
  -d '{"role":"甲","voice":"v1"}'

# 5) 领取（每次一句）
curl -s $BASE/api/claim

# 6) 制造无解：把乙也指到 v1 -> 409 且状态不变
curl -s -i -X POST $BASE/api/assign -H 'Content-Type: application/json' \
  -d '{"role":"乙","voice":"v1"}'

# 7) 已领稿的甲不能换音色
curl -s -X POST $BASE/api/assign -H 'Content-Type: application/json' \
  -d '{"role":"甲","voice":"v2"}'

# 8) 发音词典：把「单于」改读「蝉于」（分块上传，这里整块示例）
cat > dict.pls <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon" xml:lang="zh-CN">
  <lexeme><grapheme>单于</grapheme><alias>蝉于</alias></lexeme>
</lexicon>
XML
# 也可切成任意小块逐块 POST（每块一个请求，块边界无要求）
curl -s -X POST $BASE/api/dict/feed --data-binary @dict.pls \
  -H 'Content-Type: application/octet-stream'
curl -s $BASE/api/dict/preview            # 收尾前：按暂存词典预览补录清单
curl -s -X POST $BASE/api/dict/finish     # 成功才整本替换

# 9) 补录：每次领走序号最小的待补句，带原音色与新读稿
curl -s -X POST $BASE/api/rerecord/claim
curl -s "$BASE/api/dict/preview?after_seq=0&limit=100"
```

## 9. 目录结构

```
.
├── Dockerfile              # python:3.11-slim，无 pip 依赖，内置 healthcheck
├── docker-compose.yml      # 8080 端口 + radio-data 卷 + 健康检查
├── config.json             # 默认演员表/音色（可挂载覆盖）
├── run.py                  # 本地启动入口
├── radio_play/
│   ├── config.py           # 配置加载/归一化/开场可行性校验
│   ├── assignment.py       # 二分图匹配 + 全可行配法确定性判定
│   ├── parser.py            # 增量 UTF-8/XML 解析与剧本语法校验
│   ├── lexicon.py           # 增量 PLS 词典解析 + 别名替换/重叠规则引擎
│   ├── store.py            # SQLite 磁盘队列、活动/暂存词典、补录队列（有界内存）
│   ├── session.py          # 会话状态机、串行锁、领取/锁定/词典/补录语义
│   └── server.py           # stdlib HTTP 路由与请求体分块读取
├── tests/
│   ├── test_core.py         # 剧本解析/求解器/领稿/并发/重启（28 个）
│   ├── test_dictionary.py   # PLS 解析/替换引擎/词典工作流/补录/内存（29 个）
│   └── test_http.py         # 真实 HTTP 端到端
└── scripts/
    ├── selftest.py         # 92 项黑盒场景自检（含发音词典全流程）
    └── memory_check.py     # 大积压 + 大词典的内存增长压测
```
