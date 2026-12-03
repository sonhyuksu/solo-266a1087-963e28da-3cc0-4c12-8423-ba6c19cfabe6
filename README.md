# 归档区间恢复服务（Archive Range Recovery）

只按 **偏移 + 长度** 读取归档对象的一段字节；底层条带采用
**两份等长数据片 `a`/`b` + 一份 XOR 校验片 `p`**（`p = a XOR b`），
每个整片的 SHA-256 记录在清单（manifest）中。所需数据片超时或摘要校验
失败时，用同条带另外两片 XOR 还原并再次核对摘要；只有整段涉及的所有条带
都通过校验才返回原始字节，否则返回 `502 stripe_blocked` 并列出受阻条带及
每片的诊断信息。

另有 **分片修复 API**：值班员指定条带与片号（`a`/`b`/`p` 都可），从同行
另两片按清单校验并 XOR 重建，再原子写回源盘，真正恢复盘上冗余；并发修复
同一片只有一个请求会替换原片；盘上原片已符合清单则报无需修复。区间读不受
修复影响、可以照常补片，且绝不会读到写了一半的片。

`docker compose` 同时启动：

* `api`：FastAPI 区间取数服务（默认 `http://localhost:8000`，交互文档 `/docs`）；
* `shard-source`：本地 HTTP 分片源，内置可编程的**超时 / 损坏 / 500 / 延迟**
  故障注入（默认 `http://localhost:8081`），首次启动自动生成确定性演示数据。

## 1. 数据布局与清单

演示对象 `demo-archive-001`：`object_size = 180000` 字节，
`stripe_data_bytes = 65536`（每条带承载 64 KiB 原文），
`slice_bytes = 32768`（`a`/`b`/`p` 各 32 KiB），共 **3 条带**。
最后一条带原文不足 64 KiB 时用 `0x00` 补齐到等长三片，清单中的
`object_size` 保证 API 不会返回填充字节。

磁盘布局（由 `shard_source/seed.py` 确定性生成，固定随机种子，可重复）：

```
data/objects/demo-archive-001/
├── object.bin                     # 原始对象（仅用于比对/演示，不由分片源提供）
├── manifest.json                   # 几何参数 + 每片 SHA-256 + 整对象 SHA-256
└── stripes/
    ├── 0/{a,b,p}.bin
    ├── 1/{a,b,p}.bin
    └── 2/{a,b,p}.bin
```

清单关键字段：

```json
{
  "version": 1,
  "encoding": "xor-2data+1parity",
  "object_id": "demo-archive-001",
  "object_size": 180000,
  "object_sha256": "e53a8e5e…",
  "stripe_data_bytes": 65536,
  "slice_bytes": 32768,
  "stripe_count": 3,
  "stripes": [
    {"stripe": 0, "slices": {"a": {"sha256": "…"}, "b": {"sha256": "…"}, "p": {"sha256": "…"}}}
  ]
}
```

条带 `s` 覆盖对象区间 `[s*65536, min((s+1)*65536, object_size))`；
片 `a` 对应该条带前 32768 字节，片 `b` 对应后 32768 字节。

## 2. API

### `GET /api/v1/objects/{object_id}/range?offset=<n>&length=<n>`

返回 `application/octet-stream`，内容为对象的原始字节
（`[offset, min(offset+length, object_size))`）。

响应头：

| 头 | 含义 |
| --- | --- |
| `Content-Length` / `X-Length` | 实际返回字节数（请求超出对象末尾时会截断，并加 `X-Range-Clamped: true`） |
| `X-Stripes-Accessed` | 本次区间实际访问的条带号，如 `0,1` |
| `X-Recovered-Stripes` | 发生过 XOR 还原的条带号；无则 `none` |
| `X-Verification` | `sha256-slice-manifest`，每片均按清单核对 |
| `X-Object-Id` / `X-Offset` / `X-Object-Size` | 回显定位信息 |

其他端点：

* `GET /range?offset=&length=` —— 针对清单中唯一对象的便捷别名；
* `GET /api/v1/objects/{object_id}/meta` —— 几何参数与全部片摘要；
* `POST /api/v1/objects/{object_id}/stripes/{stripe}/slices/{a|b|p}/repair`
  —— 分片修复写回（见第 2b 节），另有查询参数别名
  `POST /api/v1/objects/{object_id}/repair?stripe=&slice=`；
* `GET /healthz` —— 健康检查（含 `manifest_loaded`）；
* `GET /docs` —— FastAPI Swagger UI。

错误约定：

| 状态码 | 错误码 | 场景 |
| --- | --- | --- |
| 404 | `unknown_object` | 对象 ID 与清单不符 |
| 413 | `range_too_large` | `length` 超过 `MAX_RANGE_BYTES`（默认 64 MiB） |
| 416 | `range_not_satisfiable` | `offset >= object_size` |
| 422 | （FastAPI 校验） | 缺 `length`、`offset<0` 等 |
| 503 | `manifest_unavailable` | 启动后仍拿不到清单 |
| **502** | **`stripe_blocked`** | 有覆盖条带无法恢复；响应体给出 `blocked_stripes[].slices[]` 每片状态与原因，**不返回任何对象字节** |

受阻响应示例（两条片同时损坏时的真实输出，见下文自测）：

```json
{
  "error": "stripe_blocked",
  "stripes_accessed": [0, 1],
  "blocked_stripes": [
    {
      "stripe": 1,
      "reason": "needed slice a not trustworthy (sha256 mismatch: …); slices received: a,b; …",
      "slices": [
        {"slice": "a", "state": "failed", "via": "direct", "error": "sha256 mismatch: …"},
        {"slice": "b", "state": "verified", "via": "direct", "sha256": "5404…"},
        {"slice": "p", "state": "failed", "via": "direct", "error": "timeout: GET …/1/p timed out after 2s: "}
      ]
    }
  ]
}
```

### 恢复决策（`api/app/recovery.py`）

1. 由 `offset/length` 精确计算覆盖条带 `[first, last]`，**只对这些条带发请求**；
2. 每条带先并发取区间实际需要的数据片（跨 `a/b` 边界才取两片），逐片做
   长度与 SHA-256 校验； parity 片在正常路径上**根本不访问**；
3. 任一所需数据片超时 / 网络错误 / HTTP 非 200 / 长度不符 / 摘要不符：
   补取该条带其余片，用另两片 XOR 出目标片，并要求还原结果的 SHA-256
   等于清单摘要，才标记 `recovered`；
4. 所有覆盖条带的所需数据片均可信（直接验证或还原后核对）才拼接返回；
   否则聚合为 `stripe_blocked`。由于摘要门控，即使被取用的另两片本身被
   污染，错误还原也无法通过核对，条带会被正确判为受阻。

### 2b. 分片修复写回（`api/app/repair.py`）

区间读取只是在内存里临时补片；本 API 把冗余真正恢复到盘上，值班员指定
**条带 + 片号**（`a`/`b`/`p` 三片都能修）。

`POST /api/v1/objects/{object_id}/stripes/{stripe}/slices/{a|b|p}/repair`

流程（抽成 `repair.py`，HTTP 层只做路由/错误映射）：

1. **先看盘上原片**：调用分片源的 `/digest` 端点（该端点**绕过故障注入**），
   拿到真实落盘字节的 SHA-256。若已符合清单 → 直接 `no_repair_needed`，
   **不读其他片、不写盘**。这样 `corrupt` 注入（只改 HTTP 响应、盘上文件不动）
   不会导致“假修复”。
2. 原片不符（或缺失）才取**同条带另外两片**（普通 `/shards/...` 端点），
   逐片按清单核对长度和整片 SHA-256；任一片校验失败即整次修复失败，
   报 `repair_verification_failed` 并附每片诊断。
3. 两片都可信才 `XOR` 还原目标片，并要求还原结果的 SHA-256 等于清单摘要。
4. 通过**条件 PUT** 写回：请求头 `X-Expected-Sha256`（清单摘要，源端会再
   核对 manifest 与 payload 摘要/长度）+ `X-Expected-Current-Sha256`（第 1 步
   读到的“修复前”摘要，缺失文件用字面量 `absent`）。源端在锁内比较当前
   落盘摘要，不一致直接 **HTTP 412** 且不改文件；一致才写临时文件并
   `os.replace` 原子替换（fsync 文件与目录）。
5. 写后再读一次落盘摘要确认为清单摘要，才返回 `repaired`。

并发修复同一片：同一 API 进程内按 `(object, stripe, slice)` 串行；跨进程由
源端条件 PUT 兜底。因此**最多一个请求真正替换原片**，其余请求看到盘上已
符合清单，返回 `no_repair_needed`。区间读不受修复影响、无需等待：读路径
只走原来的 GET（原子替换保证它要么看到完整旧片、要么完整新片，绝无半片）。

响应字段（200）：

| 字段 | 含义 |
| --- | --- |
| `status` | `repaired` 或 `no_repair_needed` |
| `manifest_sha256` | 清单期望摘要 |
| `previous_on_disk_sha256` | 修复前盘上摘要（原片符合清单时为同一值） |
| `on_disk_sha256` | 本次结束后的盘上摘要 |
| `bytes_written` | 实际写入字节数（`no_repair_needed` 为 0） |
| `sources[]` | 另外两片的取片/校验明细（`state: verified/failed`、摘要、错误） |
| `reconstructed_from` | 参与 XOR 的片号，如 `["b","p"]` |
| `verified_after_write` | 写后重读摘要是否等于清单 |
| `verification` | 固定 `sha256-slice-manifest` |

修复错误（原片不会被本次请求替换）：

| 状态码 | 错误码 | 场景 |
| --- | --- | --- |
| 404 | `unknown_object` / `slice_not_found` | 对象不符清单 / 盘上无该片可修 |
| 409 | `repair_conflict` | 条件写竞争失败且盘上仍不符清单（响应含观测摘要） |
| 422 | `invalid_slice` / `stripe_out_of_range` | 片号不是 `a/b/p` / 条带越界 |
| 502 | `repair_inspect_failed` | 读盘上摘要失败（超时/网络/HTTP） |
| 502 | `repair_verification_failed` | 另两片取片或摘要校验失败，或 XOR 结果不符清单 |
| 502 | `repair_write_failed` | 写回失败（超时/网络/源端 500 等）；`details.stage=write` |
| 502 | `repair_write_verification_failed` | 写完重读摘要不符或读不到 |

502 响应体含 `error`、`message`（失败原因）、`original_unchanged`（回读确认
原片是否仍为修复前摘要）、`details`（`stage`、`category`、源端状态码、每片
诊断等）。取片/校验失败发生在写之前，`original_unchanged=true`。

## 3. 分片源与故障注入

`shard_source/server.py`（FastAPI + 标准库 seed）：

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /manifest/{object_id}` | 清单 JSON |
| `GET /shards/{object_id}/{stripe}/{a\|b\|p}` | 原始片字节；响应头 `X-Fault-Injected` 标注故障 |
| `GET /shards/{object_id}/{stripe}/{a\|b\|p}/digest` | 盘上真实摘要/大小，**绕过故障注入**；不存在返回 404 |
| `PUT /shards/{object_id}/{stripe}/{a\|b\|p}` | 原子、条件式修复写回：校验请求头摘要与 manifest，比较当前盘上摘要（`X-Expected-Current-Sha256`，缺失用 `absent`），不一致返回 412；一致则临时文件 + `os.replace` |
| `POST /faults` | 设置故障，body 见下 |
| `POST /faults/reset` | 清除全部故障 |
| `GET /faults` / `DELETE /faults/{oid}/{stripe}/{slice}` | 查看 / 删除 |

故障规格：

```bash
# 损坏：把响应中该片的第 0 字节 XOR 0xFF（磁盘文件不动，可重复演示）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":1,"slice":"a","mode":"corrupt"}'

# 超时：服务端睡眠 8s（API 端默认 4s 超时，本地自测用 2s）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"b","mode":"timeout","sleep_ms":8000}'

# 写回故障（只影响 PUT，不改变 GET 行为；用于演示修复失败且原片不动）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"a","mode":"ok","write_mode":"error"}'
# write_mode: ok / error / timeout / delay（可配 write_sleep_ms）

# 其他模式：delay（延迟后正常返回）、error（HTTP 500）、ok（清除该目标故障）
curl -X POST http://localhost:8081/faults/reset
```

故障只存在于分片源内存中，重启即清空；注入 `corrupt` 只篡改 HTTP 响应，
不修改 `data/` 下的片文件。**修复写回是唯一会改动盘上分片的路径**，且只在
payload 与清单一致时原子替换。注意 `POST /faults` 的 `mode:"ok"` 只清除
GET 侧故障，同目标上的 `write_mode` 会保留（要一并清除请用 `/faults/reset`
或把 `write_mode` 也设为 `ok`）。

## 4. Docker Compose 启动（推荐）

```bash
cd /workspace
docker compose up --build          # 前台启动；或：
docker compose up -d --build       # 后台启动
docker compose ps
```

镜像内分片源启动时会先执行 `seed.py`（清单已存在则跳过；`./data` 已随仓库
附带生成好的演示数据），两个服务都带 healthcheck，API 等分片源健康后才启动，
且启动时会重试拉取清单（默认 60 次）。

`./data` 是宿主目录 bind mount、两个服务共享，因此修复写回落到同一个盘上
文件；`docker compose restart` / `down`+`up` 后修复结果仍在（只有删掉宿主
`./data` 或用 `seed.py --force` 才会重置）。

端口可用环境变量覆盖：`API_PORT`、`SHARD_SOURCE_PORT`、`OBJECT_ID`、
`OBJECT_SIZE`、`STRIPE_DATA_BYTES`、`SHARD_TIMEOUT_SECONDS`。

跨条带演示请求（区间 `[65480, 65640)` 跨过 65536 条带边界，落在条带 0 的
`b` 尾 56 字节 + 条带 1 的 `a` 头 104 字节，且包含预埋标记
`<<<CROSS-STRIPE-MARKER@65536>>>`）：

```bash
# 一条跨条带读取
curl -sS -D - -o /tmp/cross.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'HTTP/|x-stripes-accessed|x-recovered'
cmp /tmp/cross.bin <(dd if=data/objects/demo-archive-001/object.bin bs=1 skip=65480 count=160 2>/dev/null) \
  && echo 'byte-identical'
```

完整演示脚本（基线 → 损坏单片恢复 → 超时单片恢复 → 两片致命故障整段拒绝
→ 清故障恢复，自动逐字节比对）：

```bash
bash scripts/demo.sh
# 或指定地址：
API_URL=http://localhost:8000 SOURCE_URL=http://localhost:8081 bash scripts/demo.sh
```

一键自测（119 项断言，覆盖原有区间恢复/拒绝场景 + 分片修复写回全流程）：

```bash
# 修复场景需要读写分片源的 data 卷（会先备份、结束后原样恢复）
python3 scripts/selftest.py \
  --api http://localhost:8000 --source http://localhost:8081 \
  --data-dir data \
  --original data/objects/demo-archive-001/object.bin
```

若还要验证“重启后修复片仍可用”，加 `--restart-source '<重启分片源的命令>'`：

```bash
# Docker Compose
python3 scripts/selftest.py --data-dir data \
  --restart-source 'docker compose restart shard-source'
# 本机 uvicorn（helper 会按端口重启 DATA_DIR=<repo>/data 的分片源）
python3 scripts/selftest.py --data-dir data \
  --restart-source "bash scripts/restart_local_source.sh '$PWD' http://127.0.0.1:8081 /tmp/source.log"
```

不加 `--data-dir` 时只跑只读断言（旧行为）；`scripts/local_check.sh` 会
自动带上 `--data-dir` 与 `--restart-source`。

### 4b. 实际坏片写回的 API 示例（本环境实跑输出）

以下命令在 `docker compose up` 后可直接执行（`data/` 为同一份卷）。演示范例
直接改坏盘上片文件（模拟真实坏道；故障注入 `corrupt` 只改 HTTP 响应，修复 API
会正确判定“盘上无需修复”）：

```bash
# 0) 弄坏条带 1 的数据片 a（真实改盘上文件，第 11 字节翻转）
python3 - <<'PY'
from pathlib import Path
p = Path("data/objects/demo-archive-001/stripes/1/a.bin")
d = bytearray(p.read_bytes()); d[11] ^= 0xFF; p.write_bytes(bytes(d))
PY

# 1) 此时区间读仍可用：内存里 XOR 临时补片，响应头标记 recovered，盘上仍旧坏
curl -sS -D - -o /tmp/seg.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=70000&length=100' \
  | grep -iE 'HTTP/|x-recovered-stripes|x-verification'
# HTTP/1.1 200 OK
# x-recovered-stripes: 1
# x-verification: sha256-slice-manifest

# 2) 修复条带 1 的数据片 a（从 b XOR p 重建、核对清单、写回源盘）
curl -sS -X POST \
  'http://localhost:8000/api/v1/objects/demo-archive-001/stripes/1/slices/a/repair'
```

真实响应（200）：

```json
{
  "object_id": "demo-archive-001",
  "stripe": 1,
  "slice": "a",
  "status": "repaired",
  "manifest_sha256": "5e1ce9eb2e751155af02ac1170d520f0f0e13166934f6847e9796f72f2d485d2",
  "previous_on_disk_sha256": "57c6d102aec301cf6a4bfcca84587c4611a72794035568db5e5ee93c4d691ae6",
  "on_disk_sha256": "5e1ce9eb2e751155af02ac1170d520f0f0e13166934f6847e9796f72f2d485d2",
  "bytes_written": 32768,
  "sources": [
    {"slice": "b", "state": "verified", "via": "direct",
     "sha256": "5404901b2e6a37cf6d94025712f1232f5cbd4a00396fd50756273ab1c8eb0187",
     "expected_sha256": "5404901b2e6a37cf6d94025712f1232f5cbd4a00396fd50756273ab1c8eb0187"},
    {"slice": "p", "state": "verified", "via": "direct",
     "sha256": "d4699ab6a5e9fc4f4ab230574d38ff814b8ea86386f06476a44e95151a1413c8",
     "expected_sha256": "d4699ab6a5e9fc4f4ab230574d38ff814b8ea86386f06476a44e95151a1413c8"}
  ],
  "reconstructed_from": ["b", "p"],
  "verified_after_write": true,
  "verification": "sha256-slice-manifest",
  "message": "reconstructed from the stripe's other two slices, verified against the manifest and written back to the shard source",
  "error": null,
  "http_status": 200
}
```

```bash
# 3) 重复调用：盘上已符合清单 → 无需修复（不写盘、不取其他片）
curl -sS -X POST \
  'http://localhost:8000/api/v1/objects/demo-archive-001/stripes/1/slices/a/repair'
# {"status":"no_repair_needed","bytes_written":0, ...}

# 4) 校验片 p 同样可修
python3 - <<'PY'
from pathlib import Path
p = Path("data/objects/demo-archive-001/stripes/2/p.bin")
d = bytearray(p.read_bytes()); d[11] ^= 0xFF; p.write_bytes(bytes(d))
PY
curl -sS -X POST \
  'http://localhost:8000/api/v1/objects/demo-archive-001/stripes/2/slices/p/repair'
# {"status":"repaired","reconstructed_from":["a","b"],"bytes_written":32768, ...}

# 5) 并发修复同一片（6 个同时请求）：只有 1 个真正替换，其余 5 个报无需修复
#    （完整脚本见 scripts/selftest.py 第 16 节；实际输出）
#    status_code=200 status=repaired        bytes_written=32768   (1 个)
#    status_code=200 status=no_repair_needed bytes_written=0      (5 个)
```

写回失败的响应（源端 PUT 被注入 HTTP 500，原片保持不变；本次实跑输出）：

```bash
curl -sS -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"a","mode":"ok","write_mode":"error"}'
curl -sS -w '\nHTTP %{http_code}\n' -X POST \
  'http://localhost:8000/api/v1/objects/demo-archive-001/stripes/0/slices/a/repair'
```

```json
HTTP 502
{
  "error": "repair_write_failed",
  "status": "failed",
  "message": "could not write repaired slice 0/a back to the shard source: http: PUT http://127.0.0.1:8081/shards/demo-archive-001/0/a returned HTTP 500: {\"detail\":\"injected write fault: HTTP 500 for demo-archive-001/0/a\"}; this repair did not complete the replacement and the stored original is unchanged",
  "original_unchanged": true,
  "on_disk_sha256": "c8e0d4663fea6e0a455face9d77dc6648101573cd48c728836607591e496d6bb",
  "details": {
    "stage": "write",
    "stripe": 0,
    "slice": "a",
    "category": "http",
    "status_code": 500,
    "on_disk_unchanged": true,
    "observed_sha256": "c8e0d4663fea6e0a455face9d77dc6648101573cd48c728836607591e496d6bb"
  }
}
```

清故障后再调同一修复接口即成功（`status: repaired`）。若另两片之一校验失败，
返回 `502 repair_verification_failed` 并在 `details.slices` 中给出坏片原因，
同样不改动原片。

> 提示：上面的示例真改 `data/` 下的文件；实跑完可用
> `python3 shard_source/seed.py --data-dir data --force` 重建（确定性，字节一致）。

## 5. 无 Docker 环境的本地运行方式

本交付环境没有 Docker 守护进程，因此验证是用同一套 uvicorn 应用直接跑的
（依赖 `fastapi==0.165.0 uvicorn==0.55.0 httpx==0.29.0`，见各
`requirements.txt`）：

```bash
python3 shard_source/seed.py --data-dir data            # 已生成可跳过

# 终端 A：分片源
DATA_DIR=$PWD/data OBJECT_ID=demo-archive-001 \
  PYTHONPATH=shard_source python3 -m uvicorn server:app --host 127.0.0.1 --port 8081

# 终端 B：API（超时设 2s 便于快速演示超时恢复）
MANIFEST_URL=http://127.0.0.1:8081/manifest/demo-archive-001 \
SHARD_SOURCE_BASE_URL=http://127.0.0.1:8081 \
SHARD_TIMEOUT_SECONDS=2 PYTHONPATH=api \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 C：测试与演示
PYTHONPATH=api python3 -m unittest discover -s tests -v
python3 scripts/selftest.py --data-dir data
bash scripts/demo.sh
```

或一键脚本 `bash scripts/local_check.sh`（自动 seed、跑单测、起两个服务、
跑 selftest 与 demo 并清理进程），或用 `make seed / make unit / make local-check`
（另有 `make local-source` / `make local-api` 分别前台启动）。

## 6. 目录结构

```
api/                     FastAPI 恢复服务
  Dockerfile  requirements.txt
  app/
    config.py            环境变量配置
    stripe.py            XOR/哈希/区间-条带映射/切片（纯函数，可单测）
    manifest.py          清单模型、解析与结构校验
    source_client.py     带超时的 HTTP 分片客户端与错误分类、条件写回
    recovery.py          取片→校验→XOR 还原→受阻判定
    repair.py            盘上分片修复：查盘→取另两片→校验→XOR→条件写回→复核
    main.py              路由、生命周期、响应头、502 错误体、修复端点
shard_source/            本地故障注入分片源
  Dockerfile  requirements.txt
  seed.py                确定性生成对象/三片/清单（仅标准库）
  server.py              FastAPI 分片源 + /faults 控制面 + /digest + 原子 PUT
scripts/
  selftest.py            119 项端到端断言（恢复/拒绝/作用域/参数/修复/并发/重启）
  demo.sh                跨条带演示脚本（含自动比对）
  local_check.sh         无 Docker 一键全量验证（单测+selftest+demo）
  restart_local_source.sh  local_check 用的分片源重启 helper
tests/test_core.py       15 个纯逻辑单元测试
data/objects/demo-archive-001/  已生成的演示数据（可由 seed 重建）
docker-compose.yml       两服务 + 健康检查 + 卷 + 环境变量
Makefile
```

## 7. 验证记录（2026-12-02，本环境实跑）

* `python3 -m unittest discover -s tests`：**15/15 通过**（XOR 往返、三片
  互还原、单比特翻转被 SHA 检出、跨边界/跨三条带/末条带填充映射、所需片
  判定、分段提取与原对象一致、越界拒绝）。
* 本地以 uvicorn 同时启动 `shard-source:8081` 与 `api:8000`（API 片超时 2s，
  故障超时睡眠 8s），运行 `scripts/selftest.py --data-dir <副本>
  --restart-source <重启分片源脚本>`：**119/119 断言通过，退出码 0**。
  自测在 data 副本上跑（先备份、结束自动恢复，仓库 `data/` 未被改写）。
  覆盖：
  * 无故障跨条带读 `[65480,160)` 与 `object.bin` 逐字节一致，
    `X-Stripes-Accessed: 0,1`，预埋标记可见；
  * 注入 `(stripe=1,slice=a)=corrupt`（恰为区间所需片）→ API 经
    `b XOR p` 还原 `a`、摘要核对通过，返回字节与原文一致，
    `X-Recovered-Stripes: 1`；
  * 注入 `(0,b)=timeout` → 超时被分类并触发还原，字节一致，
    `X-Recovered-Stripes: 0`，整请求耗时有界；
  * 条带内部跨越 `a/b` 分界的区间 `[32700,128)`（同时需要两片）：分别在
    `(0,a)=corrupt` 与 `(0,b)=timeout` 下均还原成功且字节一致；
  * 同时注入 `(1,a)=corrupt` 与 `(1,p)=timeout` → 条带 1 只剩可信 `b`，
    无法还原所需 `a`：接口返回 **502 `stripe_blocked`**，受阻条带=1，
    报告含 `a` 摘要不符与 `p` 超时明细，响应为 JSON 而非对象字节；
  * 同场景下只读条带 0 的小区间仍 200 且字节正确（条带隔离 / 只访问覆盖条带）；
  * 对未覆盖的条带 2 注入损坏不影响条带 0 读取；
  * 清除故障后恢复基线；416/422/404 参数与对象校验正确；
  * 修复 API：9 片健康原片全部 `no_repair_needed` 且 `bytes_written=0`；
    真改盘上数据片后修复 → `repaired`、`reconstructed_from=["a","p"]`、
    另两片逐片 `verified`、写后重读摘要=清单、写回文件与**仓库原始片逐字节
    一致**、再次调用 `no_repair_needed`；
  * 真改盘上校验片后修复 → `reconstructed_from=["a","b"]`、摘要恢复；
  * 取片校验失败（另两片之一被 `corrupt` 注入）→ 502
    `repair_verification_failed`，含坏片诊断，原片摘要不变；清故障后修复成功；
  * 写回失败（源端 PUT 注入 HTTP 500 / 超时）→ 502 `repair_write_failed`，
    `details.stage=write`、`category=http|timeout`、`original_unchanged=true`，
    盘上字节确未改变；清故障后修复成功；
  * 修复进行中（写腿延迟 1.2s）并发 3 次区间读全部 200 且逐字节一致，
    读耗时 < 1.5s（不等修复），修复完成后读不再标记 `recovered`；
  * **并发修复同一片**：6 个同时请求全部 200，恰好 1 个 `repaired`
    （`bytes_written=32768`），其余 5 个 `no_repair_needed`，最终盘上摘要=清单；
  * 源端条件 PUT 直连竞争：两写者一 200 一 412，落盘为清单正确摘要；
  * **重启分片源后**：先前修复的 `1/b`、`1/p` 摘要仍在盘上；随后把 `1/a`
    弄坏再用修复 API，另两片来源正是重启前修好的 `b`、`p`（`verified`），
    修复成功且重启后区间读无需内存恢复。
* `bash scripts/demo.sh`：5 个步骤全部成功，所有读取段与原对象
  `object[65480:65640]` 比对 `IDENTICAL`，第 4 步如预期打印 502 受阻 JSON。
* 服务日志无 traceback；超时断开后分片源与 API 均干净关闭；
  `docker-compose.yml` 通过 YAML 解析与服务/端口/依赖结构检查。

## 8. 已知限制与未完成事项

* **本构建环境没有 Docker / Docker Compose 守护进程**（也无 root 安装），
  因此未能实际执行 `docker compose build/up`；Dockerfile 与 compose 文件按
  标准写法交付，且两个应用已用完全相同的入口（`uvicorn app.main:app` /
  `uvicorn server:app`）和依赖在本地实跑验证。在带 Docker 的机器上
  `docker compose up --build` 应可直接复现上述全部结果（容器内 API 默认
  片超时 4s，故障超时睡眠 30s/演示脚本显式 8s，仍会先超时并还原）。
* 修复的跨进程互斥依赖分片源的条件 PUT；“只有一个请求替换原片”由源端
  per-slice 写锁 + 比较-交换保证。若换成不实现 CAS 的对象存储，需要另外
  提供跨进程锁或版本号。
* 修复只重建“另两片都可信”的单片故障；同一条带两片同时坏时无从还原，
  会以 502 `repair_verification_failed` 明确拒绝（区间读同样会 `stripe_blocked`）。
* 清单通过 HTTP 明文获取，未做签名/固定摘要；生产化时应给 manifest 加
  签名或通过 `MANIFEST_SHA256` 之类的固定值校验清单本身（修复写回同样
  信任这份清单，因此清单本身的完整性是修复正确性的前提）。
* 当前为单对象演示配置（`OBJECT_ID`/`MANIFEST_URL` 指向一个对象）；
  多对象需要把清单加载改为按对象缓存与路由。
* 故障注入控制面（含新增 `write_mode`）无鉴权，仅用于本地演示；不要直接
  暴露到公网。
* 未做负载/并发压测与大对象分块缓存；条带内三片并发拉取、条带间并发恢复，
  但每个区间请求会实时取片，没有片级缓存。修复同样实时取片，无队列/重试/
  定时巡检（本 API 由值班员显式触发）。
