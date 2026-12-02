# 日志轮转删除演练（logdrill）

值班员的核心问题：**日志轮转之后，旧文件到底什么时候能删？**

本仓库用三个 FastAPI 服务在本地完整演练这个问题：

```
                写入/轮转/补写                 按序投递+回执
┌────────┐  ──────────────────────▶ ┌───────────┐ ─────────────────▶ ┌──────────┐
│ writer │  /logs/app.log{,.N}      │ collector │  POST /ingest      │ receiver │
│ (8002) │ ◀────── 共享目录 ─────── │  (8000)   │ ◀──── ack/503/500 ─│  (8001)  │
└────────┘  .writer_open.json 提示  └───────────┘                    └──────────┘
                                     SQLite 发件箱                    SQLite 入库
                                     （删除建议全在本地算，离线可查）
```

- **writer（样例写进程）**：`rename` 轮转后**保持旧 fd 不关**，还能往旧文件补写（`POST /write_old`），直到 `POST /close_old`。
- **collector（采集器）**：按 inode 跟踪轮转；完整行**先落本地 SQLite 发件箱再投递**，收到回执才标记 ack；删除建议完全由本地状态计算。
- **receiver（接收端）**：按 `(file_id, seq)` 幂等入库——**同一行重送只记一次**；可切换 `normal / offline / ack_loss`（入库后丢回执）三种模式。

## 快速开始

```bash
docker compose up --build
```

然后打开 **http://localhost:8000/docs**（采集器）、http://localhost:8001/docs（接收端）、http://localhost:8002/docs（写进程），全部操作都能在 Swagger UI 里点出来。

## 从 /docs 试跑（手动演练剧本）

1. **writer** `POST /write?n=5` → **collector** `GET /files`：`app.log` 为 `active`，5 行已 ack。
2. **writer** `POST /rotate`，再 `POST /write_old?n=3`（旧文件补写）、`POST /write?n=4`（新文件）。
   → **collector** `GET /files`：`app.log.1` 是 `rotated_open`（**保留**），新 `app.log` 的 4 行**照常投递**。
3. **receiver** `POST /admin/mode` `{"mode":"offline"}` → **collector** `GET /deletable`：**离线也照答**，全部保留。
4. **writer** `POST /close_old` → `GET /files/app.log.1`：`closed` 但 `pending>0` → **仍保留**。
5. **receiver** 切回 `normal` → 几秒后 `GET /deletable`：`app.log.1` **可删**（关闭且确认收齐）。
6. **receiver** 切 `ack_loss` 再切回 → **receiver** `GET /stats`：`duplicates>0`，但 `GET /files` 每文件行数不多不少（重送只记一次）。
7. 提前删文件演练（模拟听信错误建议）：
   - 再轮转一次并关闭旧文件，receiver 保持 `offline`；
   - **collector** `GET /files/app.log.N/unsafe_legacy_advice`（**仅供演练的旧版错误逻辑**：关闭即报可删）→ `deletable: true`；
   - `DELETE /files/app.log.N` 被安全逻辑拒绝（409）；`DELETE /files/app.log.N?force=true` 强制删除；
   - `docker compose restart collector`；
   - **receiver** 切回 `normal` → 采集器从本地发件箱**补齐待投的完整行**，`GET /lines?file_id=...` 可见该文件一行不缺、顺序不变、没有重复。

## 自动自测

```bash
bash scripts/run_local_test.sh   # 本地三进程拓扑，含真实 kill+重启采集器，23 项断言
```

也可以对 compose 起的栈跑同一套断言：

```bash
python3 scripts/drill.py phase1          # 走到强制删除
docker compose restart collector
python3 scripts/drill.py phase2          # 验证补齐与最终一致
```

## 实现说明

- **文件身份与轮转跟踪**：以 inode 为文件 ID（`ino<inode>`）。每次轮询目录：新 inode 出现即收养；已知 inode 路径变化即轮转（`active → rotated_open`）；消失则标记 `on_disk=0`。采集器重启后凭 SQLite 里的记录原地续跑。
- **完整行**：按保存的偏移量续读，只取以 `\n` 结尾的行；行入库与偏移推进在同一事务提交，崩溃不会丢行也不会重复入账。文件关闭时若残留无换行的尾巴，按最后一行完整行收尾。
- **"旧文件仍开着"的判定**：写进程在共享目录维护 `.writer_open.json`（当前以写方式打开的文件清单），采集器同时扫描 `/proc/*/fd*`（按 inode + 写模式交叉验证）；两者任一说开着就算开着。容器里跨容器 `/proc` 不可见时，提示文件即事实来源（真实部署对应 `lsof`/fanotify 一类手段）。
- **投递与回执**：发件箱（`lines` 表，`acked` 标志）先于投递落盘；按 `(file_id, seq)` 升序成批 `POST /ingest`；仅当 200 才把该批标记为 ack。失败（离线 503 / 丢回执 500 / 网络异常）一律保留并每秒重试。文件关闭且最后一批发出时附带 `final_total`，接收端据此判定"收齐"。
- **幂等入库**：接收端以 `(file_id, seq)` 为主键 `INSERT OR IGNORE`；重送的行计为 duplicate，不重复入库。每个文件的行按 `seq` 即原始顺序返回。
- **删除建议（全部本地计算，离线可查）**：
  - `active`（活跃文件）→ 保留；
  - `rotated_open`（已轮转但写进程仍打开）→ 保留；
  - `closed` 且有未 ack 行 → 保留（`closed but N line(s) not yet acknowledged`）；
  - `closed` 且全部 ack → **可删**（`closed and all lines acknowledged`）。
- **提前误删的兜底**：`DELETE /files/{name}` 默认拒绝未满足条件的删除（409）；`?force=true` 模拟值班员听信 `unsafe_legacy_advice` 的错误建议。文件被删后，**未 ack 的行仍留在采集器发件箱**；采集器重启、接收端恢复后，从发件箱补齐，接收端幂等去重。
- **故障模拟**：接收端 `POST /admin/mode` 三态：`offline`（ ingest 直接 503，不入库）、`ack_loss`（**提交后**再 500，回执丢失）、`normal`。

## 实测结果

本沙箱没有 Docker，compose 未实际执行；用与 `docker-compose.yml` 完全相同的拓扑（三进程、共享 `logs/` 目录、各自独立 SQLite）跑通了全流程自测，含真实 kill+重启采集器：

```
$ bash scripts/run_local_test.sh
=== 1. writer appends 5 lines to the live file ===
  [PASS] live file is active, not deletable
  [PASS] receiver stored the 5 lines in order
=== 2. rotate by rename; writer keeps the old fd open ===
  [PASS] old file still open -> retain
  [PASS] new file delivered while old file still open
  [PASS] old file's 8 lines (5 + 3 late) received in order
=== 3. receiver goes offline; advisor must still answer locally ===
  [PASS] offline: old file journaled up to 10 lines, pending > 0
  [PASS] offline: /deletable answers and keeps everything
=== 4. writer closes the old file while receiver is still offline ===
  [PASS] closed but unacknowledged -> still retain
=== 5. receiver back online -> acks flow -> old file becomes deletable ===
  [PASS] reason: closed and all lines acknowledged
  [PASS] receiver has exactly the 10 lines, in order
=== 6. ack_loss mode: receipts dropped after commit; resend must not duplicate ===
  [PASS] receiver saw duplicate deliveries (lost acks caused retries)
  [PASS] same line resent recorded only once (app.log.2 == 9 lines, in order)
=== 7. premature deletion drill: close, take receiver offline, follow bad advice ===
  [PASS] legacy advisor (unsafely) says deletable right after close
  [PASS] safe advisor refuses the delete (409)
  [PASS] operator forces the delete anyway (simulating the bad advice)
  [PASS] file gone from disk, journal keeps the 7 pending lines
--- restarting collector ---
=== 8. after collector restart (receiver still offline) ===
  [PASS] journal survived the restart with the 7 undelivered lines
  [PASS] pending lines in the journal match the writer's last 7 lines
=== 9. receiver recovers -> collector backfills from the journal ===
  [PASS] deleted file's 7 pending lines backfilled exactly once, in order
=== 10. final consistency across every file ===
  [PASS] every file: receiver holds exactly the writer's lines, in order, once
  [PASS] app.log.1 and app.log.2 reported deletable
  [PASS] receiver confirms closed files complete (final_total matched)
  [PASS] duplicates were absorbed (exactly-once stored)
ALL CHECKS PASSED  （23 项断言，0 失败）
```

关键中间态实测（`GET /files`，旧文件仍开着、接收端离线；`/proc` 交叉验证命中 1 个写 fd）：

```json
{ "name": "app.log.1", "state": "rotated_open", "total_lines": 7, "acked": 4,
  "pending": 3, "deletable": false,
  "reason": "rotated but still open by the writer",
  "open_writers": { "hint": true, "proc_fds": 1 } }
```

关闭但接收端离线：`"state": "closed", "pending": 3, "deletable": false,
"reason": "closed but 3 line(s) not yet acknowledged"`；
接收端恢复后 `GET /deletable` → `{"deletable": ["app.log.1"], ...}`；
`GET /lines` 返回该文件 7 行（`live-000001..4` + 补写的 `late-000005/6/10`），顺序与写入一致。

## 余项 / 限制

- **compose 未在本沙箱实跑**（环境无 Docker）。`Dockerfile` / `docker-compose.yml` 已提供但未端到端验证；自测用的是同拓扑裸进程。建议在有 Docker 的机器上 `docker compose up --build` 后按上文剧本复验一遍。
- 单采集器、单接收端；无鉴权、无 TLS；仅演示单一日志族（`app.log*`）。
- "文件仍开着"依赖写进程提示文件（容器间 `/proc` 不可见时）；真实环境应换成 `lsof`/fanotify/inotify 一类机制。
- 文件在**关闭前**被外力删除，未入账的尾部数据无法挽回（采集器会在 `note` 中标记 `file removed before close`）——这正是删除建议要防的场景，兜底只保证"已入账未确认"的行不丢。
- 接收端故障模拟是确定性的开关，不是随机故障注入；大批量/背压场景未测。
