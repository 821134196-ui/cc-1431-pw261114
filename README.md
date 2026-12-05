# delivery-executor — 双环境配置部署/撤销本地执行器

面向 **测试（`test`）** 与 **预发（`staging`）** 两套环境的本地配置交付执行器。
两个环境使用**同一批配置模板**（`shared-config-templates@2026.11.1431`），
渲染后的逻辑资源名完全相同（`edge-gateway` / `background-worker` /
`feature-flags`），实例名也高度相似（`cfg-edge-gateway-t` vs
`cfg-edge-gateway-stg`）——这正是“串账”事故的温床。

本项目用纯 Python 3.11 标准库实现（**无第三方依赖**），把四件事做成可验证的
不变量：

1. **环境身份与每一步回执一起持久化**：每个状态目录有稳定的 `env_id` +
   持久 `env_uuid` + 指纹；操作、步骤、回执、队列任务、备份、资源事件全部携带
   `(env_id, env_uuid)`；回执带 HMAC-SHA256 签名。
2. **旧备份恢复只作用于备份的原环境**：备份包内嵌来源身份并带校验和与签名；
   恢复计划以备份 `origin` 为唯一作用域，操作员的上下文环境（`--context-env`）
   只能产生告警，永远不能改写作用域；`--strict-context` 下直接拒绝。
3. **另一边的晚回执不能串账**：入站回执经过形状 → 签名 → 操作/步骤存在 →
   身份绑定 → 通道绑定 → 资源坐标核对 → 幂等去重的完整管线；错通道、身份矛盾、
   伪造/篡改的回执落 `receipt_rejections` 表并隔离到 `quarantine/`，绝不写入
   对方环境的回执账。
4. **队列恢复成本可测、作用域可从实际资源状态核对**：提供 `shared`（单队列单
   消费者）、`shared-pool2`（单队列双消费者，等总并发对照）、`per-env`（每环境
   独立队列）三种拓扑；崩溃注入点在“资源变更已提交、回执尚未提交”的在途窗口，
   恢复靠持久队列重放 + 对**独立资源库**的实际状态预检做幂等采纳；`audit` 命令
   用独立的 `resources.sqlite` 与台账交叉核对作用域与收敛。

---

## 1. 快速开始

```bash
# 要求 Python 3.10+（开发环境为 3.11），无需 pip install 任何依赖
cd /workspace

# 一键跑全部 34 个测试（单元 + 集成 + 真实子进程 CLI）
./run_checks.sh
#   或仅测试：
python3 -m unittest discover -s tests -t . -v

# 跑完整的七幕安全叙事（约 5 秒，零真实 sleep），产出 reports/demo-report.json
./scripts/demo.sh
#   等价于：
python3 -m delivery_executor.cli demo --latency-scale 0 \
  --state-dir /tmp/delivery-executor/demo --reports-dir reports

# 跑共享队列 vs 分环境队列的恢复成本基准（3 拓扑 × 5 重复，真实子进程 + 真实延迟）
./scripts/benchmark.sh 5 1.0
# 产出 reports/queue-recovery-benchmark.json 与 .md
```

也可以把本仓库作为已安装包使用（`pyproject.toml` 已提供）：

```bash
python3 -m delivery_executor.cli --help
python3 -m delivery_executor.cli init --state-dir /tmp/de-state --json
```

> 运行时状态目录建议放在本地 overlay 文件系统（如 `/tmp`）。本仓库所在的
> `/workspace` 是 9p/drvfs 挂载，SQLite fsync 较慢；测试与基准默认把状态目录
> 放到 `/tmp`，而报告 JSON/Markdown 写入 `/workspace/reports`。

## 2. 目录与持久化布局

```
delivery_executor/
  model.py        # 环境常量、ResourceRef、Receipt（17 个签名字段）、ScopeReport
  ids.py          # uuid/时间戳/规范 JSON/SHA-256/HMAC/原子写/密钥加载
  config.py       # 模板包加载、{{PLACEHOLDER}} 渲染、StateLayout 路径
  ledger.py       # ledger.sqlite：环境/操作/步骤/回执/事件/备份/收件箱/拒绝/队列
  resources.py    # resources.sqlite：实际配置平面（resources + 追加式 resource_events）
  receipts.py     # ReceiptSigner 与 ReceiptIngester（七道入站校验 + 隔离）
  backup.py       # 备份包格式 v1：SHA-256 校验和 + HMAC + origin 身份 + 资源快照
  executor.py     # Executor：部署/回滚/恢复、幂等状态预检、崩溃注入、引导打开
  queues.py       # 持久队列、QueueRunner 工作线程、拓扑、崩溃恢复 recover_operations
  scenario.py     # demo 七幕叙事与 24 项 invariant
  benchmark.py    # 子进程矩阵、中位数聚合、JSON/Markdown 报告
  cli.py          # 全部命令行入口
  templates/bundle-2026.11/   # 共享模板包（gateway YAML / worker YAML / flags JSON）
tests/            # test_01..test_08 + support.py（TempState / run_cli）
run_checks.sh     # 全量测试 + demo
scripts/demo.sh   # demo 包装
scripts/benchmark.sh
reports/          # 生成的 demo-report.json 与 queue-recovery-benchmark.{json,md}
```

每个状态目录（`StateLayout`）包含：

| 路径 | 内容 |
|---|---|
| `ledger.sqlite` | 台账库：环境身份、操作、步骤计划、签名回执行 + 原始信封、事件流、备份记录、收件箱消息、拒绝记录、`queue_jobs` 持久队列 |
| `resources.sqlite` | **独立**的实际资源库：`resources`（PK `(env_id,kind,name)`，当前状态/内容/sha/最后写入者）与只追加的 `resource_events`（before/after） |
| `keys/receipt.key` | 该状态目录专属的 32 字节 HMAC 密钥（hex 存储，`chmod 600`）；备份与回执签名都绑定它 |
| `environment-identity.json` | 两份环境身份的可读持久副本（与库内一致） |
| `backups/` | `backup-<env>-<时间戳>-<id8>.json` 备份包 |
| `inbox/`、`inbox/processed/`、`quarantine/` | 晚回执文件入口、已处理归档、拒绝隔离（附 `.reason.txt`） |
| `runs/` | 预留运行产物 |

两个库分离是刻意的：台账说“我做过什么、回执怎么说”，资源库说“实际配置平面现在
是什么”。审计只信任两者的交叉证据。

## 3. 环境身份模型与作用域绑定

- 内置两个环境规格 `ENVIRONMENTS`：`test`（显示名“测试环境”，短标签 `t`，
  副本数 1，域名 `test.internal.example.local`）与 `staging`（“预发环境”，
  短标签 `stg`，副本数 2，`staging.internal.example.local`）。
- 每个状态目录首次启动为每个环境生成**持久 uuid4** 与指纹
  `envfp:<env_id>:<uuid12>:shared-bundle-2026.11`，写入 `environments` 表和
  `environment-identity.json`；重开执行器身份不变（测试
  `test_identity_survives_reopen` 覆盖）。
- 所有核心行都带 `env_id` + `env_uuid`；执行步骤前再次校验
  `step.(env_id,env_uuid) == op.(env_id,env_uuid)`，不一致抛
  `EnvironmentScopeMismatch`。
- 资源坐标全局唯一键为 `(env_id, kind, name)`，规范坐标串
  `<env_id>/<kind>/<name>`，例如 `staging/config/edge-gateway`。同名资源在两个
  命名空间下是两行独立资源、两套内容 sha（实例 ID 分别为
  `cfg-edge-gateway-t` / `cfg-edge-gateway-stg`）。

## 4. 部署、回滚与备份恢复语义

### 部署（deploy）

渲染共享模板 → 为每个资源建一个 `apply` 步骤（seq 0..2：gateway、worker、
flags）→ 执行器对资源库做幂等 `apply`（同 sha 不产生变更事件）→ 生成回执
（17 字段 HMAC）→ 在一个 SQLite 事务内提交“回执行 + 步骤终态 + 台账事件”。

### 回滚（rollback）

`plan_rollback` **反转模板顺序**生成补偿步骤（flags → worker → gateway），并从
被补偿部署的 `resource_events` 推导每步的补偿动作：

- 若该资源在部署前有内容（例如先部署了旧修订、再部署新修订），补偿动作为
  `restore`，计划携带**前镜像内容与期望 sha**，回滚后实际资源逐字节回到前一版；
- 若部署前资源不存在（首次部署），补偿动作为 `delete`，把资源置为 `absent`
  （行保留为墓碑，事件只追加）。

可对指定 `--op` 补偿任意历史部署；默认补偿最新成功部署。回滚只通过计划中携带的
坐标触达对应环境。

### 旧备份恢复（restore）

备份包 `delivery-executor-backup/1` 的核心结构（`format/backup_id/created_at/
origin/template_bundle/ledger_event_seq/resources 快照`）先做 canonical JSON
SHA-256 校验和，再对 `[checksum, format, backup_id]` 做 HMAC 签名。恢复计划：

1. 验校验和与签名（篡改/损坏 → `BackupIntegrityError`，CLI 退出码 3）；
2. 校验 `origin` 环境在本状态已注册且 **uuid 一致**（外来状态目录的备份 →
   `IdentityError`）；
3. 比较备份快照与**来源环境的实际资源**：sha 不同/缺失 → `restore`；备份后新增
   的现存资源 → `delete`；已一致 → `unchanged`；
4. `--context-env` 与 origin 不同时只记录告警（`context_warning`），作用域仍是
   origin；加 `--strict-context` 则抛 `EnvironmentScopeMismatch` 且**不创建任何
   restore 操作**。

## 5. 晚回执防串账管线

`ReceiptIngester.ingest_dict` 的守卫顺序（任一失败即持久化拒绝并隔离）：

| 顺序 | 检查 | 拒绝原因 |
|---|---|---|
| 1 | 信封形状与必填字段 | `malformed_receipt` |
| 2 | HMAC-SHA256 签名（状态目录密钥，constant-time 比较） | `bad_signature` |
| 3 | `op_id` 存在 | `unknown_operation` |
| 4 | `step_id` 存在且属于该 op | `unknown_step` |
| 5 | 回执 `(env_id, env_uuid)` 与 op 绑定一致 | `environment_identity_mismatch` |
| 6 | 到达通道 `arrived_via_env` 与回执环境一致 | `late_receipt_wrong_channel` |
| 7 | 资源坐标与步骤计划一致 | `resource_scope_mismatch` |
| 8 | 同一 `receipt_id` 已入账 | 接受但标记 `duplicate_already_booked`（幂等） |

每次**到达**都有独立 `msg_id`（同一回执重复投递是两条 inbox 消息）；拒绝同时
写 `inbox_messages` 与 `receipt_rejections`（含 `claimed_env_id`、通道、原因、
明细），原始信封复制到 `quarantine/<msg>.json` 与 `.reason.txt`。`receipts
inbox-scan --channel-env test` 可批量处理 `state/inbox/`。

## 6. 崩溃恢复与队列拓扑

队列任务持久化在 `queue_jobs`（`job_id=f"job_<step_id>"`，幂等键
`job:<step_id>`），`claim_next` 用原子 `UPDATE ... WHERE status='pending'`
抢占。拓扑：

- `shared`：一个 `shared-rollback` 队列、1 个消费者；两环境 6 个步骤按 seq
  轮转交错入队（`test flags → staging flags → test worker → staging worker →
  test gateway(慢) → staging gateway`），单消费者严格按此顺序执行；
- `shared-pool2`：同一队列 2 个消费者（与 `per-env` 的总并发数对齐的对照）；
- `per-env`：`q-test`、`q-staging` 各 1 消费者，失败域与调度隔离。

崩溃模型：`CrashController` 在**资源变更事务已提交之后、回执事务之前**触发
（`before_receipt_commit`）。CLI 基准用 `--hard-crash` 在工作线程内
`os._exit(77)`，真实杀死进程；进程外测试用 `SimulatedCrash` 异常。恢复
（`recover_operations` / `cli recover`）：

1. `reset_running_jobs`：把死 worker 遗留的 `running` 任务重置为 `pending`；
2. 对所有未完成步骤补建缺失任务（backfill）；
3. 按拓扑启动 worker 排空；`execute_step` 先做**实际状态预检**：delete 目标已
   absent / apply 目标 sha 已等于期望值时，直接写 `reconciled` 回执
   （`source=resource-reconcile`）并记录 `reconcile-adopt` 资源事件，**不再产生
   重复变更**；
4. 重算操作终态，最后跑独立审计。

## 7. 基准方法学与实测结果

工作负载固定为 2 环境 × 3 补偿步骤；基础模拟延迟 12 ms/步；慢步骤
`test/config/edge-gateway`（回滚逆序后是 test 的第 3 步、seq=2）260 ms；崩溃
点精确设在该慢步骤的资源变更之后、回执提交之前。每个
`拓扑 × 重复` 单元通过**真实 CLI 子进程**跑两个阶段：

- **drain 单元**：`seed` → `rollback-concurrent --topology <t>`（记录 wall、
  队列等待分位、每环境 settle 时间）；
- **crash/recover/audit 单元**：`seed` → 带 `--crash-gap
  test/config/edge-gateway --hard-crash` 的并发回滚（断言退出码 77 + marker）→
  新进程 `recover`（记录恢复墙钟、reset/backfill、采纳数、变更数）→ `audit`
  （必须 `ok=true`）。

5 次重复取中位数。完整数字见 [`reports/queue-recovery-benchmark.md`](reports/queue-recovery-benchmark.md)
与 `.json`（本次 canonical 运行：2026-12-06，容器内 Python 3.11，状态库在
`/tmp` 本地 overlay）。

**稳态并发回退（drain）**

| 拓扑 | drain 墙钟中位 | test settle 中位 | staging settle 中位 | 队列等待 max 中位 |
|---|---:|---:|---:|---:|
| `shared`（单队列/1 消费者） | 680.8 ms | 536.5 ms | **598.1 ms** | 564.9 ms |
| `shared-pool2`（单队列/2 消费者） | 523.2 ms | 451.5 ms | 211.9 ms | 191.8 ms |
| `per-env`（两队列各 1 消费者） | 559.9 ms | 489.6 ms | **233.2 ms** | 207.7 ms |

**崩溃后恢复（crash at `test/config/edge-gateway` 回执缺口，`os._exit(77)`）**

| 拓扑 | recover 墙钟中位（进程内计时） | 恢复子进程墙钟中位 | reset running | 状态认领 | 恢复中实际变更 | 审计 |
|---|---:|---:|---:|---:|---:|:---:|
| `shared` | 142.1 ms | 302.5 ms | 1 | 1 | **1** | ✅ |
| `shared-pool2` | 70.9 ms | 235.8 ms | 1 | 1 | 0 | ✅ |
| `per-env` | 74.4 ms | 238.9 ms | 1 | 1 | 0 | ✅ |

读数：

- **串账/阻塞的耦合是可测的**：`shared` 单消费者按轮转顺序执行时，test 的慢
  网关补偿（260 ms 模拟延迟 + 每步数次 fsync 提交）排在 staging 同名网关之前，
  staging 全部 3 步的结算被队头阻塞到 **598 ms**；`per-env` 下 staging 在自己的
  队列里并行收敛，settle 降到 **233 ms（约 2.6×）**，且不受 test 慢步骤影响。
- **崩溃恢复成本**：`per-env` 恢复墙钟中位 74 ms vs `shared` 142 ms（约 1.9×）。
  差异来自崩溃时刻的队列形状：`shared` 单消费者崩溃时，staging 的尾步骤
  （同名 gateway）还在队列里 pending，恢复阶段除了认领 test 的 in-doubt 步骤，
  还要真实执行 staging 那一步删除（恢复中变更数=1）；`per-env` 下 staging 队列
  在 test 慢步骤崩溃前已全部排空，恢复只需认领 1 个 in-doubt 步骤、零重复变更。
  `shared-pool2` 用两个消费者把 5 个快任务先排空，崩溃时同样只剩 in-doubt 步骤，
  恢复成本与 `per-env` 接近——说明隔离收益既来自并发度，也来自**故障域/调度域
  分离**；等并发对照下共享队列仍共用同一积压与审计域。
- **幂等认领有效**：15/15 个崩溃单元都恰好认领 1 个“资源已生效、回执缺失”的
  步骤（`state_adopted=1`），没有任何一个单元因重放而重复执行已生效的资源变更
  （除上面 `shared` 中本就未执行的 staging 尾步骤外）。
- **作用域全部从实际资源状态核对通过**：15/15 单元 `audit.ok=true`，硬崩溃
  退出码 77 与 marker 全部忠实触发。

> 绝对值受容器内 SQLite fsync 成本影响（本环境每次提交约 15–35 ms，每步含
> 多次事务），但拓扑间的**相对差异与定性结论**由确定性的任务顺序和崩溃点保证，
> 重复 5 次的逐次数据见报告第 4 节。

<!-- BENCH_TABLE -->


## 8. 从实际资源状态核对作用域（audit）

`python3 -m delivery_executor.cli audit --state-dir <dir> --json` 输出
`ScopeReport`，包含 5 组检查：

1. `resource-row-scope`：每个资源行的最后写入 op 绑定的环境 == 资源行环境；
2. `resource-event-scope`：每条资源事件的 op 环境 == 事件环境；
3. `latest-receipt-state-convergence`：每个坐标**最新**成功/采纳回执的后状态与
   当前资源库一致（历史回执由检查 4 逐事件核对，不要求历史状态仍成立）；
4. `receipt-event-correspondence`：每张有对应资源事件的回执，动作/after-sha 与
   事件一致（`reconciled` 回执对应 `reconcile-adopt` 事件）；
5. `receipt-identity-binding` 与 `operation-scope-all-own-env`：回执身份 ==
   op 身份；每个 op 触达的坐标前缀都属于该 op 的环境。

有违例时 CLI 退出码为 4。测试与 demo 在每一步后都调用审计，最终必须全绿。

## 9. CLI 速查

```bash
python3 -m delivery_executor.cli init        --state-dir D [--json]
python3 -m delivery_executor.cli identity    --state-dir D [--json]
python3 -m delivery_executor.cli seed         --state-dir D [--envs test,staging] [--latency-scale 0] [--json]
python3 -m delivery_executor.cli deploy       --state-dir D --env test [--latency-scale 1] [--json]
python3 -m delivery_executor.cli rollback     --state-dir D --env test [--op OP_ID] [--json]
python3 -m delivery_executor.cli rollback-concurrent --state-dir D \
    --topology {shared,shared-pool2,per-env} [--workers N] \
    [--crash-gap test/config/edge-gateway] [--crash-after N] [--hard-crash] \
    [--metrics-out M.json] [--json]
python3 -m delivery_executor.cli recover      --state-dir D --topology per-env \
    [--env test] [--metrics-out M.json] [--json]
python3 -m delivery_executor.cli backup create --state-dir D --env test [--note ...] [--out B.json] [--json]
python3 -m delivery_executor.cli backup list   --state-dir D [--env test] [--json]
python3 -m delivery_executor.cli restore --state-dir D --backup B.json \
    [--context-env staging] [--strict-context] [--json]   # 作用域永远=备份 origin
python3 -m delivery_executor.cli receipts ingest <envelope.json> --channel-env test [--json]
python3 -m delivery_executor.cli receipts inbox-scan --channel-env test [--json]
python3 -m delivery_executor.cli receipts list [--env staging] [--json]
python3 -m delivery_executor.cli audit        --state-dir D [--json]   # 违例退出码 4
python3 -m delivery_executor.cli demo        [--state-dir state/demo] [--reports-dir reports] [--latency-scale 0]
python3 -m delivery_executor.cli benchmark    [--repeats 5] [--latency-scale 1.0] \
    [--state-root state/bench] [--reports-dir reports] [--report-name queue-recovery-benchmark]
```

退出码约定：`0` 成功；`1` 执行器错误/用法外的运行失败；`2` argparse 用法错误；
`3` 恢复作用域/完整性/身份拒绝；`4` 审计发现作用域违例；`77` 是注入的硬崩溃退出码。

## 10. 测试覆盖

`tests/` 下 34 个用例：

- `test_01_identity`：双环境 uuid 持久且不同、重开保持、同模板同名不同内容/实例标签、坐标命名空间隔离；
- `test_02_deploy_ledger`：部署落 op/3 步/3 张可验签回执、历史跨实例存活、篡改签名被拒；
- `test_03_rollback_scope`：单环境回滚不触碰另一环境（资源行 sha/最后写入者/事件三重核对）、重部署后回滚恢复前镜像、指定历史 op 补偿；
- `test_04_late_receipts`：错通道晚回执隔离且台账不动、身份矛盾重签信封被拒、正确通道幂等、未知 op/坏签名、inbox 扫描隔离、拒绝后审计仍干净；
- `test_05_backup_restore`：误导性上下文下非严格恢复仍只动 origin、严格拒绝且不建 op、篡改校验和拒绝、外来状态 uuid/密钥双层拒绝、staging origin 对称场景；
- `test_06_crash_recovery`：在途窗口崩溃后新执行器恢复并以 `reconciled` 采纳、死 worker 的 running 任务重置排空、`after_receipts` 触发点；
- `test_07_queues_benchmark`：拓扑规格、三种拓扑排空后的队列分布与审计、`run_matrix(repeats=1)` 报告契约与拓扑特有的恢复成本形态；
- `test_08_cli_subprocess`：真实子进程 init/seed/identity、硬崩溃 77 → recover → audit 全链路、严格恢复退出码 3、demo 24 项全过。

## 11. 设计边界

- “实际资源平面”在本执行器中由 `resources.sqlite` 模拟（持久化的配置期望态与
  事件流）；`Executor` 中对 provider 的调用点集中在 `execute_step` 的
  latency/mutation 钩子，替换为真实 K8s/配置中心客户端时，只需让 mutation 后
  提交的真实结果写入同一资源库、并保持“先落资源、后写回执”的顺序与幂等预检。
- HMAC 密钥是状态目录本地秘密；备份跨状态目录恢复时会先因密钥不同而验签失败，
  同密钥但 origin uuid 不同则在计划层被 `IdentityError` 拒绝——两层绑定。
- 队列是单进程多线程 + SQLite 持久抢占的本地执行器模型；`QueueRunner` 的 worker
  与 CLI 子进程崩溃语义已由硬崩溃测试覆盖，多机分布式队列不在本项目范围内。
