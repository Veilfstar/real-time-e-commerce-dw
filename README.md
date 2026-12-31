# 电商实时湖仓与数据治理平台

从一笔订单写入 MySQL，到分析员在 Doris 查到当天成交额，中间经历了哪些计算？如果工作节点停机，怎样确认恢复后的金额仍然正确？

本项目用九张电商源表重放交易、支付、物流和评价事件。Flink CDC 采集变更，Paimon 保存明细与聚合快照，Doris 服务看板和指标 API。控制库记录每次发布、作业实例和恢复点，验收程序从源表独立核算结果。

[本地启动](#本地启动) · [交付清单](#交付清单) · [查询指标](#查询指标) · [复现压测](#复现压测) · [故障恢复](#故障恢复) · [逐项验收记录](reports/acceptance/status.md)

## 当前可以验证什么

**2026-12-31 · 本地 Docker 测试环境。** A 批使用已物化结果，B/C 批运行 18 个流作业。本次先压测，再调整容量并演练主工作节点停机。两个阶段分别记录。

| 验证问题 | 实测结果 | 原始证据 |
| --- | --- | --- |
| 两条交易链路并发时，数据多久可见？ | 18 个业务流加 8 个回放流，持续发送 180 秒。订单 P95 为 30.641 秒，商品明细 P95 为 32.047 秒 | [压测汇总](reports/audit/dec31_guard_soak.json) |
| 写入后能否核对每一层？ | 每条链路写入 600 条，ODS、DWD、DWS、Doris 各核对到 600 行，逐日聚合差异为 0 | [订单](reports/audit/dec31_guard_orders.json) · [商品明细](reports/audit/dec31_guard_order_items.json) |
| 主工作节点离线，剩余容量够吗？ | 两个节点从 40 + 8 槽调整为 40 + 20 槽。主节点离线时，18 个流的槽位缺口从 10 降至 0 | [调整前](reports/audit/dec31_capacity_before.json) · [调整后](reports/audit/dec31_capacity_after.json) |
| 真正停掉主工作节点后发生了什么？ | 备用节点独立接管 18 个流，JobID 全部保留。切换期间累计 31 次检查点失败，之后所有流生成新检查点，22 项业务对账无差异 | [停机前](reports/audit/dec31_failover_before.json) · [单节点接管](reports/audit/dec31_failover_single.json) · [重启后对账](reports/audit/dec31_failover_after.json) · [稳定性复查](reports/audit/dec31_failover_stable.json) |

**验收范围**　完整作业图有 45 个流作业和 2 个有界作业。已完成全图规划校验、分批运行和上述单节点演练。45 个流同时持续运行、带压故障切换与生产发布仍待验收。

## 一笔订单如何进入报表

```mermaid
flowchart LR
    CSV["九份 CSV"] --> Replay["校验与断点回放"] --> MySQL[("MySQL")]
    MySQL --> CDC["Flink CDC"]
    subgraph Lake["Paimon · HDFS · Hive Metastore"]
        ODS["ODS 原始变更"] --> DWD["DWD 业务明细"]
        ODS --> DIM["DIM 维度"] --> DWD
        DWD --> DWS["DWS 主题汇总"]
    end
    CDC --> ODS
    DWS --> Doris[("Doris 服务表")]
    DWD -->|外部目录| Doris
    Doris --> ADS["ADS 视图"] --> BI["Superset"]
    Doris --> API["指标 API"]
    DS["DolphinScheduler"] --> Control["发布与恢复控制"] --> CDC
    Lake -.-> OM["OpenMetadata 目录、血缘和质量"]
    Control -.-> Monitor["Prometheus 与 Grafana"]
```

交易链路先关联订单和客户，再把订单行与商品、卖家维度关联。订单数按订单粒度统计，商品金额按明细粒度汇总。支付单独保留支付序号，验收时还要按日期和支付方式核对金额与笔数，避免多笔支付与多行商品直接关联造成重复累计。

| 批次 | 业务范围 | 数据基线与验证方式 |
| --- | --- | --- |
| A | 订单、商品、客户、卖家、品类 | 99,441 笔订单、112,650 行商品明细。核对订单状态、商品金额和运费 |
| B | 支付、客户分析、物流 | 103,886 条支付明细，按日期和支付方式核对 2,276 组结果 |
| C | 评价、地域分析 | 99,224 条评价、1,000,163 条地理记录。核对评价与地域汇总 |

[源文件审计](reports/audit/source_audit.json)共统计 **1,550,922 行**，包含地理记录和维度数据。[支付恢复核验](reports/audit/payment_recovery_verified.json)记录了从明细到服务表的比对过程。原始数据、账号密钥、运行卷和本地依赖不随源码发布。

## 交付清单

| 模块 | 预期交付 | 已交付与验证 | 后续验收 |
| --- | --- | --- | --- |
| 数据接入 | 文件契约、可续跑回放、增删改采集 | [九表契约](source/schema_contract.json)、[回放程序](ecommerce/replay.py)、[并发更新与停机删除](reports/audit/v3_item_concurrent_mutations.json) | 持续高负载下的积压与追平 |
| 湖仓计算 | 五层模型、快照管理、服务表同步 | [业务 SQL](ecommerce/model.py)、[47 个作业规划校验](reports/audit/dec03_release_candidate_sql_compile.json)、[作业依赖图](ecommerce/deploy.py) | 全图并发、内存上限与节点冗余 |
| 发布调度 | SQL 审核、版本校验、工作流、重试和告警 | Dinky 审核入口、[发布控制](ecommerce/control.py)、[三批共 36 个工作流定义](scheduler/exports/)、[失败通知](reports/audit/dolphinscheduler_failure_notification.json) | 正式账号及生产发布流程 |
| 数据治理 | 目录、业务术语、质量、血缘、影响分析 | [资产与血缘](ecommerce/metadata.py)、[27 条质量规则发布和读回](reports/audit/dolphinscheduler_wf05_all_quality_rules.json)、[质量事故演练](reports/audit/quality_incident_drill.json) | 正式角色授权及跨环境复核 |
| 分析服务 | 统一指标口径、查询权限、可视化 | [20 项语义指标](ecommerce/semantic.py)、[HTTP API](ecommerce/api.py)、[Superset 看板](reports/audit/superset_assets.json)、[Grafana 面板](dashboards/grafana/lakehouse.json) | 多用户持续查询与资源限额 |
| 补算与恢复 | 固定快照重算、审批、切换、回滚、备份恢复 | [补算发布](ecommerce/backfill_publication.py)已演练交易金额、支付、评价、物流。支持[同机双集群恢复](ecommerce/compatibility.py) | 客户日汇总、客户生命周期、地域交易切换与回滚，异地独立恢复 |

## 本地启动

以下命令使用 PowerShell、Python 3.12 和 Docker Desktop 的 Linux 容器，在仓库根目录执行。先运行单元测试，再准备数据和服务。镜像、连接器及校验值见[版本锁](versions.lock.yaml)。

### 1. 安装与自检

```powershell
python -m venv .venv
. .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
Copy-Item .env.example .env
```

首次配置时填写 `.env` 的数据库账号、密码、Hive 后端密码及各角色令牌。回放、CDC、控制库、Doris 写入和查询使用独立账号。保留本地测试库的 `_test` 后缀。已有配置时跳过复制步骤。

### 2. 准备数据与核心服务

将下面的数据路径替换为本机包含九份原始 CSV 的 ZIP。压缩包内的子目录和文件名须匹配[契约中的 path 字段](source/schema_contract.json)，允许多一层外部目录。导入程序按相对路径和 SHA-256 校验，发现缺失、重复或内容冲突会停止。

```powershell
. ./scripts/Use-PlatformEnv.ps1 .env
python -m ecommerce.prepare_source "D:\data\ecommerce.zip"
python -m ecommerce.audit
python -m ecommerce.setup_jars
docker compose --env-file .env -f infra/compose.mysql.yaml -f infra/compose.lakehouse.yaml up -d --wait
./scripts/Test-LakehouseStorage.ps1
```

存储检查应显示 `name_node_writable=true`，仓库、Savepoint 和 Checkpoint 路径均为 `HEALTHY`。Flink 控制台默认位于 [localhost:18081](http://127.0.0.1:18081)。调度、治理和监控按需独立启动，配置位于 [infra](infra/)。

### 3. 初始化 A 批并回放交易

```powershell
python -m ecommerce.replay init
python -m ecommerce.provision_mysql
python -m ecommerce.control init
python -m ecommerce.control init-lake --batch A
python -m ecommerce.deploy doris-init --batch A
python -m ecommerce.release --batch A --compile
python -m ecommerce.deploy capacity --batch A
python -m ecommerce.replay dimensions --run-id demo-a
python -m ecommerce.deploy start --batch A --release lab-a --request lab-a-1
python -m ecommerce.replay trade --run-id demo-a
```

首次启动需等待维度、事实和汇总作业完成检查点。中断后先查看已登记实例，续跑时保持同一请求编号和回放编号。使用 `python -m ecommerce.deploy graph --batch C` 查看完整依赖关系。

### 4. 独立核对结果

```powershell
python -m ecommerce.reconcile_source --batch A
python -m ecommerce.acceptance lake --batch A
python -m ecommerce.acceptance doris
```

检查报告中的 `differences`。A 批通过后，在已有 A 批物化数据的测试库中可单独启动 B/C 扩展图。`--after A` 跳过已经物化的部分，不会停止原有流。部署前确认容量和内存足够，保留原作业时需要额外资源。

```powershell
python -m ecommerce.control init-lake --batch C
python -m ecommerce.deploy doris-init --batch C
python -m ecommerce.release --batch C --compile
python -m ecommerce.deploy capacity --batch C --after A
python -m ecommerce.replay B --run-id demo-b
python -m ecommerce.replay C --run-id demo-c
python -m ecommerce.deploy start --batch C --after A --release local-test-extensions-v1 --request extension-1
```

等待扩展图追平后运行 `python -m ecommerce.acceptance extensions --batch C` 和 `python -m ecommerce.acceptance payments`。支付核验期间要暂停源端写入，binlog 位置变化会中止本次核验。

地理维表由有界作业生成。若 ODS 首次快照尚未完整就开始构建，后续到达的地理记录可能缺失。发布前检查 Q27。历史演练曾发现 13,442 个缺失键，处理过程见[固定快照重建和对账](reports/audit/geography_dimension_repair.json)。

## 查询指标

在载入环境变量的终端运行服务。

```powershell
python -m uvicorn ecommerce.api:app --host 127.0.0.1 --port 18765
```

在另一个终端查询 2018 年 7 月每日商品金额和运费。时间范围左闭右开。

```powershell
. ./scripts/Use-PlatformEnv.ps1 .env
$headers = @{ Authorization = "Bearer $env:SEMANTIC_API_TOKEN" }
$body = @{
    metrics = @("item_amount", "freight_amount")
    dimensions = @("biz_date")
    time_range = @{ start = "2018-07-01"; end_exclusive = "2018-08-01" }
    allow_daily_rollup = $true
} | ConvertTo-Json -Depth 4
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:18765/api/v1/metrics/query" -Headers $headers -ContentType "application/json" -Body $body
```

响应的 `data` 返回指标值，`sources` 列出实际读取的表。默认读取明细。允许使用日汇总后，符合口径的商品金额、已交付金额、运费和明细行数可以走 Doris 汇总表。日汇总有独立同步延迟，按商品或卖家分组仍读取明细。

| 入口 | 用途 |
| --- | --- |
| `GET /api/v1/metrics` | 查看指标定义和可用维度 |
| `GET /api/v1/metrics/{metric_id}/lineage` | 追溯指标来源 |
| `GET /v1/jobs/{job_key}/status` | 核对实例、版本与运行状态 |
| `GET /v1/quality/runs/{run_id}` | 查看指定质量批次结果 |
| `POST /v1/backfills` | 申请补算，审批和发布通过独立接口完成 |

查询、开发、发布、治理和管理角色使用独立凭据。更多参数见[接口定义](ecommerce/api.py)。

## 复现压测

准备已初始化的测试库、源数据和至少 10 个空闲槽位。若要重现本轮混合负载，还需先运行 18 个 B/C 作业。每次换用新前缀，避免复用旧表和证据文件。

```powershell
python -m ecommerce.soak --prefix trial_001 --seconds 180 --count 600 --min-background 18 --fast-visibility --stall-seconds 120
```

两条链路各取 600 个不同业务日期的样本，每事务 5 条。端到端延迟从 MySQL 提交确认算到 Doris 首次查到正确结果，轮询间隔为 2 秒。固定样本数下，延长时长会降低发送速率。短批吞吐和持续负载分别计量。

- 查看 `reports/audit/trial_001_soak.json` 的 `accepted`、`issues` 和进程退出码。两路发送时长均需达到计划的 95%，重叠至少 80%，P95 上限为 120 秒。
- 每轮等待约 15 秒后核对后台作业身份和检查点。采样失败、原作业消失、出现同名新实例、恢复计数变化或检查点超过阈值未推进，都会保留失败记录。进程结束时再次核对原作业，确认回放流已退出。
- `--compact-after` 在压测验收通过后合并符合条件的隔离小文件。也可运行 `python -m ecommerce.compact_replay reports/audit/trial_001_orders.json --output plan.json` 预览，实际执行需更换输出路径并追加 `--apply`。

### 已做过的性能对照

| 改动 | 测量条件 | 结果与代价 |
| --- | --- | --- |
| 调整交易链路可见性 | 18 个后台流，双链路各 600 条，90 秒。检查点周期从 10 秒调到 5 秒，同时缩短快照发现间隔 | 订单 P95 从 54.610 降至 30.343 秒，明细从 59.860 降至 31.156 秒。[基线](reports/audit/visibility_10s_soak.json) · [快速配置](reports/audit/visibility_5s_soak.json) |
| 控制 Paimon 小文件 | 在回放结束后合并六张隔离表，核对快照行数与全量哈希 | 当前文件从 16 个降至 8 个。合并耗时另计，保留历史快照。[订单](reports/audit/compact_5s_orders.json) · [明细](reports/audit/compact_5s_order_items.json) |
| 复用 Doris 查询连接 | 单进程、8 并发，每轮 48 请求，取三轮 P95 中位数 | P95 从 51.696 降至 44.435 毫秒，预热后建连从 144 次降至 21 次。[HTTP 对照](reports/audit/v3_semantic_pool_perf.json) |

这些数值描述本机样本。要重新测量查询路径，可运行 `python -m ecommerce.semantic_benchmark --output pool.json`，或加 `--daily-rollup` 并更换输出文件。连接池由 `DORIS_QUERY_POOL_SIZE` 控制，默认 8，设为 0 可做对照。

## 故障恢复

### 先判断容量是否够用

```powershell
docker compose --env-file .env -f infra/compose.mysql.yaml -f infra/compose.lakehouse.yaml --profile capacity up -d --no-deps taskmanager-extra
python -m ecommerce.deploy capacity --batch C --after A --require-n-minus-one
python -m ecommerce.deploy capacity --batch C --require-n-minus-one
```

第一项检查针对已有 A 批物化结果的扩展作业，第二项针对完整图。检查按每个流一个槽位估算，容量不足返回 20。示例配置主节点为 48 槽，本次实测集群沿用 40 槽主节点，扩展节点为 20 槽、3072 MiB。

| 字段 | 解释 | 本轮完整图检查 |
| --- | --- | --- |
| `registered_slots` / `available_slots` | 注册总量 / 当前空闲 | 60 / 42 |
| `startup_slot_shortfall` | 保留已有负载，再冷启动一套完整作业图的缺口 | 3 |
| `single_worker_loss.live_shortfall` | 失去最大节点后，当前在跑的负载缺多少槽位 | 0 |
| `single_worker_loss.graph_shortfall` | 失去最大节点后，单独承载目标图还差多少槽位 | 25 |

[完整容量报告](reports/audit/dec31_capacity_full.json)区分了当前运行负载与计划部署负载。槽位检查不会保证内存、吞吐量或磁盘充足。

### 验证工作节点接管

仅在隔离测试环境执行。先结束其他回放，确认目标集群只运行 18 个扩展流。下列三个命令均为只读检查，分别在停机前、一个节点离线期间和重新注册后执行。

```powershell
python -m ecommerce.worker_check --output before.json
python -m ecommerce.worker_check --before before.json --during-loss --output single.json
python -m ecommerce.worker_check --before before.json --output after.json
```

检查原 JobID、离线节点占用槽位、恢复计数、恢复点和新检查点。最后一次还会核对业务结果。此次接管验证在无持续源端写入时完成。单机双 TaskManager 仍共享宿主机和底层存储。

### 冷启动和状态损坏

1. 运行 `./scripts/Test-LakehouseStorage.ps1 -FullScan`。安全模式开启或路径异常会返回 12。先查明未上报块、损坏文件和受影响的业务路径。
2. 本次隔离区仍有 63 个损坏块。[启动保护程序](ecommerce/storage_startup.py)仅用于已确认的单 DataNode 测试事故。使用独立核验过的路径与块编号摘要执行 `python -m ecommerce.storage_startup --inventory-sha256 $digest --output check.json`。默认只检查。人工安全模式、清单变化或业务路径异常都会阻断。确认可恢复后，换用新输出文件并加 `--apply`。退出安全模式不会修复损坏块。[本次记录](reports/audit/dec31_startup.json)
3. JobManager 丢失作业登记时，按控制库原发布版本预检。确认计划后执行恢复，保留审计日志。

```powershell
python -m ecommerce.auto_recovery --release local-test-extensions-v1
python -m ecommerce.auto_recovery --release local-test-extensions-v1 --apply --watch-seconds 3600 --output recovery.jsonl
```

上面的版本号来自本地演练，其他环境需与实例登记一致。程序拒绝版本冲突、重复写入和无法确认的提交。仅支付明细检查点损坏时可显式启用 `--recover-payment`，核对同版本恢复历史、上游快照时间和源端明细。只有明确发生 binlog 过期且源端静默时，才考虑 `--align-expired`，它会先核对受支持的三个 CDC 源表与 ODS。

## 代码与证据导航

| 需要排查的问题 | 入口 |
| --- | --- |
| 源数据为什么被拒绝 | [数据契约与类型](ecommerce/source.py) · [基线审计](ecommerce/audit.py) |
| 一个作业由谁启动、如何避免重复提交 | [调度定义](scheduler/workflows.py) · [发布校验](ecommerce/release.py) · [控制库](ecommerce/control.py) |
| 金额或指标发生变化 | [模型 SQL](ecommerce/model.py) · [指标编译](ecommerce/semantic.py) · [业务对账](ecommerce/acceptance.py) |
| 如何定位质量事故 | [质量检查](ecommerce/quality.py) · [目录和血缘](ecommerce/metadata.py) · [监控配置](infra/monitoring/) |
| 如何核验恢复点 | [检查点清单](ecommerce/checkpoint_manifest.py) · [恢复控制](ecommerce/auto_recovery.py) · [工作节点验收](ecommerce/worker_check.py) |
| 哪些已通过，哪些仍有风险 | [验收记录](reports/acceptance/status.md) · [原始报告](reports/audit/) · [测试用例](tests/) · [许可文件](licenses/) |
