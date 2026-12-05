# 电商实时湖仓与数据治理平台

平台使用 Olist 电商数据集，覆盖数据回放、实时计算、治理和指标服务。九个源文件经 MySQL 与 Flink CDC 进入 HDFS 上的 Paimon，沿 ODS、DIM、DWD、DWS、ADS 分层处理，并通过 Doris、语义 API 和 Superset 提供查询。A 批覆盖交易，B 批扩展支付、客户和物流，C 批扩展评价和地域。

**交付状态（2026-12-05）** 核心功能已在本地隔离环境运行并对账，正式发布与全量验收仍待完成。

## 预期交付

| 模块 | 交付内容 |
| --- | --- |
| 基础设施与数据源 | 版本锁、部署和环境检查、九份源数据的契约与指纹、数据审计和可续跑的回放程序 |
| 湖仓与服务 | 五层建模、A/B/C 作业图、CDC 更新与删除、Paimon 快照与 Doris 服务表、业务对账 |
| 调度和发布 | DolphinScheduler 工作流及导出、Dinky SQL 审核、版本清单、状态登记、失败阻断、告警与恢复 |
| 数据治理和权限 | OpenMetadata 资产目录、术语、质量规则、血缘与影响分析、角色隔离和操作审计 |
| 指标与可视化 | 指标字典、带权限的语义查询 API、Superset 业务报表、Prometheus 指标和 Grafana 面板 |
| 运维与验收 | 固定快照补算、审批切换与回滚、备份恢复、持续负载测试及正式发布验收 |

## 已交付与实测

| 范围 | 本地测试结果 |
| --- | --- |
| 源数据与实时链路 | 九个数据文件均完成审计，主业务基线为 **99,441 笔订单**。A 批在隔离环境完成重建，27 个流作业取得 Checkpoint，另有 1 个有界作业完成。完整图的 47 个作业通过 Flink SQL 规划。 |
| 数据治理与服务 | 执行并发布 27 条质量规则及其结果，覆盖目录、术语和运行血缘。恢复后核对 11 个 ADS 视图、22 项业务结果与 20 个语义指标。Superset 实测 4 个看板和 5 张图表。 |
| 调度和角色 | 12 类工作流按 A/B/C 各形成一套原生定义，共 36 个定义，已完成导出和独立项目导入。实测依赖阻断、失败通知、状态恢复及本地角色拒绝场景。 |
| 补算和回滚 | 交易金额、支付、评价和物流已通过隔离审批、切换、增量验证与回滚。固定快照暂存覆盖物流 617 组、客户日汇总 6,122 组、地域交易 619 组、客户全生命周期 93,358 组，与源数据对账一致。 |
| 恢复与测试 | 联合恢复核验 35 张 Paimon 表、9 张 MySQL 源表及 12 张 Doris 服务表。最近一次 Docker 重启后，从健康 Savepoint 恢复 18 个 B/C 流作业，14 项业务对账无差异。26 项项目测试通过。 |
| 性能实测 | 订单和商品明细分别完成约 10、50、100 条/秒的隔离短批回放，六组端到端 P95 均低于 120 秒。端到端耗时从 MySQL 提交确认计至 Doris 首次返回正确结果。 |

## 待实现与待验收

- 客户日汇总、客户全生命周期和地域交易的代际切换与回滚尚待实现。
- 正式环境发布、补算切换及角色权限待验收。
- A/B/C 全图持续并发待验收。当前本地集群实测 40 个槽位，完整流图至少需要 45 个，批作业和查询还需额外容量。
- 异地独立数据服务与控制面的联合恢复待验收。现有证据覆盖同一宿主机上的双 Flink 集群和隔离命名空间恢复。
- 测试环境中历史损坏的 Checkpoint 文件仍待处置。

详见[逐项验收记录](reports/acceptance/status.md)、[实测证据](reports/audit/)和[组件版本锁](versions.lock.yaml)。

仓库包含源码、基础设施配置、调度定义、测试与验收证据。原始数据导入在本地进行。数据 ZIP 中须包含源契约指定的九个 CSV，导入器逐文件核对 SHA-256，并写入本地数据目录。运行时配置和账号凭据通过环境变量注入。

## 本地测试环境

使用 Python 3.12、Docker Desktop、单独的 MySQL 业务库和控制库、独立 Hive Metastore 后端。Compose 的核心服务使用独立项目名称、网络和数据卷。全部命令在项目根目录运行。

1. 安装 `requirements.txt`。用 `python -m ecommerce.prepare_source <Olist ZIP 路径>` 解压并校验数据。用 `python -m ecommerce.audit` 重算 CSV 基线。
2. 复制 `.env.example` 到 `.env`，设置重放、CDC、控制库、Doris 写入与查询等专用账号、密钥，以及 Hive 后端库密码。在 PowerShell 运行 `. ./scripts/Use-PlatformEnv.ps1 .env` 载入。
3. 运行 `python -m ecommerce.setup_jars` 下载并校验锁定的 JAR。运行 `docker compose --env-file .env -f infra/compose.mysql.yaml -f infra/compose.lakehouse.yaml up -d --wait` 启动核心服务。
4. 运行 `python -m ecommerce.replay init`、`python -m ecommerce.provision_mysql`、`python -m ecommerce.control init` 和 `python -m ecommerce.control init-lake --batch A`。Doris 可用后运行 `python -m ecommerce.deploy doris-init --batch A`。
5. 运行 `python -m ecommerce.release --batch A --compile` 通过 Flink 规划器校验。运行 `python -m ecommerce.replay dimensions --run-id olist-a`，用 `python -m ecommerce.deploy start --batch A --release lab-a --request lab-a-1` 从控制服务依赖图启动作业，再用 `python -m ecommerce.replay trade --run-id olist-a` 回放交易。任务失败时保持请求和回放身份稳定，检查注册表与 Flink 的实际状态。
6. 用 `python -m ecommerce.reconcile_source --batch A`、`python -m ecommerce.acceptance lake --batch A` 和 `python -m ecommerce.acceptance doris` 做独立对账。等 CDC、计算和 Sink 的 Checkpoint 完成后再采集正式结果。

MySQL 测试端口默认为 13306，Flink REST 为 18081，SQL Gateway 为 18083，Doris 为 19030。用单独的 Compose 项目、HMS 后端和 HDFS 路径部署正式命名空间。禁止同时从 Dinky 或手工提交命令启动控制入口已登记的目标表作业。

## 源码入口与证据

| 内容 | 入口 |
| --- | --- |
| 数据字典、源文件及主键 | `source/schema_contract.json` |
| 模型和 SQL | 业务模型 `ecommerce/model.py`、DDL 与 CDC/Sink `ecommerce/warehouse.py` |
| 控制与 API | Flink REST 客户端 `ecommerce/flink.py`、控制注册表 `ecommerce/control.py`、API `ecommerce/api.py` |
| 调度、目录、质量、血缘 | DolphinScheduler 工作流 `scheduler/workflows.py`、目录和血缘适配器 `ecommerce/metadata.py`、质量执行与发布 `ecommerce/quality.py` |
| 指标、BI 和运维 | 指标注册与编译 `ecommerce/semantic.py`、Superset 原生资产初始化 `ecommerce/superset_assets.py`、Grafana 看板 `dashboards/grafana/lakehouse.json`、补算暂存 `ecommerce/backfill.py` |
| 版本和报告 | 组件锁 `versions.lock.yaml`、验收记录 `reports/acceptance/status.md` |

用 `python -m unittest discover -s tests -v` 执行契约测试。用 `python -m uvicorn ecommerce.api:app --host 127.0.0.1 --port 18765` 启动 API；指标和控制入口分别使用环境变量里的 Bearer Token。

平台 API 的分析员、开发者、发布操作员、治理操作员和管理员使用独立 Bearer Token，变量见 `.env.example`。治理操作员可读取固定质量结果并凭较新的通过结果关闭事故，关单记录的身份由服务端配置。

## 平台服务

恢复联调可用 `python -m ecommerce.compatibility <本次演练编号>`。它在各组件内建立独立测试命名空间，执行插入、更新、保存状态、恢复以及删除，并对比 Paimon 和 Doris 结果。编号仅使用小写字母或数字，以字母开头。

跨 Flink 集群演练先用 `docker compose -f infra/compose.flink-recovery.yaml up -d` 启动独立恢复集群，再用 `python -m ecommerce.compatibility <新编号> --recovery-rest http://127.0.0.1:28081 --recovery-gateway http://127.0.0.1:28083 --report <新证据文件>`。脚本将 CDC 和有状态聚合的 Canonical Savepoint 从 HDFS 归档到 `local-state/recovery-state`，在另一套 JobManager、TaskManager 和 SQL Gateway 上恢复两个作业，核验新 Checkpoint 以及停机期间的删除和接管后的写入。该演练使用同一宿主机和同一套测试 MySQL、HDFS/Paimon、Doris。演练退出后可用 `docker compose -f infra/compose.flink-recovery.yaml stop` 停止恢复集群。

在已有 A 批对账结果的 `_test` 命名空间，可用 `ecommerce.deploy start --batch C --after A` 验证扩展作业，再运行 `ecommerce.acceptance extensions --batch C`。此入口读取已物化的 A 批数据，适合分时联调。

测试扩展作业在故障后可按原发布版本运行 `ecommerce.deploy start --batch C --after A --release <原版本> --request <恢复请求编号> --recover-failed-checkpoints`。控制入口从失败实例读取最新已完成的外部 Checkpoint，并记录恢复路径。重复同一次请求沿用相同编号。

如果 Flink JobManager 已重启并遗失历史作业记录，可用 `--recover-archived-checkpoints <清单>`。清单为按作业键索引的 JSON 对象，可引用经 HDFS 检查的 Checkpoint。Checkpoint 损坏时，收集清单可加 `--use-savepoints`，使用控制库已登记的同版本 Savepoint。恢复入口会核对原实例和版本，并拒绝为已有活动写入实例的作业提交恢复。

Docker 冷启动后，先确认 `hdfs dfsadmin -safemode get` 返回 `OFF` 再收集恢复清单。已失败的恢复实例可能有新的 JobID。若同版本旧实例仍持有所选 Checkpoint，可保留原清单并换用新的恢复请求编号重试。

非正常关闭后，先运行 `./scripts/Test-LakehouseStorage.ps1` 检查 NameNode 写入状态和三条存储路径。返回 12 时先处理存储问题再提交作业或部署表结构。`python -m ecommerce.checkpoint_manifest --batch C --after A --release <原版本> --output <清单路径>` 可收集末次成功作业的 HDFS 状态清单。

质量事故隔离演练入口为 `python -m ecommerce.quality_drill <独立场景库名>`，库名使用 `_scenario` 后缀。日常质量任务用 `python -m ecommerce.quality --gate --run-id <扫描编号>` 判定已入库结果，存在关键失败时返回 20。

WF02 用 `--run-dimensions --run-id <原始回放编号>` 导入维度，WF03 用 `--run-replay --batch <批次> --run-id <原始回放编号>` 回放并登记边界。也可单独运行 `python -m ecommerce.boundaries --batch <批次> --run-id <原始回放编号>`。任务核对 MySQL 提交与 ODS 固定快照的行数和金额。

WF05 用 `--run-quality --batch <批次> --run-id <质量运行编号> --boundary-id <边界编号>` 在登记的 Paimon 快照上扫描，随后同步 OpenMetadata 并执行发布门禁。直接运行 `python -m ecommerce.quality --observed --boundary observed:<编号> --run-id <质量运行编号>` 可进行在线抽查。门禁拒绝在线抽查结果或不完整的规则集合。

用 `python -m ecommerce.dinky_verify --task-id <作业编号> --expected-sql <审核文件>` 从 Dinky 读回已保存 SQL，核对文本并生成指纹。验收见作业版本校验记录。

- 监控用 `infra/compose.monitoring.yaml`，Prometheus 在 19090，Grafana 在 13300。Grafana 密钥通过环境配置注入。Alertmanager 把告警投递到 Compose 网络中的接收端，可用 `scripts/Test-MonitoringAlert.ps1` 在本地测试环境验证触发和投递。
- Dinky、DolphinScheduler 和 Superset 可按 `infra/compose.workbench.yaml` 的 `development`、`scheduler` 和 `bi` profiles 启动。Dinky 原生 SQL 调试可用 `python -m ecommerce.dinky_verify` 验证，从环境读取 `DINKY_USER`、`DINKY_PASSWORD` 和 `DINKY_TENANT_ID`。DolphinScheduler Worker 读取 `local-state/scheduler-env/platform.env` 中的容器网络地址和服务账号配置，文件以 LF 换行。通过 `python -m scheduler.workflows --submit` 登记离线工作流，用 `--run-read-only` 指定 WF07、WF08 或 WF11 进行只读演练。Superset 使用 Doris 只读账号，通过 `python -m ecommerce.superset_assets` 发布资产，用 `--verify` 实查图表。
- DolphinScheduler 本地实例使用 `scheduler-state` 和 `scheduler-logs` 数据卷保存调度记录和任务日志。`--schedule-read-only <工作流> --cron '<七字段 Quartz cron>'` 登记 UTC 定时触发，可用 `--schedule-end-utc` 指定结束时间。只读工作流任务允许重试一次，可通过 `DS_WARNING_GROUP_ID` 指定已配置的原生失败告警组。
- 首次部署时通过 DolphinScheduler 建立项目、调度用户和 Worker 租户，再设置 `DS_PROJECT`、`DS_USER` 和 `DS_TENANT`。工作流提交沿用已有账户。以管理账号的 `DS_ADMIN_TOKEN` 或 `DS_ADMIN_USER`、`DS_ADMIN_PASSWORD` 执行 `python -m scheduler.alerts`，将返回的告警组编号配置为 `DS_WARNING_GROUP_ID`。接收器使用 Compose 内网。用 `--drill-project-code <测试项目编号>` 验证失败通知与下游阻断。
- `python -m scheduler.export_workflows --project <项目名> --batch A --require-current --output <新导出文件> --report <新证据文件>` 通过 DolphinScheduler 3.2.2 原生导出接口保留工作流 JSON，并比较任务依赖和脚本与当前源码。A/B/C 三批的离线交付定义见 A 批 `scheduler/exports/olist_lakehouse_A.json`、B 批 `scheduler/exports/olist_lakehouse_B.json`和 C 批 `scheduler/exports/olist_lakehouse_C.json`。
- 在独立项目通过 DolphinScheduler 导入这些文件后，可给上述校验命令加 `--imported` 匹配原生导入生成的时间戳后缀，核对导入后的任务、依赖及脚本。
- Prometheus 从 DolphinScheduler 原生 Actuator 抓取指标。自定义容器名时，通过 `DS_PROMETHEUS_TARGET_FILE` 指定使用相同格式的目标文件。Grafana 的运行与队列面板展示工作流运行数、Worker 队列和任务派发失败率。
- 用 `python -m scheduler.workflows --stage-backfill --run-id <编号> --date-start <开始日期> --date-end-exclusive <结束日期> --snapshot-id <快照编号>` 提交 WF09。任务生成固定快照的暂存结果并逐日对账。
- 用 `python -m ecommerce.cutover --run-id <已验证补算编号> --scenario <新场景库名>` 演练补算切换。场景库名以 `_scenario` 结尾，切换目标从暂存证据读取。脚本克隆已核验的 Paimon 快照，重建聚合与 Doris 同步，切换场景视图后验证 MySQL CDC 插入、更新和删除，然后回滚视图。
- 控制 API 的 `POST /v1/backfills` 接受 `run_id`、`start`、`end_exclusive` 和 `snapshot_id`，由治理角色执行固定快照暂存。治理角色通过 `POST /v1/backfills/{run_id}/approve` 提交 `approval_id`、`scenario` 和演练 `manifest_sha`。审批记录绑定版本清单和暂存对账的 SHA-256。
- 发布角色用 `POST /v1/backfills/{run_id}/publish` 提交 `approval_id`。以 `GOVERNANCE_OPERATOR_PRINCIPAL` 和 `RELEASE_OPERATOR_PRINCIPAL` 配置审批人与执行人身份。提交的隔离演练清单必须包含暂存目标对应的 Flink 作业。演练切换、验证并回滚后，`GET /v1/backfill-publications/{approval_id}` 返回 `ROLLED_BACK` 和完整证据。相同执行人重试可读回原结果。
- B 批 `WF09` 暂存支付日汇总，C 批 `WF09` 暂存评价日汇总。用 `python -m scheduler.workflows --stage-backfill --batch <B或C> --run-id <新编号> --date-start <起始日> --date-end-exclusive <结束日> --snapshot-id <对应事实表快照>` 触发。也可在 `POST /v1/backfills` 的请求中指定 `target` 为 `dws.dws_payment_type_1d` 或 `dws.dws_review_order_1d`。场景切换覆盖 A 批交易金额、B 批支付日汇总与 C 批评价日汇总。
- `WF09` 可用 `--backfill-target` 指定物流、客户日汇总、客户全生命周期或地域交易目标，并用重复的 `--input-snapshot <事实表>=<快照编号>` 为每个输入指定快照。HTTP 请求对应字段为 `target` 与 `source_snapshots`。客户和地域任务按输入分别固定订单、订单商品快照。客户全生命周期从完整冻结历史重算，日期范围用于记录本次补算请求及验证范围。物流也可通过审批 API 执行场景切换与回滚。
- 用 `python -m ecommerce.a_rebuild --run-id <新演练编号> --output <证据 JSON>` 在测试环境重建完整 A 批状态。入口复用原作业拓扑、MySQL CDC 和 Doris 同步，等上游快照与源基准一致后，才从该快照初始化下游。证据包含真实 JobID、Checkpoint、业务对账和六张服务表的内容哈希。演练作业使用 RocksDB 状态后端和 32 MiB Paimon 写缓冲，订单事实、商品事实和卖家聚合使用并行度 2 和每槽 128 MiB 的 RocksDB 缓存。单机分时演练可加 `--pause-extensions`，源回放边界核对通过后为原 B/C 作业保存状态，演练结束后恢复并等待新 Checkpoint。
- Docker 或宿主机中断分时演练后，先确认 HDFS Savepoint 健康、HDFS 已退出安全模式、原 B/C 实例均已停止且登记了 Savepoint。此时可执行 `python -m ecommerce.deploy start --batch C --after A --release <原版本> --request <此次恢复编号> --restore-existing`，然后执行 `python -m ecommerce.acceptance extensions --batch C` 核对 14 项结果。一次恢复期间沿用同一个请求编号，以重用已提交的实例。
- 用 `python -m ecommerce.replay_latency --run-id <新编号> --count 150 --batch-size 10 --interval 0.1 --output <新证据文件>` 在隔离环境实测订单回放。每单沿用原始 Olist 的订单 ID，独立业务日期用于匹配 Doris 聚合，按 MySQL COMMIT 响应到首个结果正确的 Doris 查询统计 P50/P95。证据包含事务节奏、端到端吞吐、Paimon 快照、Flink Checkpoint、反压与 JVM 资源。
- 加 `--workload order_items` 实测商品明细。样本使用原始订单与商品序号组合键，每个业务日取一条明细。演练从已经物化的订单、商品和卖家表准备固定样本，经 MySQL CDC、DWD 明细、DWS 日汇总进入独立 Doris 库，按商品金额、已签收商品金额、运费和条数匹配可见时间。
- `python -m ecommerce.deploy capacity --batch C` 从 Flink REST 读取实际槽位，计算完整图的启动和稳态槽位下限。加 `--after A` 可检查以物化 A 批为前提的 B/C 子图。全图启动入口在注册槽位低于流作业下限时会在提交作业前退出。容量检查以单作业至少一个槽为基准，持续运行仍要实测资源和吞吐。
- 用 `python -m scheduler.project_access --run-id <新编号> --tenant <测试租户> --output <新证据文件>` 核验 DolphinScheduler 原生项目授权。使用本地测试调度器的管理员环境变量，分别登录开发、发布和治理三个测试账号，核验项目读取、写入和越权拒绝。
- Dinky 开发账号通过原生租户成员和角色授权进入测试空间。普通账号验收涵盖保存任务、读取目录、SQL 调试、账号管理拒绝和未授权租户的任务读取。OpenMetadata 的质量治理角色对 `testCase` 授予 `ViewAll` 和 `EditAll`，只读角色保留查看权限并拒绝编辑。
- 用 `python -m ecommerce.geography_repair --run-id <演练编号> --boundary <C 批已对账边界>` 重建测试地理维表。入口先核对暂存表和邮编映射，为上一快照建立回滚标签，再发布并复检维表。
- Q13 和 Q14 对照固定 DWD/DWS 快照逐日核对订单、金额、运费和明细。Q15 按 `QUALITY_FRESHNESS_SECONDS` 核对实际 Checkpoint 和重放可见性，Q27 用左关联统计 `UNKNOWN` 且核对订单无丢失。证据记录在控制库的 `quality_rule_evidence`，门禁会检查必需证据是否齐全。
- `python -m scheduler.workflows --publish-quality --batch <批次> --run-id <已扫描编号>` 先验证已保存的固定边界门禁，再通过 WF05 发布质量结果并逐条从 OpenMetadata 读回。
- 用 `python -m scheduler.backup_state <新备份目录>` 停止本地 DolphinScheduler 测试实例，备份 H2 状态文件，恢复服务并在独立目录校验工作流、实例和任务计数。
- WF01 首先核验批准清单。由发布审批人从干净的 Git 提交运行 `python -m ecommerce.release --batch <批次> --manifest <文件> --approved-by <审批人>`，然后按输出 SHA-256 将文件命名为 `<SHA-256>.json` 并放入只读清单挂载。在调度机执行 `python -m scheduler.workflows --run-release --batch <批次> --release <SHA-256> --run-id <编号>`。
- 在隔离测试环境可用 `ecommerce.release --rehearsal` 生成演练清单，使用 `scheduler.workflows --check-release --batch <批次> --release <SHA-256> --run-id <编号>` 实查校验和 Flink 规划。正式发布入口拒绝演练清单。
- Dinky 1.1.0 可以用 `python -m ecommerce.dinky_verify --task-id <任务编号> --expected-sql <审核稿> --export-sql source/dinky/<作业键>.sql` 从已保存任务导出审核 SQL。发布入口把这份文件与对应作业实际部署语句比对，并在发布清单记录文件哈希。
- 用 `python -m scheduler.workflows --run-control-backup --run-id <编号>` 提交 WF10 的控制库备份和校验任务。`DS_TENANT` 对应的 Worker 用户拥有 `scheduler-backups` 卷的访问权限。
- 核验控制库备份后，可用 `python -m ecommerce.backup <备份文件> --restore-to <新库名_restore>` 恢复。Windows 可加 `--mysql-container <MySQL 容器名>` 使用容器自带客户端，恢复账号来自 `RESTORE_USER` 和 `RESTORE_PASSWORD`。仅向控制账号授予恢复库的 `SELECT` 后，用 `python -m ecommerce.control_inventory <恢复库> --batch C --after A --expect HEALTHY` 核对新实例的 Flink JobID、提交身份和外部 Checkpoint。
- 在独立调度项目中运行 `python -m scheduler.control_restore <新编号> --historical <历史恢复库> --current <近期恢复库>` 可顺序检查旧登记已过期、近期登记仍对应健康流作业。加 `--reject-stale` 验证旧登记被当作当前实例时会触发失败并阻断下游任务。加 `--serving <恢复的 Doris 库> <恢复的 Paimon Catalog>` 可在控制库核验完成后执行恢复报表对账。
- 用 `python -m ecommerce.hms_backup <备份文件> --restore-database <新库名>` 演练 Hive Metastore 的 PostgreSQL 原生备份和恢复。恢复库以 `_restore` 结尾，脚本对照数据库、表和存储描述符数量。
- 给 `ecommerce.hms_backup` 增加 `--component openmetadata` 可备份 OpenMetadata PostgreSQL 数据。使用 `python -m ecommerce.source_backup --help` 和 `python -m ecommerce.doris_backup --help` 查看 MySQL 源库和 Doris 服务表的隔离备份恢复入口。备份文件放在未跟踪目录并按业务数据权限保护。
- 配置恢复归档中已有的测试管理员邮箱和密码为 `OPENMETADATA_RESTORE_ADMIN_EMAIL` 和 `OPENMETADATA_RESTORE_ADMIN_PASSWORD`。用 `python -m ecommerce.openmetadata_restore --run-id <新编号> --archive <归档文件> --archive-report <备份校验记录> --output <新证据文件>` 在独立 Compose 项目恢复 PostgreSQL，使用原生 API 重建表、流水线、术语和质量用例的搜索文档，并按实体 ID 验证结果。
- 用 `python -m ecommerce.paimon_backup --name <演练编号> --snapshot <快照编号> <新归档文件>` 归档交易明细的固定 Paimon 快照。脚本将归档写到宿主机，在新 HDFS 路径恢复文件，用 Flink 比较恢复数据与源快照的全量行指纹。
- 用 `python -m ecommerce.warehouse_recovery --name <演练编号> --archive <新归档文件> --mysql-report <源库恢复证据> --doris-report <服务库恢复证据> --output <新证据文件>` 演练联合数据恢复。入口在测试仓库创建 HDFS 快照，导出六层核心数据，在独立 HDFS 路径验证 Paimon 快照，并与已隔离恢复的 MySQL、Doris 对账。物理传输成功后可加 `--verify-existing <原回执>`，沿用原演练编号和归档，写入新的证据文件。
- 用 `python -m ecommerce.warehouse_recovery --name <新编号> --reopen-reports <联合恢复通过的证据> --output <新证据文件>` 在独立 Doris 库重建报表和语义指标依赖的视图，给测试分析师授予只读权限，并核对恢复与原环境的业务和语义查询。
- 用 `python -m scheduler.workflows --run-stop-restore --batch <批次> --job-key <作业键> --release <当前版本> --run-id <编号>` 触发 WF12。调度依次保存状态、恢复同一版本、等待 Checkpoint 并做该批次业务对账。
- 用 `python -m scheduler.workflows --run-stream-health --batch <批次>` 触发 WF04，检查全部该批次流作业。分时验证扩展链路时可加 `--after A`，仅检查采用已物化 A 批基线的 B/C 流作业。
- OpenMetadata 适配器采用 v1.12 API。使用版本锁中的官方 PostgreSQL Compose 与 `infra/compose.openmetadata-local.yaml` 启动本地测试服务。设置库和 schema 的 FQN 以及授权 Token 后，用 `python -m ecommerce.metadata --bootstrap --batch A` 创建命名空间并采集，用 `--glossary` 同步术语。用 `python -m ecommerce.quality --run-id <扫描编号> --publish` 登记用例并发布已保存的结果。
- Windows Docker Desktop 的治理启动入口为 `./scripts/Start-Governance.ps1`。可先加 `-CheckOnly` 查看 WSL 可用内存；本地联调预留 4.5 GiB，Compose 限制各治理服务的 CPU、进程内存与 JVM 堆。
- `python -m ecommerce.metadata --flink-run <作业键>` 同步一个已登记实例。WF06 调用 `python -m ecommerce.metadata --flink-runs --batch <批次>` 同步并逐个读回该批次所有已登记实例。Flink 无法查询的旧非终态实例标记为 `UNKNOWN`，同时保留控制库原状态、JobID 和发布版本。
- 用 `python -m ecommerce.maintenance dwd.dwd_trade_order_item --review-retention-before <快照编号>` 查看保留保护。该入口按每张表自己的快照编号检查 Paimon 消费位点与标签，返回阻断原因供维护审批。
- 用 `python -m ecommerce.maintenance dwd.dwd_trade_order_item --review-orphans-before-utc <UTC截止时间>` 运行 Paimon 孤儿文件预览。预览采用单表、单并发、仅 dry-run 的原生调用。
