# V2.1 实际验收状态

当前工作区为实现与联调环境。A、B、C 业务数据链路已有实际对账结果，平台正式发布门槛尚未全部通过。

| 范围 | 状态 | 证据 |
| --- | --- | --- |
| 九个原始 CSV 哈希、类型、行数、金额与数据异常 | PASS | [源审计输出](../audit/source_audit.json) |
| MySQL 九表完整读取及对账 | PASS | [A 批](../audit/mysql_batch_a.json)、[九表](../audit/mysql_batch_c.json) |
| A 批暂停后恢复及重复执行 | PASS | 500 笔订单后保留断点，续跑至 99,441 笔订单，再次执行维持 212,091 条交易事实记录 |
| A 批全量 CDC 初始快照与六张 ODS 行数 | PASS | [Paimon 快照](../audit/paimon_batch_a.json) |
| HDFS、Hive-backed Paimon 建表、Doris 内表和视图 DDL | 实跑 | 见 [组件锁](../../versions.lock.yaml) 和 [Flink 作业记录](../audit/flink_batch_a_jobs.jsonl) |
| A/B/C Flink SQL 规划 | PASS | [当前源码编译结果](../audit/dec03_release_candidate_sql_compile.json)记录真实 Flink Gateway 规划器通过的 47 个作业 |
| A 批 Doris 内表和 Paimon 外表对账 | PASS | [八项对账](../audit/doris_batch_a.json)。释放本项目辅助服务内存后，订单、商品金额和运费等指标均与源基线一致 |
| A 批全量隔离重建 | PASS | [全图验收](../audit/dec03_a_preflight_full_rebuild.json)记录 27 个流作业的新 Checkpoint 和 1 个已完成的有界作业。19 个固定输入快照、14 项业务基准和 6 张 Doris 与 Paimon 的全量行指纹验证通过 |
| 跨层 Changelog、Doris 更新删除与恢复 | PASS | [隔离演练](../audit/changelog_restore.json)验证插入 25.30、更新到 31.90、保存并恢复 Flink 状态后删除。Paimon 与 Doris 的汇总同步撤回 |
| B/C 批业务结果 | PASS | 从已物化的 A 批快照运行 19 项新增作业，[十四项源数据对账](../audit/warehouse_extensions.json)一致，[RFM](../audit/customer_rfm.json)使用 2018-10-18 固定业务基准日 |
| B/C 批分时恢复 | PASS | 18 个流作业从 [HDFS Savepoint](../audit/extensions_governance_savepoints.jsonl) [恢复](../audit/extensions_restored_jobs.jsonl)，[恢复后的十四项对账](../audit/warehouse_extensions_after_restore.json)仍全部一致 |
| B/C 批失败后从 Checkpoint 恢复 | PASS | 资源压力期间 Flink 出现心跳和 Checkpoint 超时。18 个失败的流作业按原发布版本从 HDFS Checkpoint 恢复，[18 个新实例](../audit/extensions_checkpoint_recovery_verified.json)在演练结束时处于 `RUNNING` 且均有新的已完成 Checkpoint，[十四项业务对账](../audit/extensions_after_checkpoint_recovery.json)无差异 |
| Docker 重启后恢复 | PASS | 新 JobManager 没有各作业的历史记录。对照控制库和 HDFS `_metadata` 目录确认原实例和版本后，从外部 Checkpoint [恢复 18 个 B/C 流作业](../audit/docker_restart_extensions_jobs.jsonl)，[十四项业务对账](../audit/docker_restart_extensions_reconcile.json)无差异 |
| WF12 受控停启 | PASS | [原生实例 12](../audit/dolphinscheduler_wf12_stop_restore.json)保存评价 CDC 的 Savepoint、恢复同版本的新 JobID、等待 Checkpoint 后执行 C 批对账。[WF04 扩展链路检查](../audit/dolphinscheduler_wf04_extended_health.json)在已物化 A 批基线上核验了 18 个 B/C 流作业和已完成的 Checkpoint |
| A 批语义指标 | PASS | [十个指标真实查询](../audit/semantic_all_a.json)均符合源基准。[HTTP 请求](../audit/semantic_batch_a.json)验证未授权与非法跨粒度组合拒绝 |
| BI | 实跑 | [Superset 资产](../audit/superset_assets.json)和[图表真实查询](../audit/superset_queries.json)覆盖四个原生看板、五张图表。三张排名表从已存在的 Paimon 数据补齐并[逐表对账](../audit/doris_rank_recovery.json) |
| DolphinScheduler | 部分通过 | [持久化实例](../audit/dolphinscheduler_durable_definitions.jsonl)登记十二类原生定义。[原生运行记录](../audit/dolphinscheduler_durable_instances.json)验证 WF07、WF08、定时触发、重试和依赖阻断。[WF02 与 WF03 C 批](../audit/dolphinscheduler_replay_boundaries.json)成功。[WF05 C 批](../audit/dolphinscheduler_wf05_governance.json)扫描、发布和门禁成功，[WF06 C 批](../audit/dolphinscheduler_wf06_governance.json)目录、血缘和术语同步成功。WF09、WF10、WF11 的证据分别见对应验收项。WF01 的正式发布待验收 |
| 固定边界与质量门禁 | PASS | [A 批 16 条](../audit/quality_manual_boundary_a.json)为 13 PASS、3 WARN，[B 批 23 条](../audit/quality_manual_boundary_b.json)为 16 PASS、7 WARN，[C 批 27 条](../audit/quality_manual_boundary_c.json)为 19 PASS、8 WARN。Q13/Q14 的订单与商品金额逐日对账无差异。Q15 将旧 A 批作业心跳缺失记录为 WARN。Q20 的 303 笔金额差异和 Q26 的 261,831 条地理重复与原始 CSV 审计一致。 |
| Q27 地理维表与事故闭环 | PASS | [原门禁](../audit/quality_full_boundary_c.json)发现 13,442 个维表键缺失。[暂存重建与发布](../audit/geography_dimension_repair.json)将地理维表更新到快照 4，为快照 2 保留回滚标签。修复后 99,441 笔订单全部保留，278 笔标记 UNKNOWN，[原事故](../audit/geography_incident_closed.json)通过更新的扫描结果关闭。用原失败记录重放门禁，真实 [调度实例 22](../audit/dolphinscheduler_q27_failure_delivery.json)阻断下游并送达质量告警。 |
| OpenMetadata 目录、血缘和质量结果 | 实跑 | [WF05 实例 23](../audit/dolphinscheduler_wf05_all_quality_rules.json)通过完整 C 批门禁，发布并逐条读回 Q01–Q27。[WF06 实例 21](../audit/dolphinscheduler_wf06_runtime_lineage.json)成功同步目录、术语和运行血缘。[47 个已登记实例的 API 回读](../audit/openmetadata_all_registered_flink_runs.json)核对 JobID、发布版本和输入输出。其中 18 个在当次观察时运行，2 个已完成，1 个为历史失败，26 个旧实例因 Flink 已无历史记录而标记 `UNKNOWN`。 |
| Dinky | 实跑 | [原生 SQL 调试](../audit/dinky_studio_debug.json)返回 `default_catalog`。[交易日汇总作业导出](../audit/dinky_release_export.json)从任务 65 读取审核版，拒绝不一致的 SQL，并实测 Flink 规划。[发布审批清单](../audit/wf01_dinky_manifest_receipt.json)记录同一个 SQL 文件的 SHA-256。Dinky 1.1.0 原生 JSON 导出仍有 `updateTime` 序列化缺陷，项目使用审核后的 SQL 文件对接发布 |
| Prometheus 和 Grafana | 实跑 | [Doris 告警演练](../audit/monitoring_alert_delivery.json)验证内部 Webhook 收到同一目标的 `firing` 和 `resolved`。[调度监控](../audit/dolphinscheduler_prometheus_grafana.json)实查 DolphinScheduler 原生指标和 Grafana 面板 |
| DolphinScheduler 原生失败通知 | PASS | [实例 19](../audit/dolphinscheduler_failure_notification.json)实际失败并阻断下游，HTTP 插件通过告警组 3 将任务状态投递到内部 Webhook。镜像补丁兼容 API 保存的 JSON 对象和旧的表单数组 |
| 固定快照补算 | 部分通过 | [WF09 实例 6](../audit/dolphinscheduler_wf09_backfill.json)从受标签保护的 DWD 快照 4 重算 2018 年 7 月，全月 7,092 条商品明细和各金额一致。[切换与增量演练](../audit/trade_cutover_incremental.json)验证全部 616 个业务日和补算区间内 31 天。场景视图切换后，真实 MySQL CDC 的插入、金额与状态更新、删除均在新 Doris 视图正确反映，随后成功回滚。正式环境发布待批准及验收 |
| 控制库备份和恢复 | PASS | [WF10 实例 7](../audit/dolphinscheduler_wf10_backup.json)完成备份和 SHA-256 校验。[独立 MySQL 恢复演练](../audit/dolphinscheduler_wf10_restore.json)从本次备份恢复五张表并逐表核对，包括 87 条作业实例和 109 条操作审计 |
| Hive Metastore 备份和恢复 | PASS | [独立 PostgreSQL 恢复](../audit/hms_backup_restore.json)校验了原生 `pg_dump` 文件并通过 `pg_restore` 恢复。11 个数据库、45 张表和 45 条存储描述符的目录计数一致 |
| 调度状态备份和恢复 | PASS | [H2 原生备份及独立恢复](../audit/dolphinscheduler_state_backup_restore.json)核对了 19 个工作流定义、14 个工作流实例和 42 个任务实例，调度服务已重新启动 |
| MySQL 源库备份和恢复 | PASS | [原生全库恢复](../audit/mysql_source_backup_restore.json)核对原始九表行数、商品金额、运费、支付金额及 1,550,922 条回放事件 |
| Doris 服务数据备份和恢复 | PASS | [原生 HDFS 快照和独立库恢复](../audit/doris_serving_backup_restore.json)核对 12 张 DWS 物理表和 ADS RFM 表的行数及逐行内容 SHA-256 |
| OpenMetadata 数据库和搜索索引恢复 | PASS | [PostgreSQL 归档与独立库恢复](../audit/openmetadata_backup_restore.json)核对数据库记录。[独立搜索恢复](../audit/dec03_openmetadata_search_verified_after_restart.json)从空 Elasticsearch 使用原生 API 重建 68 张表、1 条流水线、8 项术语和 20 条质量用例。重建后重启 Elasticsearch，按 ID 读回全部 97 个文档。 |
| Paimon 固定快照备份和恢复 | PASS | [DWD 交易明细恢复](../audit/paimon_fixed_snapshot_backup_restore.json)将快照 4 物化并归档到宿主机，恢复到独立 HDFS 路径，再用 Flink 核对 112,650 行及全量行指纹。验证范围为单表固定快照 |
| 核心数据联合恢复 | PASS | [六层仓库恢复](../audit/dec03_core_warehouse_verified.json)校验 35 张 Paimon 表、九张 MySQL 源表及 12 张 Doris DWS 表。 |
| 恢复环境的报表与语义 API | PASS | [查询对账](../audit/dec03_recovered_semantic_checks.json)覆盖 22 项业务和 20 个指标，[HTTP 验收](../audit/dec03_recovered_semantic_http.json)覆盖 A/B/C 查询及两种拒绝场景。 |
| 湖仓维护 | 部分通过 | [Paimon 原生 Compaction](../audit/paimon_compaction.json)已完成。[保留检查](../audit/paimon_retention_review.json)读取 Paimon 真实消费位点和标签，拦截会覆盖补算保护点的候选范围。[原生孤儿文件预览](../audit/paimon_orphan_dry_run.json)在 Flink 1.18 成功执行。自动到期和批准后的清理执行待验收 |
| 真实历史生命周期重建 | PASS | [隔离 MySQL 回放](../audit/lifecycle_replay.json)从四个真实时间字段重建 95,082 笔订单的 380,328 个状态事件，验证暂停、续跑、重入和原始库状态计数保持一致 |
| 真实订单回放延迟 | PASS | [10 笔/秒](../audit/dec03_order_replay_batched.json)、[50 笔/秒](../audit/dec03_order_replay_50ps.json)、[100 笔/秒](../audit/dec03_order_replay_100ps.json)三个独立档位分别核对 150、300、400 个原始订单样本，P95 分别为 88.750、91.516 和 87.547 秒，均低于 120 秒实验目标。 |
| 权限与灾备 | 部分通过 | [数据库角色演练](../audit/read_account_permissions.json)确认 MySQL CDC 和 Doris 查询账号可查询且被拒绝创建表。[错误版本停止请求](../audit/stop_wrong_release_rejection.json)被拒绝并留下审计。其余角色和全组件灾备待验收 |
| DolphinScheduler 原生项目权限 | PASS | [8 项实际请求](../audit/dec03_dolphinscheduler_project_access.json)覆盖开发、发布和治理三个账号。开发跨项目读写被拒绝，发布可修改授权项目，治理可读且不可修改。 |
| OpenMetadata 原生质量用例权限 | PASS | [5 项实际请求](../audit/dec03_openmetadata_final_roles.json)验证只读账号查询通过、修改返回 403，治理账号修改通过，管理员读回修改内容和原生操作者。 |
| Dinky 原生开发权限 | PASS | [5 项实际请求](../audit/dec03_dinky_developer_task_roles.json)验证普通开发账号在授权租户保存测试任务、读取目录和调试 SQL，账号管理被拒绝，访问未授权租户任务时返回空响应。 |
| 平台 API 角色隔离 | PASS | [11 次真实 HTTP 请求](../audit/platform_api_role_acceptance.json)覆盖五种角色。验证了分析员查询、发布权限、治理操作员读取 27 条结果及幂等关单，并拒绝跨职责请求。 |

本地采用单节点组件和独立 Compose 资源。手册原实验节点的 MySQL、Flink 和 Doris 端口在本次检查中不可达。已单独核验 JDBC 与 Connector 的 SHA-256，是否兼容以具体作业的执行证据为准。

本地 Docker 虚拟机有 15.37 GiB 内存。运行扩展作业并启动治理服务时，Doris 记录到可用内存低于 786.83 MiB，触发查询和同步保护。当前分时做技术验收，宿主机当时可用内存约 1.91 GiB。全平台同时运行的容量与稳定性仍需要在具备足够余量的试验环境验证。

Dinky 和 DolphinScheduler 同时运行时，Docker API 返回 500，MySQL 握手超时。故障期间 WSL 的 10 秒内存和 I/O 压力指标均超过 90%。停止本轮启动的调度测试容器后，MySQL 隔离质量事故演练和质量门禁检查通过。

DolphinScheduler 持久化测试实例使用 256 MiB 初始堆、768 MiB 最大堆和两个 JVM 处理器，Master 保持发行包默认过载保护。调度补算期间仍观察到短时过载日志，已提交的 WF09 任务完成。

此前 OpenMetadata 并发启动时，WSL 可用内存降到约 222 MiB，10 秒 I/O 压力达到约 99.6%，Docker API 返回 500。经授权重启恢复 Docker，现以固定 CPU、内存和 JVM 上限运行治理组件。分时暂停 B/C 作业并保存状态后，WF05、WF06 与运行血缘回读均通过。

2026-12-02 重新启动已有容器后，NameNode 处于只读安全模式。[HDFS 文件级诊断](../audit/hdfs_dec02_corrupt_files.txt)识别出 29 个损坏文件，均位于测试 Checkpoint 目录。经授权退出安全模式后，将文件[逐一移动到隔离目录](../audit/hdfs_dec02_quarantine.json)。`/warehouse`、`/flink/savepoints`、`/flink/checkpoints` 均经 fsck 验证为健康。隔离文件仍保留在 HDFS，其副本损坏可能影响下一次 NameNode 启动。

从已登记的健康 Savepoint [恢复 18 个 B/C 流作业](../audit/hdfs_dec02_restored_jobs.jsonl)，全部[完成新的 Checkpoint](../audit/hdfs_dec02_restored_checkpoints.json)，[14 项业务对账](../audit/hdfs_dec02_after_restore_reconcile.json)无差异。

备份恢复演练结束后，对照控制库重读[当前 18 个 Flink 实例与 Checkpoint](../audit/dec02_after_backup_flink.json)，全部处于运行态且有新的已完成 Checkpoint。[治理实跑后的 14 项业务对账](../audit/dec02_after_governance_extensions.json)再次无差异，DolphinScheduler 和 Grafana 已恢复服务。

A 批隔离重建与 B/C 并发时，TaskManager 报 `OutOfMemoryError: Java heap space` 并退出。重启测试 TaskManager 后，从发生故障前的同版本 HDFS Checkpoint [恢复 18 个 B/C 流作业](../audit/bc_after_a_rebuild_heap_recovery.jsonl)，[14 项对账](../audit/bc_after_a_rebuild_heap_reconcile.json)无差异。后续分时试验使用 RocksDB 状态后端和 32 MiB Paimon 写缓冲。

RocksDB 分时试验曾启动 27 个流作业和 1 个有界作业，候选 Doris 交易结果仍未收敛。加入上游固定快照门禁后，实时订单事实在当次等待时限内达到 80,614 行，同一输入的有界关联返回 99,441 行，门禁拦截了后续候选作业。18 个 B/C 作业从演练前的 Savepoint 恢复，[再对账](../audit/bc_after_a_snapshot_rebuild_reconcile.json)无差异。

[订单事实单作业复测](../audit/a_order_rebuild_targeted_probe.json)使用已对账输入快照、RocksDB 和并行度 2，约 178 秒处理完整的 99,441 行并完成 Checkpoint，原 18 个 B/C 流作业保持运行。[独立有界 SQL 与实时结果](../audit/a_order_rebuild_content_reconcile.json)的全量行哈希一致。这个耗时对应单个事实作业的全量初始化。

下一次 A 批全图演练在 17 个作业就绪、13 个输入快照核对后遇到 Docker 中断，未生成完整验收证据。2026-12-03 重新启动项目的湖仓容器，确认 HDFS Savepoint 健康且全盘当前无损坏文件，退出安全模式后[按登记的 Savepoint 恢复原版本 B/C 作业](../audit/dec03_docker_restored_jobs.jsonl)。[18 个流作业全部运行并有新 Checkpoint](../audit/dec03_docker_restored_checkpoints.json)，[14 项业务对账](../audit/dec03_docker_extensions_reconcile.json)无差异。

[商品事实对照试验](../audit/dec03_a_item_rebuild_probe.jsonl)用四个固定输入快照启动完整关联，220.75 秒时首个 Checkpoint 仍仅有 6/17 个子任务确认。[算子级读数](../audit/dec03_a_item_checkpoint_tasks.json)显示三个关联算子未确认，上游读取出现反压。[将商品事实的 RocksDB 缓存设为每槽 128 MiB](../audit/dec03_a_item_rebuild_rocks128.jsonl)后，80.20 秒采样已完成两个 Checkpoint，112,650 行与同一输入的有界 SQL 的全量 SHA-256 一致。调整仅用于隔离重跑配置，复测期间 B/C 的 18 个原作业保持运行。

全图演练的订单事实在 277 秒时已完成 5 个 Checkpoint，写入端仅收到 12,978 条变更记录。[使用同一输入重测订单事实](../audit/dec03_a_order_rebuild_rocks128.jsonl)，将 RocksDB 缓存调整为每槽 128 MiB 后，取得新 Checkpoint，99,441 行与有界 SQL 的全量 SHA-256 一致。隔离重跑入口现为两项事实计算使用这项配置。旧参数的全图试验由操作端主动结束以应用调整，[18 个 B/C 作业恢复后完成新 Checkpoint](../audit/dec03_after_a_rebuild_restored_checkpoints.json)，[14 项对账](../audit/dec03_after_a_rebuild_extensions_reconcile.json)无差异。

应用两项缓存设置后的首次启动在 MySQL 回放边界读取时达到原 45 秒超时，尚未提交候选作业。演练入口现于维护窗口之前读取这个边界，仅为这项只读查询使用 180 秒超时。[原 B/C 作业恢复](../audit/dec03_after_a_fact128_restored_checkpoints.json)并[通过 14 项对账](../audit/dec03_after_a_fact128_extensions_reconcile.json)。

[通过的全图演练](../audit/dec03_a_preflight_full_rebuild.json)在暂停 B/C 前确认源回放已达到 99,441 笔订单。默认卖家聚合阶段耗时约 1,300 秒；随后用同一候选商品快照[单独验证了卖家聚合调优](../audit/dec03_a_seller_rebuild_rocks128.jsonl)，并行度 2、每槽 128 MiB 得到 69,413 行，哈希与全图演练和有界 SQL 一致。卖家聚合的调整已写入后续隔离重跑配置。通过的全图演练结束后，关闭候选写入，[18 个 B/C 原版本作业恢复并取得新 Checkpoint](../audit/dec03_after_a_preflight_restored_checkpoints.json)，[14 项业务对账](../audit/dec03_after_a_preflight_extensions_reconcile.json)无差异。

演练后的[服务复查](../audit/dec03_platform_health_after_a_rebuild.json)确认 Prometheus、Grafana 和 DolphinScheduler 原生指标端点均返回 HTTP 200，18 个 B/C 作业仍处于运行态并有已完成的 Checkpoint。

订单延迟实测复用 A 批标准 SQL 和 Doris 2PC 同步，采用 30 秒 Checkpoint，每个样本日期只有一笔原始订单，Doris 查询间隔为 2 秒。[30 笔基线](../audit/dec03_order_replay_latency.json)以每秒 0.919 笔实测到 P95 115.141 秒。[100 笔逐笔尝试](../audit/dec03_order_replay_latency_10ps.json)实际提交速率为每秒 2.554 笔。[150 笔批量试验](../audit/dec03_order_replay_batched.json)每事务提交 10 笔，达到每秒 9.978 笔。对应分段 P95 最长的一段为 DWS 快照到 Doris 约 34.5 秒，Doris 查询本身 P95 为 32 毫秒。试验期间原 18 个 B/C 作业继续运行。

| 实际源提交速率（笔/秒） | 样本数 | 端到端 P50（秒） | 端到端 P95（秒） | 批次端到端吞吐（笔/秒） |
| --- | --- | --- | --- | --- |
| 9.978 | 150 | 81.641 | 88.750 | 1.690 |
| 49.434 | 300 | 88.422 | 91.516 | 3.278 |
| 101.833 | 400 | 85.594 | 87.547 | 4.569 |

源提交速率按相邻批次提交计算，批次端到端吞吐按从第一笔提交到最后一笔在 Doris 可查询的总时间计算。以上为短批订单指标链路试验。

[WF01 原生实例 14](../audit/dolphinscheduler_wf01_rejection.json)验证缺审批清单时只运行并拒绝首个校验任务，下游 DDL 和作业部署未执行。[隔离实例 20](../audit/wf01_dinky_scheduler_verified.json)基于独立 Git 提交校验包含 Dinky 导出文件哈希的演练清单，28 个 A 批作业均通过 Flink SQL 规划。正式环境提交、审批和部署待验收。

联合恢复变更之前的源码已冻结为[独立 Git 审阅版本](../audit/dec03_release_review_revision.json)，对照该版本校验 52 个发布契约文件的 SHA-256。[发布预检](../audit/dec03_formal_release_preflight.json)记录当时仅有演练清单，正式发布仍需审批人与目标环境。

治理角色复测期间，[Docker WSL 可用内存降到约 195 MiB，I/O 压力达 98.83%](../audit/dec03_governance_resource_pressure.json)，Docker API 和 Flink REST 无法正常响应。重启后确认 HDFS 全盘无损坏文件，Checkpoint 目录无缺失区块，从外部 Checkpoint 恢复 18 个同版本 B/C 作业。[18 个恢复后 Checkpoint](../audit/dec03_after_pressure_checkpoints.json)已读回，[14 项业务对账](../audit/dec03_after_pressure_extensions_reconcile.json)无差异。

恢复后以分时方式复测 OpenMetadata 角色。临时停用 SQL Gateway，启动前可用内存 6,821 MiB，启动期间最低 4,143 MiB。[5 项角色检查](../audit/dec03_openmetadata_final_roles.json)通过，随后恢复 SQL Gateway、监控和调度服务。

Dinky 普通账号完成原生租户和角色授权后，先保存一条独立任务，再[实查目录、SQL 调试和越权请求](../audit/dec03_dinky_developer_task_roles.json)。该测试按任务响应验证跨租户边界，实际未返回受保护任务内容。

分时权限验收结束后的[最终服务复查](../audit/dec03_platform_final_health.json)确认 Prometheus、Grafana、DolphinScheduler 和 Flink 接口均返回 HTTP 200，18 个 B/C 流作业全部运行并有已完成的 Checkpoint。

### 联合数据恢复与查询验收

使用 HDFS 原生快照将 ODS、DIM、DWD、DWS、质量和审计六层导出至 546,385,920 字节的宿主机归档，并在独立 HDFS 路径恢复。Flink 初次打开 HDFS `.snapshot` 时尝试创建默认数据库，触发只读错误。复测从归档清单获取固定 Paimon 快照编号，分别查询原 Hive Catalog 的历史快照和恢复到可写路径的文件系统 Catalog。[联合恢复证据](../audit/dec03_core_warehouse_verified.json)记录 35 张表的行数、六层文件数和字节数均一致。沿用此前在独立库恢复的 MySQL 和 Doris 备份，九张源表、三项金额与 1,550,922 条回放事件对账一致，12 张 Doris DWS 表与恢复的 Paimon 逐表哈希一致。

[恢复后的查询验收](../audit/dec03_recovered_semantic_checks.json)覆盖 11 个 ADS 视图、12 个 DWS 服务别名、22 项业务对账与 20 个语义指标。[独立 HTTP 验收](../audit/dec03_recovered_semantic_http.json)使用恢复目录执行 A、B、C 各一个指标，并验证未认证请求返回 401、混合粒度指标请求返回 422，五项均通过。

[Doris 宿主机归档](../audit/dec04_doris_portable_repository.json)保留 54 个原生备份文件，文件数量和数据字节数与 HDFS 一致，并校验恢复点时间戳与整体 SHA-256。Doris 的原生恢复结果见同一恢复点的[独立库证据](../audit/doris_serving_backup_restore.json)，归档在异地集群的导入仍待验收。

12 月 4 日重新启动 Docker 后，第一次 B/C 恢复在 HDFS 安全模式下收到 Flink Gateway 500。包含快照的[全盘扫描](../audit/dec04_hdfs_quarantined_blocks.json)确认 29 个坏块仍全部位于 12 月 2 日的隔离目录。保留隔离文件并退出安全模式。恢复清单入口新增安全模式检查，控制模块允许从本次失败前的同作业、同版本实例读取指定 Checkpoint，同时保留活跃写入检查。[恢复代码审阅版本](../audit/dec04_recovery_review_revision.json)记录文件哈希，20 项项目测试通过。

[重试记录](../audit/dec04_docker_extensions_restored.jsonl)确认 1 个有界作业完成，18 个 B/C 流作业运行并各自写出[新的外部 Checkpoint](../audit/dec04_docker_restored_checkpoints.json)。[14 项恢复后对账](../audit/dec04_docker_extensions_reconcile.json)均无差异，[服务健康检查](../audit/dec04_platform_health.json)确认 Prometheus、Grafana、DolphinScheduler 和 Flink 接口均返回 200。

### 商品明细回放性能

每档使用独立 MySQL、Paimon 和 Doris 测试命名空间。通过原始订单与商品序号组合键回放，每个业务日取一条原始明细，使用已物化的订单、商品和卖家数据。沿用 A 批 CDC、DWD 明细、DWS 日金额和 Doris 同步定义。可见时间从 MySQL COMMIT 响应计到 Doris 首次返回一致的商品金额、已签收金额、运费和条数。

| 档位 | 实际源提交条/秒 | 匹配数 | P50 秒 | P95 秒 | 端到端条/秒 | 证据 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 10 | 9.989 | 150 / 150 | 109.109 | 116.140 | 1.228 | [逐条记录](../audit/dec04_item_replay_10ps.json) |
| 50 | 49.362 | 300 / 300 | 87.890 | 90.703 | 3.300 | [逐条记录](../audit/dec04_item_replay_50ps.json) |
| 100 | 100.257 | 400 / 400 | 117.000 | 118.765 | 3.361 | [逐条记录](../audit/dec04_item_replay_100ps.json) |

三档短批均通过 120 秒实验门槛。100 档三个下游阶段的 P95 约为 32 至 35 秒，Doris 查询 P95 为 32 毫秒。[结束复核](../audit/dec04_item_replay_final.json)确认演练作业已退出，18 个既有 B/C 流作业的 Checkpoint 继续推进。[性能代码审阅](../audit/dec04_performance_review_revision.json)记录了实测入口和容量检查的版本。

### DolphinScheduler 工作流原生交付

[原运行项目只读对比](../audit/dec04_dolphinscheduler_original_a_drift.json)确认部分已登记工作流与当前源码有差异。将当前源码生成的 A/B/C 定义分别登记到独立项目 `olist_v21_delivery_dec04`，三批均保持离线。使用 DolphinScheduler 3.2.2 原生接口导出，逐个核对工作流编号、任务拓扑、任务脚本和归档 SHA-256。[A 批 12 个工作流、52 个任务](../audit/dec04_dolphinscheduler_delivery_export_a.json)、[B 批 12 个工作流、64 个任务](../audit/dec04_dolphinscheduler_delivery_export_B.json)、[C 批 12 个工作流、72 个任务](../audit/dec04_dolphinscheduler_delivery_export_C.json)均与源码一致。原运行项目的定义更新仍纳入正式发布验收。[DolphinScheduler 3.2.2 导出接口](https://github.com/apache/dolphinscheduler/blob/3.2.2/dolphinscheduler-api/src/main/java/org/apache/dolphinscheduler/api/controller/ProcessDefinitionController.java#L619-L643)

三个交付文件已在第二个独立项目 `olist_v21_import_dec04` 通过原生导入。按调度器生成的时间戳名称重新读回 36 个工作流，任务依赖和脚本与源码一致，均保持离线。[导入验收](../audit/dec04_dolphinscheduler_native_import.json) · [本地审阅版本](../audit/dec04_workflow_delivery_revision.json)

### Flink 跨集群状态恢复

在同一宿主机启动独立的恢复 JobManager、TaskManager 和 SQL Gateway。先通过[单独 CDC 恢复](../audit/dec04_flink_portable_recovery.json)验证归档路径，再在[双作业演练](../audit/dec04_flink_portable_recovery_cdc_aggregate.json)中停止源 CDC 和有状态聚合，把两份 Canonical Savepoint 从 HDFS 导出为带 SHA-256 的宿主机归档。目标集群从独立文件路径接管两个作业，分别生成新的 Checkpoint。Paimon 和 Doris 均核对到 25.30 插入、31.90 更新、停机期间删除后归零及接管后新增 7.75。[恢复代码审阅](../audit/dec04_flink_portable_recovery_revision.json)记录实现版本，22 项项目测试通过。[Apache Flink 1.18 Savepoint 文档](https://nightlies.apache.org/flink/flink-docs-release-1.18/docs/ops/state/savepoints/)

[演练结束复核](../audit/dec04_flink_portable_recovery_health.json)确认全部演练作业退出，18 个既有 B/C 流作业继续写出 Checkpoint。[恢复集群停止记录](../audit/dec04_flink_portable_recovery_shutdown.json)确认归档验收结束后释放了演练容器，原集群仍有 18 个作业运行。

### 控制库与恢复报表联合验收

DolphinScheduler 的 WF10 原生实例 24 完成备份和 SHA-256 校验。使用 MySQL 原生客户端将该归档恢复到独立库，8 张表与源控制库的行数及 MySQL 校验和一致。控制账号在两个恢复库只能读取，实际 `UPDATE` 请求均被拒绝。[恢复库核验](../audit/dec04_control_restore_readback.json)

原生实例 25 从历史恢复库识别出 18 个旧 JobID，从近期恢复库核验 18 个当前 B/C 作业及其外部 Checkpoint。实例 26 将历史备份送入健康门禁，首个任务失败且下游未执行。原集群 18 个流作业仍在运行。[调度门禁验收](../audit/dec04_control_scheduler_recovery.json)

实例 27 串联历史登记核查、近期登记健康门禁和恢复报表读回，三个任务均成功。最后一个任务使用此前隔离恢复的 Doris 数据库和 Paimon Catalog，14 项业务对账无差异。演练使用本机既有 DolphinScheduler 和 Flink 服务，以及独立恢复的控制库与服务命名空间。23 项项目测试通过。[联合运行证据](../audit/dec04_control_and_serving_recovery.json) · [本地代码审阅](../audit/dec04_control_recovery_revision.json)

### 补算接口、审批与回滚

A 批控制 API 已实测固定快照暂存、审批、切换和回滚。2018 年 7 月 31 天、7,092 条商品明细对账一致，重建汇总覆盖 616 个业务日。切换后的独立场景通过插入、更新和删除，Doris 视图回滚后读回确认指向原表。15 项 HTTP 检查覆盖未认证、角色隔离、缺少审批、清单不存在、审批与执行人相同、暂存边界冲突和幂等读回。正式发布校验拒绝该演练清单，演练结束时原 18 个 B/C 作业仍运行。[补算请求和回滚证据](../audit/dec04_backfill_control_http.json) · [实测演练清单](../audit/dec04_backfill_rehearsal_manifest.json)

B 批支付和 C 批评价均通过原生 WF09 从各自 DWD 快照 1 暂存 2018 年 7 月。支付按 124 个日期和支付类型分组，核对 6,507 条记录。评价核对 31 个日期分组和 5,634 条记录。两批均与独立读取 Olist 源文件的分组结果一致。[B/C 暂存对账](../audit/dec04_extension_backfills_native.json)

B/C 工作流包已重新从交付项目导出。更新后的两个文件在另一独立项目导入并读回 24 个定义，任务依赖及脚本与当前代码一致，均保持离线。[新版工作流导入验收](../audit/dec04_wf09_delivery_import.json)

[兼容性复核](../audit/dec04_backfill_final_readback.json)确认旧 A 批暂存记录可幂等读回，B/C 结果无法进入 A 批发布入口，原有 18 个流作业仍有已完成的 Checkpoint。[审批锁实测](../audit/dec04_backfill_approval_lock.json)确认编号大小写变化仍使用同一个 MySQL 锁，原编号重试读回原回滚证据。24 项项目测试通过，[最终代码演练清单](../audit/dec04_backfill_final_manifest.json)已从独立审阅版本编译并通过校验。

### 支付与评价补算切换

在 B/C 各自的暂存快照 1 之后，切换预检使用最新 DWD 快照 4 核对已审批的 7 月范围。支付 124 组、评价 31 组与暂存结果一致，允许从当前快照初始化一整代聚合。全量重建覆盖支付 633 个业务日和 2,276 个分组、评价 636 个业务日和 636 个分组。[冻结边界与分组检查](../audit/dec04_extension_cutover_preflight.json)

两批均通过控制 API 的审批、切换和回滚。支付由信用卡 25.30 更新为借记卡 31.90，旧分组撤回。评价从五星更新为一星，星级分桶和差评数正确变化。删除后两批均回到固定快照结果，Doris 视图读回确认已指向各自原表。审批使用编译过对应作业的 C 批演练清单，单独用 A 批清单批准 B/C 时均被拒绝。[切换与回滚证据](../audit/dec04_extension_cutover_http.json) · [越批审批检查](../audit/dec04_extension_cutover_scope_gate.json)

相同实现重新通过 A 批交易金额的 616 个日分组回归。三批各通过五项 HTTP 检查，24 项项目测试通过。演练完成后，12 个临时作业全部结束，原 18 个流作业继续推进外部 Checkpoint。[演练清单](../audit/dec04_extension_cutover_manifest.json) · [退出与运行复核](../audit/dec04_extension_cutover_final_health.json)

### 物流、客户与地域补算

原生 WF09 实例 30、32、33、34 分别完成物流、客户日汇总、地域交易与客户全生命周期暂存。四类结果与原始 Olist 逐组核对一致，分别为 617、6,122、619 和 93,358 组。客户和地域分别固定订单和订单商品的快照。全生命周期重算完整冻结历史，核对累计订单数、金额和最近购买时间。首次客户暂存的表名匹配误把订单商品表识别为订单表，修正为精确匹配后重新执行。[原生调度和独立对账](../audit/dec04_domain_backfills_verified.json)

物流代际切换通过审批后，测试记录由 SP 州、3,600 秒、准时更新为 RJ 州、5,400 秒、不准时，旧分组撤回。删除后重建结果回到冻结边界，Doris 场景视图确认指回原表。[物流切换和回滚实测](../audit/dec04_logistics_cutover_http.json)

Paimon 将超出最新编号的过滤条件下推到快照目录后曾抛错，控制 API 返回 503。改为从快照目录读回有效编号后，实测缺失、无效或更换第二个快照均返回 409，且不产生部分标签或控制记录。使用原快照映射重试读回原结果。26 项项目测试通过。[多输入 HTTP 验收](../audit/dec04_multi_input_boundary_http.json)

12 月 5 日 Docker 冷启动后，除原隔离目录外，HDFS 又在测试 Checkpoint 目录报告 32 个损坏文件。仓库、备份和 Savepoint 路径均通过检查。退出安全模式后，从已登记的健康 Savepoint 恢复 18 个 B/C 流作业，全部产生新 Checkpoint，14 项业务对账无差异。损坏的测试 Checkpoint 文件仍留待处置。[重启扫描](../audit/dec05_hdfs_restart_scan.json) · [恢复后验收](../audit/dec05_domain_recovery_final_health.json)

### 正式验收仍需关闭的项目

- A 批隔离环境已重建并通过全量验收，原服务命名空间当前以已物化数据供查询。[原 A 批发布的 HDFS 只读盘点](../audit/a_batch_stream_recovery_readiness.json)显示 27 个原流作业中 12 个有恢复候选，15 个缺少同版本健康状态。[部署入口容量检查](../audit/dec04_capacity_c.json)实测 40 个注册槽位，完整 A/B/C 最少需要 45 个，槽位不足时启动入口会在提交作业之前退出。以已物化的 A 批为前提，[B/C 图](../audit/dec04_capacity_bc.json)至少需要 18 个槽位。正式命名空间发布和 A/B/C 并行稳定运行仍需验收，实际还应计入其他工作负载和内存。
- 订单与商品明细均已完成 10、50、100 条/秒档位的短批试验。全平台持续并发吞吐及资源上限仍待验收。
- 客户日汇总、客户全生命周期及地域交易的切换与回滚尚待实现。正式环境发布与补算切换、异地网络上的独立 MySQL、HDFS/Paimon、Doris 和控制面联合恢复仍待验收。本机已验证交易金额、支付、评价与物流的场景切换和回滚。正式发布使用审批后的版本和环境。
- Dinky、DolphinScheduler 与 OpenMetadata 的本地原生角色已验收，正式环境账号配置待核验。
