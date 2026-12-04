# car_listing_shard 深度与模块架构登记

- 项目：`car_listing_shard`（二手车全国车源属性分片索引增量发布、下架车源墓碑清理与多版本回滚服务）
- 领域：AI/ML - 搜索与推荐
- 运行形态：纯后端（Python 3.11 标准库 CLI + HTTP JSON API，零第三方依赖）
- 核心业务对象：二手车车源档案增量报文与属性分片世代
- 核心业务产出：无僵尸车源的分片发布指针与回滚审计单

## 功能模块

| 模块 | 子包名 | 职责说明 | 核心源码 | 独立测试 |
|---|---|---|---|---|
| M1 | `vehicle_feed_parser` | VIN/里程/价格/城市校验、半开上架有效期判定与多车商冲突仲裁 | `src/car_listing_shard/vehicle_feed_parser/contracts.py` `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py` `src/car_listing_shard/vehicle_feed_parser/service.py` | `tests/test_vehicle_feed_parser.py` |
| M2 | `attr_shard_builder` | 按区域与价格带构建属性分片倒排索引，严格按批次上限计算无未来泄露 IDF 与数值分布 | `src/car_listing_shard/attr_shard_builder/contracts.py` `src/car_listing_shard/attr_shard_builder/shard_idf_indexer.py` `src/car_listing_shard/attr_shard_builder/service.py` | `tests/test_attr_shard_builder.py` |
| M3 | `tombstone_sweeper` | 已售/下架车源墓碑账本写入与物理分片压缩清理，彻底消除僵尸车源 | `src/car_listing_shard/tombstone_sweeper/contracts.py` `src/car_listing_shard/tombstone_sweeper/zombie_compactor.py` `src/car_listing_shard/tombstone_sweeper/service.py` | `tests/test_tombstone_sweeper.py` |
| M4 | `generation_pointer` | 基于 SQLite WAL 的分片世代活跃指针注册表与乐观版本并发锁 | `src/car_listing_shard/generation_pointer/contracts.py` `src/car_listing_shard/generation_pointer/pointer_registry.py` `src/car_listing_shard/generation_pointer/service.py` | `tests/test_generation_pointer.py` |
| M5 | `rollback_coordinator` | 多分片原子回滚协调、已售墓碑防复活守卫与查询缓存世代失效 | `src/car_listing_shard/rollback_coordinator/contracts.py` `src/car_listing_shard/rollback_coordinator/atomic_reverter.py` `src/car_listing_shard/rollback_coordinator/service.py` | `tests/test_rollback_coordinator.py` |
| M6 | `facet_retriever` | 文本 BM25 与价格/里程/车龄数值邻近度异构融合排序及零命中安全评估 | `src/car_listing_shard/facet_retriever/contracts.py` `src/car_listing_shard/facet_retriever/hybrid_ranker.py` `src/car_listing_shard/facet_retriever/service.py` | `tests/test_facet_retriever.py` |
| M7 | `shard_audit_trail` | 跨指针/墓碑/检索/回滚四层校验零僵尸、文档数与校验和并落盘 WAL 审计单 | `src/car_listing_shard/shard_audit_trail/contracts.py` `src/car_listing_shard/shard_audit_trail/ledger_verifier.py` `src/car_listing_shard/shard_audit_trail/service.py` | `tests/test_shard_audit_trail.py` |
| M8 | `publish_convergence`（兼容别名包 `publish_retry`） | 并发冲突重试按实际状态逐片判定复用原世代/铸造后继、相同内容幂等不增世代不推进版本、晚到墓碑折叠防复活，收敛为单条可回滚世代链 | `src/car_listing_shard/publish_convergence/contracts.py` `src/car_listing_shard/publish_convergence/convergence_engine.py` `src/car_listing_shard/publish_convergence/chain_registry.py` `src/car_listing_shard/publish_convergence/service.py` `src/car_listing_shard/publish_convergence/scenario.py` | `tests/test_publish_convergence.py` |

## 深度登记表（TRAP）

| 编号 | 工程陷阱与防护策略 | 处理位置 | 验证测试 |
|---|---|---|---|
| TRAP-19 | 同一 VIN 来自不同渠道的冲突更新（如车商聚合低价引流覆盖官方检测档案），按渠道权威优先级 `certified_inspection > official_4s > direct_franchise > broker_agg`、事件时间戳与修订号确定性仲裁并留痕 | `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py:191` | `tests/test_vehicle_feed_parser.py::TestVehicleFeedParser::test_trap19_dealer_priority_beats_newer_low_tier_broker` |
| TRAP-23 | 车源上架有效时间窗严格采用半开区间 `[effective_from_ms, effective_until_ms)`，在右边界时刻精确排除旧班次，拒绝 `start >= end` 畸形区间，防止相邻窗口重复计入同一 VIN | `src/car_listing_shard/vehicle_feed_parser/delta_arbitrator.py:50` | `tests/test_vehicle_feed_parser.py::TestVehicleFeedParser::test_trap23_half_open_interval_excludes_exact_end_boundary` |
| TRAP-26 | 多分片世代指针提交在 SQLite `BEGIN IMMEDIATE` 事务内校验 `expected_version`，乐观锁拦截过时版本写入并整批回滚，避免并发构建互相覆盖 | `src/car_listing_shard/generation_pointer/pointer_registry.py:45` | `tests/test_generation_pointer.py::TestGenerationPointer::test_trap26_optimistic_lock_rejects_stale_expected_version` |
| TRAP-42 | 属性分片构建按 `batch_seq <= target_batch_seq` 隔离候选记录，倒排索引 IDF 与价格/里程分布统计严禁窥视未来批次，确保时点可复现与零未来泄露 | `src/car_listing_shard/attr_shard_builder/shard_idf_indexer.py:83` | `tests/test_attr_shard_builder.py::TestAttrShardBuilder::test_trap42_no_future_batch_leakage_into_idf_or_numeric_stats` |
| TRAP-43 | 零命中过滤条件或分片内车源被墓碑全部清空时，安全返回 `is_empty_result=True`、`coverage_ratio=0.0` 及 `None` 均值并给出结构化原因，杜绝除零异常与 `NaN` | `src/car_listing_shard/facet_retriever/hybrid_ranker.py:199` | `tests/test_facet_retriever.py::TestFacetRetriever::test_trap43_zero_hit_query_returns_safe_empty_metrics_without_nan_or_division_error` |
| TRAP-50 | 文本 BM25 得分与里程（公里）、报价（万元）、车龄（年）属于异构量纲，采用候选集内分通道归一化 RRF 与有界指数邻近度融合，避免公里数量级吞没文本相关性 | `src/car_listing_shard/facet_retriever/hybrid_ranker.py:83` | `tests/test_facet_retriever.py::TestFacetRetriever::test_trap50_heterogeneous_rank_fusion_stays_unit_calibrated_and_bounded` |
| TRAP-54 | 多分片回滚或排序策略切换在同一事务中单调递增 `cache_control.cache_epoch` 并更新 `policy_digest`，下游分面检索器即时驱逐旧世代缓存，避免返回回滚前残余车源 | `src/car_listing_shard/rollback_coordinator/atomic_reverter.py:84` | `tests/test_rollback_coordinator.py::TestRollbackCoordinator::test_trap54_rollback_immediately_invalidates_stale_query_cache` |
| TRAP-57 | 并发分片切换冲突后的重试不能全局二选一：沿用原世代号 G0 会让重试重建覆盖已生效世代内容，每次新开世代又让同一批出现多份可回滚版本。M8 以剔除 `generation_id` 的内容指纹逐片比对实际指针/注册状态，在 `already_converged / reuse_original / create_original / reuse_registered / mint_retry_generation` 五种判定中收敛，冲突时按最新版本重规划重驱，最终每个分片只保留一条从 G0 起连续编号的链 | `src/car_listing_shard/publish_convergence/convergence_engine.py:286` | `tests/test_publish_convergence.py::TestRetryConvergenceScenario::test_full_conflict_retry_convergence_chain_scenario` |
| TRAP-58 | 世代制品写一次：`(shard_key, generation_id)` 已注册且校验和不同则拒绝覆盖（`GenerationImmutabilityError`），清单落盘与登记改 `ON CONFLICT DO NOTHING`；相同内容的重试走 `already_converged` 短路，不写清单、不登记世代、不插入 `pointer_transitions`、不递增 `pointer_version`、不刷新缓存纪元 | `src/car_listing_shard/attr_shard_builder/service.py:212` | `tests/test_publish_convergence.py::TestIdempotentSameContentRetry::test_first_convergence_creates_root_generations_then_retry_is_noop` |
| TRAP-59 | 晚到下架记录（先在 `tombstone_ledger` 落 `active_tombstone`、重试恢复时才参与构建）必须在收敛快照中按分片（含 `shard_key='*'`）物理剔除并记入 `tombstoned_vins`，铸造内容寻址后继而非改写已生效 G0；全国检索的实时墓碑过滤与 M5 回滚防复活守卫双保险，使晚到下架 VIN 在收敛后、链回滚后、压缩后均不重现 | `src/car_listing_shard/publish_convergence/convergence_engine.py:227` | `tests/test_publish_convergence.py::TestLateDelistConvergence::test_late_tombstone_mints_successor_and_keeps_vin_out_of_national_search` |
| TRAP-60 | 多个重试线程并发收敛同一批次时，批次登记用 `INSERT OR IGNORE` 幂等锚定稳定 G0，指针提交仍由 M4 `BEGIN IMMEDIATE` + 乐观版本锁串行化，落败方收到 `StalePointerVersionError` 后重驱为全量幂等 no-op；最终每分片恰好停在 G0 的单一版本推进，审计血缘保持单调 | `src/car_listing_shard/publish_convergence/chain_registry.py:60` | `tests/test_publish_convergence.py::TestConcurrentConvergence::test_parallel_retries_of_same_batch_converge_to_one_chain` |
