# 索引重建与类型一致性：编码任务

目标是在旧 SST 上执行 `ALTER COLUMN TYPE` 后，手动重建能生成与当前 Region Schema 兼容的索引。同一查询快照下，开启与关闭索引裁剪必须返回完全相同的行。还要验证兼容索引确实参与裁剪，否则始终回退扫描也会通过结果对比。

本轮采用只重建 Puffin 的主方案。沿用 #10580 已实现的普通列与 JSON path 目标记录、跳过记录及发布逻辑。下面的入口按仓库提交 `5c3238d6c8` 核对。[设计稿](https://greptime.feishu.cn/wiki/Ody4waCRXiCUGQkCuebcVM0wnyc) · [已合并的 #10580](https://github.com/GreptimeTeam/greptimedb/pull/10580)

### 1. 固定复现与验收样例

- [x] 在现有 Mito 重建测试旁构造一个普通列用例：写入跨多个 row group 的数据，flush，保留源 SST，变更列类型，执行手动重建。分别观察文件是否入选、代次是否更新、查询是否实际裁剪。
- [x] 记录当前行为和全扫描结果，留作第 7 步的端到端断言。优先复用 [现有重建测试](src/mito2/src/sst/index.rs) 中的文件、快照与发布辅助函数。

**实测基线**（[Mito 引擎测试](src/mito2/src/engine/index_build_test.rs)，`test_manual_rebuild_after_indexed_field_type_change`）：同步 flush 生成 1 个 SST、3 个 row group。普通列 `field_0` 从 Float64 改为 Int64 前，等值查询有倒排索引裁剪。ALTER 后发起手动重建，新增构建任务为 0，文件 ID 和索引代次均未变化。新类型的等值查询没有倒排索引裁剪，和全扫描都只匹配时间戳 5000 ms 的行。查询使用冷读（禁用缓存）。第 7 步应更新任务数、代次和裁剪断言，保留全扫描对照。

### 2. 定义并验证索引格式

- [ ] 确定独立于索引代次的格式标识和 blob key。实现版本化的 `IndexDescriptor`，在 Puffin blob properties 中记录实际目标与逻辑类型，复用 [IndexTarget](src/index/src/target.rs)、`ConcreteDataType` 和已有索引配置元数据。
- [ ] 用夹具验证普通列、同列多个路径、时间单位、Decimal 精度的往返序列化。覆盖三条读取路径：历史 blob 按 SST 推断类型，新 blob 读取有效描述，新 blob 描述缺失、损坏或版本未知时放弃对应裁剪。
- [ ] 在 [兼容性测试](tests/compatibility/) 验证旧 reader 遇到新 key 时可以完成扫描并返回正确结果。先用夹具验证，再让生产写入入口产生新格式。

### 3. 让查询按目标判断适用性

- [ ] 在 [索引读取与裁剪入口](src/mito2/src/sst/index/) 接入同代描述。逐目标比较查询快照中的逻辑类型，Fulltext 还需检查后端、分词器和大小写配置。在生成裁剪计划、查结果缓存之前完成检查。
- [ ] 验收同一文件同时存在兼容和不兼容目标的情形。覆盖 AND、OR 谓词及缺列/default，验证部分目标无法使用时仍返回全部匹配行。

### 4. 隔离索引代次的裁剪结果缓存

- [ ] 从 [结果缓存](src/mito2/src/cache/index/result_cache.rs) 追踪 inverted、Bloom、Fulltext 的读写调用。缓存身份包含查询快照绑定的文件、索引代次和有效谓词，min-max 沿用现有规则。
- [ ] 用两个代次的同一文件和谓词复现旧查询延迟回填。新代次必须读到自己的结果，同代查询仍能命中。

### 5. 从实际构建结果写入自描述

- [ ] 沿 [Indexer 与 Creator](src/mito2/src/sst/index.rs) 接入 flush、compaction 和 rebuild。Creator 在完成时记录实际编码的目标与类型，随对应 payload 写入同代 Puffin。本步先维持各入口原有的编码类型。
- [ ] 分别读取三个入口生成的文件，核对描述与实际索引。验证明确跳过的路径被记录为 skip，应建目标缺失、Creator 失败或 Puffin 关闭失败时不能发布不完整产物。

### 6. 统一重建选择与完成检查

- [ ] 从 [index_needs_rebuild](src/mito2/src/worker/handle_rebuild_index.rs) 的 `registry.plan(...).is_current(...)` 出发，梳理文件筛选、构建前复查和请求完成检查。沿用 FileMeta 逐目标检查，再按同代描述比较类型和必要配置。历史文件按原 SST 类型推断，也要能选中类型已变化的文件。
- [ ] 现有文件筛选是同步函数。实现时明确在哪一层批量或按需异步读 footer，并复用元数据缓存。验证类型不匹配会入选、类型与配置均满足时再次执行可跳过、匹配 skip 的路径不会反复触发重建。

### 7. 接入类型转换并启用重建

- [ ] 在 [create_index](src/mito2/src/sst/index.rs) 的 `next_record_batch()` 到 `update_flat()` 之间复用[查询侧 compat](src/mito2/src/read/compat.rs) 和 JSON 对齐逻辑。使用任务开始时捕获的 Schema，按需读取 remainder，保持源行顺序、行数与 row group 边界。保留仅在 Creator 需要行数据时扫描的行为。
- [ ] 沿用源 FileMeta 和 schema_version 的发布条件。验证转换失败、可构建目标缺失或空产物不会覆盖有效旧代次。各 SST 独立提交。
- [ ] 第 2 至 6 步验证通过后启用按目标 Schema 编码。把第 1 步样例变成回归测试：首次重建恢复裁剪，第二次无需重建。再覆盖普通列和 JSON path 的 X→Y→X、NULL/default、溢出、时间单位及 remainder；保留 #10225 的共存和 skip 用例。

### 8. 完成集成与开销验证

- [ ] 覆盖构建期间 ALTER、compaction、重复重建、提交失败，以及旧查询持有快照时的 GC。验证过期结果无法发布、旧快照仍可读取原代次。
- [ ] 对历史文件、混部、回滚及恢复运行兼容性用例；对可从 SQL 观察到的行为补 SQLness 用例。Rust 改动先运行对应定向测试，提交前运行 `rtk cargo nextest run -p mito2`。
- [ ] 对大量路径和大 JSON，比较改动前后的 footer 读取次数、重建筛选耗时、remainder 读取量及峰值内存，分别记录冷缓存与热缓存结果。
