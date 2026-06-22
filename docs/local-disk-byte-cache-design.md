# 本地磁盘字节缓存设计与任务拆分

## 1. 目标与范围

本缓存位于 Iceberg `FileRead` 与 MinIO/OpenDAL 之间，缓存不可变 Parquet 对象的原始字节块：

```text
Iceberg Arrow Reader
  -> DiskCachedStorage
  -> DiskCachedFileRead
  -> Local Disk Block Cache
  -> OpenDAL S3 Storage on miss
  -> MinIO
```

目标：

1. 减少重复 Parquet Range GET 和远端传输。
2. 对调用方保持透明，缓存开启和关闭返回相同字节。
3. 将缓存拆成边界清晰的模块，支持多人并行开发。
4. 缓存故障时可以直接回源，不能影响查询正确性。

首版非目标：

1. 不解析 Parquet footer、page、row group 或 Arrow 数据。
2. 不缓存 metadata JSON、manifest、Catalog 或查询结果。
3. 不支持多节点共享缓存。
4. 不实现分布式 lease、跨进程 SingleFlight 或共享盘维护者。

## 2. 模块划分

各子模块的交互关系如下：

```text
                                  process startup
                                        |
                                  cache::mod.rs
                                        |
                  +---------------------+---------------------+
                  |                                           |
             config.rs                             eviction.rs（阶段 3）
       配置加载、默认值、校验                         后台容量扫描与淘汰
                  |                                           |
                  v                                           v
Iceberg FileIO -> storage.rs -> reader.rs ----------------> store.rs -> Local Disk
                  |              |   ^                         ^
                  |              |   |                         |
                  |              |   +-- singleflight.rs（阶段 2）
                  |              |          并发 miss 合并
                  |              |
                  |              +-------> key_range.rs
                  |                         key、block 和切片计算
                  |
                  +-- bypass / cache miss ----------------> OpenDAL -> MinIO

storage / reader / store / singleflight / eviction
                  |
                  +---------------------------------------> metrics.rs（阶段 2/3）
                                                          指标采集
```

主读取流程：

```text
1. Iceberg 通过 storage.rs 打开对象。
2. storage.rs 判断对象是否允许缓存，并创建 reader.rs 中的 FileRead。
3. reader.rs 调用 key_range.rs，把请求 Range 转换为 BlockKey 和切片计划。
4. reader.rs 调用 store.rs 查找本地 block。
5. 命中时直接读取本地 entry；缺失时从 MinIO 回源。阶段 2 引入 singleflight.rs 后，再确定 owner/follower。
6. 回源方调用底层 OpenDAL FileRead，并由 store.rs 原子发布。
7. reader.rs 按切片计划组装 Bytes，返回 Iceberg。
8. eviction.rs 在后台通过 store.rs 统计和淘汰 entry，不参与前台结果计算。
```

依赖边界：

1. `storage.rs` 只负责 Iceberg 接入和对象级 bypass，不实现 block 算法。
2. `reader.rs` 负责协调读流程，是前台路径的核心编排模块。
3. `key_range.rs` 是纯计算模块，不依赖磁盘、MinIO 或 Tokio I/O。
4. `store.rs` 只管理本地 entry，不直接访问 MinIO。
5. `singleflight.rs` 只管理并发状态，不决定磁盘布局。
6. `eviction.rs` 只能删除缓存 entry，不能改变远端对象或查询结果。
7. `metrics.rs` 不参与命中、回源和错误处理决策。

建议拆成以下结构：

```text
src/cache/
  mod.rs             对外入口、CacheManager 组装
  config.rs          配置定义、默认值和校验
  storage.rs         Iceberg Storage 包装与 bypass 策略
  reader.rs          FileRead adapter，组织完整读流程
  key_range.rs       对象身份、block key、Range 规划和结果组装
  store.rs           本地 entry lookup、校验、原子发布和删除
  singleflight.rs    同进程并发 miss 合并
  eviction.rs        容量记账、watermark 和后台淘汰
  metrics.rs         hit/miss、字节数、延迟和错误统计

tests/
  cache_key_range.rs
  cache_store.rs
  cache_concurrency.rs
  cache_integration.rs
```

## 3. 分阶段任务拆分

执行原则：

1. 第一阶段只交付最小可运行集，先证明 Iceberg Range Read 可以稳定命中本地磁盘。
2. SingleFlight、容量淘汰和完整指标不进入第一阶段，避免扩大首个集成面。
3. 每个阶段结束时都必须有独立可运行、可测试的交付物。
4. 后续阶段只能增强性能和运维能力，不能改变第一阶段的字节与错误语义。

### 3.1 第一阶段：最小可运行集

第一阶段只包含：

```text
config.rs
key_range.rs
store.rs
reader.rs
storage.rs
mod.rs
```

读取路径：

```text
Storage::reader(path)
  -> CachedFileRead::read(range)
  -> key_range: 分解 blocks
  -> store: 本地 lookup
       hit  -> 返回本地 bytes
       miss -> inner FileRead 访问 MinIO
            -> store 落盘
  -> 组装并返回
```

不包含：

- `singleflight.rs`
- `eviction.rs`
- 完整 `metrics.rs`
- 后台 `CacheManager`
- checksum header、容量水位和自动清理

第一阶段虽然不合并并发 miss，但必须保证并发发布安全：多个请求可以重复从 MinIO 读取同一个 immutable block，但只能发布完整的 final entry。发布失败或发现 final entry 已存在时，当前请求仍使用自己已经取得的远端 bytes 返回，不能因为缓存竞争导致查询失败。

| 任务 | 内容 | 依赖 | 交付物 |
| --- | --- | --- | --- |
| `D1-MIN-API` | 冻结最小类型、错误分类和模块调用方向 | 无 | 简短接口约定 |
| `I1-KEY-RANGE` | 实现对象 key、block mapping、EOF 和跨 block 组装 | `D1-MIN-API` | `key_range.rs` 及单元测试 |
| `I1-STORE` | 实现确定性路径、长度校验、独立临时文件和原子 publish-if-absent；并发发布者不得暴露半写 entry | `D1-MIN-API` | `store.rs` 及单元测试 |
| `I1-READER` | 实现 hit/miss、远端回源、block 回填和结果组装 | `I1-KEY-RANGE`、`I1-STORE` 接口 | `reader.rs` 及 MockStore 测试 |
| `I1-STORAGE` | 实现 Iceberg `Storage` 包装、对象 bypass 和 Reader 创建 | `I1-READER` 接口 | `storage.rs` |
| `I1-CONFIG` | 实现 enable、cache root、block size 和读取并发配置 | `D1-MIN-API` | `config.rs` 和配置文档 |
| `T1-E2E` | 使用 MinIO 验证 cold scan、warm scan、跨 block 和 disabled 模式 | `I1-*` | 最小集成测试报告 |

`I1-KEY-RANGE`、`I1-STORE` 和 `I1-CONFIG` 可在最小接口确定后并行；`I1-READER` 可使用 MockStore 开发，不必等待磁盘 Store 完成。

阶段出口：

1. cache enabled/disabled 返回相同 scan 结果。
2. cold scan 产生本地 block，warm scan 能复用。
3. 支持单 block、跨 block 和 EOF 尾 block。
4. 本地 entry 长度异常时按 miss 重新回源。
5. 并发相同 miss 可以产生重复 MinIO GET，但所有请求必须返回正确 bytes，且磁盘上只有完整 final entry。
6. 不要求并发相同 miss 去重，也不限制缓存总容量。

### 3.2 第二阶段：并发与故障降级

目标是解决并发重复回源和本地缓存故障影响查询的问题。

| 任务 | 内容 | 依赖 | 交付物 |
| --- | --- | --- | --- |
| `I2-SINGLEFLIGHT` | 实现同进程、同 block 的 owner/follower 合并及资源上限 | 第一阶段稳定 `BlockKey` | `singleflight.rs` |
| `I2-READER-CONCURRENCY` | 将 SingleFlight 接入 Reader，处理 owner 失败、取消和 follower 唤醒 | `I2-SINGLEFLIGHT` | 并发 Reader |
| `I2-STORE-HARDENING` | 增加 checksum、损坏 entry 隔离、publish 竞争和临时文件清理 | 第一阶段 Store | 加固后的 `store.rs` |
| `I2-FALLBACK` | 本地缓存读写失败时回源/no-fill，远端错误保持原样传播 | Reader、Store 加固 | 故障降级路径 |
| `I2-METRICS-BASIC` | 增加 hit/miss/bypass、requested/cache/remote bytes 和错误计数 | 第一阶段读路径 | 基础 `metrics.rs` |
| `T2-CONCURRENCY-FAULT` | 覆盖并发 miss、owner failure、半写、权限错误、空间不足和 short read | `I2-*` | 自动化并发与故障测试 |

阶段出口：

1. 同进程并发读取相同 cold block 只执行一次远端读取。
2. 半写、checksum 错误和长度错误 entry 不可命中。
3. 本地缓存不可写、空间不足或读取失败时，回源成功则查询成功。
4. inflight entry 数和 bytes 有硬上限。

### 3.3 第三阶段：容量、运维与性能

目标是使缓存能够长期运行，并用数据确定默认参数。

| 任务 | 内容 | 依赖 | 交付物 |
| --- | --- | --- | --- |
| `I3-EVICTION` | 实现容量统计、high/low watermark、定期扫描和淘汰 | 第二阶段 Store、Metrics | `eviction.rs` |
| `I3-MANAGER` | 组合后台任务、启动关闭、enable/disable 和组件生命周期 | `I3-EVICTION` | `CacheManager` 与 `mod.rs` |
| `I3-INTEGRATION` | 完成配置、Storage、Reader、Store、淘汰模块的最终集成 | `I3-MANAGER` | 完整可运行缓存 |
| `I3-METRICS` | 增加延迟、entry、disk bytes、eviction 和 SingleFlight 指标 | 第二阶段基础指标 | 完整指标 |
| `A3-BENCHMARK` | 比较 block size、并发、cold/warm、GET 数和读放大 | 完整集成 | 参数建议 |
| `T3-SOAK-E2E` | MinIO E2E、长时间运行、反复淘汰和重启恢复 | `I3-*` | 稳定性报告 |

阶段出口：

1. 缓存容量受控，达到高水位后可淘汰至低水位。
2. warm scan 显著减少 MinIO Range GET 和远端 bytes。
3. 指标区分 requested、cache served、remote fetched 和 cache written bytes。
4. block size 和并发默认值有 benchmark 依据。

### 3.4 依赖关系与排期

```text
阶段 1：
D1-MIN-API
  |-> I1-KEY-RANGE ------+
  |-> I1-STORE ----------+-> I1-READER -> I1-STORAGE -> T1-E2E
  |-> I1-CONFIG --------------------------------------+

阶段 2：
I2-SINGLEFLIGHT -> I2-READER-CONCURRENCY --+
I2-STORE-HARDENING -------------------------+-> I2-FALLBACK
I2-METRICS-BASIC ---------------------------+-> T2-CONCURRENCY-FAULT

阶段 3：
I3-EVICTION -> I3-MANAGER -> I3-INTEGRATION -> T3-SOAK-E2E
I3-METRICS --------------------+----------------> A3-BENCHMARK
```

并行开发规则：

1. 最小接口确定后，各模块只修改自己的文件。
2. `reader.rs` 不实现磁盘布局；`store.rs` 不直接访问 MinIO。
3. 每个任务由负责人同时交付实现和模块测试。
4. 每个阶段必须通过集成测试后才能进入下一阶段。
5. 核心 Reader 和 Store 必须由不同开发交叉 Review。

## 4. 验收标准

功能正确性：

1. 任意合法 Range 返回内容与无缓存读取完全一致。
2. 支持单 block、跨 block、EOF 尾 block 和空 Range。
3. partial hit 只回源缺失 block。
4. 同进程并发读取相同 cold block 只执行一次远端读取。
5. 半写、损坏或长度错误 entry 不可命中。
6. 本地缓存不可写、空间不足或读取失败时可以回源。
7. cache enabled/disabled 的 scan 结果和远端错误语义一致。

资源与性能：

1. 缓存容量和 inflight bytes 有硬上限。
2. warm scan 显著减少 MinIO Range GET 和远端 bytes。
3. 指标能够区分 requested、cache served 和 remote fetched bytes。
4. 4 MiB 默认值最终由 benchmark 确认，不作为不可变协议。

工程质量：

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

全部通过后，才删除原来的单文件实现。
