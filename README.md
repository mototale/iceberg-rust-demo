# Iceberg Rust + Arrow + SQLite Catalog + MinIO

这个 Demo 使用：

- `iceberg` 0.9.1：Iceberg 表、writer、scan 和 transaction API
- Apache Arrow：构造和读取 `RecordBatch`
- SQLite：保存 Catalog 中表名到 metadata 文件的映射
- MinIO：保存 Parquet、manifest 和 Iceberg metadata

不使用 DataFusion、Lakekeeper 或 PostgreSQL。

## 是否需要下载 Iceberg Rust 源码

不需要手工下载。

`Cargo.toml` 使用 crates.io 上发布的 crate。第一次构建时，Cargo 会自动下载依赖源码并编译：

```bash
cargo build
```

只有需要修改 Iceberg Rust 本身、调试上游实现或使用尚未发布的提交时，才需要改用 Git/path 依赖。

## 启动

启动 MinIO 并创建 `warehouse` bucket：

```bash
docker compose up -d
docker compose ps
```

MinIO：

- S3 API：<http://127.0.0.1:9000>
- Console：<http://127.0.0.1:9001>
- 用户名：`minioadmin`
- 密码：`minioadmin`

构建程序：

```bash
cargo build
```

创建 namespace 和表：

```bash
cargo run -- init
```

追加两批数据：

```bash
cargo run -- append --rows 5
cargo run -- append --rows 3
```

读取当前 snapshot：

```bash
cargo run -- scan
```

列出 snapshots：

```bash
cargo run -- snapshots
```

读取历史 snapshot：

```bash
cargo run -- scan --snapshot-id <snapshot-id>
```

## 数据位置

SQLite Catalog：

```text
./data/catalog.db
```

MinIO：

```text
s3://warehouse/demo/events/
├── data/*.parquet
└── metadata/
    ├── *.metadata.json
    ├── *.avro
    └── snap-*.avro
```

## 配置

默认值见 `.env.example`。程序直接读取这些环境变量：

```bash
export ICEBERG_S3_ENDPOINT=http://127.0.0.1:9000
cargo run -- scan
```

Parquet Range Read 默认使用 4 MiB 本地磁盘块缓存：

```text
ICEBERG_DISK_CACHE_PATH=./data/range-cache
ICEBERG_DISK_CACHE_BLOCK_SIZE_BYTES=4194304
```

缓存仅用于路径以 `.parquet` 结尾的不可变 Iceberg 数据文件。当前简单实现不做容量限制或自动淘汰，清理方式：

```bash
rm -rf data/range-cache
```

## 边界

这是单机 Demo。SQLite Catalog 不适合作为多进程或跨机器共享 Catalog，也不能直接作为 Spark/Trino 的标准 REST Catalog。

当前流程覆盖：

```text
Arrow RecordBatch
  -> Parquet data file
  -> DataFile metrics
  -> manifest / manifest list
  -> snapshot
  -> SQLite Catalog commit
```

清理全部数据：

```bash
docker compose down -v
rm -rf data
```
