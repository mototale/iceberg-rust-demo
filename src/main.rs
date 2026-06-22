mod catalog;
mod config;
mod disk_cache;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use arrow_array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use parquet::file::properties::WriterProperties;
use uuid::Uuid;

use crate::catalog::create_catalog;
use crate::config::Config;

const NAMESPACE: &str = "demo";
const TABLE: &str = "events";

#[derive(Debug, Parser)]
#[command(about = "Iceberg Rust + Arrow + SQLite Catalog + MinIO demo")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Create the demo namespace and table.
    Init,
    /// Append generated Arrow rows as a Parquet data file.
    Append {
        #[arg(long, default_value_t = 5)]
        rows: usize,
    },
    /// Scan the current table or a specific snapshot.
    Scan {
        #[arg(long)]
        snapshot_id: Option<i64>,
    },
    /// List table snapshots.
    Snapshots,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::from_env();
    let catalog = create_catalog(&config).await?;

    match cli.command {
        Command::Init => init(&catalog).await,
        Command::Append { rows } => append(&catalog, rows).await,
        Command::Scan { snapshot_id } => scan(&catalog, snapshot_id).await,
        Command::Snapshots => snapshots(&catalog).await,
    }
}

async fn init(catalog: &impl Catalog) -> Result<()> {
    let namespace = namespace_ident();
    if !catalog.namespace_exists(&namespace).await? {
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .context("create demo namespace")?;
        println!("created namespace {NAMESPACE}");
    } else {
        println!("namespace {NAMESPACE} already exists");
    }

    let table_ident = table_ident();
    if !catalog.table_exists(&table_ident).await? {
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(TABLE.to_string())
                    .schema(event_schema()?)
                    .build(),
            )
            .await
            .context("create demo.events table")?;
        println!(
            "created table {} at {}",
            table.identifier(),
            table.metadata().location()
        );
    } else {
        let table = catalog.load_table(&table_ident).await?;
        println!(
            "table {} already exists at {}",
            table.identifier(),
            table.metadata().location()
        );
    }

    Ok(())
}

async fn append(catalog: &impl Catalog, rows: usize) -> Result<()> {
    if rows == 0 {
        bail!("--rows must be greater than zero");
    }

    let table = catalog
        .load_table(&table_ident())
        .await
        .context("load demo.events; run `cargo run -- init` first")?;

    let arrow_schema = Arc::new(schema_to_arrow_schema(
        table.metadata().current_schema().as_ref(),
    )?);
    let now_micros = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as i64;

    let ids: Vec<i64> = (0..rows).map(|index| now_micros + index as i64).collect();
    let categories: Vec<String> = (0..rows)
        .map(|index| format!("category-{}", index % 3))
        .collect();
    let values: Vec<f64> = (0..rows).map(|index| index as f64 * 1.25).collect();
    let timestamps: Vec<i64> = (0..rows)
        .map(|index| now_micros + index as i64 * 1_000_000)
        .collect();

    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(categories)),
            Arc::new(Float64Array::from(values)),
            Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone_utc()),
        ],
    )?;

    let parquet_writer = ParquetWriterBuilder::new(
        WriterProperties::builder().build(),
        table.metadata().current_schema().clone(),
    );
    let location_generator = DefaultLocationGenerator::new(table.metadata().clone())?;
    let file_name_generator = DefaultFileNameGenerator::new(
        format!("part-{}", Uuid::now_v7()),
        None,
        DataFileFormat::Parquet,
    );
    let rolling_writer = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    let mut writer = DataFileWriterBuilder::new(rolling_writer)
        .build(None)
        .await?;

    writer.write(batch).await?;
    let data_files = writer.close().await?;
    let data_paths: Vec<String> = data_files
        .iter()
        .map(|data_file| data_file.file_path().to_string())
        .collect();

    let transaction = Transaction::new(&table);
    let action = transaction.fast_append().add_data_files(data_files);
    let transaction = action.apply(transaction)?;
    let updated_table = transaction.commit(catalog).await?;
    let snapshot_id = updated_table
        .metadata()
        .current_snapshot()
        .context("append committed without a current snapshot")?
        .snapshot_id();

    println!("appended {rows} rows");
    println!("snapshot_id: {snapshot_id}");
    for path in data_paths {
        println!("data_file: {path}");
    }

    Ok(())
}

async fn scan(catalog: &impl Catalog, snapshot_id: Option<i64>) -> Result<()> {
    let table = catalog
        .load_table(&table_ident())
        .await
        .context("load demo.events; run `cargo run -- init` first")?;

    let mut scan_builder = table.scan().select_all();
    if let Some(snapshot_id) = snapshot_id {
        scan_builder = scan_builder.snapshot_id(snapshot_id);
    }
    let mut stream = scan_builder.build()?.to_arrow().await?;
    let mut total_rows = 0;

    println!("id\tcategory\tvalue\tevent_time");
    while let Some(batch) = stream.try_next().await? {
        print_batch(&batch)?;
        total_rows += batch.num_rows();
    }
    println!("rows: {total_rows}");

    Ok(())
}

async fn snapshots(catalog: &impl Catalog) -> Result<()> {
    let table = catalog
        .load_table(&table_ident())
        .await
        .context("load demo.events; run `cargo run -- init` first")?;
    let current_id = table
        .metadata()
        .current_snapshot()
        .map(|snapshot| snapshot.snapshot_id());
    let mut snapshots: Vec<_> = table.metadata().snapshots().collect();
    snapshots.sort_by_key(|snapshot| snapshot.timestamp_ms());

    if snapshots.is_empty() {
        println!("no snapshots");
        return Ok(());
    }

    println!("current\tsnapshot_id\tparent_id\ttimestamp\toperation");
    for snapshot in snapshots {
        let timestamp: DateTime<Utc> = snapshot.timestamp()?;
        println!(
            "{}\t{}\t{}\t{}\t{:?}",
            if current_id == Some(snapshot.snapshot_id()) {
                "*"
            } else {
                ""
            },
            snapshot.snapshot_id(),
            snapshot
                .parent_snapshot_id()
                .map(|id| id.to_string())
                .unwrap_or_else(|| "-".to_string()),
            timestamp.to_rfc3339(),
            snapshot.summary().operation
        );
    }

    Ok(())
}

fn print_batch(batch: &RecordBatch) -> Result<()> {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("id column is not Int64")?;
    let categories = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .context("category column is not Utf8")?;
    let values = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .context("value column is not Float64")?;
    let timestamps = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .context("event_time column is not TimestampMicrosecond")?;

    for row in 0..batch.num_rows() {
        if ids.is_null(row)
            || categories.is_null(row)
            || values.is_null(row)
            || timestamps.is_null(row)
        {
            bail!("demo schema contains an unexpected null at row {row}");
        }

        let timestamp = DateTime::<Utc>::from_timestamp_micros(timestamps.value(row))
            .context("invalid event_time value")?;
        println!(
            "{}\t{}\t{:.2}\t{}",
            ids.value(row),
            categories.value(row),
            values.value(row),
            timestamp.to_rfc3339()
        );
    }

    Ok(())
}

fn event_schema() -> Result<Schema> {
    Ok(Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "category", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "value", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::required(4, "event_time", Type::Primitive(PrimitiveType::Timestamptz))
                .into(),
        ])
        .build()?)
}

fn namespace_ident() -> NamespaceIdent {
    NamespaceIdent::new(NAMESPACE.to_string())
}

fn table_ident() -> TableIdent {
    TableIdent::new(namespace_ident(), TABLE.to_string())
}
