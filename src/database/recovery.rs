//! Only manifests reviewed and pinned in this release can copy original rows.
//! The proof covers physical positions, file content, and overlapping live files.
use super::*;
use anyhow::{Context, ensure};
use arrow::array::{AsArray, Date32Array, StringViewArray};
use base64::{Engine, engine::general_purpose::STANDARD};
use datafusion::parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection};
use object_store::ObjectStoreExt;
use sha2::{Digest, Sha256};

const TABLE: &str = "otel_logs_and_spans";
const APPROVED: &[&str] = &[
    "fd43c66eaa97d565e2dd4c673291e0742284a148922801e2d05112fc77138225",
    "fad3a91af68942484bd3a3990413d6c7f976d0cc8d2380c4f5437ce37e693021",
    "baab22369ca22b37a69c6248b9872cf4e80943da5f58f4916b8bb73184e601c3",
    "b4182c29427ba8d71c6bd0aefeb5beebaab90c96b63e44ff36711e174da9897e",
    "2d1dd843d90424129edd780c4cc5e5cd52c6ce180989f170a55cf5204113b66a",
    "e03ed41f45008740eb2a38b66632af22c9234547c3f8fcad4894d9bfb50bde6d",
    "7dfc683e2d9f83bda6ac0a726dee49a575d726857907e0c77a3bf94f467e6d99",
    "80db6182553470abc366cadefc11c6a77c3cb93daeacb496bea48e33cd668ff8",
    "aebdb5251405e67ab67798db5ef812f64f13e156c1dbb21e02db6bcd1b79b00b",
    "784e69176ea77a599885481040a1b8a18584476bf252ddfaed71c0cbead56bf0",
    "bcfb225407480e86a65eaeb90ef04e0654830aacb181b68f3372ec52fe3f2563",
    "5dfc2dca34a7d8e25844548535f30d701357c26b3b9d69a96aae92985c110132",
];

#[derive(Deserialize)]
pub(super) struct Recovery {
    project: String,
    day: chrono::NaiveDate,
    sources: Vec<Source>,
    lo: i64,
    hi: i64,
    live: Vec<(String, i64)>,
    expires: i64,
}

#[derive(Deserialize)]
struct Source {
    file: String,
    size: u64,
    sha256: String,
    positions: Vec<usize>,
}

impl Recovery {
    fn prefix(&self) -> String {
        format!("project_id={}/date={}/", self.project, self.day)
    }

    pub(super) fn check(&self, db: &Database, table: &DeltaTable) -> Result<()> {
        ensure!(Utc::now().timestamp() < self.expires, "expired recovery proof");
        let layer = db.buffered_layer().context("missing write barrier")?;
        ensure!(!layer.has_rows_in_range(&self.project, TABLE, self.lo, self.hi), "overlapping buffered rows");
        let prefix = self.prefix();
        let mut live = vec![];
        for file in table.snapshot()?.log_data().iter() {
            let path = file.path();
            let Some(name) = path.strip_prefix(&prefix) else { continue };
            let add = maintain::add_action(&file);
            let (Some(lo), Some(hi)) = maintain::add_ts_bounds(&add) else { anyhow::bail!("unknown bounds") };
            // Delta rounds file statistics to milliseconds.
            if lo <= self.hi && hi.saturating_add(999) >= self.lo {
                ensure!(add.deletion_vector.is_none(), "overlapping deletion vector");
                live.push((name.to_owned(), add.size));
            }
        }
        live.sort_unstable();
        ensure!(live == self.live, "changed recovery scope");
        Ok(())
    }

    fn decode(&self, source: &Source, data: bytes::Bytes) -> Result<Vec<RecordBatch>> {
        ensure!(hex::encode(Sha256::digest(&data)) == source.sha256, "source changed");
        let reader = ParquetRecordBatchReaderBuilder::try_new(data)?;
        let rows = usize::try_from(reader.metadata().file_metadata().num_rows())?;
        let pos = &source.positions;
        ensure!(pos.last().is_some_and(|&i| i < rows) && pos.windows(2).all(|p| p[0] < p[1]), "invalid positions");
        let selection = RowSelection::from_consecutive_ranges(pos.iter().map(|&i| i..i + 1), rows);
        let schema = schema_or_default(TABLE).schema_ref();
        let mut batches = vec![];
        for batch in reader.with_row_selection(selection).build()? {
            let batch = batch?;
            let n = batch.num_rows();
            let deleted = batch.column_by_name("deleted").context("missing tombstone column")?.as_boolean();
            ensure!(deleted.true_count() == 0, "deleted record");
            for name in ["timestamp", "id", "updated_at", "ingested_at"] {
                ensure!(batch.column_by_name(name).is_some_and(|c| c.null_count() == 0), "missing key or stamp");
            }
            let mut fields = batch.schema().fields().to_vec();
            let mut columns = batch.columns().to_vec();
            for name in ["project_id", "date"] {
                ensure!(batch.column_by_name(name).is_none(), "embedded partition");
                fields.push(schema.fields()[schema.index_of(name)?].clone());
            }
            columns.push(Arc::new(StringViewArray::from(vec![self.project.as_str(); n])));
            columns.push(Arc::new(Date32Array::from(vec![arrow::datatypes::Date32Type::from_naive_date(self.day); n])));
            batches.push(RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)?);
        }
        ensure!(batches.iter().map(RecordBatch::num_rows).sum::<usize>() == pos.len(), "incomplete selection");
        Ok(batches)
    }
}

impl Database {
    pub(crate) async fn recover_spans(&self, encoded: &str) -> Result<usize> {
        static SINGLE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        ensure!(APPROVED.contains(&hex::encode(Sha256::digest(encoded)).as_str()), "unapproved recovery");
        let _permit = SINGLE.try_acquire()?;
        let proof: Recovery = serde_json::from_slice(&STANDARD.decode(encoded)?)?;
        self.restore_rows(proof).await
    }

    pub(super) async fn restore_rows(&self, proof: Recovery) -> Result<usize> {
        ensure!(!self.has_custom_storage(&proof.project, TABLE).await, "custom storage");
        let table = self.get_or_create_unified_table(TABLE).await?;
        let store = {
            let table = table.read().await;
            proof.check(self, &table)?;
            table.log_store().object_store(None)
        };
        let proof = Arc::new(proof);
        let mut batches = vec![];
        for (i, source) in proof.sources.iter().enumerate() {
            let object = store.get(&object_store::path::Path::from(proof.prefix() + &source.file)).await?;
            ensure!(object.meta.size == source.size && source.size <= 200 << 20, "unexpected size");
            let data = object.bytes().await?;
            let proof = proof.clone();
            batches.extend(tokio::task::spawn_blocking(move || proof.decode(&proof.sources[i], data)).await??);
        }
        ensure!(maintain::row_time_range(TABLE, &batches) == Some((proof.lo, proof.hi)), "wrong span");
        for t in [proof.lo, proof.hi] {
            ensure!(chrono::DateTime::from_timestamp_micros(t).is_some_and(|t| t.date_naive() == proof.day), "wrong date");
        }
        let project = &proof.project;
        let _versions = self.dml_lock(project, TABLE).await.lock_owned().await;
        let _histogram = self.histogram_dml_guard(project, TABLE, HistogramDmlScope::Timestamps(proof.lo..=proof.hi));
        crate::write::BufferedWriteLayer::write_statement(self.buffered_layer(), async {
            self.invalidate_rollup_batches(project, TABLE, &batches)?;
            let paths =
                self.commit_records(project.clone(), TABLE.to_owned(), batches, None, Some(&proof)).await.map_err(|e| DataFusionError::External(e.into()))?;
            if paths.is_empty() {
                return datafusion::common::exec_err!("recovery produced no files");
            }
            Ok(proof.sources.iter().map(|s| s.positions.len()).sum())
        })
        .await
        .map_err(Into::into)
    }
}
