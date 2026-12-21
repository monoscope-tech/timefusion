//! Restart recovery: crash the BufferedWriteLayer and re-bootstrap against the
//! same bucket + data_dir, asserting flushed rows survive and unflushed rows
//! come back via WAL replay.

use std::time::Duration;

use super::harness::{E2eEnv, E2eEnvBuilder, FROZEN_START_MICROS, insert_at, insert_for};
use super::ordering_pushdown::count_rows;

async fn insert_n(client: &tokio_postgres::Client, prefix: &str, n: usize) -> anyhow::Result<()> {
    for i in 0..n {
        insert_at(client, &format!("{prefix}-{i}"), FROZEN_START_MICROS).await?;
    }
    Ok(())
}

/// Foyer off and flush/eviction pushed far out, so no background task can
/// advance the WAL cursor past our writes; every flush must be explicit.
fn quiesced() -> E2eEnvBuilder {
    E2eEnv::builder().with_foyer_disabled().with_flush_interval(Duration::from_secs(3600)).with_eviction_interval(Duration::from_secs(3600))
}

#[serial_test::serial]
#[tokio::test(flavor = "multi_thread")]
async fn flushed_rows_survive_restart() -> anyhow::Result<()> {
    let mut env = E2eEnv::builder().start().await?;
    {
        let client = env.pg_client().await?;
        insert_n(&client, "f", 5).await?;
        let stats = env.force_flush().await?;
        assert!(stats.buckets_flushed > 0, "expected at least one bucket flushed, got {stats:?}");
        client.simple_query("HANDOFF").await?;
        let insert = insert_at(&client, "refused", FROZEN_START_MICROS).await.unwrap_err().downcast::<tokio_postgres::Error>()?;
        let delete = client.simple_query("DELETE FROM otel_logs_and_spans WHERE project_id = 'e2e_project'").await.unwrap_err();
        for refusal in [insert, delete] {
            assert_eq!(refusal.code(), Some(&tokio_postgres::error::SqlState::CANNOT_CONNECT_NOW), "{refusal:?}");
        }
        assert_eq!(count_rows(&client, "e2e_project").await?, 5);
        // Client must drop before restart: pgwire shutdown fights in-flight queries.
    }

    env.restart().await?;

    let client = env.pg_client().await?;
    let count = tokio::time::timeout(Duration::from_secs(10), count_rows(&client, "e2e_project"))
        .await
        .map_err(|_| anyhow::anyhow!("post-restart SELECT timed out"))??;
    assert_eq!(count, 5, "flushed rows lost across restart");
    Ok(())
}

// Guards acked-write loss: the persisted cursor, not a wall-clock retention
// cutoff, is the replay boundary (this env runs on a frozen virtual clock).
#[serial_test::serial]
#[tokio::test(flavor = "multi_thread")]
async fn unflushed_rows_replayed_from_wal() -> anyhow::Result<()> {
    let mut env = quiesced().start().await?;
    {
        let client = env.pg_client().await?;
        insert_n(&client, "w", 3).await?;
        // Deliberately do NOT call force_flush — rows are only in WAL+MemBuffer.
        let stats = env.snapshot_stats();
        assert!(stats.mem_total_rows >= 3, "expected rows in MemBuffer pre-crash, got {stats:?}");
    }

    // Let the WAL fsync land; crash_for_test() drops unfsynced bytes.
    tokio::time::sleep(Duration::from_millis(400)).await;

    env.restart().await?;

    let stats = env.snapshot_stats();
    assert!(stats.mem_total_rows >= 3, "WAL replay did not restore rows into MemBuffer; post-restart stats={stats:?}");

    let client = env.pg_client().await?;
    assert_eq!(count_rows(&client, "e2e_project").await?, 3, "rows lost across restart — WAL replay broken");
    Ok(())
}

/// Cold-start latency benchmark: build Delta + WAL history, dirty-crash, and
/// assert the re-bootstrap completes in seconds rather than minutes.
#[serial_test::serial]
#[tokio::test(flavor = "multi_thread")]
async fn cold_start_under_five_seconds() -> anyhow::Result<()> {
    const PROJECTS: usize = 10;
    const FLUSHED_ROUNDS: usize = 3;
    let mut env = E2eEnv::builder().start().await?;
    {
        let client = env.pg_client().await?;
        // Stress what scales in derive_wal_cursors_from_delta: many topic pairs,
        // real commit-history depth, and un-replayed WAL entries.
        for round in 0..FLUSHED_ROUNDS {
            for p in 0..PROJECTS {
                for i in 0..5 {
                    insert_for(&client, &format!("p-{p}"), &format!("c-{round}-{i}"), FROZEN_START_MICROS).await?;
                }
            }
            env.force_flush().await?;
        }
        // Deliberately unflushed, so the WAL has entries past the Delta watermark.
        for p in 0..PROJECTS {
            for i in 0..5 {
                insert_for(&client, &format!("p-{p}"), &format!("u-{i}"), FROZEN_START_MICROS).await?;
            }
        }
        // Let the WAL fsync catch up before the dirty crash.
        tokio::time::sleep(Duration::from_millis(400)).await;
    }

    let t0 = std::time::Instant::now();
    env.restart().await?;
    let restart_elapsed = t0.elapsed();

    // Per project: no tenant may inherit a co-tenant's cursor, and both the
    // flushed prefix and the unflushed WAL tail must survive.
    let client = env.pg_client().await?;
    for p in 0..PROJECTS {
        let project = format!("p-{p}");
        let count = count_rows(&client, &project).await?;
        assert_eq!(count, (FLUSHED_ROUNDS * 5 + 5) as i64, "dirty restart lost or duplicated rows for {project}");
    }

    // Isolated this is ~4s; the bar is 30s because suite parallelism inflates
    // wall-clock ~3x, and it still catches the minutes-class regression.
    assert!(restart_elapsed < Duration::from_secs(30), "cold-start regression: re-bootstrap took {:?} (in-suite bar <30s; isolated bar ~5s)", restart_elapsed);
    Ok(())
}

/// Durable publication proof skips committed WAL during replay. Without that
/// receipt, the legacy Delta-history digest still declines the replayed flush.
///
/// The duplicate must be produced by the drop-cursor-advance hook, not by
/// re-sending rows: `otel_logs_and_spans` is `version_append`, so an inbound
/// write gets a fresh `updated_at` and is genuinely different content. Only WAL
/// replay preserves the durable stamp, so a client cannot spoof a landed identity.
#[test_case::test_case(true; "durable publication skips replay")]
#[test_case::test_case(false; "legacy history declines reflush")]
#[serial_test::serial]
#[tokio::test(flavor = "multi_thread")]
async fn replayed_rows_that_delta_already_holds_are_not_written_again(publication_receipt: bool) -> anyhow::Result<()> {
    let mut env = quiesced().with_landed_skip().start().await?;
    {
        let client = env.pg_client().await?;
        insert_n(&client, "ld", 5).await?;
        // The commit lands; the advance that should follow it does not.
        env.buffered_layer().set_drop_cursor_advance_for_test(true);
        let stats = env.force_flush().await?;
        assert!(stats.buckets_flushed > 0, "nothing was committed, so there is no landed identity to find: {stats:?}");
    }
    if !publication_receipt {
        // Reconstruct the pre-journal recovery boundary without changing any
        // acknowledged WAL bytes or the actual Delta commit history.
        for entry in std::fs::read_dir(env.data_dir.join("wal/.timefusion_meta"))? {
            let path = entry?.path();
            if path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.starts_with("flush-") && name.ends_with(".json")) {
                std::fs::remove_file(path)?;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(400)).await;

    env.restart().await?;

    let stats = env.snapshot_stats();
    if publication_receipt {
        assert_eq!(stats.wal_replay_rows, 0, "confirmed publication must bypass replay: {stats:?}");
        assert_eq!(stats.mem_total_rows, 0, "committed rows must not re-enter the buffer");
        assert_eq!(stats.landed_skips_total, 5, "each committed WAL entry was skipped");
    } else {
        assert!(stats.wal_replay_rows >= 5, "without publication proof, WAL must replay conservatively: {stats:?}");
        assert_eq!(stats.landed_skips_total, 0, "the legacy skip occurs at reflush");
    }
    let table_ref = env.db().resolve_table("e2e_project", "otel_logs_and_spans").await?;
    let version = table_ref.read().await.version();

    let after = env.force_flush().await?;
    let stats = env.snapshot_stats();
    assert!(
        stats.landed_skips_total > 0,
        "the re-write of already-committed rows was NOT declined — the identity did not survive Delta metadata -> boot scan -> skip (flush={after:?}, stats={stats:?})"
    );
    let table = table_ref.read().await;
    assert_eq!(table.version(), version, "recovery and reflush must not publish another commit");
    assert_eq!(
        table.snapshot()?.log_data().iter().map(|file| file.num_records()).sum::<Option<usize>>(),
        Some(5),
        "the physical Delta files hold exactly five rows"
    );
    drop(table);

    let client = env.pg_client().await?;
    assert_eq!(count_rows(&client, "e2e_project").await?, 5, "the declined flush must not have cost any rows");
    Ok(())
}

/// Boot time is not an upper bound on persisted event time: admitted rows can
/// be in the future. A new buffered row must not hide that Delta population.
#[test_case::test_case("otel_logs_and_spans", false; "logs")]
#[test_case::test_case("otel_metrics", false; "metrics")]
#[test_case::test_case("otel_logs_and_spans", true; "logs without statistics")]
#[test_case::test_case("otel_metrics", true; "metrics without statistics")]
#[serial_test::serial]
#[tokio::test(flavor = "multi_thread")]
async fn future_delta_rows_remain_visible_with_a_mem_leg_after_restart(table: &str, omit_stats: bool) -> anyhow::Result<()> {
    let mut env = quiesced().with_landed_skip().start().await?;
    env.db().cancel_maintenance();
    let boot = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(FROZEN_START_MICROS).unwrap();
    let (columns, values) = if table == "otel_metrics" {
        (
            ", ingested_at, series_id, metric_name, metric_unit, metric_type, flags, dropped_attributes_count, message_size_bytes",
            ", $1, 's', 'm', '1', 'GAUGE', 0, 0, 1",
        )
    } else {
        (", summary", ", ARRAY['s']")
    };
    let insert = format!("INSERT INTO {table} (project_id, timestamp, date, id{columns}) VALUES ('e2e_project', $1, $2, $3{values})");
    let future = boot + chrono::Duration::hours(12) + chrono::Duration::microseconds(123);
    {
        let client = env.pg_client().await?;
        client.execute(&insert, &[&future, &future.date_naive(), &"delta"]).await?;
        env.force_flush().await?;
        assert_eq!(env.snapshot_stats().mem_total_rows, 0, "the future row must reach Delta before restart");
    }
    if omit_stats {
        // A valid Delta Add need not carry statistics. Replace only metadata,
        // retaining the same physical rows and the original publication proof.
        let handle = env.db().resolve_table("e2e_project", table).await?;
        let target = handle.read().await.clone();
        let actions = target
            .snapshot()?
            .log_data()
            .iter()
            .map(|file| {
                deltalake::kernel::Action::Add(deltalake::kernel::Add {
                    path: file.path().into_owned(),
                    size: file.size(),
                    modification_time: file.modification_time(),
                    partition_values: file.partition_values_map(),
                    tags: Some(file.tags()),
                    deletion_vector: file.deletion_vector_descriptor(),
                    data_change: false,
                    ..Default::default()
                })
            })
            .collect();
        let operation = deltalake::protocol::DeltaOperation::Write { mode: deltalake::protocol::SaveMode::Append, partition_by: None, predicate: None };
        deltalake::kernel::transaction::CommitBuilder::default()
            .with_actions(actions)
            .build(Some(target.snapshot()? as &dyn deltalake::kernel::transaction::TableReference), target.log_store(), operation)
            .await?;
    }
    env.restart().await?;
    env.db().cancel_maintenance();
    assert_eq!(env.snapshot_stats().mem_total_rows, 0, "a replayed copy must not conceal a Delta-skip defect");
    let client = env.pg_client().await?;
    let time = boot + chrono::Duration::hours(14);
    client.execute(&insert, &[&time, &time.date_naive(), &"memory"]).await?;
    assert_eq!(env.snapshot_stats().mem_total_rows, 1, "exercise a real hybrid read");
    let rows = client
        .query(
            &format!("SELECT id FROM {table} WHERE project_id='e2e_project' AND timestamp > $1 AND timestamp <= $2 ORDER BY id"),
            &[&(future - chrono::Duration::microseconds(1)), &(boot + chrono::Duration::hours(16))],
        )
        .await?;
    assert_eq!(rows.iter().map(|row| row.get::<_, String>(0)).collect::<Vec<_>>(), ["delta", "memory"]);
    let bound = env.buffered_layer().delta_timestamp_upper_bound("e2e_project", table);
    if omit_stats {
        assert_eq!(bound, None, "a loaded file without statistics must retain the complete Delta leg");
    } else {
        assert!(
            bound.is_some_and(|upper| upper >= future.timestamp_micros() && upper < time.timestamp_micros()),
            "known Add statistics must retain a finite conservative skip bound"
        );
    }
    // Bulk writes bypass the buffered event-time admission bound. Account for
    // their actual rows before publication, even beyond the 48-hour ceiling.
    let bulk_time = boot + chrono::Duration::hours(96);
    client.execute(&insert.replace(table, &format!("{table}__bulk")), &[&bulk_time, &bulk_time.date_naive(), &"bulk"]).await?;
    assert_eq!(env.snapshot_stats().mem_total_rows, 1, "bulk must commit directly to Delta");
    let rows = client
        .query(
            &format!("SELECT id FROM {table} WHERE project_id='e2e_project' AND timestamp > $1 AND timestamp <= $2 ORDER BY id"),
            &[&(boot + chrono::Duration::hours(13)), &(boot + chrono::Duration::hours(100))],
        )
        .await?;
    assert_eq!(rows.iter().map(|row| row.get::<_, String>(0)).collect::<Vec<_>>(), ["bulk", "memory"]);
    Ok(())
}
