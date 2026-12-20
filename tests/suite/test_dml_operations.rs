#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use anyhow::Result;
    use datafusion::{
        arrow,
        arrow::{array::AsArray, record_batch::RecordBatch},
        prelude::SessionContext,
    };
    use serial_test::serial;
    use test_case::test_case;
    use timefusion::{
        config::AppConfig,
        database::Database,
        support::test_helpers::{array_get_str as get_str, json_to_batch, json_to_batch_for, minio_test_config, test_layer},
    };

    const OTEL: &str = "otel_logs_and_spans";
    /// In-place-DML fixture: `otel_logs_and_spans` uses `version_append`, so it
    /// does not take the delta-rs MERGE path these tests exercise.
    const INPLACE_TABLE: &str = "mor_dormant";

    /// (id, name, level, duration) — the three rows every UPDATE case starts from.
    const BASE_RECORDS: &[(&str, &str, &str, i64)] = &[("1", "Alice", "INFO", 100), ("2", "Bob", "ERROR", 200), ("3", "Charlie", "INFO", 300)];

    /// Logging + a uniquely-prefixed config.
    fn test_cfg() -> Arc<AppConfig> {
        timefusion::support::init_test_logging();
        let test_id = uuid::Uuid::new_v4().to_string()[..8].to_string();
        minio_test_config(&test_id, &format!("/tmp/timefusion-dml-{test_id}"))
    }

    fn records(specs: &[(&str, &str, &str, i64)], now: chrono::DateTime<chrono::Utc>) -> Vec<serde_json::Value> {
        specs
            .iter()
            .map(|&(id, name, level, duration)| {
                serde_json::json!({
                    "id": id,
                    "name": name,
                    "project_id": "test_project",
                    "timestamp": now.timestamp_micros(),
                    "level": level,
                    "status_code": if level == "ERROR" { "ERROR" } else { "OK" },
                    "duration": duration,
                    "date": now.date_naive().to_string(),
                    "hashes": [],
                    "summary": []
                })
            })
            .collect()
    }

    fn create_test_records(now: chrono::DateTime<chrono::Utc>) -> Vec<serde_json::Value> {
        records(BASE_RECORDS, now)
    }

    async fn db_with(cfg: Arc<AppConfig>) -> Result<(Arc<Database>, SessionContext)> {
        let db = Arc::new(Database::with_config(cfg).await?);
        let mut ctx = db.clone().create_session_context();
        db.setup_session_context(&mut ctx)?;
        Ok((db, ctx))
    }

    /// Fresh database + session with `BASE_RECORDS` committed straight to Delta.
    async fn seeded(table: &str) -> Result<(Arc<Database>, SessionContext)> {
        let (db, ctx) = db_with(test_cfg()).await?;
        let batch = json_to_batch_for(table, create_test_records(chrono::Utc::now()))?;
        db.insert_records_batch("test_project", table, vec![batch], true, None).await?;
        Ok((db, ctx))
    }

    /// Rows affected by a DML statement; asserts the single-batch, single-row shape.
    fn affected(result: &[RecordBatch]) -> u64 {
        assert_eq!(result.len(), 1, "DML returns a single batch");
        assert_eq!(result[0].num_rows(), 1, "DML returns a single count row");
        result[0].column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0)
    }

    async fn exec_dml(ctx: &SessionContext, sql: &str) -> Result<u64> {
        Ok(affected(&ctx.sql(sql).await?.collect().await?))
    }

    fn col_str(batch: &RecordBatch, name: &str, i: usize) -> String {
        get_str(batch.column(batch.schema().index_of(name).unwrap()).as_ref(), i)
    }

    async fn count_rows(ctx: &SessionContext, table: &str) -> Result<i64> {
        let results = ctx.sql(&format!("SELECT COUNT(*) FROM {table} WHERE project_id = 'test_project'")).await?.collect().await?;
        Ok(results[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0))
    }

    /// `(duration, level)` of one row. Only `hashes` is mutable on
    /// `otel_logs_and_spans`, so an UPDATE's effect is read back as `hashes[1]`
    /// (duration) / `hashes[2]` (level), falling back to the stored column.
    async fn row_by_name(ctx: &SessionContext, table: &str, name: &str) -> Result<(i64, String)> {
        let q = format!(
            "SELECT COALESCE(array_element(hashes, 1), CAST(duration AS VARCHAR))::BIGINT AS duration, \
                    COALESCE(array_element(hashes, 2), level) AS level \
             FROM {table} WHERE project_id = 'test_project' AND name = '{name}'"
        );
        let results = ctx.sql(&q).await?.collect().await?;
        assert!(!results.is_empty() && results[0].num_rows() == 1, "row_by_name: expected 1 row for {name}");
        let b = &results[0];
        let duration = b.column(b.schema().index_of("duration")?).as_primitive::<arrow::datatypes::Int64Type>().value(0);
        Ok((duration, col_str(b, "level", 0)))
    }

    /// The `duration` half of [`row_by_name`].
    async fn duration_by_name_in(ctx: &SessionContext, table: &str, name: &str) -> Result<i64> {
        Ok(row_by_name(ctx, table, name).await?.0)
    }

    async fn duration_by_name(ctx: &SessionContext, name: &str) -> Result<i64> {
        duration_by_name_in(ctx, OTEL, name).await
    }

    /// Runs one UPDATE over `BASE_RECORDS` and renders rows-affected plus the
    /// post-state of all three rows, so each case asserts the count and that
    /// untouched rows stayed untouched.
    #[test_case(
        "UPDATE otel_logs_and_spans SET hashes = make_array('500') WHERE project_id = 'test_project' AND name = 'Bob'"
        => "rows=1 Alice=100/INFO Bob=500/ERROR Charlie=300/INFO" ; "test_update_query: single-column UPDATE touches only Bob")]
    #[test_case(
        "UPDATE otel_logs_and_spans SET hashes = make_array('999', 'WARN') WHERE project_id = 'test_project' AND name = 'Alice'"
        => "rows=1 Alice=999/WARN Bob=200/ERROR Charlie=300/INFO" ; "test_update_multiple_columns: multi-value SET on Alice")]
    // `duration + 100` appears twice in SET, so CommonSubexprEliminate hoists it
    // into a synthetic `__common_expr_*` column; extract_dml_info must keep the
    // real assignments. Bob: 200 + 100 = 300.
    #[test_case(
        "UPDATE otel_logs_and_spans \
         SET hashes = make_array(CAST(duration + 100 AS VARCHAR), CAST(duration + 100 AS VARCHAR)) \
         WHERE project_id = 'test_project' AND name = 'Bob'"
        => "rows=1 Alice=100/INFO Bob=300/300 Charlie=300/INFO" ; "test_update_with_common_subexpression")]
    // VALUES-list source: smallest possible `UPDATE ... FROM` shape.
    #[test_case(
        "UPDATE otel_logs_and_spans
           SET hashes = make_array(CAST(u.d AS VARCHAR))
           FROM (VALUES ('Bob', 500), ('Alice', 999)) AS u(name, d)
           WHERE project_id = 'test_project'
             AND otel_logs_and_spans.name = u.name"
        => "rows=2 Alice=999/INFO Bob=500/ERROR Charlie=300/INFO" ; "test_update_from_values")]
    // Source row whose key doesn't match any target row must not affect any target row.
    #[test_case(
        "UPDATE otel_logs_and_spans
           SET hashes = make_array(CAST(u.d AS VARCHAR))
           FROM (VALUES ('Nobody', 42)) AS u(name, d)
           WHERE project_id = 'test_project'
             AND otel_logs_and_spans.name = u.name"
        => "rows=0 Alice=100/INFO Bob=200/ERROR Charlie=300/INFO" ; "test_update_from_no_match_no_change")]
    // An extra `WHERE` predicate AND-ed with the join keys must narrow the update.
    #[test_case(
        "UPDATE otel_logs_and_spans
           SET hashes = make_array(CAST(u.d AS VARCHAR))
           FROM (VALUES ('Bob', 777), ('Alice', 888)) AS u(name, d)
           WHERE project_id = 'test_project'
             AND otel_logs_and_spans.name = u.name
             AND otel_logs_and_spans.name = 'Bob'"
        => "rows=1 Alice=100/INFO Bob=777/ERROR Charlie=300/INFO" ; "test_update_from_with_predicate")]
    // Multi-column SET in a single `UPDATE ... FROM`.
    #[test_case(
        "UPDATE otel_logs_and_spans
           SET hashes = make_array(CAST(u.d AS VARCHAR), u.lvl)
           FROM (VALUES ('Bob', 1234, 'WARN')) AS u(name, d, lvl)
           WHERE project_id = 'test_project'
             AND otel_logs_and_spans.name = u.name"
        => "rows=1 Alice=100/INFO Bob=1234/WARN Charlie=300/INFO" ; "test_update_from_multi_column_set")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn update_over_base_records(sql: &'static str) -> String {
        let (_db, ctx) = seeded(OTEL).await.unwrap();
        let n = exec_dml(&ctx, sql).await.unwrap();
        let mut out = format!("rows={n}");
        for name in ["Alice", "Bob", "Charlie"] {
            let (duration, level) = row_by_name(&ctx, OTEL, name).await.unwrap();
            out.push_str(&format!(" {name}={duration}/{level}"));
        }
        out
    }

    /// Runs the same `UPDATE ... FROM` statement twice and reports the rows
    /// affected by each pass. `{lo}`/`{hi}` are substituted with now ± 1h.
    // Unnest-in-FROM source with aliases on both sides, appending into a list
    // column. With no guard predicate, a second pass re-tags both rows.
    #[test_case(
        "UPDATE otel_logs_and_spans o
            SET hashes = COALESCE(o.hashes, '{}'::text[]) || ARRAY[u.tag]
            FROM (
              SELECT unnest(ARRAY['Bob', 'Alice']::text[])      AS span_name,
                     unnest(ARRAY['pat:bob', 'pat:alice']::text[]) AS tag
            ) u
            WHERE o.project_id = 'test_project'
              AND o.name = u.span_name"
        => (2, 2) ; "test_update_from_unnest_text_array")]
    // Re-running the same statement with the `NOT @>` guard must touch zero rows.
    #[test_case(
        "UPDATE otel_logs_and_spans o
            SET hashes = COALESCE(o.hashes, '{}'::text[]) || ARRAY[u.tag]
            FROM (
              SELECT unnest(ARRAY['Bob', 'Alice']::text[])      AS span_name,
                     unnest(ARRAY['pat:bob', 'pat:alice']::text[]) AS tag
            ) u
            WHERE o.project_id = 'test_project'
              AND o.name = u.span_name
              AND NOT (COALESCE(o.hashes, '{}'::text[]) @> ARRAY[u.tag])"
        => (2, 0) ; "test_update_from_unnest_text_array_idempotent")]
    // The cross-side guard lives in `join.filter` while the optimizer pushes the
    // target-side conjuncts (project_id + timestamp bounds) into a `Filter` below
    // the join; `extract_dml_info` must accumulate rather than overwrite, or the
    // guard is dropped and every pass re-appends versions for every matched row.
    #[test_case(
        "UPDATE otel_logs_and_spans o
           SET hashes = COALESCE(o.hashes, '{}'::text[]) || ARRAY[u.tag]
          FROM (SELECT unnest(ARRAY['Bob','Alice']::text[]) AS span_name,
                       unnest(ARRAY['pat:bob','pat:alice']::text[]) AS tag) u
         WHERE o.project_id = 'test_project'
           AND o.timestamp >= '{lo}' AND o.timestamp < '{hi}'
           AND o.name = u.span_name
           AND NOT (COALESCE(o.hashes, '{}'::text[]) @> ARRAY[u.tag])"
        => (2, 0) ; "test_update_guard_survives_pushed_down_time_bounds")]
    // A second pass re-assigning the value the winner already carries encodes
    // zero information; merge-on-read must not mint a version for it. (Prod:
    // monoscope re-drives enrichment UPDATEs whose values are already stored —
    // every such no-op version is another row today's packing must re-collapse.)
    #[test_case(
        "UPDATE otel_logs_and_spans SET hashes = make_array('500') WHERE project_id = 'test_project' AND name = 'Bob'"
        => (1, 0) ; "test_update_identical_second_pass_appends_no_version")]
    // The backfill shape: COALESCE over an already-populated column matches
    // rows but changes nothing — no pass may append a version. Seeds carry
    // `hashes: []` (non-null), so COALESCE returns the stored value verbatim.
    #[test_case(
        "UPDATE otel_logs_and_spans SET hashes = COALESCE(hashes, make_array('x')) WHERE project_id = 'test_project'"
        => (0, 0) ; "test_update_coalesce_of_stored_value_appends_no_version")]
    // The planner drops identity assignments, so `SET x = x` reaches the MoR
    // append with NO assignments — a shape that also bypasses the
    // immutable-column check and, before the guard, appended a byte-for-byte
    // copy of every matched row.
    #[test_case(
        "UPDATE otel_logs_and_spans SET duration = duration WHERE project_id = 'test_project'"
        => (0, 0) ; "test_update_identity_assignment_appends_no_version")]
    // Session/user enrichment arrives after the span, so those columns are
    // mutable; the backfill's COALESCE shape sets them once and every later
    // pass is a suppressed no-op instead of a fresh row version.
    #[test_case(
        "UPDATE otel_logs_and_spans SET attributes___session___id = COALESCE(attributes___session___id, 'sess-1') WHERE project_id = 'test_project'"
        => (3, 0) ; "test_update_session_backfill_shape_sets_once_then_noops")]
    // monoscope's backfillSessionSql verbatim bar the grouping key: an aggregated
    // self-source filling the `enrich_only` session id, which must pass the
    // overwrite check through the FROM path.
    #[test_case(
        "UPDATE otel_logs_and_spans o
            SET attributes___session___id     = COALESCE(o.attributes___session___id, s.sid),
                attributes___user___id        = COALESCE(o.attributes___user___id, s.uid),
                attributes___user___email     = COALESCE(o.attributes___user___email, s.uemail),
                attributes___user___name      = COALESCE(o.attributes___user___name, s.uname),
                attributes___user___full_name = COALESCE(o.attributes___user___full_name, s.ufull)
            FROM (
              SELECT name AS span_name,
                     MAX('sess-' || name)               FILTER (WHERE name IS NOT NULL) AS sid,
                     MAX('user-' || name)               FILTER (WHERE name IS NOT NULL) AS uid,
                     MAX(attributes___user___email)     FILTER (WHERE attributes___user___email IS NOT NULL) AS uemail,
                     MAX(attributes___user___name)      FILTER (WHERE attributes___user___name IS NOT NULL) AS uname,
                     MAX(attributes___user___full_name) FILTER (WHERE attributes___user___full_name IS NOT NULL) AS ufull
              FROM otel_logs_and_spans
              WHERE project_id = 'test_project' AND timestamp >= '{lo}' AND timestamp < '{hi}'
              GROUP BY name
            ) s
            WHERE o.project_id = 'test_project'
              AND o.name = s.span_name
              AND o.timestamp >= '{lo}' AND o.timestamp < '{hi}'
              AND ((o.attributes___session___id IS NULL AND s.sid IS NOT NULL)
                OR (o.attributes___user___id IS NULL AND s.uid IS NOT NULL)
                OR (o.attributes___user___email IS NULL AND s.uemail IS NOT NULL)
                OR (o.attributes___user___name IS NULL AND s.uname IS NOT NULL)
                OR (o.attributes___user___full_name IS NULL AND s.ufull IS NOT NULL))"
        => (3, 0) ; "test_update_monoscope_session_backfill_fills_enrich_only_once")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn update_from_run_twice(sql_template: &'static str) -> (u64, u64) {
        let (_db, ctx) = seeded(OTEL).await.unwrap();
        let now = chrono::Utc::now();
        let sql =
            sql_template.replace("{lo}", &(now - chrono::Duration::hours(1)).to_rfc3339()).replace("{hi}", &(now + chrono::Duration::hours(1)).to_rfc3339());
        (exec_dml(&ctx, &sql).await.unwrap(), exec_dml(&ctx, &sql).await.unwrap())
    }

    /// Seeds `specs`, checks they are all visible, deletes every `ERROR` row and
    /// renders the delete count plus the surviving rows in `id` order.
    #[test_case(BASE_RECORDS => "deleted=1 remaining=1/Alice/INFO,3/Charlie/INFO" ; "test_delete_with_predicate: one ERROR of three")]
    #[test_case(
        &[("1", "Record1", "ERROR", 100), ("2", "Record2", "INFO", 200), ("3", "Record3", "ERROR", 300), ("4", "Record4", "ERROR", 400)]
        => "deleted=3 remaining=2/Record2/INFO" ; "test_delete_all_matching: three ERRORs of four")]
    #[test_case(
        &[("1", "R1", "INFO", 100), ("2", "R2", "INFO", 200), ("3", "R3", "ERROR", 300), ("4", "R4", "INFO", 400), ("5", "R5", "ERROR", 500)]
        => "deleted=2 remaining=1/R1/INFO,2/R2/INFO,4/R4/INFO" ; "test_delete_verify_counts: two ERRORs of five")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn delete_error_rows(seed: &'static [(&'static str, &'static str, &'static str, i64)]) -> String {
        let (db, ctx) = db_with(test_cfg()).await.unwrap();
        let batch = json_to_batch(records(seed, chrono::Utc::now())).unwrap();
        db.insert_records_batch("test_project", OTEL, vec![batch], true, None).await.unwrap();
        assert_eq!(count_rows(&ctx, OTEL).await.unwrap() as usize, seed.len(), "every seeded row must be visible before the DELETE");

        let deleted = exec_dml(&ctx, "DELETE FROM otel_logs_and_spans WHERE project_id = 'test_project' AND level = 'ERROR'").await.unwrap();

        let results =
            ctx.sql("SELECT id, name, level FROM otel_logs_and_spans WHERE project_id = 'test_project' ORDER BY id").await.unwrap().collect().await.unwrap();
        let remaining: Vec<String> = results
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(move |i| format!("{}/{}/{}", col_str(b, "id", i), col_str(b, "name", i), col_str(b, "level", i))))
            .collect();
        assert_eq!(count_rows(&ctx, OTEL).await.unwrap() as usize, remaining.len(), "COUNT(*) must agree with the projected rows");
        format!("deleted={deleted} remaining={}", remaining.join(","))
    }

    /// A source larger than the join-key IN-list bound is split into
    /// bounded scans and still updates exactly the matching rows.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_from_source_beyond_key_pushdown_cap() -> Result<()> {
        use timefusion::{
            database::scan_metric_names::PRUNED_CALLS,
            observability::{counter_value, init_local_metrics_for_test},
        };
        init_local_metrics_for_test();
        let (_db, ctx) = seeded(OTEL).await?;

        // 4100 keys: 4098 misses + Bob + Alice.
        let names: Vec<String> = (0..4098).map(|i| format!("'nobody-{i}'")).chain(["'Bob'".into(), "'Alice'".into()]).collect();
        let tags: Vec<String> = (0..4100).map(|i| format!("'pat:{i}'")).collect();
        let sql = format!(
            "UPDATE otel_logs_and_spans o
               SET hashes = COALESCE(o.hashes, '{{}}'::text[]) || ARRAY[u.tag]
              FROM (SELECT unnest(ARRAY[{}]::text[]) AS span_name,
                           unnest(ARRAY[{}]::text[]) AS tag) u
             WHERE o.project_id = 'test_project' AND o.name = u.span_name",
            names.join(","),
            tags.join(",")
        );
        let before = counter_value(PRUNED_CALLS);
        assert_eq!(exec_dml(&ctx, &sql).await?, 2, "over-bound source chunks must still match exactly Bob and Alice");
        assert!(counter_value(PRUNED_CALLS) > before, "name has no file stats, so its IN list should bypass kernel skipping");
        Ok(())
    }

    #[test_case(260, 10, [3, 2]; "one chunk")]
    #[test_case(1500, 10, [3, 2]; "three chunks")]
    #[test_case(1500, 1440, [6, 6]; "wide window keeps key pruning")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn guarded_enrichment_skips_wide_scans_for_unchanged_sources(count: usize, minutes: i64, scans: [u64; 2]) -> Result<()> {
        use timefusion::observability::SCAN_LATENCY;
        let (_db, ctx) = seeded(OTEL).await?;
        let now = chrono::Utc::now();
        let names = (0..count).map(|i| format!("'absent-{i}'")).collect::<Vec<_>>().join(",");
        let later = names.replace("absent", "later");
        let sql = format!(
            "UPDATE {OTEL} o SET attributes___session___id=COALESCE(o.attributes___session___id, u.sid)
             FROM (SELECT unnest(ARRAY[{names},'Bob','Alice','Charlie',{names},'Bob','Alice']::text[]) AS span_name,
                         unnest(ARRAY[{names},'session-B','session-A',NULL,{later},'stale-B','stale-A']::text[]) AS sid) u
             WHERE o.project_id='test_project' AND o.name=u.span_name
               AND o.timestamp >= '{}' AND o.timestamp < '{}'
               AND o.attributes___session___id IS NULL AND u.sid IS NOT NULL",
            (now - chrono::Duration::minutes(minutes)).to_rfc3339(),
            (now + chrono::Duration::minutes(1)).to_rfc3339()
        );
        for (changes, scans) in [2, 0].into_iter().zip(scans) {
            let before = SCAN_LATENCY.total();
            assert_eq!(exec_dml(&ctx, &sql).await?, changes);
            assert_eq!(SCAN_LATENCY.total() - before, scans);
        }
        let query = format!(
            "SELECT attributes___session___id AS sid FROM {OTEL} WHERE project_id='test_project' AND attributes___session___id IS NOT NULL ORDER BY name"
        );
        let batches = ctx.sql(&query).await?.collect().await?;
        let got: Vec<_> = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| col_str(b, "sid", i))).collect();
        assert_eq!(got, ["session-A", "session-B"]);
        Ok(())
    }

    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn dml_planning_does_not_snapshot_the_target() -> Result<()> {
        use timefusion::observability::SCAN_LATENCY;
        let (_db, ctx) = seeded(OTEL).await?;
        let state = ctx.state();
        for op in ["UPDATE otel_logs_and_spans SET hashes = make_array('500')", "DELETE FROM otel_logs_and_spans"] {
            let plan = state.create_logical_plan(&format!("{op} WHERE project_id = 'test_project' AND name = 'Bob'")).await?;
            let before = SCAN_LATENCY.total();
            let physical = state.create_physical_plan(&plan).await?;
            assert_eq!(SCAN_LATENCY.total(), before);
            assert!(physical.children().is_empty());
            assert_eq!(physical.schema().as_ref(), plan.schema().as_arrow());

            let unscoped = state.create_logical_plan(&format!("{op} WHERE name = 'Bob'")).await?;
            let err = state.create_physical_plan(&unscoped).await.unwrap_err();
            assert!(err.to_string().contains("project_id"), "{err}");
        }
        Ok(())
    }

    /// The superseded buffered version is dropped right after the append:
    /// 3 seeds + 1 new version − 1 retracted = 3 raw buffered rows, so the
    /// flush writes ONE copy of the updated row. (Skipping the retraction
    /// leaves 4 — that is the red state this guard was proven against.)
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_eagerly_retracts_superseded_buffer_version() -> Result<()> {
        let cfg = test_cfg();
        let layer = Arc::new(test_layer(Arc::clone(&cfg))?);
        let db0 = Database::with_config(cfg).await?;
        let mut ctx = Arc::new(db0.clone()).create_session_context();
        let db = Arc::new(db0.with_buffered_layer(Arc::clone(&layer)));
        db.setup_session_context(&mut ctx)?;
        let batch = json_to_batch(create_test_records(chrono::Utc::now()))?;
        db.insert_records_batch("test_project", OTEL, vec![batch], false, None).await?;

        let updated = exec_dml(&ctx, "UPDATE otel_logs_and_spans SET hashes = make_array('500') WHERE project_id = 'test_project' AND name = 'Bob'").await?;
        assert_eq!(updated, 1);
        let raw: usize = layer.mem_buffer().query("test_project", OTEL, &[])?.iter().map(|b| b.num_rows()).sum();
        assert_eq!(raw, 3, "the superseded version must leave the buffer alongside the append");
        assert_eq!(row_by_name(&ctx, OTEL, "Bob").await?.0, 500, "the surviving copy is the updated one");
        Ok(())
    }

    /// Columns are immutable unless declared `mutable: true`; assigning a real
    /// value to one must be refused at plan time (read filters on immutable
    /// columns are pushed below the merge-on-read dedup on that basis).
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_of_immutable_column_is_refused() -> Result<()> {
        let (_db, ctx) = seeded(OTEL).await?;
        let err = exec_dml(&ctx, "UPDATE otel_logs_and_spans SET name = 'renamed' WHERE project_id = 'test_project'").await;
        let msg = format!("{err:?}");
        assert!(err.is_err() && msg.contains("immutable"), "assigning an immutable column must fail at plan time, got: {msg}");
        Ok(())
    }

    /// main.rs creates the pgwire SessionContext (and its DmlQueryPlanner) BEFORE
    /// attaching the BufferedWriteLayer, so the layer must be late-binding:
    /// visible to sessions created before it was attached, or the mem-buffer leg
    /// of every UPDATE/DELETE is silently skipped.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_mem_leg_survives_late_layer_attach() -> Result<()> {
        let cfg = test_cfg();
        // SAFETY: walrus-rust reads WALRUS_DATA_DIR from environment; #[serial]
        // prevents concurrent access to this process-global.
        let layer = Arc::new(test_layer(Arc::clone(&cfg))?);

        let db0 = Database::with_config(cfg).await?;
        // Session context created BEFORE the layer is attached — main.rs order.
        let mut ctx = Arc::new(db0.clone()).create_session_context();
        let db = Arc::new(db0.with_buffered_layer(Arc::clone(&layer)));
        db.setup_session_context(&mut ctx)?;

        let batch = json_to_batch(create_test_records(chrono::Utc::now()))?;
        // skip_queue=false → rows land in the buffer, not Delta.
        db.insert_records_batch("test_project", OTEL, vec![batch], false, None).await?;

        let rows_updated =
            exec_dml(&ctx, "UPDATE otel_logs_and_spans SET hashes = make_array('500') WHERE project_id = 'test_project' AND name = 'Bob'").await?;
        assert_eq!(rows_updated, 1, "UPDATE must reach buffer rows through a session created before the layer was attached");
        assert_eq!(duration_by_name(&ctx, "Bob").await?, 500);
        Ok(())
    }

    /// The UPDATE's Delta leg must not hold the table's write lock across the
    /// multi-second merge, or every reader and every insert convoys behind it.
    /// A SELECT and an insert issued mid-UPDATE must complete while it runs.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_from_does_not_block_readers_or_writers() -> Result<()> {
        let mut cfg = (*test_cfg()).clone();
        // Force copy-on-write: the DV path finishes in milliseconds, leaving no
        // window in which to observe reader/writer overlap.
        cfg.maintenance.timefusion_use_deletion_vectors = false;
        let (db, ctx) = db_with(Arc::new(cfg)).await?;

        // Many separate commits → many files; the merge below matches one row
        // in every file, so it must rewrite all of them — slow enough to
        // observe concurrent operations overlapping it.
        let now = chrono::Utc::now();
        const FILES: usize = 24;
        // Rows, not files: COUNT(*) is answered from file stats, so the reader's
        // cost follows the file count while the merge's follows the rows. With
        // optimized dependencies this merges in ~2s against ~0.6s of observing.
        const ROWS_PER_FILE: usize = 8000;
        const MATCHED_PER_FILE: usize = 4000;
        for f in 0..FILES {
            let names: Vec<(String, String)> =
                (0..ROWS_PER_FILE).map(|r| (format!("f{f}_r{r}"), if r == 0 { format!("T{f}") } else { format!("f{f}_r{r}") })).collect();
            let specs: Vec<(&str, &str, &str, i64)> = names.iter().map(|(id, name)| (id.as_str(), name.as_str(), "INFO", 100)).collect();
            let batch = json_to_batch_for(INPLACE_TABLE, records(&specs, now))?;
            db.insert_records_batch("test_project", INPLACE_TABLE, vec![batch], true, None).await?;
        }

        let values = (0..FILES)
            // From r=1: row 0 of each file is named `T{f}`, not `f{f}_r0`.
            .flat_map(|f| (1..=MATCHED_PER_FILE).map(move |r| format!("('f{f}_r{r}', {f})")))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "UPDATE mor_dormant SET duration = u.d \
             FROM (VALUES {values}) AS u(name, d) \
             WHERE project_id = 'test_project' AND mor_dormant.name = u.name"
        );
        let update_ctx = ctx.clone();
        let update_handle = tokio::spawn(async move { update_ctx.sql(&sql).await?.collect().await.map_err(anyhow::Error::from) });

        // Give the UPDATE time to get into its Delta merge.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert!(!update_handle.is_finished(), "UPDATE finished too fast to observe concurrency — grow FILES/ROWS_PER_FILE");

        // Reader mid-UPDATE.
        assert_eq!(count_rows(&ctx, INPLACE_TABLE).await? as usize, FILES * ROWS_PER_FILE);
        assert!(!update_handle.is_finished(), "SELECT should complete while the UPDATE is still merging — reader was convoyed behind the DML write lock");

        // Writer mid-UPDATE (direct Delta insert commits + swaps the handle).
        let extra = json_to_batch_for(INPLACE_TABLE, records(&[("extra", "Extra", "INFO", 1)], now))?;
        db.insert_records_batch("test_project", INPLACE_TABLE, vec![extra], true, None).await?;
        assert!(!update_handle.is_finished(), "insert should complete while the UPDATE is still merging — writer was convoyed behind the DML write lock");

        assert_eq!(affected(&update_handle.await??) as usize, FILES * MATCHED_PER_FILE);

        // The mid-UPDATE insert's row must survive the UPDATE's snapshot swap.
        assert_eq!(count_rows(&ctx, INPLACE_TABLE).await? as usize, FILES * ROWS_PER_FILE + 1, "concurrent insert's row lost across the DML swap");
        Ok(())
    }

    /// Database + session with the DML coalescer running and a timer that never
    /// fires, so every drain in these tests is explicit.
    async fn coalescing_db() -> Result<(Arc<Database>, SessionContext)> {
        let mut cfg = (*test_cfg()).clone();
        cfg.buffer.timefusion_dml_coalesce_secs = 3600;
        let db = Arc::new(Database::with_config(Arc::new(cfg)).await?);
        db.start_dml_coalescer();
        let mut ctx = db.clone().create_session_context();
        db.setup_session_context(&mut ctx)?;
        Ok((db, ctx))
    }

    /// With `TIMEFUSION_DML_COALESCE_SECS > 0`, the Delta leg of
    /// `UPDATE ... FROM` defers: statements return without touching Delta,
    /// same-shape statements coalesce into one drained merge, and same-key
    /// statements apply in arrival order (split into merge rounds).
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_from_coalesced_defers_and_drains() -> Result<()> {
        let (db, ctx) = coalescing_db().await?;

        let batch = json_to_batch_for(INPLACE_TABLE, create_test_records(chrono::Utc::now()))?;
        db.insert_records_batch("test_project", INPLACE_TABLE, vec![batch], true, None).await?;

        let update = |val: i64, name: &str| {
            format!(
                "UPDATE mor_dormant
                   SET duration = u.d
                   FROM (VALUES ('{name}', {val})) AS u(name, d)
                   WHERE project_id = 'test_project'
                     AND mor_dormant.name = u.name"
            )
        };
        for sql in [update(500, "Bob"), update(999, "Alice")] {
            assert_eq!(exec_dml(&ctx, &sql).await?, 0, "deferred statement reports 0 rows (no mem leg here)");
        }
        // Nothing merged yet: Delta untouched until a drain.
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Bob").await?, 200);
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Alice").await?, 100);

        db.dml_coalescer().expect("coalescer enabled").drain(&db).await;
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Bob").await?, 500);
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Alice").await?, 999);
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Charlie").await?, 300, "unmatched row untouched");

        // Same key updated twice before one drain: rounds apply in arrival
        // order, so the later statement wins.
        ctx.sql(&update(777, "Bob")).await?.collect().await?;
        ctx.sql(&update(888, "Bob")).await?.collect().await?;
        db.dml_coalescer().expect("coalescer enabled").drain(&db).await;
        assert_eq!(duration_by_name_in(&ctx, INPLACE_TABLE, "Bob").await?, 888);
        Ok(())
    }

    /// A single `UPDATE ... FROM` whose source carries two rows for one join key:
    /// `split_rounds` must apply them across rounds (last wins) rather than let
    /// the MERGE abort with a cardinality error and drop the update.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn coalescer_splits_duplicate_source_keys_single_statement() -> Result<()> {
        let (db, ctx) = coalescing_db().await?;

        let batch = json_to_batch(create_test_records(chrono::Utc::now()))?;
        db.insert_records_batch("test_project", OTEL, vec![batch], true, None).await?;

        // One statement, source has TWO rows for name='Bob' → duplicate join keys.
        let sql = "UPDATE otel_logs_and_spans
                     SET hashes = make_array(CAST(u.d AS VARCHAR))
                     FROM (VALUES ('Bob', 500), ('Bob', 999)) AS u(name, d)
                     WHERE project_id = 'test_project'
                       AND otel_logs_and_spans.name = u.name";
        ctx.sql(sql).await?.collect().await?;
        db.dml_coalescer().expect("coalescer enabled").drain(&db).await;

        assert_eq!(
            duration_by_name(&ctx, "Bob").await?,
            999,
            "duplicate source keys in ONE statement must be split into rounds and applied, not dropped by a MERGE cardinality abort"
        );
        Ok(())
    }

    /// Two-join-key variant: `split_rounds` must key on BOTH columns, or two source
    /// rows with the same composite key hit one target row and the MERGE aborts.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn coalescer_splits_duplicate_composite_source_keys() -> Result<()> {
        let (db, ctx) = coalescing_db().await?;

        // One target span identified by (context___span_id, context___trace_id).
        let now = chrono::Utc::now();
        let rec = serde_json::json!({
            "id": "sp1", "name": "orig", "project_id": "test_project",
            "timestamp": now.timestamp_micros(), "date": now.date_naive().to_string(),
            "context___span_id": "S1", "context___trace_id": "T1",
            "hashes": [], "summary": []
        });
        let batch = json_to_batch(vec![rec])?;
        db.insert_records_batch("test_project", OTEL, vec![batch], true, None).await?;

        // Two source rows for the SAME (span_id, trace_id).
        let sql = "UPDATE otel_logs_and_spans o
                     SET hashes = make_array(u.nm)
                     FROM (VALUES ('S1','T1','a'), ('S1','T1','b')) AS u(sid, tid, nm)
                     WHERE o.project_id = 'test_project'
                       AND o.context___span_id = u.sid
                       AND o.context___trace_id = u.tid";
        ctx.sql(sql).await?.collect().await?;
        db.dml_coalescer().expect("coalescer enabled").drain(&db).await;

        let name = ctx
            .sql("SELECT COALESCE(array_element(hashes, 1), name) AS name FROM otel_logs_and_spans WHERE project_id='test_project' AND id='sp1'")
            .await?
            .collect()
            .await?;
        assert_eq!(
            col_str(&name[0], "name", 0),
            "b",
            "composite dup-key source must split into rounds and apply (last wins), not be dropped by a cardinality abort"
        );
        Ok(())
    }

    /// With a buffered layer, the mem leg updates buffer-resident rows
    /// synchronously and the flush persists the POST-DML values to Delta — the
    /// invariant that makes the watermark clamp and coalescer deferral sound.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_update_from_buffered_rows_persisted_by_flush() -> Result<()> {
        timefusion::support::init_test_logging();
        let cfg = timefusion::support::test_helpers::TestConfigBuilder::new("dml_wm").build();
        // The layer needs a real Delta writer or `flush_bucket` persists nothing.
        let db0 = Database::with_config(Arc::clone(&cfg)).await?;
        let layer = Arc::new(test_layer(Arc::clone(&cfg))?.with_delta_writer(timefusion::server::delta_write_callback(&db0)));
        let db = Arc::new(db0.with_buffered_layer(Arc::clone(&layer)));
        let mut ctx = db.clone().create_session_context();
        db.setup_session_context(&mut ctx)?;

        let batch = json_to_batch(create_test_records(chrono::Utc::now()))?;
        db.insert_records_batch("test_project", OTEL, vec![batch], true, None).await?;

        // Rows are buffer-resident: the mem leg applies, the Delta leg has nothing
        // committed to touch.
        let rows = exec_dml(
            &ctx,
            "UPDATE otel_logs_and_spans
               SET hashes = make_array(CAST(u.d AS VARCHAR))
               FROM (VALUES ('Bob', 4242)) AS u(name, d)
               WHERE project_id = 'test_project'
                 AND otel_logs_and_spans.name = u.name",
        )
        .await?;
        assert_eq!(rows, 1, "mem leg updated the buffered row");
        assert_eq!(duration_by_name(&ctx, "Bob").await?, 4242, "overlay read sees the update immediately");

        // Read through the table, not `query_delta_only`: on a merge-on-read table
        // Delta holds both versions, so a dedup-bypassing read proves nothing about
        // currency. Empty buffer + table read means the value came from Delta.
        layer.flush_all_now().await?;
        assert!(layer.is_empty(), "flush must have drained the buffer, or the read below could still be served from memory");
        assert_eq!(duration_by_name(&ctx, "Bob").await?, 4242, "flush persisted the post-DML value");
        Ok(())
    }

    /// DML re-appends must bypass the admission-time event-time bound
    /// ([2000-01-01, now+48h]) — they only rewrite rows already in the table, and
    /// otherwise a DELETE on an out-of-range row acks but never applies.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_delete_applies_to_rows_outside_event_time_bound() -> Result<()> {
        let cfg = test_cfg();
        let layer = Arc::new(test_layer(Arc::clone(&cfg))?);
        let db0 = Database::with_config(cfg).await?;
        let mut ctx = Arc::new(db0.clone()).create_session_context();
        let db = Arc::new(db0.with_buffered_layer(Arc::clone(&layer)));
        db.setup_session_context(&mut ctx)?;

        let far_future = 8_486_812_800_000_000i64; // 2238-12-31T00:00:00Z
        let record = serde_json::json!({
            "id": "junk-2238", "name": "junk", "project_id": "test_project",
            "timestamp": far_future, "level": "INFO", "status_code": "OK", "duration": 1,
            "date": "2238-12-31", "hashes": [], "summary": []
        });
        let batch = json_to_batch(vec![record])?;
        // skip_queue=true: straight to Delta, bypassing admission.
        db.insert_records_batch("test_project", OTEL, vec![batch], true, None).await?;

        ctx.sql("DELETE FROM otel_logs_and_spans WHERE project_id = 'test_project' AND id = 'junk-2238'").await?.collect().await?;

        let df = ctx.sql("SELECT count(*) FROM otel_logs_and_spans WHERE project_id = 'test_project' AND id = 'junk-2238'").await?;
        let n = df.collect().await?[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0);
        assert_eq!(n, 0, "DELETE must apply to rows outside the event-time bound");
        Ok(())
    }
}
