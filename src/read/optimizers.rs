use datafusion::{
    logical_expr::{
        BinaryExpr, Expr, Operator,
        expr::{Cast, TryCast},
        expr_rewriter::NamePreserver,
        utils::split_conjunction,
    },
    prelude::col,
    scalar::ScalarValue,
};

/// Avoids the competing `as_any` methods in this crate's trait scope.
pub fn downcast<T: 'static>(any: &dyn std::any::Any) -> Option<&T> {
    any.downcast_ref()
}

/// Borrows any UTF-8 scalar representation; `None` for NULL and non-string scalars.
fn utf8_scalar(v: &ScalarValue) -> Option<&String> {
    match v {
        ScalarValue::Utf8(s) | ScalarValue::Utf8View(s) | ScalarValue::LargeUtf8(s) => s.as_ref(),
        _ => None,
    }
}

/// Extracts any UTF-8 scalar representation.
pub fn extract_utf8_string(v: &ScalarValue) -> Option<String> {
    utf8_scalar(v).cloned()
}

/// Strips coercion casts that otherwise hide columns and literals from pruning.
fn peel_casts(expr: &Expr) -> &Expr {
    match expr {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) => peel_casts(expr),
        other => other,
    }
}

/// Matches a column through coercion casts.
pub fn is_col_through_cast(expr: &Expr, name: &str) -> bool {
    matches!(peel_casts(expr), Expr::Column(c) if c.name == name)
}

/// Removes coercion casts that otherwise hide literals from pruning.
pub fn unwrap_literal(expr: &Expr) -> Option<&ScalarValue> {
    match peel_casts(expr) {
        Expr::Literal(scalar, _) => Some(scalar),
        _ => None,
    }
}

/// Timestamp scalar of any unit → microseconds since epoch.
pub fn scalar_micros(v: &ScalarValue) -> Option<i64> {
    Some(match v {
        ScalarValue::TimestampSecond(Some(s), _) => s.checked_mul(1_000_000)?,
        ScalarValue::TimestampMillisecond(Some(ms), _) => ms.checked_mul(1_000)?,
        ScalarValue::TimestampMicrosecond(Some(us), _) => *us,
        ScalarValue::TimestampNanosecond(Some(ns), _) => ns.div_euclid(1_000),
        _ => return None,
    })
}

/// Reverses comparisons with swapped operands.
pub fn swap_comparison(op: Operator) -> Operator {
    match op {
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        other => other,
    }
}

/// Converts timestamp filters to Delta date-partition filters.
pub mod time_range_partition_pruner {
    use super::*;

    /// Derives partition dates from bounds on the declared time column.
    pub fn timestamp_to_date_filters(expr: &Expr, time_column: &str) -> Vec<Expr> {
        let date_filter = |expr: &Expr, op: Operator| {
            let date = chrono::DateTime::from_timestamp_micros(scalar_micros(unwrap_literal(expr)?)?)?.date_naive();
            let days_since_epoch = (date.and_hms_opt(0, 0, 0)?.and_utc().timestamp() / 86400) as i32;
            let date_op = match op {
                Operator::Gt | Operator::GtEq => Operator::GtEq,
                Operator::Lt | Operator::LtEq => Operator::LtEq,
                Operator::Eq => Operator::Eq,
                _ => return None,
            };
            Some(Expr::BinaryExpr(BinaryExpr::new(Box::new(col("date")), date_op, Box::new(Expr::Literal(ScalarValue::Date32(Some(days_since_epoch)), None)))))
        };

        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (lit_expr, op) = if is_col_through_cast(left.as_ref(), time_column) {
                    (right.as_ref(), *op)
                } else if is_col_through_cast(right.as_ref(), time_column) {
                    (left.as_ref(), swap_comparison(*op))
                } else {
                    return vec![];
                };
                date_filter(lit_expr, op).into_iter().collect()
            }
            Expr::Between(between) if !between.negated && is_col_through_cast(between.expr.as_ref(), time_column) => {
                [date_filter(between.low.as_ref(), Operator::GtEq), date_filter(between.high.as_ref(), Operator::LtEq)].into_iter().flatten().collect()
            }
            _ => vec![],
        }
    }

    /// Adds necessary date-partition bounds without excluding matching rows.
    pub fn with_date_partition_filters(predicate: Expr, time_column: &str) -> Expr {
        let date_filters: Vec<Expr> = split_conjunction(&predicate).into_iter().flat_map(|e| timestamp_to_date_filters(e, time_column)).collect();
        date_filters.into_iter().fold(predicate, Expr::and)
    }

    /// Collects date bounds from an AND tree for pruning diagnostics.
    pub fn extract_date_bounds(expr: &Expr) -> Vec<(Operator, i32)> {
        split_conjunction(expr)
            .into_iter()
            .filter_map(|e| match e {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) => match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(ScalarValue::Date32(Some(day)), _)) if c.name == "date" => Some((*op, *day)),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }
}

/// Maps the first `project_id = literal` AND-conjunct (either argument order) for
/// which `f` yields a value. OR is intentionally NOT handled: the multi-tenant guard
/// must stay strict rather than silently scan all projects.
fn find_project_id_eq<T>(expr: &Expr, f: fn(&ScalarValue) -> Option<T>) -> Option<T> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => match (left.as_ref(), right.as_ref()) {
            (Expr::Column(col), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(col)) if col.name == "project_id" => f(v),
            _ => None,
        },
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => find_project_id_eq(left, f).or_else(|| find_project_id_eq(right, f)),
        _ => None,
    }
}

/// Extracts the first positive `project_id = literal` AND-conjunct.
pub fn extract_project_id_from_expr(expr: &Expr) -> Option<String> {
    find_project_id_eq(expr, extract_utf8_string)
}

/// Only an explicit finite set can admit more than one project's buffered rows.
/// This is not a single-project proof for pruning, storage routing or admission.
pub(crate) fn project_set(expr: &Expr) -> Option<Vec<String>> {
    match expr {
        Expr::InList(InList { expr, list, negated: false }) if matches!(expr.as_ref(), Expr::Column(c) if c.name == "project_id") => list
            .iter()
            .map(|e| match e {
                Expr::Literal(v, _) => extract_utf8_string(v),
                _ => None,
            })
            .collect(),
        Expr::BinaryExpr(BinaryExpr { op: Operator::Or, .. }) => {
            datafusion::logical_expr::utils::split_binary(expr, Operator::Or).into_iter().map(extract_project_id_from_expr).collect()
        }
        _ => None,
    }
}

pub struct ProjectIdPushdown;

impl ProjectIdPushdown {
    pub fn has_project_id_filter(filters: &[Expr]) -> bool {
        filters.iter().any(Self::contains_project_id)
    }

    /// Recognises `project_id = <any literal>`, in either argument order.
    pub fn contains_project_id(expr: &Expr) -> bool {
        find_project_id_eq(expr, |_| Some(())).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::time_range_partition_pruner::{extract_date_bounds, timestamp_to_date_filters, with_date_partition_filters};
    use super::*;
    use datafusion::{
        arrow::datatypes::{DataType, TimeUnit},
        logical_expr::Between,
    };

    fn timestamp(micros: i64) -> Expr {
        Expr::Literal(ScalarValue::TimestampMicrosecond(Some(micros), Some("UTC".into())), None)
    }

    fn date_filters(expr: Expr) -> Vec<(Operator, i32)> {
        timestamp_to_date_filters(&expr, "timestamp").iter().flat_map(extract_date_bounds).collect()
    }

    /// 2024-01-01T00:00:00Z in micros → day 19_723.
    const START: i64 = 1_704_067_200_000_000;
    /// 2024-01-03T00:00:00Z in micros → day 19_725.
    const END: i64 = 1_704_240_000_000_000;

    fn cmp(left: Expr, op: Operator, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
    }

    fn ns_type() -> DataType {
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    }

    fn cast_ns(expr: Expr) -> Expr {
        Expr::Cast(Cast::new(Box::new(expr), ns_type()))
    }

    fn try_cast_ns(expr: Expr) -> Expr {
        Expr::TryCast(TryCast::new(Box::new(expr), ns_type()))
    }

    fn scalar(v: ScalarValue) -> Expr {
        Expr::Literal(v, None)
    }

    #[test_case::test_case(Expr::Between(Between::new(Box::new(col("timestamp")), false, Box::new(timestamp(START)), Box::new(timestamp(END))))
        => vec![(Operator::GtEq, 19_723), (Operator::LtEq, 19_725)] ; "between derives two inclusive date bounds")]
    #[test_case::test_case(cmp(col("timestamp"), Operator::GtEq, timestamp(START)) => vec![(Operator::GtEq, 19_723)] ; "col >= micros literal")]
    #[test_case::test_case(cmp(timestamp(START), Operator::LtEq, col("timestamp")) => vec![(Operator::GtEq, 19_723)] ; "reversed operands: literal <= col")]
    #[test_case::test_case(cmp(cast_ns(col("timestamp")), Operator::Lt, scalar(ScalarValue::TimestampNanosecond(Some(START * 1_000), Some("UTC".into()))))
        => vec![(Operator::LtEq, 19_723)] ; "cast column, nanosecond literal, strict < widens to <=")]
    #[test_case::test_case(cmp(try_cast_ns(col("timestamp")), Operator::Gt, timestamp(START)) => vec![(Operator::GtEq, 19_723)] ; "try_cast column, strict > widens to >=")]
    #[test_case::test_case(cmp(col("timestamp"), Operator::Eq, scalar(ScalarValue::TimestampMillisecond(Some(START / 1_000), Some("UTC".into()))))
        => vec![(Operator::Eq, 19_723)] ; "millisecond literal equality")]
    #[test_case::test_case(cmp(col("timestamp"), Operator::Eq, scalar(ScalarValue::TimestampSecond(Some(START / 1_000_000), Some("UTC".into()))))
        => vec![(Operator::Eq, 19_723)] ; "second literal equality")]
    // Extended-protocol param binding wraps the bound in a `Cast(Literal)`.
    #[test_case::test_case(cmp(col("timestamp"), Operator::GtEq, cast_ns(timestamp(START)))
        => vec![(Operator::GtEq, 19_723)] ; "2026-07-20: cast-wrapped timestamp literal still derives date bounds")]
    fn timestamp_predicates_derive_date_bounds(expr: Expr) -> Vec<(Operator, i32)> {
        date_filters(expr)
    }

    /// A `project_id/timestamp` predicate must gain `date` partition bounds.
    #[test]
    fn monoscope_update_predicate_gains_date_partition_bounds() {
        let predicate = col("project_id")
            .eq(scalar(ScalarValue::Utf8(Some("p".into()))))
            .and(cmp(col("timestamp"), Operator::GtEq, timestamp(START)))
            .and(cmp(col("timestamp"), Operator::Lt, timestamp(END)));

        assert!(extract_date_bounds(&predicate).is_empty());

        let augmented = with_date_partition_filters(predicate, "timestamp");
        let bounds = {
            let mut b = extract_date_bounds(&augmented); // derivation order isn't part of the contract
            b.sort_by_key(|(_, day)| *day);
            b
        };
        assert_eq!(bounds, vec![(Operator::GtEq, 19_723), (Operator::LtEq, 19_725)]);

        // No time-column bounds → predicate returned untouched.
        let no_ts = col("project_id").eq(scalar(ScalarValue::Utf8(Some("p".into()))));
        assert!(extract_date_bounds(&with_date_partition_filters(no_ts, "timestamp")).is_empty());
    }
}

use std::{collections::HashSet, sync::Arc};

use crate::read::functions::json_to_variant_udf;
use datafusion::{
    common::{
        DataFusionError, Result,
        tree_node::{Transformed, TreeNode},
    },
    config::ConfigOptions,
    logical_expr::{DmlStatement, LogicalPlan, Projection, ScalarUDF, Values, WriteOp, expr::ScalarFunction},
    optimizer::AnalyzerRule,
};
use tracing::debug;

use crate::schema::is_variant_type;

/// Wraps Utf8 expressions going into Variant columns with `json_to_variant()`:
/// DataFusion's type checker rejects Utf8 -> Variant(Struct) casts outright.
#[derive(Debug, Default)]
pub struct VariantInsertRewriter;

impl AnalyzerRule for VariantInsertRewriter {
    fn name(&self) -> &str {
        "variant_insert_rewriter"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(rewrite_insert_node).map(|t| t.data)
    }
}

fn rewrite_insert_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let rewritten = match &plan {
        LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Insert(_)) => rewrite_insert(dml)?,
        _ => None,
    };
    Ok(rewritten.map_or_else(|| Transformed::no(plan), Transformed::yes))
}

fn rewrite_insert(dml: &DmlStatement) -> Result<Option<LogicalPlan>> {
    let target_schema = dml.target.schema();
    let input_schema = dml.input.schema();

    // An input column is Variant iff the TARGET column of the same *name* is.
    let variant_indices: HashSet<usize> = input_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| target_schema.column_with_name(f.name()).is_some_and(|(_, t)| is_variant_type(t.data_type())))
        .map(|(i, _)| i)
        .collect();

    if variant_indices.is_empty() {
        return Ok(None);
    }
    debug!(table = %dml.table_name, ?variant_indices, "VariantInsertRewriter: wrapping Utf8 literals for Variant columns");

    Ok(rewrite_input_for_variant(&dml.input, &variant_indices)?.map(|input| LogicalPlan::Dml(DmlStatement { input: Arc::new(input), ..dml.clone() })))
}

/// Rewrites only the immediate child of the Dml node: `variant_indices` are
/// positions in `dml.input.schema()` and valid for that plan only.
fn rewrite_input_for_variant(input: &LogicalPlan, variant: &HashSet<usize>) -> Result<Option<LogicalPlan>> {
    match input {
        LogicalPlan::Values(v) => Ok(v.values.iter().any(|row| needs_wrap(row, variant)).then(|| {
            let udf = json_to_variant_udf();
            LogicalPlan::Values(Values { schema: v.schema.clone(), values: v.values.iter().map(|row| wrap_variant_exprs(row, variant, &udf)).collect() })
        })),
        LogicalPlan::Projection(p) => needs_wrap(&p.expr, variant)
            .then(|| Projection::try_new(wrap_variant_exprs(&p.expr, variant, &json_to_variant_udf()), p.input.clone()).map(LogicalPlan::Projection))
            .transpose(),
        // `INSERT … SELECT` shapes get no wrapping; fail at plan time.
        other => Err(DataFusionError::Plan(format!(
            "INSERT into Variant column from input shape `{}` is not supported. \
             Use INSERT … VALUES, or add an explicit `json_to_variant(col)` in the SELECT projection.",
            other.display()
        ))),
    }
}

fn call_udf(func: &Arc<ScalarUDF>, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction { func: func.clone(), args })
}

/// Shared by the probe and the rewrite below — the two must never disagree.
fn should_wrap(i: usize, e: &Expr, variant: &HashSet<usize>) -> bool {
    variant.contains(&i) && is_utf8_expr(e)
}

fn needs_wrap(exprs: &[Expr], variant: &HashSet<usize>) -> bool {
    exprs.iter().enumerate().any(|(i, e)| should_wrap(i, e, variant))
}

fn wrap_variant_exprs(exprs: &[Expr], variant: &HashSet<usize>, udf: &Arc<ScalarUDF>) -> Vec<Expr> {
    exprs.iter().enumerate().map(|(i, e)| if should_wrap(i, e, variant) { call_udf(udf, vec![e.clone()]) } else { e.clone() }).collect()
}

/// Matches *literal* Utf8 only (and casts thereof), not column references.
fn is_utf8_expr(expr: &Expr) -> bool {
    match expr {
        // NULL literals must pass through: json_to_variant would try to parse "" and fail.
        Expr::Literal(v, _) => utf8_scalar(v).is_some(),
        Expr::Cast(cast) => is_utf8_expr(&cast.expr),
        _ => false,
    }
}

// Variant-aware SELECT-plan post-processing (non-DML plans only):
//
// 1. TableScan schema patch — `ProjectRoutingTable::schema()` reports Variant
//    columns as `Utf8View` for the INSERT-VALUES type checker; SELECT plans need
//    the real Struct{Binary,Binary} type restored.
// 2. Root-projection JSON wrap — only the *outermost* Projection is wrapped in
//    `variant_to_json`, so intermediate operators keep binary Variant.

use std::collections::HashMap;

use datafusion::{
    arrow::datatypes::{DataType, Field},
    catalog::default_table_source::DefaultTableSource,
    common::{Column, DFSchema, DFSchemaRef, TableReference},
    logical_expr::{
        Distinct, ExprSchemable, TableScan,
        expr::{InList, Like},
    },
};
use tracing::warn;

use crate::{
    database::ProjectRoutingTable,
    read::functions::{VariantToJsonExtUdf, variant_to_json_udf},
};

#[derive(Debug, Default)]
pub struct VariantSelectRewriter;

impl AnalyzerRule for VariantSelectRewriter {
    fn name(&self) -> &str {
        "variant_select_rewriter"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        // DML input scans are VariantInsertRewriter's; re-typing them here would
        // mismatch the writer's expected Utf8 input.
        if matches!(plan, LogicalPlan::Dml(_)) {
            return Ok(plan);
        }
        let patched = restore_variant_scan_types(plan)?.data;
        let coerced = coerce_variant_value_positions(patched)?;
        wrap_root_projection(coerced)
    }
}

/// Restores the real Variant `Struct{Binary,Binary}` type on every TableScan's
/// `projected_schema`, lowers Variant-in-text-position exprs to
/// `variant_to_json`, and recomputes cached schemas bottom-up so the restored
/// type propagates. `Transformed::yes` iff at least one scan was re-typed.
pub(crate) fn restore_variant_scan_types(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut changed = false;
    let out = plan
        .transform_up(|node| {
            let patched = patch_table_scan(node)?;
            changed |= patched.transformed;
            // Once a scan below is Variant-typed this node's exprs may face
            // `Struct op Utf8`; coerce, then recompute so the type propagates.
            if changed {
                Ok(Transformed::yes(match coerce_variant_value_positions(patched.data)? {
                    // `recompute_schema` keeps a Union's cached schema while its width is
                    // unchanged, so a rollup hybrid's raw leg would stay Utf8View.
                    LogicalPlan::Union(union) => LogicalPlan::Union(datafusion::logical_expr::Union::try_new_with_loose_types(union.inputs)?),
                    coerced => coerced.recompute_schema()?,
                }))
            } else {
                Ok(patched)
            }
        })?
        .data;
    Ok(if changed { Transformed::yes(out) } else { Transformed::no(out) })
}

/// Re-applies `restore_variant_scan_types` after DataFusion's `optimize_projections`
/// rebuilds each `TableScan` and reverts Variant → Utf8View, which would break the
/// physical planner's logical/physical schema-equality assert. Must be registered
/// LAST so it runs after `optimize_projections` in each optimizer pass.
#[derive(Debug, Default)]
pub struct VariantScanSchemaRestore;

impl datafusion::optimizer::OptimizerRule for VariantScanSchemaRestore {
    fn name(&self) -> &str {
        "variant_scan_schema_restore"
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn datafusion::optimizer::OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // DML input scans are VariantInsertRewriter's; re-typing them here would
        // mismatch the writer.
        if matches!(plan, LogicalPlan::Dml(_)) {
            return Ok(Transformed::no(plan));
        }
        restore_variant_scan_types(plan)
    }
}

fn patch_table_scan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::TableScan(scan) = plan else {
        return Ok(Transformed::no(plan));
    };
    let Some(routing) = scan.source.downcast_ref::<DefaultTableSource>().and_then(|src| src.table_provider.downcast_ref::<ProjectRoutingTable>()) else {
        return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
    };
    // Fast path: no Utf8View columns projected → no Variant columns to restore.
    let lying_schema = scan.projected_schema.as_arrow();
    if !lying_schema.fields().iter().any(|f| matches!(f.data_type(), DataType::Utf8View)) {
        return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
    }

    let real = routing.real_schema();
    let variant_by_name: HashMap<&str, &Arc<Field>> = real.fields().iter().filter(|f| is_variant_type(f.data_type())).map(|f| (f.name().as_str(), f)).collect();
    if !lying_schema.fields().iter().any(|f| variant_by_name.contains_key(f.name().as_str())) {
        return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
    }
    // Restore only the Variant *type*, with EMPTY field metadata — NOT
    // `Arc::clone(real_field)`, whose `ARROW:extension:name` marker the physical
    // scan does not emit, failing the schema-equality assert. Read-time Variant
    // detection is structural, so the marker is not needed.
    let patched_fields = lying_schema.fields().iter().map(|f| match variant_by_name.get(f.name().as_str()) {
        Some(rf) => Arc::new(Field::new(f.name(), rf.data_type().clone(), rf.is_nullable())),
        None => f.clone(),
    });
    // Preserve the original DFSchema's column qualifiers (e.g. table aliases).
    let qualified: Vec<(Option<TableReference>, Arc<Field>)> = scan.projected_schema.iter().map(|(q, _)| q.cloned()).zip(patched_fields).collect();
    let new_df: DFSchemaRef = Arc::new(DFSchema::new_with_metadata(qualified, lying_schema.metadata().clone())?);
    debug!(target: "variant_select_rewriter", "patched TableScan({}) schema → Variant", scan.table_name);
    Ok(Transformed::yes(LogicalPlan::TableScan(TableScan { projected_schema: new_df, ..scan })))
}

/// Lowers a Variant operand in a scalar position (numeric/text casts, comparison,
/// regex, `LIKE`/`SIMILAR TO`, `IN (str, …)`) to canonical JSON text via
/// `variant_to_json`: DataFusion cannot coerce a Variant Struct to these scalar
/// types. `->`/`->>` are lowered elsewhere (`VariantAwareExprPlanner`) and are
/// not touched here.
fn coerce_variant_value_positions(plan: LogicalPlan) -> Result<LogicalPlan> {
    // Merge every input schema (joins have several) so column refs resolve to
    // their now Variant-restored types.
    let schema = plan.inputs().iter().fold(DFSchema::empty(), |mut acc, input| {
        acc.merge(input.schema().as_ref());
        acc
    });
    map_preserving_names(plan, |expr| expr.transform_up(|e| coerce_expr(e, &schema))).map(|t| t.data)
}

// Parents refer to the whole expression by name, including an aggregate's FILTER.
fn map_preserving_names(plan: LogicalPlan, rewrite: impl Fn(Expr) -> Result<Transformed<Expr>>) -> Result<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        rewrite(expr).map(|t| t.update_data(|expr| name.restore(expr)))
    })
}

/// Wraps any Variant operand in a scalar-text position with `variant_to_json`.
/// Idempotent — an already-wrapped operand types as `Utf8`.
fn coerce_expr(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let wrap = |x: Expr| call_udf(&variant_to_json_udf(), vec![x]);
    // Not struct-update (`..l`): that would read a partially moved `l`.
    let wrap_like = |mut l: Like| {
        l.expr = Box::new(wrap(*l.expr));
        l
    };
    match e {
        // Keep the outer cast so the requested scalar type is preserved. The
        // inner conversion makes numeric casts operate on JSON text instead of
        // asking Arrow to cast the Variant Struct directly.
        Expr::Cast(Cast { expr, field }) if (is_text_type(field.data_type()) || field.data_type().is_numeric()) && is_variant_expr(&expr, schema) => {
            Ok(Transformed::yes(Expr::Cast(Cast { expr: Box::new(wrap(*expr)), field })))
        }
        // Mixed Variant/text COALESCE has text semantics, while all-Variant
        // arguments must retain their binary type for intermediate operations.
        Expr::ScalarFunction(mut sf)
            if sf.func.name() == "coalesce"
                && sf.args.iter().any(|arg| arg.get_type(schema).is_ok_and(|ty| is_text_type(&ty)))
                && sf.args.iter().any(|arg| is_variant_expr(arg, schema)) =>
        {
            sf.args = sf.args.into_iter().map(|arg| if is_variant_expr(&arg, schema) { wrap(arg) } else { arg }).collect();
            Ok(Transformed::yes(Expr::ScalarFunction(sf)))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if is_text_comparison_op(op) && (is_variant_expr(&left, schema) || is_variant_expr(&right, schema)) =>
        {
            let wrap_if = |e: Box<Expr>| if is_variant_expr(&e, schema) { Box::new(wrap(*e)) } else { e };
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr { left: wrap_if(left), op, right: wrap_if(right) })))
        }
        Expr::Like(l) if is_variant_expr(&l.expr, schema) => Ok(Transformed::yes(Expr::Like(wrap_like(l)))),
        Expr::SimilarTo(l) if is_variant_expr(&l.expr, schema) => Ok(Transformed::yes(Expr::SimilarTo(wrap_like(l)))),
        Expr::InList(InList { expr, list, negated }) if is_variant_expr(&expr, schema) => {
            Ok(Transformed::yes(Expr::InList(InList { expr: Box::new(wrap(*expr)), list, negated })))
        }
        other => Ok(Transformed::no(other)),
    }
}

fn is_text_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

/// Deliberately enumerated (not `Operator::is_comparison_operator()`): exactly
/// the set that puts a Variant operand in a scalar-text position.
fn is_text_comparison_op(op: Operator) -> bool {
    use Operator::{
        Eq, Gt, GtEq, ILikeMatch, IsDistinctFrom, IsNotDistinctFrom, LikeMatch, Lt, LtEq, NotEq, NotILikeMatch, NotLikeMatch, RegexIMatch, RegexMatch,
        RegexNotIMatch, RegexNotMatch,
    };
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom)
        || matches!(op, RegexMatch | RegexIMatch | RegexNotMatch | RegexNotIMatch | LikeMatch | ILikeMatch | NotLikeMatch | NotILikeMatch)
}

/// Peel Sort / Limit / Distinct / SubqueryAlias from the root and wrap the
/// underlying Projection's Variant-typed expressions with `variant_to_json()`.
fn wrap_root_projection(plan: LogicalPlan) -> Result<LogicalPlan> {
    // Bounds the recursion so a deeply nested plan cannot overflow the stack.
    const MAX_PEEL: u16 = 256;
    fn peel(plan: LogicalPlan, depth: u16) -> Result<LogicalPlan> {
        if depth >= MAX_PEEL {
            warn!(
                target: "variant_select_rewriter",
                max_peel = MAX_PEEL,
                "wrap_root_projection hit MAX_PEEL — deeply nested Sort/Limit/Distinct/SubqueryAlias chain; Variant root wrapping skipped"
            );
            return Ok(plan);
        }
        let d = depth + 1;
        let down = |input: Arc<LogicalPlan>| -> Result<Arc<LogicalPlan>> { Ok(Arc::new(peel(Arc::unwrap_or_clone(input), d)?)) };
        macro_rules! descend {
            ($rebuild:expr, $node:expr) => {{
                let mut node = $node;
                node.input = down(node.input)?;
                Ok($rebuild(node))
            }};
        }
        match plan {
            LogicalPlan::Sort(s) => descend!(LogicalPlan::Sort, s),
            LogicalPlan::Limit(l) => descend!(LogicalPlan::Limit, l),
            LogicalPlan::SubqueryAlias(s) => descend!(LogicalPlan::SubqueryAlias, s),
            // Some rewrite passes promote a Filter above the outermost Projection.
            LogicalPlan::Filter(f) => descend!(LogicalPlan::Filter, f),
            LogicalPlan::Distinct(Distinct::All(input)) => Ok(LogicalPlan::Distinct(Distinct::All(down(input)?))),
            LogicalPlan::Distinct(Distinct::On(on)) => descend!(|on| LogicalPlan::Distinct(Distinct::On(on)), on),
            LogicalPlan::Projection(proj) => wrap_projection(proj),
            // Un-peelable (Union/Aggregate/Join/Window/…): wrap above instead.
            other => add_root_variant_projection(other),
        }
    }
    peel(plan, 0)
}

/// Adds a top-level Projection wrapping every Variant-typed output column with
/// `variant_to_json`, for plan shapes that can't be peeled into. Non-Variant
/// columns pass through bare so names and qualifiers are unchanged.
fn add_root_variant_projection(plan: LogicalPlan) -> Result<LogicalPlan> {
    let schema = plan.schema().clone();
    // The alias goes on before the wrap so the output column name is unchanged.
    let cols: Vec<Expr> = schema
        .iter()
        .map(|(qualifier, field)| {
            let col = Expr::Column(Column::new(qualifier.cloned(), field.name().clone()));
            if is_variant_type(field.data_type()) { col.alias(field.name()) } else { col }
        })
        .collect();
    let Some((exprs, variant_cols)) = wrap_variant_outputs(&cols, &schema) else { return Ok(plan) };
    debug!(target: "variant_select_rewriter", "added root Projection over un-peelable plan: wrapped {variant_cols} Variant column(s)");
    Ok(LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(plan))?))
}

/// Wraps every Variant-typed expr with `variant_to_json`, returning the rewritten
/// exprs and how many were wrapped; `None` when nothing is Variant-typed.
fn wrap_variant_outputs(exprs: &[Expr], schema: &DFSchema) -> Option<(Vec<Expr>, usize)> {
    let count = exprs.iter().filter(|e| is_variant_expr(e, schema)).count();
    let wrapped = exprs.iter().map(|e| if is_variant_expr(e, schema) { wrap_with_variant_to_json(e) } else { e.clone() });
    (count > 0).then(|| (wrapped.collect(), count))
}

fn wrap_projection(proj: Projection) -> Result<LogicalPlan> {
    let input_schema = proj.input.schema().clone();
    let Some((new_exprs, wrapped)) = wrap_variant_outputs(&proj.expr, &input_schema) else { return Ok(LogicalPlan::Projection(proj)) };
    debug!(target: "variant_select_rewriter", "wrapped {wrapped} Variant exprs at root projection");
    Ok(LogicalPlan::Projection(Projection::try_new(new_exprs, proj.input.clone())?))
}

fn is_variant_expr(expr: &Expr, schema: &DFSchema) -> bool {
    // Idempotency guard. Matched by concrete UDF type, not by name: a rename or a
    // same-named UDF would silently break a string check.
    !matches!(expr, Expr::ScalarFunction(sf) if sf.func.inner().downcast_ref::<VariantToJsonExtUdf>().is_some())
        && expr.get_type(schema).is_ok_and(|dt| is_variant_type(&dt))
}

fn wrap_with_variant_to_json(expr: &Expr) -> Expr {
    let name = NamePreserver::new_for_projection().save(expr);
    let value = match expr {
        Expr::Alias(alias) => alias.expr.as_ref().clone(),
        other => other.clone(),
    };
    name.restore(call_udf(&variant_to_json_udf(), vec![value]))
}

/// Peephole: `json_as_text(variant_to_json(v), 'k')` → the Variant-native
/// extraction `json_to_pg_text(variant_get(v, "['k']"))`,
/// avoiding a whole-Variant serialize + re-parse per row.
///
/// Rewritten: an outer `json_as_text` over any chain of `json_get` calls whose
/// keys are all literals and whose base is `variant_to_json`. Deliberately NOT
/// rewritten, each because the result would differ:
/// - a terminal `json_get` (`->`): return type would go JSON-union → Variant.
/// - an intermediate `json_as_text`: it unquotes a JSON *string* leaf, so a
///   further lookup parses that string's contents; `variant_get` would not.
/// - `json_get_str`/`_int`/`_float`/`_bool`/`_json`: different NULL semantics.
/// - a non-literal key: the path must be a constant to become a variant path.
/// - a negative array index: JSON reads it as NULL, `VariantPath` errors.
#[derive(Debug, Default)]
pub struct VariantJsonAccessorPeephole;

impl AnalyzerRule for VariantJsonAccessorPeephole {
    fn name(&self) -> &str {
        "variant_json_accessor_peephole"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(|plan| {
            map_preserving_names(plan, |expr| {
                expr.transform_down(|e| {
                    Ok(match variant_native_extraction(&e) {
                        Some(native) => Transformed::yes(native),
                        None => Transformed::no(e),
                    })
                })
            })
        })
        .map(|t| t.data)
    }
}

fn call<'a>(expr: &'a Expr, name: &str) -> Option<&'a ScalarFunction> {
    match peel_alias(expr) {
        Expr::ScalarFunction(sf) if sf.func.name() == name => Some(sf),
        _ => None,
    }
}

/// The Variant-native equivalent of a `json_as_text` over `variant_to_json`,
/// or None when the shape is not one of the provably equivalent cases.
fn variant_native_extraction(expr: &Expr) -> Option<Expr> {
    use crate::read::functions::{PathComponent, build_variant_path, extract_path_component, json_to_pg_text_udf, variant_get_udf};

    let (mut node, mut path) = {
        let sf = call(expr, "json_as_text")?;
        let (json, keys) = sf.args.split_first()?;
        (json, keys.iter().map(extract_path_component).collect::<Option<Vec<_>>>()?)
    };
    // Walk down the `->` chain, prepending each hop's keys: a json_get over a
    // json_get takes only the container arm of the inner union, which is exactly
    // a nested variant path.
    let variant = loop {
        if let Some(sf) = call(node, "variant_to_json") {
            let [variant] = sf.args.as_slice() else { return None };
            break variant;
        }
        let sf = call(node, "json_get")?;
        let (inner, keys) = sf.args.split_first()?;
        let mut head = keys.iter().map(extract_path_component).collect::<Option<Vec<_>>>()?;
        head.extend(path);
        (node, path) = (inner, head);
    };
    if path.iter().any(|p| matches!(p, PathComponent::Index(i) if *i < 0)) {
        return None;
    }

    if path.iter().any(|p| matches!(p, PathComponent::Param(_))) {
        return None;
    }
    let leaf = call_udf(&variant_get_udf(), vec![variant.clone(), Expr::Literal(ScalarValue::Utf8(Some(build_variant_path(&path))), None)]);
    Some(call_udf(&json_to_pg_text_udf(), vec![leaf]))
}

#[cfg(test)]
mod variant_json_accessor_tests {
    //! Each case runs the same SQL with and without the peephole and demands
    //! identical rows and schema, plus whether the rewrite was to fire.
    use datafusion::prelude::SessionContext;

    use super::*;

    async fn run(sql: &str, with_rule: bool) -> (String, Vec<datafusion::arrow::record_batch::RecordBatch>) {
        let mut ctx = SessionContext::new();
        crate::read::functions::register_custom_functions(&mut ctx).expect("custom functions");
        datafusion_functions_json::register_all(&mut ctx).expect("json functions");
        if with_rule {
            ctx.add_analyzer_rule(Arc::new(VariantJsonAccessorPeephole));
        }
        let plan = ctx.sql(sql).await.expect("plan").into_optimized_plan().expect("optimize");
        let batches = SessionContext::from(ctx.state()).execute_logical_plan(plan.clone()).await.unwrap().collect().await.expect("execute");
        (plan.display_indent().to_string(), batches)
    }

    /// `doc` is the JSON the Variant holds; `accessor` is appended to
    /// `variant_to_json(json_to_variant(d))`. Cases run over a column, not a
    /// folded scalar, so the array kernels get compared.
    #[test_case::test_case(r#"{"a":"x"}"#, "->>'a'", true ; "string leaf")]
    #[test_case::test_case(r#"{"a":42}"#, "->>'a'", true ; "numeric leaf keeps its text form")]
    #[test_case::test_case(r#"{"a":1.5}"#, "->>'a'", true ; "float leaf")]
    #[test_case::test_case(r#"{"a":true}"#, "->>'a'", true ; "boolean leaf")]
    #[test_case::test_case(r#"{"a":null}"#, "->>'a'", true ; "an explicit JSON null is SQL NULL")]
    #[test_case::test_case(r#"{"b":1}"#, "->>'a'", true ; "missing key")]
    #[test_case::test_case(r#"{"a":{"b":1,"c":[2]}}"#, "->>'a'", true ; "object leaf is returned as JSON text")]
    #[test_case::test_case(r#"{"a":[1,"two"]}"#, "->>'a'", true ; "array leaf is returned as JSON text")]
    #[test_case::test_case(r#"{"a":{"b":"c"}}"#, "->'a'->>'b'", true ; "chained through a json_get")]
    #[test_case::test_case(r#"{"a":{"b":{"c":"d"}}}"#, "->'a'->'b'->>'c'", true ; "chained twice")]
    #[test_case::test_case(r#"{"http.method":"GET"}"#, "->>'http.method'", true ; "a dotted OTel key is ONE key")]
    #[test_case::test_case(r#"{"a":["x","y"]}"#, "->'a'->>1", true ; "array index")]
    #[test_case::test_case(r#"{"a":"x"}"#, "->'a'->>'b'", true ; "descending into a string leaf is NULL both ways")]
    #[test_case::test_case(r#"{"a":"{\"b\":1}"}"#, "->'a'->>'b'", true ; "a string leaf holding JSON is NOT re-parsed")]
    #[test_case::test_case(r#"{"a":1}"#, "->>''", true ; "the empty key is a key, not an empty path")]
    #[test_case::test_case(r#"{"a":{"b":1}}"#, "->'a'", false ; "a terminal arrow keeps its JSON union type")]
    // datafusion-functions-json's own rewriter (registered here, not in TF's
    // session) folds a chained ->> into ONE multi-key json_as_text first.
    #[test_case::test_case(r#"{"a":{"b":"c"}}"#, "->>'a'->>'b'", true ; "chained long arrows, unnested upstream")]
    #[tokio::test]
    async fn both_spellings_agree(doc: &str, accessor: &str, rewritten: bool) {
        let sql = format!("SELECT variant_to_json(json_to_variant(d)){accessor} AS v FROM (VALUES ('{doc}'), (NULL)) t(d)");
        let (plan, batches) = run(&sql, true).await;
        let (base_plan, base) = run(&sql, false).await;

        assert_eq!(plan.contains("variant_get"), rewritten, "peephole fired unexpectedly\nwith: {plan}\nwithout: {base_plan}");
        assert!(!base_plan.contains("variant_get"), "control plan must keep the serialized form: {base_plan}");
        assert_eq!(batches.iter().map(|b| b.schema()).collect::<Vec<_>>(), base.iter().map(|b| b.schema()).collect::<Vec<_>>(), "wire schema changed");
        let fmt = |b: &[datafusion::arrow::record_batch::RecordBatch]| datafusion::arrow::util::pretty::pretty_format_batches(b).unwrap().to_string();
        assert_eq!(fmt(&batches), fmt(&base), "rows differ\nwith: {plan}");
    }

    /// TF's session omits `ApplyFunctionRewrites`, so a chained
    /// `variant_to_json(v)->'a'->0->>'b'` stays a NESTED `json_get` tower. Walks
    /// the descent loop and pins the path encoding.
    #[test]
    fn the_nested_json_get_tower_prod_emits_folds_into_one_path() {
        // Exactly what JsonExprPlanner emits, aliases and all; `::` binds tighter
        // than `->>`, so the last key arrives wrapped in a Cast.
        let level1 =
            call_udf(&datafusion_functions_json::udfs::json_get_udf(), vec![call_udf(&variant_to_json_udf(), vec![col("v")]), lit("a")]).alias("v -> 'a'");
        let level2 = call_udf(&datafusion_functions_json::udfs::json_get_udf(), vec![level1, lit(0i64)]).alias("v -> 'a' -> 0");
        let cast_key = Expr::Cast(Cast::new(Box::new(lit("b")), DataType::Utf8));
        let tower = call_udf(&datafusion_functions_json::udfs::json_as_text_udf(), vec![level2, cast_key]);

        let native = super::variant_native_extraction(&tower).expect("the nested tower is the shape this rule exists for");
        assert!(native.to_string().contains(r"['a'][0]['b']"), "one bracket-quoted path, not dot notation: {native}");
    }

    /// Shapes the peephole must refuse, including ones the SQL cases cannot
    /// reach because DataFusion's JSON rewriter normalizes them away first.
    #[test]
    fn an_excluded_shape_is_left_alone() {
        let as_text = |args: Vec<Expr>| call_udf(&datafusion_functions_json::udfs::json_as_text_udf(), args);
        let variant = call_udf(&variant_to_json_udf(), vec![col("v")]);
        let rewrite = |e: Expr| super::variant_native_extraction(&e);

        assert!(rewrite(as_text(vec![variant.clone(), lit(1i64)])).is_some(), "a non-negative index is rewritten");
        assert!(rewrite(as_text(vec![variant.clone(), lit(-1i64)])).is_none(), "negative index");
        assert!(rewrite(as_text(vec![variant.clone(), col("k")])).is_none(), "non-literal key");
        assert!(rewrite(as_text(vec![as_text(vec![variant.clone(), lit("a")]), lit("b")])).is_none(), "nested json_as_text");
        assert!(rewrite(call_udf(&datafusion_functions_json::udfs::json_get_str_udf(), vec![variant, lit("a")])).is_none(), "json_get_str family");
    }
}

#[cfg(test)]
mod peel_tests {
    //! `wrap_root_projection` peel logic and the MAX_PEEL guard.
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        common::DFSchema,
        logical_expr::{EmptyRelation, builder::LogicalPlanBuilder, col, lit},
    };

    use super::*;

    fn variant_projection() -> LogicalPlan {
        let variant_field = Field::new(
            "v",
            DataType::Struct(vec![Arc::new(Field::new("metadata", DataType::Binary, false)), Arc::new(Field::new("value", DataType::Binary, false))].into()),
            true,
        )
        .with_metadata(HashMap::from([(crate::schema::VARIANT_EXT_KEY.to_string(), crate::schema::VARIANT_EXT_VALUE.to_string())]));
        let df = Arc::new(DFSchema::try_from(Schema::new(vec![variant_field])).unwrap());
        let empty = LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema: df });
        LogicalPlanBuilder::from(empty).project(vec![col("v")]).unwrap().build().unwrap()
    }

    fn analyze(plan: LogicalPlan) -> LogicalPlan {
        let cfg = ConfigOptions::default();
        VariantSelectRewriter.analyze(plan, &cfg).unwrap()
    }

    fn is_variant_to_json_call(expr: &Expr) -> bool {
        let inner = match expr {
            Expr::Alias(a) => a.expr.as_ref(),
            other => other,
        };
        matches!(inner, Expr::ScalarFunction(sf) if sf.func.inner().downcast_ref::<VariantToJsonExtUdf>().is_some())
    }

    fn first_projection_expr(plan: &LogicalPlan) -> &Expr {
        fn find(p: &LogicalPlan) -> Option<&Expr> {
            if let LogicalPlan::Projection(proj) = p {
                return proj.expr.first();
            }
            p.inputs().into_iter().find_map(find)
        }
        find(plan).expect("expected a Projection in the plan")
    }

    /// Each case stacks nodes on top of the bare variant projection and asks
    /// whether the root projection still ends up wrapped in `variant_to_json`.
    #[test_case::test_case(|b| b => true ; "bare projection is wrapped")]
    #[test_case::test_case(|b| b.filter(lit(true)).unwrap() => true ; "peels Filter")]
    #[test_case::test_case(|b| b.distinct().unwrap() => true ; "peels Distinct")]
    #[test_case::test_case(|b| b.limit(0, Some(10)).unwrap() => true ; "peels Limit")]
    #[test_case::test_case(|b| b.sort(vec![col("v").sort(true, false)]).unwrap() => true ; "peels Sort")]
    #[test_case::test_case(|b| b.alias("a").unwrap() => true ; "peels SubqueryAlias")]
    #[test_case::test_case(|b| b.filter(lit(true)).unwrap().distinct().unwrap().limit(0, Some(10)).unwrap().sort(vec![col("v").sort(true, false)]).unwrap().alias("a").unwrap()
        => true ; "peels sort/limit/distinct/alias/filter stacked together")]
    fn peels_to_the_root_projection(steps: fn(LogicalPlanBuilder) -> LogicalPlanBuilder) -> bool {
        let plan = steps(LogicalPlanBuilder::from(variant_projection())).build().unwrap();
        is_variant_to_json_call(first_projection_expr(&analyze(plan)))
    }

    #[test]
    fn idempotent_on_double_analyze() {
        // Running the analyzer twice must not double-wrap.
        let once = analyze(variant_projection());
        let twice = analyze(once.clone());
        assert_eq!(twice, once, "a second pass must preserve the complete analyzed plan");
        let expr_twice = first_projection_expr(&twice);
        assert_eq!(expr_twice.schema_name().to_string(), "v", "wire conversion must preserve the projected name");
        assert!(is_variant_to_json_call(expr_twice));
        let Expr::ScalarFunction(sf) = expr_twice.clone().unalias() else {
            panic!("not a scalar function");
        };
        assert_eq!(sf.args.len(), 1);
        assert!(matches!(sf.args[0], Expr::Column(_)), "second pass nested the call: {:?}", sf.args[0]);
    }

    #[test]
    fn max_peel_short_circuits_on_pathological_depth() {
        // Larger stack: DataFusion's transform_up walk over a 300-deep plan
        // blows the default 2 MiB test stack.
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let plan = (0..300).fold(variant_projection(), |p, i| LogicalPlanBuilder::from(p).alias(format!("a{i}")).unwrap().build().unwrap());
                let out = analyze(plan);
                assert!(!is_variant_to_json_call(first_projection_expr(&out)));
            })
            .unwrap()
            .join()
            .unwrap();
    }
}

// Transparent Tantivy acceleration for standard SQL predicates: LIKE / ILIKE /
// `=` / `IN` / literal-substring regex on tantivy-indexed columns gain an
// additively AND-ed routing hint, which `ProjectRoutingTable` turns
// into an `id IN (...)` prefilter narrowing the Delta scan.
//
// Correctness invariants:
// 1. The original predicate is preserved verbatim — it is the post-filter for
//    MemBuffer rows and Delta files whose index hasn't built yet.
// 2. Only columns confirmed `tantivy.indexed: true` are rewritten.
// 3. Idempotent under repeated passes.
// 4. Patterns the *target column's tokenizer* can't accelerate are left alone.
// 5. `!=` / `NOT IN` are never routed — negation has no term form. Under `OR`,
//    a node is routable only if every branch is fully covered by a `text_match`.
// 6. Regex routes only for a plain literal substring on a text-typed column:
//    on Variant/List the index holds our own rendering, not `::text` output.

use std::sync::OnceLock;

use datafusion::{
    common::tree_node::TreeNodeRecursion,
    logical_expr::{and, lit, or},
};

use crate::tantivy::{
    NGRAM3_TOKENIZER, RAW_TOKENIZER,
    udf::{NGRAM_MIN_QUERY_LEN, RoutingHintUdf, classify_like_pattern, is_eq_term_safe, is_search_predicate, regex_required_words},
};

/// Per-column index facts: the resolved tokenizer, and the text the index holds.
type IndexedCol = (&'static str, Stored);

/// Text representation used at index time.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stored {
    Text,
    VariantJson,
    VariantValues,
    Other,
}
type IndexedCols = HashMap<String, IndexedCol>;

#[derive(Debug, Default)]
pub struct TantivyPredicateRewriter {
    /// Route exact `=` on raw columns through tantivy (`tantivy.route_equality`).
    /// A field, not a global-config read: the config singleton may be
    /// uninitialized when a `Database` is built from a local config.
    route_equality: bool,
}

impl TantivyPredicateRewriter {
    pub fn new(route_equality: bool) -> Self {
        Self { route_equality }
    }
}

impl AnalyzerRule for TantivyPredicateRewriter {
    fn name(&self) -> &str {
        "tantivy_predicate_rewriter"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Dml(_) => Ok(plan),
            plan => Ok(plan.transform_down(|p| rewrite_node(p, self.route_equality))?.data),
        }
    }
}

fn rewrite_node(plan: LogicalPlan, allow_eq: bool) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(mut filter) => match scanned_indexed_columns(&filter.input) {
            None => Ok(Transformed::no(LogicalPlan::Filter(filter))),
            Some(columns) => {
                let rewritten = std::mem::replace(&mut filter.predicate, lit(true)).transform_down(|e| rewrite_expr(e, columns, allow_eq))?;
                filter.predicate = rewritten.data;
                // The expr traversal's `tnr` (possibly `Jump`) must not leak into the plan walk.
                Ok(Transformed::new(LogicalPlan::Filter(filter), rewritten.transformed, TreeNodeRecursion::Continue))
            }
        },
        _ => Ok(Transformed::no(plan)),
    }
}

/// Longest IN-list expanded into an OR of routing hints; beyond this the
/// per-item query cost outweighs the pruning.
const MAX_ROUTED_IN_LIST: usize = 100;

fn rewrite_expr(expr: Expr, indexed_columns: &IndexedCols, allow_eq: bool) -> Result<Transformed<Expr>> {
    // Skip explicit text_match calls and generated routing hints.
    if matches!(&expr, Expr::ScalarFunction(sf) if is_search_predicate(sf.func.name())) {
        return Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump));
    }
    let tantivy = match_indexed_predicate(&expr, indexed_columns, allow_eq).map(|(column, route)| route.into_call(column)).or_else(|| {
        match_indexed_in_list(&expr, indexed_columns, allow_eq).and_then(|(column, items)| items.into_iter().map(|r| r.into_call(column.clone())).reduce(or))
    });
    Ok(match tantivy {
        Some(tm) => Transformed::new(and(expr, tm), true, TreeNodeRecursion::Jump),
        None => Transformed::no(expr),
    })
}

/// `col IN ('a','b',...)` on a RAW-tokenized column → per-item term queries,
/// under the same gates as exact `=` routing. `NOT IN` is never routed.
fn match_indexed_in_list(expr: &Expr, indexed_columns: &IndexedCols, allow_eq: bool) -> Option<(String, Vec<Route>)> {
    let Expr::InList(InList { expr: col, list, negated: false }) = expr else { return None };
    let Expr::Column(c) = col.as_ref() else { return None };
    if !allow_eq || !(1..=MAX_ROUTED_IN_LIST).contains(&list.len()) || indexed_columns.get(&c.name)?.0 != RAW_TOKENIZER {
        return None;
    }
    list.iter().map(eq_term_route).collect::<Option<Vec<_>>>().map(|items| (c.name.clone(), items))
}

/// RHS of a raw-column equality (`=` or one `IN` item) as a route: literals are
/// classified now, placeholders defer to scan time.
fn eq_term_route(rhs: &Expr) -> Option<Route> {
    match rhs {
        Expr::Literal(s, _) => extract_utf8_string(s)
            .or_else(|| (s.data_type().is_integer() && !s.is_null()).then(|| s.to_string()))
            .filter(|v| !v.is_empty() && v.chars().all(is_eq_term_safe))
            .map(Route::Ready),
        // Value unknown until Bind; the deferred tag keeps the prefilter in
        // plans cached with placeholders.
        Expr::Placeholder(_) => Some(Route::Deferred { rhs: rhs.clone(), kind: "eq".into() }),
        _ => None,
    }
}

/// How a routed predicate reaches tantivy.
#[derive(Debug, PartialEq)]
enum Route {
    /// Literal classified at plan time.
    Ready(String),
    /// `$N` placeholder carried with its predicate kind; the scan-side
    /// collector classifies it once the literal is known.
    Deferred { rhs: Expr, kind: String },
}

impl Route {
    /// Internal hint carrying the column, query, and optional deferred kind.
    fn into_call(self, column: String) -> Expr {
        // Cached Arc — analyzer rules run on every query.
        static CELL: OnceLock<Arc<ScalarUDF>> = OnceLock::new();
        let col = Expr::Column(Column::new_unqualified(column));
        let args = match self {
            Route::Ready(query) => vec![col, lit(query)],
            Route::Deferred { rhs, kind } => vec![col, rhs, lit(kind)],
        };
        call_udf(CELL.get_or_init(|| Arc::new(ScalarUDF::from(RoutingHintUdf::default()))), args)
    }
}

/// If `expr` is a rewritable predicate on an indexed column, returns
/// `(column_name, route)`. Raw tokenizers can't do substring; ngram3 can do
/// everything; default is in between.
fn match_indexed_predicate(expr: &Expr, indexed_columns: &IndexedCols, allow_eq: bool) -> Option<(String, Route)> {
    match expr {
        // Exact `col = 'lit'` on a RAW-tokenized column: raw is a single
        // case-sensitive token, so the tantivy match set equals the `=` match set.
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if allow_eq => {
            let (c, rhs) = match (left.as_ref(), right.as_ref()) {
                (Expr::Column(c), other) | (other, Expr::Column(c)) => (c, other),
                _ => return None,
            };
            if indexed_columns.get(&c.name)?.0 != RAW_TOKENIZER {
                return None; // only exact-match (raw) columns; ngram3/default are lossy for `=`
            }
            Some((c.name.clone(), eq_term_route(rhs)?))
        }
        Expr::Like(Like { negated: false, expr: l, pattern: r, escape_char, case_insensitive }) => {
            let (c, tok) = indexed_text(l, indexed_columns)?;
            // ILIKE on raw (case-sensitive single token) is not accelerable
            // without a parallel case-insensitive index. Other tokenizers
            // lowercase both index and query side, so ILIKE needs no extra work.
            if *case_insensitive && tok == RAW_TOKENIZER {
                return None;
            }
            let route = match r.as_ref() {
                Expr::Literal(s, _) => classify_like_pattern(utf8_scalar(s)?, *escape_char, tok == NGRAM3_TOKENIZER)
                    // ngram3 needs a full trigram to match anything.
                    .filter(|q| tok != NGRAM3_TOKENIZER || q.chars().filter(|c| *c != '*').count() >= NGRAM_MIN_QUERY_LEN)
                    .map(Route::Ready)?,
                // Pattern arrives at Bind: defer classification. Custom escape
                // chars aren't carried in the tag — don't route them.
                Expr::Placeholder(_) if escape_char.is_none() => {
                    Route::Deferred { rhs: r.as_ref().clone(), kind: format!("{}:{tok}", if *case_insensitive { "ilike" } else { "like" }) }
                }
                _ => return None,
            };
            Some((c.name.clone(), route))
        }
        // `col ~ 'substr'` / `~*`, optionally through a string cast, as an ngram3
        // substring query: ngram3 lowercases + ASCII-folds both sides, so its hit
        // set is a superset of both. Only PLAIN substrings route.
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::RegexMatch | Operator::RegexIMatch, right }) => {
            let (c, tok) = indexed_text(left, indexed_columns)?;
            if tok != NGRAM3_TOKENIZER {
                return None;
            }
            let deferred = || Route::Deferred { rhs: right.as_ref().clone(), kind: "regex".into() };
            let route = match right.as_ref() {
                Expr::Literal(s, _) => {
                    let pattern = utf8_scalar(s)?;
                    let words = regex_required_words(pattern)?;
                    if pattern.contains(' ') { deferred() } else { Route::Ready(words) }
                }
                Expr::Placeholder(_) => deferred(),
                _ => return None,
            };
            Some((c.name.clone(), route))
        }
        _ => None,
    }
}

/// A direct Variant ->> lookup. Leave casts and computed values to the residual.
pub(crate) fn variant_values(expr: &Expr) -> Option<(&str, &[Expr])> {
    let (lookup, values): (&Expr, &[Expr]) = match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => match (&**left, &**right) {
            (lookup, value @ (Expr::Literal(..) | Expr::Placeholder(_))) | (value @ (Expr::Literal(..) | Expr::Placeholder(_)), lookup) => {
                (lookup, std::slice::from_ref(value))
            }
            _ => return None,
        },
        Expr::InList(InList { expr, list, negated: false }) if (1..=MAX_ROUTED_IN_LIST).contains(&list.len()) => (expr, list),
        _ => return None,
    };
    let [json] = call(lookup, "json_to_pg_text")?.args.as_slice() else { return None };
    let mut leaf = call(json, "variant_to_json").and_then(|f| f.args.first()).unwrap_or(json);
    loop {
        let [base, _] = call(leaf, "variant_get").or_else(|| call(leaf, "variant_get_step"))?.args.as_slice() else { return None };
        if let Expr::Column(c) = peel_alias(base) {
            return Some((&c.name, values));
        }
        leaf = base;
    }
}

/// The prefilter tree of `filters`, unless one reads a column indexed as bare values: an explicit
/// `text_match` there tests the whole JSON row, so the index could miss a match on a key.
pub(crate) fn indexed_text_tree(table: &str, filters: &[Expr]) -> Option<crate::tantivy::udf::PredNode> {
    let bare = |column: &str| indexed_columns_for(table).and_then(|c| c.get(column)).is_some_and(|(_, stored)| *stored == Stored::VariantValues);
    crate::tantivy::udf::collect_text_match_tree(filters).filter(|tree| !tree.columns().into_iter().any(bare))
}

/// Safe string leaves appear verbatim in every Variant index. Grams from other leaves (and, in
/// older indexes, keys) can add candidates. The original SQL checks the path and case.
pub(crate) fn variant_needles(table: &str, filters: &[Expr], cached: bool) -> Option<crate::tantivy::udf::PredNode> {
    use crate::tantivy::udf::{PredNode, TextMatchPred};
    let mut budget = 128usize;
    let mut nodes = filters.iter().filter_map(|expr| {
        let (column, values) = variant_values(expr)?;
        let &(NGRAM3_TOKENIZER, Stored::VariantValues | Stored::VariantJson) = indexed_columns_for(table)?.get(column)? else { return None };
        // A list must be safe in full. Charge only accepted conjuncts to the shared budget.
        let mut remaining = budget;
        let mut needle = |value: &Expr| {
            let Expr::Literal(value, _) = value else { return None };
            let query = utf8_scalar(value)?;
            remaining = remaining.checked_sub(query.len())?;
            (query.len() >= NGRAM_MIN_QUERY_LEN
                && query.parse::<f64>().is_err()
                && query.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/')))
            .then(|| PredNode::Leaf(TextMatchPred { column: column.into(), query: query.clone() }))
        };
        let node = match values {
            [v] => needle(v)?,
            _ => PredNode::Or(values.iter().map(needle).collect::<Option<_>>()?),
        };
        budget = remaining;
        Some(node)
    });
    // With uncached Parquet the extra round trips to intersect and fetch sparse rows outweigh the saved decode.
    if cached { crate::tantivy::udf::combine(true, nodes) } else { nodes.next() }
}

/// The indexed column `e` reads as exactly the text its index holds, with its tokenizer:
/// a string column under value-preserving string casts, or a JSON-indexed Variant read as
/// text. This rule runs before `coerce_variant_value_positions`, which lowers every text
/// read of a Variant to `variant_to_json` — the serializer the index renders with.
fn indexed_text<'a>(e: &'a Expr, indexed_columns: &IndexedCols) -> Option<(&'a Column, &'static str)> {
    let (c, json) = match e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) if is_text_type(field.data_type()) => {
            return indexed_text(expr, indexed_columns);
        }
        Expr::Column(c) => (c, false),
        Expr::ScalarFunction(sf) if sf.name() == "variant_to_json" => match sf.args.as_slice() {
            [Expr::Column(c)] => (c, true),
            _ => return None,
        },
        _ => return None,
    };
    match *indexed_columns.get(&c.name)? {
        (tok, Stored::VariantJson) => Some((c, tok)),
        (tok, Stored::Text) if !json => Some((c, tok)),
        _ => None,
    }
}

/// Indexed columns of the first TableScan below `plan` that has a tantivy index.
/// Cross-table joins on indexed columns are not supported — each filter is
/// rewritten relative to its own subtree's scan.
fn scanned_indexed_columns(plan: &LogicalPlan) -> Option<&'static IndexedCols> {
    if let LogicalPlan::TableScan(ts) = plan
        && let Some(cols) = indexed_columns_for(ts.table_name.table())
    {
        return Some(cols);
    }
    plan.inputs().into_iter().find_map(scanned_indexed_columns)
}

/// Indexed columns for a table from the static schema registry; `None` when the
/// table isn't in it. The cache is populated once, which is only valid because
/// the registry is compiled-in YAML — runtime reload would need invalidation.
fn indexed_columns_for(table: &str) -> Option<&'static IndexedCols> {
    static CACHE: OnceLock<HashMap<String, IndexedCols>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            let registry = crate::schema::registry();
            registry
                .list_tables()
                .into_iter()
                .filter_map(|name| {
                    let cols: IndexedCols = registry
                        .get(&name)?
                        .fields
                        .iter()
                        .filter_map(|f| {
                            let cfg = f.tantivy.as_ref().filter(|c| c.indexed)?;
                            if cfg.list_mode == crate::schema::TantivyListMode::Elements {
                                return None; // exact membership has a separate route
                            }
                            let tok = crate::tantivy::canonical_tokenizer(cfg);
                            let stored = match f.data_type.as_str() {
                                "Utf8" | "LargeUtf8" | "Utf8View" => Stored::Text,
                                "Variant" if cfg.flatten.as_deref() == Some("values") => Stored::VariantValues,
                                "Variant" => Stored::VariantJson,
                                _ => Stored::Other,
                            };
                            Some((f.name.clone(), (tok, stored)))
                        })
                        .collect();
                    (!cols.is_empty()).then_some((name, cols))
                })
                .collect()
        })
        .get(table)
}

#[cfg(test)]
mod tantivy_rewriter_tests {
    use super::*;
    use crate::tantivy::udf::{PredNode, collect_text_match_tree};
    use test_case::test_case;

    /// `(pattern, escape, allow_substring)` → routed query. `_` and embedded `%`
    /// never accelerate; leading `%` only on ngram3 (`allow_substring`).
    #[test_case("foo", None, false => Some("foo".to_string()) ; "bare literal is a term")]
    #[test_case("foo%", None, false => Some("foo*".to_string()) ; "trailing % is a prefix query")]
    #[test_case("%foo", None, false => None ; "leading % without substring support")]
    #[test_case("%foo", None, true => Some("foo".to_string()) ; "leading % on ngram3")]
    #[test_case("%foo%", None, true => Some("foo".to_string()) ; "both-sided % on ngram3")]
    #[test_case("%foo%", None, false => None ; "both-sided % without substring support")]
    #[test_case("fo%o", None, true => None ; "embedded % never accelerates, ngram3")]
    #[test_case("fo%o", None, false => None ; "embedded % never accelerates, raw")]
    #[test_case("fo_", None, true => None ; "_ never accelerates")]
    #[test_case("foo+bar", None, true => None ; "query-syntax metachar")]
    #[test_case("svc.user-api", None, false => Some("svc.user-api".to_string()) ; "dots and dashes survive")]
    #[test_case("Pageview %", None, true => None ; "a space before the wildcard would leave a lone star term")]
    #[test_case("% Pageview", None, true => None ; "a space after a leading wildcard")]
    #[test_case("foo\\%", Some('\\'), false => None ; "escaped metachar: bail conservatively")]
    fn like_classifier_cases(pat: &str, esc: Option<char>, substring: bool) -> Option<String> {
        classify_like_pattern(pat, esc, substring)
    }

    const UID: &str = "0fee13b9-ac71-5c55-acd1-109542595054";

    /// `tid`/`sid` raw-tokenized, `name` ngram3, all text-typed; `body` is ngram3
    /// but NOT text-typed (a Variant/List column). `unindexed` is absent.
    fn cols() -> IndexedCols {
        [
            ("tid", RAW_TOKENIZER, Stored::Text),
            ("sid", RAW_TOKENIZER, Stored::Text),
            ("name", NGRAM3_TOKENIZER, Stored::Text),
            ("body", NGRAM3_TOKENIZER, Stored::VariantJson),
            ("summary", NGRAM3_TOKENIZER, Stored::Other),
        ]
        .into_iter()
        .map(|(k, tok, stored)| (k.to_string(), (tok, stored)))
        .collect()
    }

    fn col(name: &str) -> Expr {
        Expr::Column(Column::new_unqualified(name))
    }

    fn eq(c: &str, val: &str) -> Expr {
        re(c, Operator::Eq, val, false)
    }

    fn ilike(c: &str, pat: &str) -> Expr {
        Expr::Like(Like { negated: false, expr: Box::new(col(c)), pattern: Box::new(lit(pat)), escape_char: None, case_insensitive: true })
    }

    /// `col::text <op> 'pat'` when `cast`, else the bare column.
    fn re(c: &str, op: Operator, pat: &str, cast: bool) -> Expr {
        let lhs = if cast { Expr::Cast(Cast::new(Box::new(col(c)), DataType::Utf8)) } else { col(c) };
        Expr::BinaryExpr(BinaryExpr::new(Box::new(lhs), op, Box::new(lit(pat))))
    }

    /// `variant_to_json(col)::text`, as the planner renders `body::text`.
    fn json_text(c: &str) -> Expr {
        let udf = Arc::new(ScalarUDF::new_from_impl(datafusion_variant::VariantToJsonUdf::default()));
        Expr::Cast(Cast::new(Box::new(Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![col(c)]))), DataType::Utf8View))
    }

    fn json_re(c: &str, op: Operator, pat: &str) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(json_text(c)), op, Box::new(lit(pat))))
    }

    fn json_ilike(c: &str, pat: &str) -> Expr {
        Expr::Like(Like { negated: false, expr: Box::new(json_text(c)), pattern: Box::new(lit(pat)), escape_char: None, case_insensitive: true })
    }

    fn in_list(c: &str, items: &[&str], negated: bool) -> Expr {
        Expr::InList(InList { expr: Box::new(col(c)), list: items.iter().map(|s| lit(*s)).collect(), negated })
    }

    fn ready(c: &str, q: &str) -> Option<(String, Route)> {
        Some((c.to_string(), Route::Ready(q.to_string())))
    }

    #[test]
    fn generated_routing_hint_does_not_filter_rows() {
        use datafusion::{
            arrow::datatypes::Field,
            logical_expr::{ColumnarValue, ScalarFunctionArgs},
        };
        for route in [Route::Ready("timeout".into()), Route::Deferred { rhs: lit("%timeout%"), kind: format!("ilike:{NGRAM3_TOKENIZER}") }] {
            let hint = route.into_call("body".into());
            assert_eq!(
                collect_text_match_tree(std::slice::from_ref(&hint)),
                Some(PredNode::Leaf(crate::tantivy::udf::TextMatchPred { column: "body".into(), query: "timeout".into() }))
            );
            let Expr::ScalarFunction(sf) = hint else { panic!("routing function") };
            let args = sf
                .args
                .iter()
                .map(|e| {
                    ColumnarValue::Scalar(match e {
                        Expr::Column(_) => ScalarValue::Utf8(Some("unrelated".into())),
                        Expr::Literal(value, _) => value.clone(),
                        _ => panic!("routing argument"),
                    })
                })
                .collect();
            let value = sf
                .func
                .invoke_with_args(ScalarFunctionArgs {
                    args,
                    arg_fields: vec![],
                    number_rows: 1,
                    return_field: Arc::new(Field::new("", DataType::Boolean, false)),
                    config_options: Arc::new(datafusion::config::ConfigOptions::default()),
                })
                .unwrap();
            assert!(matches!(value, ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))), "the original predicate owns row evaluation");
        }
    }

    /// Exact `=` routes only on a raw column; every other shape (ngram3, `!=`,
    /// flag off, literals the QueryParser would mis-handle) falls back to `=`.
    #[test_case(eq("tid", "d01762b88f4ed54d"), true => ready("tid", "d01762b88f4ed54d") ; "raw column + flag on routes as a term")]
    #[test_case(eq("tid", UID), true => ready("tid", UID) ; "dashed uuid: the `-` survives (e2e-proven)")]
    #[test_case(eq("tid", "abc123"), false => None ; "flag off reverts to bloom/stats")]
    #[test_case(eq("name", "runServer"), true => None ; "ngram3 is lossy for equality")]
    #[test_case(re("tid", Operator::NotEq, "abc", false), true => None ; "`!=` has no term form")]
    #[test_case(eq("tid", "a:b"), true => ready("tid", "a:b") ; "raw equality bypasses the query parser: colon is a literal")]
    #[test_case(eq("tid", "foo bar"), true => ready("tid", "foo bar") ; "raw analyzer keeps a spaced value as one term")]
    #[test_case(eq("tid", "/v1/a.b"), true => ready("tid", "/v1/a.b") ; "path-valued route")]
    #[test_case(eq("tid", "foo*"), true => None ; "a star would switch the leaf to parser prefix semantics")]
    #[test_case(eq("tid", ""), true => None ; "empty literal")]
    // ILIKE on a raw (case-sensitive) column would silently miss case variants.
    #[test_case(ilike("tid", "foo"), true => None ; "ILIKE never routes on a raw column")]
    #[test_case(ilike("name", "%foo%"), true => ready("name", "foo") ; "ILIKE substring routes on ngram3")]
    #[test_case(ilike("summary", "%boom%"), true => None ; "ILIKE never routes on an index holding another rendering")]
    #[test_case(re("name", Operator::RegexIMatch, "runServer", true), true => ready("name", "runServer") ; "cast-wrapped regex imatch on ngram3 routes")]
    #[test_case(re("name", Operator::RegexIMatch, "runServer", false), true => ready("name", "runServer") ; "bare column regex imatch routes (DataFusion may fold the no-op cast)")]
    #[test_case(re("name", Operator::RegexMatch, "runServer", true), true => ready("name", "runServer") ; "cast-wrapped regex match on ngram3 routes")]
    #[test_case(re("name", Operator::RegexMatch, "runServer", false), true => ready("name", "runServer") ; "bare column regex match routes")]
    #[test_case(re("name", Operator::RegexIMatch, "svc\\.user-api", true), true => ready("name", "svc.user-api") ; "escapeRegex output: `\\.` decodes to a literal")]
    #[test_case(re("name", Operator::RegexIMatch, "ER[^[:alnum:]]+LOCK[^[:alnum:]]+DEADLOCK", true), true => ready("name", "ER LOCK DEADLOCK") ; "monoscope free-text sequence routes as its words")]
    #[test_case(re("body", Operator::RegexIMatch, "read[^[:alnum:]]+timeout", true), true => ready("body", "read timeout") ; "a sequence on a JSON body")]
    #[test_case(re("name", Operator::RegexIMatch, "ab[^[:alnum:]]+cd", true), true => None ; "a sequence of words too short for any trigram")]
    #[test_case(re("name", Operator::RegexIMatch, "a.b[^[:alnum:]]+lock", true), true => None ; "a sequence with a metachar part")]
    // Unescaped metachars / anchors / short patterns / raw / non-text: never routed.
    #[test_case(re("name", Operator::RegexIMatch, "run.*", true), true => None ; "unescaped metachar")]
    #[test_case(re("name", Operator::RegexIMatch, "a|b", true), true => None ; "alternation")]
    #[test_case(re("name", Operator::RegexIMatch, "^foo", true), true => None ; "startswith anchor")]
    #[test_case(re("name", Operator::RegexIMatch, "foo$", true), true => None ; "endswith anchor")]
    #[test_case(re("name", Operator::RegexIMatch, "fo(o)", true), true => None ; "group")]
    #[test_case(re("name", Operator::RegexIMatch, "\\yword\\y", true), true => None ; "backslash-y is a word boundary, not an escaped literal")]
    #[test_case(re("name", Operator::RegexIMatch, "ab", true), true => None ; "shorter than NGRAM_MIN_QUERY_LEN")]
    #[test_case(re("name", Operator::RegexIMatch, "", true), true => None ; "empty pattern")]
    #[test_case(re("name", Operator::RegexIMatch, "a\\", true), true => None ; "trailing backslash")]
    #[test_case(re("tid", Operator::RegexIMatch, "abcdef", true), true => None ; "regex never routes on a raw column")]
    // A List's index holds a joined rendering `::text` does not reproduce.
    #[test_case(re("body", Operator::RegexIMatch, "boom", true), true => ready("body", "boom") ; "a Variant's text cast is lowered to its JSON")]
    #[test_case(re("summary", Operator::RegexIMatch, "boom", true), true => None ; "a list's joined rendering is not its text")]
    #[test_case(json_re("body", Operator::RegexIMatch, "boom"), true => ready("body", "boom") ; "variant_to_json regex routes on a JSON index")]
    #[test_case(json_ilike("body", "%boom%"), true => ready("body", "boom") ; "variant_to_json ILIKE routes on a JSON index")]
    #[test_case(json_re("name", Operator::RegexIMatch, "boom"), true => None ; "variant_to_json of a text column is not its index text")]
    fn match_indexed_predicate_cases(expr: Expr, allow_eq: bool) -> Option<(String, Route)> {
        match_indexed_predicate(&expr, &cols(), allow_eq)
    }

    /// OR-safety: both branches routed → an Or node; one unroutable branch →
    /// NO prefilter at all (`none`).
    #[test_case(or(eq("tid", "x"), eq("sid", "y")), true => "or(tid:x,sid:y)" ; "both routed branches must union")]
    #[test_case(or(eq("tid", "x"), eq("unindexed", "y")), true => "none" ; "an OR with an unroutable branch must not seed the prefilter")]
    #[test_case(and(eq("tid", "x"), lit(true)), true => "tid:x" ; "a top-level conjunct still routes")]
    #[test_case(in_list("tid", &["a", "b"], false), true => "or(tid:a,tid:b)" ; "IN-list routes as an Or of terms")]
    #[test_case(in_list("tid", &["a"], true), true => "none" ; "NOT IN is never routed")]
    #[test_case(in_list("name", &["abc"], false), true => "none" ; "IN-list on an ngram3 column")]
    #[test_case(in_list("tid", &["a*"], false), true => "none" ; "IN-list with a starred literal")]
    #[test_case(in_list("tid", &["a"], false), false => "none" ; "IN-list with the flag off")]
    fn routed_tree_cases(expr: Expr, allow_eq: bool) -> String {
        fn go(n: &PredNode) -> String {
            let kids = |k: &[PredNode]| k.iter().map(go).collect::<Vec<_>>().join(",");
            match n {
                PredNode::Leaf(p) | PredNode::Literal(p) => format!("{}:{}", p.column, p.query),
                PredNode::And(k) => format!("and({})", kids(k)),
                PredNode::Or(k) => format!("or({})", kids(k)),
            }
        }
        collect_text_match_tree(&[expr.transform_down(|x| rewrite_expr(x, &cols(), allow_eq)).unwrap().data]).as_ref().map_or("none".to_string(), go)
    }
}

// Rewrite Postgres array literals (`'{}'`, `'{a,b}'`) into typed list literals
// where an array type is expected, e.g. `COALESCE(hashes, '{}')`. Must run
// before `TypeCoercion`. Explicit array casts use their declared element type.

use std::mem::take;

use datafusion::common::{plan_err, tree_node::TreeNodeIterator};

/// `coalesce` wrapper whose coercion additionally unifies string args into a
/// sibling list type, because the SQL planner computes projection schemas (→
/// `coerce_types`) BEFORE analyzer rules run. Registered under the built-in's
/// name, shadowing it session-wide; every method must delegate to the inner
/// built-in, and a DataFusion upgrade needs new methods forwarded here too.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PgCoalesceUdf {
    inner: Arc<datafusion::logical_expr::ScalarUDF>,
}

/// DataFusion version `PgCoalesceUdf`'s method forwarding was last audited
/// against. A datafusion bump breaks the build here on purpose: re-audit
/// `ScalarUDFImpl` for new methods, forward them above, then bump this.
const AUDITED_DATAFUSION_VERSION: &str = "56.0.0";
// Byte loop because `&str` equality isn't const-callable on stable.
const _: () = {
    let (a, b) = (datafusion::DATAFUSION_VERSION.as_bytes(), AUDITED_DATAFUSION_VERSION.as_bytes());
    assert!(a.len() == b.len(), "DataFusion bumped: re-audit PgCoalesceUdf's ScalarUDFImpl forwarding, then update AUDITED_DATAFUSION_VERSION");
    let mut i = 0;
    while i < a.len() {
        assert!(a[i] == b[i], "DataFusion bumped: re-audit PgCoalesceUdf's ScalarUDFImpl forwarding, then update AUDITED_DATAFUSION_VERSION");
        i += 1;
    }
};

/// Element type of any list-shaped Arrow type; `None` for non-list types.
fn list_elem_type(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type()),
        _ => None,
    }
}

impl Default for PgCoalesceUdf {
    fn default() -> Self {
        Self { inner: datafusion::functions::core::coalesce() }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for PgCoalesceUdf {
    fn name(&self) -> &str {
        "coalesce"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        self.inner.signature()
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.inner().return_type(arg_types)
    }
    fn return_field_from_args(&self, args: datafusion::logical_expr::ReturnFieldArgs) -> Result<datafusion::arrow::datatypes::FieldRef> {
        self.inner.inner().return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> Result<datafusion::logical_expr::ColumnarValue> {
        self.inner.inner().invoke_with_args(args)
    }
    fn conditional_arguments<'a>(&self, args: &'a [Expr]) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.inner().conditional_arguments(args)
    }
    fn short_circuits(&self) -> bool {
        self.inner.inner().short_circuits()
    }
    fn is_strict(&self) -> bool {
        self.inner.inner().is_strict()
    }
    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        self.inner.inner().should_evaluate_const(args)
    }
    fn supports_range_key_locality_analysis(&self, argument_types: &[DataType], literal_arguments: &[Option<&ScalarValue>]) -> bool {
        self.inner.inner().supports_range_key_locality_analysis(argument_types, literal_arguments)
    }
    fn strictly_order_preserving(&self, inputs: &[datafusion::logical_expr::sort_properties::ExprProperties]) -> Result<bool> {
        self.inner.inner().strictly_order_preserving(inputs)
    }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> {
        self.inner.inner().documentation()
    }
    fn simplify(
        &self, args: Vec<Expr>, info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        self.inner.inner().simplify(args, info)
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types).or_else(|e| {
            // Only after the built-in coercion failed: promote EVERY string arg
            // to the sibling list type; the analyzer rule below rewrites the
            // literals and rejects any string arg it can't rewrite.
            let list_t = arg_types.iter().find(|t| list_elem_type(t).is_some()).ok_or(e)?.clone();
            let patched: Vec<DataType> = arg_types.iter().map(|t| if is_text_type(t) { list_t.clone() } else { t.clone() }).collect();
            self.inner.coerce_types(&patched)
        })
    }
}

#[derive(Debug, Default)]
pub struct PgArrayLiteralRewriter;

impl AnalyzerRule for PgArrayLiteralRewriter {
    fn name(&self) -> &str {
        "pg_array_literal_rewriter"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(rewrite_in_plan).map(|t| t.data)
    }
}

fn rewrite_in_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    // Leaf nodes (TableScan with pushed-down filters, Values) have no inputs;
    // their exprs are typed by their own schema instead.
    let input_schemas = match plan.inputs().as_slice() {
        [] => vec![Arc::clone(plan.schema())],
        inputs => inputs.iter().map(|i| Arc::clone(i.schema())).collect(),
    };
    plan.map_expressions(|expr| expr.transform_up(|e| rewrite_in_expr(e, &input_schemas)))
}

fn rewrite_in_expr(expr: Expr, input_schemas: &[Arc<DFSchema>]) -> Result<Transformed<Expr>> {
    if let Expr::Cast(cast) = &expr
        && let Some(list) = list_elem_type(cast.field.data_type()).and_then(|element| pg_list_literal(&cast.expr, element))
    {
        return Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(Box::new(Expr::Literal(list, None)), Arc::clone(&cast.field)))));
    }
    let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
        return Ok(Transformed::no(expr));
    };
    let no = |args| Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction { func: Arc::clone(&func), args })));
    if func.name() != "coalesce" {
        return no(args);
    }

    // Element type of the first arg that resolves to a list type.
    let Some(elem_type) = args.iter().find_map(|a| input_schemas.iter().find_map(|s| list_elem_type(&a.get_type(s.as_ref()).ok()?).cloned())) else {
        return no(args);
    };

    let Transformed { data: new_args, transformed, .. } = args.into_iter().map_until_stop_and_collect(|a| {
        Ok(match pg_list_literal(&a, &elem_type) {
            Some(list) => Transformed::yes(Expr::Literal(list, None)),
            None => Transformed::no(a),
        })
    })?;
    // A still-string arg must be rejected here: arrow-cast's blanket `(_, List)`
    // rule would silently wrap each value in a single-element list instead.
    if let Some(bad) = new_args.iter().find_map(|a| input_schemas.iter().find_map(|s| a.get_type(s.as_ref()).ok().filter(is_text_type))) {
        return plan_err!("COALESCE types {bad} and List({elem_type}) cannot be matched");
    }
    Ok(Transformed::new_transformed(Expr::ScalarFunction(ScalarFunction { func, args: new_args }), transformed))
}

/// The typed list literal a string arg denotes as a PG array literal, or None
/// if it isn't one or an element doesn't parse as `elem_type` (caller then
/// leaves the arg alone). Always emits `ScalarValue::List`; TypeCoercion casts
/// it onward to LargeList/FixedSizeList.
fn pg_list_literal(arg: &Expr, elem_type: &DataType) -> Option<ScalarValue> {
    let Expr::Literal(v, _) = arg else { return None };
    let vals: Vec<ScalarValue> = parse_pg_string_array(utf8_scalar(v)?)?
        .into_iter()
        .map(|e| e.map_or_else(|| ScalarValue::try_from(elem_type).ok(), |s| ScalarValue::try_from_string(s, elem_type).ok()))
        .collect::<Option<_>>()?;
    Some(ScalarValue::List(ScalarValue::new_list_nullable(&vals, elem_type)))
}

/// Parse a PG array literal of strings: `{}`, `{a,b}`, `{"a,b",NULL}`.
/// None if `s` isn't brace-wrapped, or contains unquoted nested braces
/// (multi-dimensional arrays are unsupported). Malformed quoting parses
/// leniently. Only the bare `NULL` keyword is a null element.
fn parse_pg_string_array(s: &str) -> Option<Vec<Option<String>>> {
    let inner = s.trim().strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(vec![]);
    }
    let (mut elems, mut cur, mut in_quotes, mut was_quoted) = (Vec::new(), String::new(), false, false);
    let mut chars = inner.chars(); // `while let` + inner `next()` (escapes consume the next char) — not a `for` loop
    while let Some(c) = chars.next() {
        match c {
            '\\' if in_quotes => cur.push(chars.next()?),
            '{' | '}' if !in_quotes => return None, // multi-dimensional literal
            '"' => {
                if !in_quotes && cur.trim().is_empty() {
                    cur.clear(); // drop whitespace before an opening quote
                }
                in_quotes = !in_quotes;
                was_quoted = true;
            }
            ',' if !in_quotes => elems.push(finish_elem(take(&mut cur), take(&mut was_quoted))),
            _ if in_quotes || !was_quoted => cur.push(c),
            _ => {} // ignore trailing chars after a closing quote
        }
    }
    elems.push(finish_elem(cur, was_quoted));
    Some(elems)
}

/// One scanned element: unquoted `NULL` is the null element, quoted text keeps
/// its whitespace, unquoted text is trimmed.
fn finish_elem(raw: String, quoted: bool) -> Option<String> {
    if quoted {
        return Some(raw);
    }
    let trimmed = raw.trim();
    (!trimmed.eq_ignore_ascii_case("null")).then(|| trimmed.to_string())
}

#[cfg(test)]
mod pg_array_literal_rewriter_tests {
    use datafusion::{execution::session_state::SessionStateBuilder, prelude::SessionContext};

    use super::*;

    fn ctx_with_rule() -> SessionContext {
        let rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> =
            vec![Arc::new(PgArrayLiteralRewriter), Arc::new(datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new())];
        let state = SessionStateBuilder::new().with_default_features().with_analyzer_rules(rules).build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(datafusion::logical_expr::ScalarUDF::from(PgCoalesceUdf::default()));
        ctx
    }

    #[test_case::test_case("SELECT cardinality(COALESCE(CAST(NULL AS VARCHAR[]), '{}')) AS n FROM (SELECT 1)", "| 0 " ; "coalesce_empty_pg_array_literal")]
    #[test_case::test_case("SELECT COALESCE(CAST(NULL AS VARCHAR[]), '{a, b, \"c,d\", NULL}') AS v FROM (SELECT 1)", "[a, b, c,d, ]" ; "coalesce_nonempty_pg_array_literal")]
    #[test_case::test_case("SELECT COALESCE(CAST(NULL AS VARCHAR), '{}') AS v FROM (SELECT 1)", "{}" ; "non_array_string_untouched")]
    #[test_case::test_case("SELECT cardinality(COALESCE(CAST(NULL AS BIGINT[]), '{}'::BIGINT[])) AS n FROM (SELECT 1)", "| 0 " ; "explicit_empty_bigint_array")]
    #[test_case::test_case("SELECT '{1,2,NULL}'::BIGINT[] AS v FROM (SELECT 1)", "[1, 2, ]" ; "explicit_bigint_array_values")]
    #[test_case::test_case("SELECT '{}'::VARCHAR[] AS v FROM (SELECT 1)", "[]" ; "explicit_empty_text_array")]
    #[tokio::test]
    async fn coalesce_evaluates_to(sql: &str, want: &str) {
        let batches = ctx_with_rule().sql(sql).await.expect("plan ok").collect().await.expect("exec ok");
        let out = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        assert!(out.contains(want), "{sql}\n{out}");
    }

    // Without the explicit guard these would silently return `[value]`.
    #[test_case::test_case("SELECT COALESCE(v, l) FROM (SELECT CAST('x' AS VARCHAR) AS v, CAST(NULL AS VARCHAR[]) AS l)" ; "coalesce_string_column_with_list_errors")]
    #[test_case::test_case("SELECT COALESCE(CAST(NULL AS VARCHAR[]), 'not-an-array') FROM (SELECT 1)" ; "coalesce_unparseable_literal_with_list_errors")]
    #[tokio::test]
    async fn coalesce_with_list_arg_errors(sql: &str) {
        // The error may surface at sql() or collect(); either is acceptable.
        let ctx = ctx_with_rule();
        let err = match ctx.sql(sql).await {
            Err(e) => e.to_string(),
            Ok(df) => df.collect().await.expect_err("query must fail planning").to_string(),
        };
        assert!(err.contains("cannot be matched"), "{sql}\n{err}");
    }

    // Leaf-node path in rewrite_in_plan: a TableScan carrying a pushed-down
    // coalesce filter has no inputs.
    #[test]
    fn rewrites_inside_table_scan_filters() {
        use datafusion::{
            arrow::datatypes::{Field, Schema},
            logical_expr::{col, lit, logical_plan::builder::table_scan_with_filters},
        };
        let schema = Schema::new(vec![Field::new("hashes", DataType::List(Field::new("item", DataType::Utf8, true).into()), true)]);
        let coalesce = Expr::ScalarFunction(ScalarFunction::new_udf(datafusion::functions::core::coalesce(), vec![col("hashes"), lit("{}")]));
        let scan = table_scan_with_filters(Some("t"), &schema, None, vec![coalesce.eq(col("hashes"))]).unwrap().build().unwrap();
        let analyzed = PgArrayLiteralRewriter.analyze(scan, &ConfigOptions::default()).unwrap();
        let LogicalPlan::TableScan(ts) = analyzed else { panic!("expected TableScan") };
        let Expr::BinaryExpr(be) = &ts.filters[0] else { panic!("expected eq filter") };
        let Expr::ScalarFunction(f) = be.left.as_ref() else { panic!("expected coalesce") };
        assert!(matches!(f.args[1], Expr::Literal(ScalarValue::List(_), _)), "array literal in TableScan filter not rewritten: {:?}", f.args[1]);
    }

    fn elems(v: &[Option<&str>]) -> Option<Vec<Option<String>>> {
        Some(v.iter().map(|e| e.map(str::to_string)).collect())
    }

    #[test_case::test_case("{}" => elems(&[]) ; "empty literal")]
    #[test_case::test_case("{a,b}" => elems(&[Some("a"), Some("b")]) ; "bare elements")]
    #[test_case::test_case(r#"{"a,b", c }"# => elems(&[Some("a,b"), Some("c")]) ; "quoted comma, unquoted element trimmed")]
    #[test_case::test_case("{NULL,\"NULL\"}" => elems(&[None, Some("NULL")]) ; "unquoted NULL is null, quoted NULL is text")]
    // PG rejects these literals; we parse leniently. Pinned as intentional.
    #[test_case::test_case("{\"a\"x,b}" => elems(&[Some("a"), Some("b")]) ; "trailing junk after a closing quote is dropped")]
    #[test_case::test_case("{a\"b\"}" => elems(&[Some("ab")]) ; "text before an opening quote is concatenated")]
    #[test_case::test_case("{\"a\\}" => None ; "lone trailing backslash")]
    #[test_case::test_case("{{a},{b}}" => None ; "multi-dimensional literal rejected")]
    #[test_case::test_case(r#"{"{x}",y}"# => elems(&[Some("{x}"), Some("y")]) ; "braces inside quotes are element text")]
    #[test_case::test_case("plain" => None ; "not brace-delimited")]
    fn pg_array_parse_shapes(s: &str) -> Option<Vec<Option<String>>> {
        parse_pg_string_array(s)
    }
}

// Order the unordered branches of a routed MemBuffer∪Delta union so an
// `ORDER BY <sort-keys> LIMIT n` becomes a streaming TopK instead of a blocking
// sort. A union is order-preserving only when EVERY child shares the ordering,
// so the unsatisfying children are wrapped in `SortExec(req).with_fetch(n)`.
// Must run before `EnforceDistribution`/`EnforceSorting`.

use datafusion::{
    arrow::datatypes::Schema,
    physical_expr::{LexOrdering, PhysicalSortExpr, expressions::Column as PhysColumn},
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{
        ExecutionPlan,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
        union::UnionExec,
    },
};

/// `node` with its only child replaced, or `node` untouched when `child` is None.
fn swap_child(node: Arc<dyn ExecutionPlan>, child: Option<Arc<dyn ExecutionPlan>>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    match child {
        Some(child) => Ok(Transformed::yes(datafusion::physical_plan::replace_children_if_necessary(node, vec![child])?)),
        None => Ok(Transformed::no(node)),
    }
}

#[derive(Debug, Default)]
pub struct OrderedUnionForTopK;

/// Re-express `req` as plain columns resolved by NAME against `schema`, so an
/// intervening projection cannot misalign the sort-key indices. `None` if any
/// key is not a plain column or is absent from `schema`.
fn resolve_ordering(req: &LexOrdering, schema: &Schema) -> Option<LexOrdering> {
    req.iter()
        .map(|se| {
            let col = downcast::<PhysColumn>(se.expr.as_ref())?;
            let idx = schema.index_of(col.name()).ok()?;
            Some(PhysicalSortExpr::new(Arc::new(PhysColumn::new(col.name(), idx)), se.options))
        })
        .collect::<Option<Vec<_>>>()
        .and_then(LexOrdering::new)
}

/// A node whose rows are consumed positionally below it (deletion-vector masks, retained row
/// ordinals). Sorting any leg beneath it would misalign those positions. A DV scan keeps one
/// stream per file group, so it no longer shows up as a single-partition requirement.
fn is_positional_boundary(plan: &Arc<dyn ExecutionPlan>) -> bool {
    downcast::<deltalake::delta_datafusion::DeltaScanExec>(plan.as_ref()).is_some_and(|scan| scan.consumes_row_positions())
        || (!plan.supports_sort_pushdown()
            && matches!(plan.input_distribution_requirements().child_distribution(0), Some(datafusion::physical_expr::Distribution::SinglePartition)))
}

/// `children` with every child that does not already satisfy `req` wrapped in
/// `SortExec(req)` (carrying `fetch`), so a union over them advertises `req`.
///
/// `Ok(None)` means "leave the plan alone":
/// - every child already satisfies `req`, or
/// - a child that doesn't satisfy it is marked unsortable — `sortable[i] ==
///   false` means a blocking sort on that leg costs more than the ordering buys
///   (indices past `sortable`'s end are sortable), or
/// - `require_ordered_child` and no child is ordered.
pub fn ordered_children(
    children: &[Arc<dyn ExecutionPlan>], req: &LexOrdering, fetch: Option<usize>, sortable: &[bool], require_ordered_child: bool,
) -> Result<Option<Vec<Arc<dyn ExecutionPlan>>>> {
    let sat: Vec<bool> = children.iter().map(|c| c.properties().equivalence_properties().ordering_satisfy(req.iter().cloned())).collect::<Result<Vec<_>>>()?;
    let unsortable = |i: usize| !sortable.get(i).copied().unwrap_or(true);
    let leave_alone = sat.iter().all(|&s| s) || sat.iter().enumerate().any(|(i, &s)| !s && unsortable(i)) || (require_ordered_child && !sat.iter().any(|&s| s));
    Ok((!leave_alone).then(|| {
        children
            .iter()
            .zip(sat)
            // `preserve_partitioning`: sort each input partition independently
            // rather than serialising the leg through a CoalescePartitionsExec.
            .map(|(c, s)| {
                if s {
                    Arc::clone(c)
                } else {
                    Arc::new(SortExec::new(req.clone(), Arc::clone(c)).with_preserve_partitioning(true).with_fetch(fetch)) as Arc<dyn ExecutionPlan>
                }
            })
            .collect()
    }))
}

/// Walk down from a fetching sort through single-child order-preserving
/// operators to the first `UnionExec`; if mixed, sort the unsatisfying children
/// so the union becomes order-preserving. `None` when nothing applied.
fn order_union(plan: &Arc<dyn ExecutionPlan>, req: &LexOrdering, fetch: Option<usize>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(union) = downcast::<UnionExec>(plan.as_ref()) {
        let Some(req_here) = resolve_ordering(req, &union.schema()) else {
            return Ok(None);
        };
        // Mixed unions only: an ordered child to merge toward AND one to fix.
        let children: Vec<Arc<dyn ExecutionPlan>> = union.children().into_iter().cloned().collect();
        return ordered_children(&children, &req_here, fetch, &[], true)?.map(UnionExec::try_new).transpose();
    }
    // Never descend through a DedupExec: its survivors are decided across ALL
    // input rows, so a `with_fetch` cut below it can drop a row's newer version.
    // Nor through a positional boundary (deletion-vector masks, row ordinals).
    let children = plan.children();
    if children.len() == 1
        && downcast::<crate::read::DedupExec>(plan.as_ref()).is_none()
        && !is_positional_boundary(plan)
        && plan.maintains_input_order().first() == Some(&true)
        && let Some(new_child) = order_union(children[0], req, fetch)?
    {
        return Ok(Some(datafusion::physical_plan::replace_children_if_necessary(Arc::clone(plan), vec![new_child])?));
    }
    Ok(None)
}

impl PhysicalOptimizerRule for OrderedUnionForTopK {
    fn name(&self) -> &str {
        "ordered_union_for_topk"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan
            .transform_down(|node| {
                let Some((req, fetch)) = downcast::<SortExec>(node.as_ref())
                    .map(|s| (s.expr().clone(), s.fetch()))
                    .or_else(|| downcast::<SortPreservingMergeExec>(node.as_ref()).map(|m| (m.expr().clone(), m.fetch())))
                    .filter(|(_, fetch)| fetch.is_some())
                else {
                    return Ok(Transformed::no(node));
                };
                let children = node.children();
                let rewritten = children.first().copied().map(|input| order_union(input, &req, fetch)).transpose()?.flatten();
                swap_child(node, rewritten)
            })?
            .data)
    }
}

/// Applied to a Delta leg as it leaves `provider.scan`: the delta-rs fork
/// isolates footer-less files into a sibling scan with no ordering claim, which
/// costs the whole union its ordering. Sorts each isolated unordered child whose
/// selected bytes fit `max_bytes`, restoring the claim. `0` disables it.
///
/// Not a `PhysicalOptimizerRule` because `DedupExec` declares no required input
/// ordering, so a sort injected before `EnforceSorting` is deleted as unused.
///
/// No fetch is pushed: a top-n cut on a leg under `DedupExec` would truncate
/// row versions.
pub(crate) fn repair_isolated_scan_ordering(plan: Arc<dyn ExecutionPlan>, max_bytes: u64) -> Result<Arc<dyn ExecutionPlan>> {
    // Parents are rebuilt after their children, so a rewritten union's new ordering still
    // propagates through the `DeltaScanExec` wrapping it. Never sort below a positional
    // boundary (deletion-vector masks, row ordinals).
    Ok(plan
        .transform_down(|node| {
            if is_positional_boundary(&node) {
                return Ok(Transformed::new(node, false, datafusion::common::tree_node::TreeNodeRecursion::Jump));
            }
            let Some(union) = downcast::<UnionExec>(node.as_ref()) else {
                return Ok(Transformed::no(node));
            };
            let children: Vec<Arc<dyn ExecutionPlan>> = union.children().into_iter().cloned().collect();
            // Only the fork's isolation shape: every child a bare file scan.
            let Some(sizes) = children.iter().map(crate::database::selected_file_work).collect::<Option<Vec<_>>>() else {
                return Ok(Transformed::no(node));
            };
            let Some(req) = children.iter().find_map(|c| c.properties().output_ordering()).cloned() else {
                // NO child declares an ordering: nothing to give back.
                metrics::counter!(crate::database::scan_metric_names::ORDERING_REPAIR_NO_CLAIM).increment(1);
                return Ok(Transformed::no(node));
            };
            // `sortable` IS the byte budget: sorting a whole-window parquet leg OOMs.
            let sortable: Vec<bool> = sizes.iter().map(|(_, bytes)| *bytes <= max_bytes).collect();
            Ok(match ordered_children(&children, &req, None, &sortable, true)? {
                Some(ordered) => {
                    metrics::counter!(crate::database::scan_metric_names::ORDERING_REPAIR_APPLIED).increment(1);
                    Transformed::yes(UnionExec::try_new(ordered)?)
                }
                None => {
                    // Declining costs the query its streaming top-N; the logged
                    // over-budget bytes are what
                    // `timefusion_read_sort_unordered_leg_max_mb` is set against.
                    let over: u64 = sizes.iter().map(|(_, bytes)| *bytes).filter(|b| *b > max_bytes).sum();
                    metrics::counter!(crate::database::scan_metric_names::ORDERING_REPAIR_DECLINED).increment(1);
                    if crate::observability::sample_rollup_miss("ordering_repair_declined") {
                        tracing::warn!(
                            children = children.len(),
                            unsortable = sortable.iter().filter(|s| !**s).count(),
                            over_budget_bytes = over,
                            max_bytes,
                            event = "ordering_repair_declined",
                            "the isolated leg exceeds the sort budget, so the union loses its ordering claim and ORDER BY ... LIMIT becomes a blocking sort"
                        );
                    }
                    Transformed::no(node)
                }
            })
        })?
        .data)
}

#[cfg(test)]
mod ordered_union_for_topk_tests {
    use datafusion::{
        arrow::{
            compute::SortOptions,
            datatypes::{DataType, Field, SchemaRef, TimeUnit},
        },
        physical_expr::{EquivalenceProperties, Partitioning, expressions::Column as PhysColumn},
        physical_plan::{
            PlanProperties,
            execution_plan::{Boundedness, EmissionType},
        },
    };

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("id", DataType::Utf8, false),
        ]))
    }

    fn ts_desc() -> LexOrdering {
        LexOrdering::new(vec![PhysicalSortExpr::new(Arc::new(PhysColumn::new("timestamp", 0)), SortOptions { descending: true, nulls_first: true })]).unwrap()
    }

    /// A leaf exec that declares whatever output ordering the test wants.
    #[derive(Debug)]
    struct MockLeaf {
        props: Arc<PlanProperties>,
    }

    impl MockLeaf {
        fn leaf(schema: SchemaRef, ordering: Option<LexOrdering>) -> Arc<dyn ExecutionPlan> {
            let eq = EquivalenceProperties::new_with_orderings(schema, ordering);
            let props = Arc::new(PlanProperties::new(eq, Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded));
            Arc::new(MockLeaf { props })
        }
    }

    impl datafusion::physical_plan::DisplayAs for MockLeaf {
        fn fmt_as(&self, _t: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "MockLeaf")
        }
    }

    impl ExecutionPlan for MockLeaf {
        no_physical_exprs!();
        fn name(&self) -> &'static str {
            "MockLeaf"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.props
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn with_new_children(self: Arc<Self>, _c: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(&self, _p: usize, _c: Arc<datafusion::execution::TaskContext>) -> Result<datafusion::physical_plan::SendableRecordBatchStream> {
            unimplemented!()
        }
    }

    /// Number of `SortExec` nodes anywhere in the tree.
    fn count_sorts(plan: &Arc<dyn ExecutionPlan>) -> usize {
        usize::from(downcast::<SortExec>(plan.as_ref()).is_some()) + plan.children().into_iter().map(count_sorts).sum::<usize>()
    }

    /// `SortExec(ts DESC, fetch)` over `mem (unordered) ∪ delta`, where delta
    /// advertises `[ts DESC]` only when `delta_ordered`.
    fn fetching_sort_over_union(delta_ordered: bool, fetch: Option<usize>) -> (Arc<dyn ExecutionPlan>, LexOrdering) {
        let (s, ord) = (schema(), ts_desc());
        let union = UnionExec::try_new(vec![MockLeaf::leaf(s.clone(), None), MockLeaf::leaf(s, delta_ordered.then(|| ord.clone()))]).unwrap();
        (Arc::new(SortExec::new(ord.clone(), union).with_fetch(fetch)), ord)
    }

    /// Runs `ordered_children` over one `MockLeaf` per `ordered` flag and
    /// reports, per leg, how many `SortExec`s the rewrite left; `None` when it
    /// declined to rewrite at all.
    fn ordered_children_sorts(ordered: &[bool], sortable: &[bool], require_ordered_child: bool) -> Option<Vec<usize>> {
        let (s, ord) = (schema(), ts_desc());
        let legs: Vec<Arc<dyn ExecutionPlan>> = ordered.iter().map(|o| MockLeaf::leaf(s.clone(), o.then(|| ord.clone()))).collect();
        ordered_children(&legs, &ord, None, sortable, require_ordered_child).unwrap().map(|out| out.iter().map(count_sorts).collect())
    }

    // Top sort + one injected mem sort = 2 SortExecs.
    #[test_case::test_case(true, Some(50) => 2 ; "exactly one SortExec injected over the unordered mem branch")]
    #[test_case::test_case(true, None => 1 ; "no injection when there is no fetch")]
    #[test_case::test_case(false, Some(50) => 1 ; "no injection when neither branch is ordered")]
    fn topk_rule_sorts_mem_branch_only_when_it_can_merge(delta_ordered: bool, fetch: Option<usize>) -> usize {
        let (top, ord) = fetching_sort_over_union(delta_ordered, fetch);
        let out = OrderedUnionForTopK.optimize(top, &ConfigOptions::new()).unwrap();
        let sorts = count_sorts(&out);
        if sorts == 2 {
            assert!(
                out.children()[0].properties().equivalence_properties().ordering_satisfy(ord.iter().cloned()).unwrap(),
                "union must advertise the sort ordering after the rule runs"
            );
        }
        sorts
    }

    // `ordered_children` is also called directly by `ProjectRoutingTable::scan`,
    // with `sortable` marking the cheap in-memory legs.
    #[test_case::test_case(&[false, true], &[true, false], false => Some(vec![1, 0]) ; "mixed union: only the mem leg is sorted")]
    #[test_case::test_case(&[false, false], &[true, false], false => None ; "an unsortable unordered leg aborts the whole rewrite")]
    #[test_case::test_case(&[false], &[true], false => Some(vec![1]) ; "a lone sortable leg is still sorted")]
    #[test_case::test_case(&[false], &[true], true => None ; "require_ordered_child declines a lone leg with no ordered peer")]
    fn ordered_children_honours_sortable_and_lone_leg(ordered: &[bool], sortable: &[bool], require_ordered_child: bool) -> Option<Vec<usize>> {
        ordered_children_sorts(ordered, sortable, require_ordered_child)
    }
}

// Rewrites `row_to_json(t)` — a bare relation alias standing for a whole row —
// into `row_to_json(named_struct('c1', t.c1, …))`. Operates on the AST, not the
// plan: DataFusion rejects the bare alias while PLANNING the SQL, before any
// analyzer rule can see it. Column names come from the derived table's own
// SELECT aliases; a relation without them is left alone rather than guessed at.

use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, ObjectName, ObjectNamePart, OrderBy,
    OrderByKind, Query, Select, SelectItem, SetExpr, Statement, TableFactor, Value as SqlValue, ValueWithSpan, VisitMut, VisitorMut,
};

/// Cheap guard so the parse/unparse round trip only happens for statements that
/// could possibly need it.
pub fn might_need_rewrite(sql: &str) -> bool {
    static ORDINAL: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\border\s+by\s+(?:[^;]*?,\s*)?\d|\bi?like\s+any\b").expect("valid regex"));
    sql.to_ascii_lowercase().contains("row_to_json") || ORDINAL.is_match(sql)
}

/// Returns the rewritten statement only when something actually changed, so an
/// untouched statement is never round-tripped through the unparser.
pub fn rewrite(statement: &mut Statement) -> bool {
    let mut visitor = RowToJsonRecord { rewrote: false };
    let _ = statement.visit(&mut visitor);
    visitor.rewrote
}

struct RowToJsonRecord {
    rewrote: bool,
}

impl VisitorMut for RowToJsonRecord {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> std::ops::ControlFlow<Self::Break> {
        self.rewrite_set_expr(query.body.as_mut());
        self.rewrite_order_ordinals(query);
        std::ops::ControlFlow::Continue(())
    }

    /// DataFusion does not plan `x [I]LIKE ANY (ARRAY[...])`; over a literal array it is the
    /// OR of one LIKE per pattern, and `ANY` of an empty array is false, as in Postgres.
    fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<Self::Break> {
        let (SqlExpr::Like { any: any @ true, pattern, .. } | SqlExpr::ILike { any: any @ true, pattern, .. }) = expr else {
            return std::ops::ControlFlow::Continue(());
        };
        let mut array = pattern.as_ref();
        while let SqlExpr::Nested(inner) = array {
            array = inner;
        }
        let SqlExpr::Array(datafusion::sql::sqlparser::ast::Array { elem, .. }) = array else { return std::ops::ControlFlow::Continue(()) };
        let elems = elem.clone();
        *any = false;
        let one = |pattern: SqlExpr| {
            let mut like = expr.clone();
            if let SqlExpr::Like { pattern: slot, .. } | SqlExpr::ILike { pattern: slot, .. } = &mut like {
                **slot = pattern;
            }
            like
        };
        *expr = elems
            .into_iter()
            .map(one)
            .reduce(|left, right| SqlExpr::BinaryOp { left: Box::new(left), op: datafusion::sql::sqlparser::ast::BinaryOperator::Or, right: Box::new(right) })
            .map_or(SqlExpr::Value(SqlValue::Boolean(false).into()), |ors| SqlExpr::Nested(Box::new(ors)));
        self.rewrote = true;
        std::ops::ControlFlow::Continue(())
    }
}

impl RowToJsonRecord {
    /// DataFusion rejects `GROUP BY 1 ORDER BY 2` when select item 2 is a scalar over an
    /// aggregate (`round(avg(x))`) yet accepts the same item spelled out, so an ordinal naming
    /// an unaliased aggregate output is replaced by its expression. Group keys already plan
    /// and stay untouched, as do a union's ordinals, which name its output.
    fn rewrite_order_ordinals(&mut self, query: &mut Query) {
        let (SetExpr::Select(select), Some(OrderBy { kind: OrderByKind::Expressions(exprs), .. })) = (query.body.as_ref(), query.order_by.as_mut()) else {
            return;
        };
        let GroupByExpr::Expressions(keys, _) = &select.group_by else { return };
        if keys.is_empty() {
            return;
        }
        let ordinal = |expr: &SqlExpr| match expr {
            SqlExpr::Value(ValueWithSpan { value: SqlValue::Number(n, _), .. }) => n.parse::<usize>().ok(),
            _ => None,
        };
        for order in exprs {
            let Some(n) = ordinal(&order.expr) else { continue };
            let Some(SelectItem::UnnamedExpr(expr)) = n.checked_sub(1).and_then(|i| select.projection.get(i)) else { continue };
            if !matches!(expr, SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_)) && !keys.iter().any(|key| ordinal(key) == Some(n) || key == expr) {
                order.expr = expr.clone();
                self.rewrote = true;
            }
        }
    }

    /// A UNION's branches are `SetExpr`s, not `Query`s, so they are never
    /// reached by matching on `query.body` alone.
    fn rewrite_set_expr(&mut self, body: &mut SetExpr) {
        match body {
            SetExpr::Select(select) => self.rewrite_select(select),
            SetExpr::SetOperation { left, right, .. } => {
                self.rewrite_set_expr(left);
                self.rewrite_set_expr(right);
            }
            SetExpr::Query(query) => self.rewrite_set_expr(query.body.as_mut()),
            _ => {}
        }
    }

    fn rewrite_select(&mut self, select: &mut Select) {
        let relations: Vec<(String, Vec<String>)> = select.from.iter().filter_map(|from| derived_columns(&from.relation)).collect();
        if relations.is_empty() {
            return;
        }
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = item {
                self.rewrite_expr(expr, &relations);
            }
        }
    }

    fn rewrite_expr(&mut self, expr: &mut SqlExpr, relations: &[(String, Vec<String>)]) {
        let SqlExpr::Function(function) = expr else { return };
        if !is_row_to_json(&function.name) {
            return;
        }
        // A schema-qualified UDF name does not resolve in DataFusion.
        if function.name.0.len() > 1 {
            function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new("row_to_json"))]);
            self.rewrote = true;
        }
        let FunctionArguments::List(FunctionArgumentList { args, .. }) = &mut function.args else { return };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Identifier(ident)))] = args.as_mut_slice() else {
            return;
        };
        let Some((alias, columns)) = relations.iter().find(|(alias, _)| alias.eq_ignore_ascii_case(&ident.value)) else {
            return;
        };
        args[0] = FunctionArg::Unnamed(FunctionArgExpr::Expr(named_struct(alias, columns)));
        self.rewrote = true;
    }
}

fn is_row_to_json(name: &ObjectName) -> bool {
    name.0.last().is_some_and(|part| matches!(part, ObjectNamePart::Identifier(ident) if ident.value.eq_ignore_ascii_case("row_to_json")))
}

/// `named_struct('total', t."total", …)`, preserving declared column order.
fn named_struct(alias: &str, columns: &[String]) -> SqlExpr {
    let args = columns
        .iter()
        .flat_map(|column| {
            [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Value(ValueWithSpan::from(SqlValue::SingleQuotedString(column.clone()))))),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::CompoundIdentifier(vec![
                    Ident::new(alias.to_string()),
                    Ident::with_quote('"', column.clone()),
                ]))),
            ]
        })
        .collect();
    SqlExpr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new("named_struct"))]),
        args: FunctionArguments::List(FunctionArgumentList { duplicate_treatment: None, args, clauses: vec![] }),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// `(SELECT … AS a, … AS b) t` → `("t", ["a", "b"])`. `None` unless the relation
/// is a derived table with an alias and every projected column has a name.
fn derived_columns(relation: &TableFactor) -> Option<(String, Vec<String>)> {
    let TableFactor::Derived { subquery, alias, .. } = relation else { return None };
    let alias = alias.as_ref()?;
    let SetExpr::Select(select) = subquery.body.as_ref() else { return None };
    let columns = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
            // A bare column still has a well-defined name.
            SelectItem::UnnamedExpr(SqlExpr::Identifier(ident)) => Some(ident.value.clone()),
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => parts.last().map(|part| part.value.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    (!columns.is_empty()).then(|| (alias.name.value.clone(), columns))
}

#[cfg(test)]
mod row_to_json_record_tests {
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

    use super::*;

    /// `Some(rewritten SQL)` when the rule fired, `None` when it declined.
    fn rewrite_sql(sql: &str) -> Option<String> {
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).expect("parses");
        rewrite(&mut statements[0]).then(|| statements[0].to_string())
    }

    #[test_case::test_case(r#"SELECT row_to_json(t) FROM (SELECT 1 AS "total", 2 AS "active") t"#,
        &[r#"named_struct('total', t."total", 'active', t."active")"#], &[] ; "bare alias becomes named_struct in declared order")]
    #[test_case::test_case(r#"SELECT pg_catalog.row_to_json(t) FROM (SELECT 1 AS "a") t"#,
        &["named_struct('a', t.\"a\")"], &["pg_catalog.row_to_json"] ; "qualified pg_catalog call is rewritten")]
    #[test_case::test_case(r#"SELECT 'a' AS chart_name, pg_catalog.row_to_json(t) AS chart_data FROM (SELECT 1 AS "Total") t
               UNION ALL
               SELECT 'b' AS chart_name, pg_catalog.row_to_json(t) AS chart_data FROM (SELECT 2 AS "Active") t"#,
        &[r#"named_struct('Total', t."Total")"#, r#"named_struct('Active', t."Active")"#], &["row_to_json(t)"] ; "every union branch is rewritten")]
    fn rewrites_record_calls(sql: &str, wants: &[&str], forbids: &[&str]) {
        let out = rewrite_sql(sql).unwrap_or_else(|| panic!("expected a rewrite for: {sql}"));
        for want in wants {
            assert!(out.contains(want), "missing {want}: {out}");
        }
        for forbid in forbids {
            assert!(!out.contains(forbid), "must not contain {forbid}: {out}");
        }
    }

    #[test_case::test_case("SELECT row_to_json(t) FROM (SELECT count(*), 1 AS b) t" => None ; "unaliased derived column is left alone")]
    #[test_case::test_case("SELECT row_to_json(payload) FROM events" => None ; "non-relation identifier is left alone")]
    // A real table alias is not a derived table: its columns are not in the AST.
    #[test_case::test_case("SELECT row_to_json(t) FROM some_table t" => None ; "plain table alias is left alone")]
    fn declines_to_rewrite(sql: &str) -> Option<String> {
        rewrite_sql(sql)
    }

    #[test_case::test_case("SELECT k FROM t WHERE k LIKE ANY (ARRAY['a%', 'b%']) ORDER BY k" => vec!["a1", "b1"] ; "like any")]
    #[test_case::test_case("SELECT k FROM t WHERE k ILIKE ANY (ARRAY['A%']) ORDER BY k" => vec!["a1"] ; "ilike any")]
    #[test_case::test_case("SELECT k FROM t WHERE k NOT LIKE ANY (ARRAY['a%', 'b%']) ORDER BY k" => vec!["a1", "b1", "c1"] ; "not like any holds when one pattern misses")]
    #[test_case::test_case("SELECT k FROM t WHERE k LIKE ANY (ARRAY[]) ORDER BY k" => Vec::<&str>::new() ; "any of an empty array is false")]
    #[tokio::test]
    async fn like_any_over_a_literal_array_plans(sql: &str) -> Vec<&'static str> {
        assert!(might_need_rewrite(sql));
        let rewritten = rewrite_sql(sql).expect("rewritten");
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (k VARCHAR) AS VALUES ('a1'), ('b1'), ('c1')").await.expect("table");
        let batches = ctx.sql(&rewritten).await.expect("the rewrite plans").collect().await.expect("runs");
        let keys: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                let keys = arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8).expect("cast");
                arrow::array::AsArray::as_string::<i32>(&keys).iter().map(|k| k.unwrap_or_default().to_string()).collect::<Vec<_>>()
            })
            .collect();
        ["a1", "b1", "c1"].into_iter().filter(|k| keys.iter().any(|got| got == k)).collect()
    }

    #[test_case::test_case("SELECT k, round(avg(v)) FROM t GROUP BY 1 ORDER BY 2 DESC" => Some(vec!["b".into(), "a".into()]) ; "scalar over aggregate")]
    #[test_case::test_case("SELECT k, round(avg(v)) FROM t GROUP BY 1 ORDER BY 2, 1" => Some(vec!["a".into(), "b".into()]) ; "mixed ordinals")]
    #[test_case::test_case("SELECT k, avg(v) FROM t GROUP BY 1 ORDER BY 2 DESC" => Some(vec!["b".into(), "a".into()]) ; "a bare aggregate keeps its order")]
    #[test_case::test_case("SELECT k, avg(v) FROM t GROUP BY 1 ORDER BY 1 DESC" => None ; "a column ordinal is left alone")]
    #[test_case::test_case("SELECT upper(k), count(*) FROM t GROUP BY 1 ORDER BY 1" => None ; "a computed group key is left alone")]
    #[test_case::test_case("SELECT upper(k), count(*) FROM t GROUP BY upper(k) ORDER BY 1" => None ; "a group key spelled out is left alone")]
    #[test_case::test_case("SELECT k FROM t UNION ALL SELECT k FROM t ORDER BY 1" => None ; "a union's ordinal is left alone")]
    #[tokio::test]
    async fn order_by_ordinal_over_a_scalar_aggregate_plans(sql: &str) -> Option<Vec<String>> {
        assert!(might_need_rewrite(sql));
        let rewritten = rewrite_sql(sql)?;
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (k VARCHAR, v DOUBLE) AS VALUES ('a', 1.0), ('b', 2.0)").await.expect("table");
        let batches = ctx.sql(&rewritten).await.expect("the rewrite plans").collect().await.expect("runs");
        let keys = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("concat");
        let keys = arrow::compute::cast(keys.column(0), &arrow::datatypes::DataType::Utf8).expect("cast");
        Some(arrow::array::AsArray::as_string::<i32>(&keys).iter().map(|k| k.unwrap_or_default().to_string()).collect())
    }
}

// Rewrites `EXISTS(q)` in a projection to an executable scalar expression:
// DataFusion decorrelates EXISTS only in filter position. Ordinary correlated
// subqueries become `(SELECT count(1) FROM q) > 0`; a correlated UNNEST over an
// outer list becomes `array_any_match(list, item -> predicate)`, because
// DataFusion cannot decorrelate an outer reference used as an UNNEST input.

use datafusion::{
    functions_aggregate::expr_fn::count,
    logical_expr::expr::LambdaVariable,
    logical_expr::{LogicalPlanBuilder, Subquery},
};

#[derive(Debug)]
pub struct ExistsInProjection;

impl AnalyzerRule for ExistsInProjection {
    fn name(&self) -> &str {
        "exists_in_projection"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(|plan| {
            let LogicalPlan::Projection(projection) = plan else { return Ok(Transformed::no(plan)) };
            // `Alias` nodes must survive untouched or the projection's output
            // column names change.
            let Transformed { data, transformed, .. } = projection.expr.clone().into_iter().map_until_stop_and_collect(|expr| {
                expr.transform_up(|expr| match expr {
                    Expr::Exists(exists) => Ok(Transformed::yes(match exists_scalar(exists.subquery)? {
                        Some(exists_expr) if exists.negated => Expr::Not(Box::new(exists_expr)),
                        Some(exists_expr) => exists_expr,
                        // Provably empty subquery: EXISTS is a constant.
                        None => lit(exists.negated),
                    })),
                    other => Ok(Transformed::no(other)),
                })
            })?;
            if !transformed {
                return Ok(Transformed::no(LogicalPlan::Projection(projection)));
            }
            LogicalPlanBuilder::from(Arc::unwrap_or_clone(projection.input)).project(data)?.build().map(Transformed::yes)
        })
        .map(|transformed| transformed.data)
    }
}

/// `q` → an executable scalar boolean. `None` means `q` is provably empty.
fn exists_scalar(subquery: Subquery) -> Result<Option<Expr>> {
    let Subquery { subquery: plan, outer_ref_columns, spans } = subquery;
    let Some(plan) = peel_row_caps(Arc::unwrap_or_clone(plan)) else {
        return Ok(None);
    };
    if let Some(any_match) = correlated_unnest_exists(&plan)? {
        return Ok(Some(any_match));
    }
    let counted = LogicalPlanBuilder::from(plan).aggregate(Vec::<Expr>::new(), vec![count(lit(1_i64))])?.build()?;
    Ok(Some(Expr::ScalarSubquery(Subquery { subquery: Arc::new(counted), outer_ref_columns, spans }).gt(lit(0_i64))))
}

/// Converts the SQL planner's single-column correlated-UNNEST shape to
/// `array_any_match`. The rule deliberately declines projections that derive a
/// value from the unnested item; treating such an expression as a plain alias
/// would change the predicate.
fn correlated_unnest_exists(plan: &LogicalPlan) -> Result<Option<Expr>> {
    let LogicalPlan::Projection(select) = plan else { return Ok(None) };
    let (predicate, source) = match select.input.as_ref() {
        LogicalPlan::Filter(filter) => (filter.predicate.clone(), filter.input.as_ref()),
        source => (lit(true), source),
    };
    let source_schema = source.schema();
    if source_schema.fields().len() != 1 {
        return Ok(None);
    }
    let element_name = source_schema.field(0).name().clone();

    let mut node = source;
    loop {
        node = match node {
            LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
            LogicalPlan::Subquery(subquery) => subquery.subquery.as_ref(),
            LogicalPlan::Projection(projection) => {
                if projection.expr.iter().any(|expr| !is_unnest_passthrough(expr)) {
                    return Ok(None);
                }
                projection.input.as_ref()
            }
            LogicalPlan::Unnest(unnest) => {
                let [(input_index, list)] = unnest.list_type_columns.as_slice() else {
                    return Ok(None);
                };
                if !unnest.struct_type_columns.is_empty() || list.depth != 1 {
                    return Ok(None);
                }
                let LogicalPlan::Projection(input) = unnest.input.as_ref() else {
                    return Ok(None);
                };
                let Some(Expr::OuterReferenceColumn(list_field, list_column)) = input.expr.get(*input_index).map(peel_alias) else {
                    return Ok(None);
                };
                let element_type = match list_field.data_type() {
                    DataType::List(field)
                    | DataType::LargeList(field)
                    | DataType::ListView(field)
                    | DataType::LargeListView(field)
                    | DataType::FixedSizeList(field, _) => Arc::clone(field),
                    _ => return Ok(None),
                };

                let lambda_name = "__timefusion_unnest_item";
                let lambda_var =
                    Expr::LambdaVariable(LambdaVariable::new(lambda_name.into(), Some(Arc::new(element_type.as_ref().clone().with_name(lambda_name)))));
                let mut compatible = true;
                let predicate = predicate
                    .transform_up(|expr| match expr {
                        Expr::Column(column) if column.name == element_name => Ok(Transformed::yes(lambda_var.clone())),
                        Expr::Column(_) | Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => {
                            compatible = false;
                            Ok(Transformed::no(expr))
                        }
                        Expr::OuterReferenceColumn(_, column) => Ok(Transformed::yes(Expr::Column(column))),
                        other => Ok(Transformed::no(other)),
                    })?
                    .data;
                if !compatible {
                    return Ok(None);
                }

                let any_match = datafusion::functions_nested::expr_fn::array_any_match(
                    Expr::Column(list_column.clone()),
                    datafusion::logical_expr::lambda([lambda_name], predicate),
                );
                // EXISTS is never NULL: unknown predicate results are skipped,
                // and a NULL list produces no rows.
                let exists = Expr::ScalarFunction(ScalarFunction::new_udf(datafusion::functions::core::coalesce(), vec![any_match, lit(false)]));
                return Ok(Some(exists));
            }
            _ => return Ok(None),
        };
    }
}

fn peel_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => peel_alias(&alias.expr),
        other => other,
    }
}

fn is_unnest_passthrough(expr: &Expr) -> bool {
    matches!(peel_alias(expr), Expr::Column(_) | Expr::OuterReferenceColumn(_, _))
}

/// Strips `LIMIT n` from the top of an EXISTS subquery; a row cap cannot change
/// whether *some* row exists, and DataFusion will not decorrelate a scalar
/// subquery containing a Limit. A non-zero `OFFSET` is NOT stripped — dropping
/// it would change the answer. Returns `None` for `LIMIT 0`.
fn peel_row_caps(plan: LogicalPlan) -> Option<LogicalPlan> {
    match plan {
        // A non-zero OFFSET is not peelable, so it falls through to `other`.
        LogicalPlan::Limit(limit) if limit.skip.as_deref().is_none_or(|skip| literal_count(skip) == Some(0)) => {
            if limit.fetch.as_deref().and_then(literal_count) == Some(0) {
                return None; // LIMIT 0 can never produce a row
            }
            peel_row_caps(Arc::unwrap_or_clone(limit.input))
        }
        other => Some(other),
    }
}

fn literal_count(expr: &Expr) -> Option<i64> {
    let Expr::Literal(value, ..) = expr else { return None };
    match value.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(count) => count,
        _ => None,
    }
}

#[cfg(test)]
mod exists_in_projection_tests {
    use datafusion::{execution::session_state::SessionStateBuilder, prelude::SessionContext};

    use super::*;

    async fn ctx() -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rule(Arc::new(ExistsInProjection))
            .with_analyzer_rule(Arc::new(datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.sql("CREATE TABLE outer_t(id INT) AS VALUES (1), (2)").await.unwrap().collect().await.unwrap();
        ctx.sql("CREATE TABLE inner_t(fk INT) AS VALUES (1)").await.unwrap().collect().await.unwrap();
        ctx.sql("CREATE TABLE outer_e(id INT, hashes VARCHAR[]) AS VALUES (1, ARRAY['needle', 'other']), (2, ARRAY['other']), (3, ARRAY[]), (4, NULL), (5, ARRAY[NULL, 'other'])")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        ctx
    }

    #[test_case::test_case("SELECT id, EXISTS (SELECT 1 FROM inner_t WHERE fk = outer_t.id LIMIT 1) AS present FROM outer_t ORDER BY id"
        => Ok(vec![true, false]) ; "correlated exists in a projection plans and evaluates: id=1 has a match, id=2 does not")]
    #[test_case::test_case("SELECT id, NOT EXISTS (SELECT 1 FROM inner_t WHERE fk = outer_t.id) AS absent FROM outer_t ORDER BY id"
        => Ok(vec![false, true]) ; "negated exists inverts: id=1 matches so absent=false; id=2 absent=true")]
    // `LIMIT 1 OFFSET 5` asks whether at least SIX rows exist: never peel an offset.
    #[test_case::test_case("SELECT id, EXISTS (SELECT 1 FROM inner_t WHERE fk = outer_t.id LIMIT 1 OFFSET 5) AS present FROM outer_t"
        => matches Err(_) ; "offset is not peeled and is never answered wrongly: an offset EXISTS must error rather than return a wrong answer")]
    #[test_case::test_case("SELECT id, EXISTS (SELECT 1 FROM inner_t WHERE fk = outer_t.id LIMIT 0) AS present FROM outer_t"
        => Ok(vec![false, false]) ; "limit zero folds to false")]
    #[test_case::test_case("SELECT id, EXISTS (SELECT 1 FROM unnest(e.hashes) AS h(value) WHERE value = 'needle') AS present FROM outer_e e ORDER BY id"
        => Ok(vec![true, false, false, false, false]) ; "correlated unnest predicate treats null list and unknown element predicates as no match")]
    #[test_case::test_case("SELECT id, EXISTS (SELECT 1 FROM unnest(e.hashes) AS h(value)) AS present FROM outer_e e ORDER BY id"
        => Ok(vec![true, true, false, false, true]) ; "correlated unnest without a predicate detects any row including a null element")]
    #[test_case::test_case("SELECT id, NOT EXISTS (SELECT 1 FROM unnest(e.hashes) AS h(value) WHERE value = 'needle') AS absent FROM outer_e e ORDER BY id"
        => Ok(vec![false, true, true, true, true]) ; "negated correlated unnest inverts the non-null exists result")]
    #[tokio::test]
    async fn exists_in_a_projection(sql: &str) -> std::result::Result<Vec<bool>, String> {
        let batches = ctx().await.sql(sql).await.expect("logical planning must succeed").collect().await.map_err(|e| e.to_string())?;
        Ok(batches.iter().flat_map(|batch| datafusion::arrow::array::AsArray::as_boolean(batch.column(1)).values().iter().collect::<Vec<_>>()).collect())
    }

    #[tokio::test]
    async fn cross_join_unnest_of_a_left_column_expands_each_outer_row() {
        let batches = ctx()
            .await
            .sql(
                "WITH sp AS (SELECT id, hashes FROM outer_e)
                 SELECT e.id, h.value
                 FROM sp e CROSS JOIN UNNEST(e.hashes) AS h(value)
                 ORDER BY e.id, h.value NULLS FIRST",
            )
            .await
            .expect("logical planning must succeed")
            .collect()
            .await
            .expect("physical planning and execution must succeed");
        assert_eq!(
            datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string(),
            "+----+--------+\n\
             | id | value  |\n\
             +----+--------+\n\
             | 1  | needle |\n\
             | 1  | other  |\n\
             | 2  | other  |\n\
             | 5  |        |\n\
             | 5  | other  |\n\
             +----+--------+"
        );
    }
}

// Expand `qualifier.*` inside scalar function arguments into the explicit column
// list, as Postgres does. Must run before `TypeCoercion`, which rejects a typeless
// wildcard. Only `ScalarFunction` args and only QUALIFIED wildcards: bare `f(*)`
// has different semantics (`count(*)`) and is left alone.

use datafusion::common::plan_datafusion_err;

#[derive(Debug, Default)]
pub struct WildcardFnArgExpander;

impl AnalyzerRule for WildcardFnArgExpander {
    fn name(&self) -> &str {
        "wildcard_fn_arg_expander"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(expand_in_plan).map(|t| t.data)
    }
}

fn expand_in_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    // The wildcard's qualifier must resolve against one of the direct inputs.
    let input_schemas: Vec<_> = plan.inputs().iter().map(|i| i.schema().clone()).collect();
    if input_schemas.is_empty() {
        return Ok(Transformed::no(plan));
    }
    // No recompute_schema() needed: expanding a variadic call's args does not
    // change the projection's output type.
    plan.map_expressions(|expr| expr.transform_up(|e| expand_in_expr(e, &input_schemas)))
}

#[allow(deprecated)] // Expr::Wildcard is still the variant the SQL planner emits
fn expand_in_expr(expr: Expr, input_schemas: &[Arc<DFSchema>]) -> Result<Transformed<Expr>> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
        return Ok(Transformed::no(expr));
    };
    if !args.iter().any(|a| matches!(a, Expr::Wildcard { qualifier: Some(_), .. })) {
        return Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args })));
    }
    let args = args
        .into_iter()
        .map(|arg| match arg {
            Expr::Wildcard { qualifier: Some(q), .. } => expand_qualifier(&q, input_schemas),
            other => Ok(vec![other]),
        })
        .collect::<Result<Vec<_>>>()?
        .concat();
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction { func, args })))
}

/// Columns of the first input schema owning `qualifier`, in declared order. SQL forbids
/// duplicate qualifier names in one scope, so first-match-wins is unambiguous.
fn expand_qualifier(qualifier: &TableReference, input_schemas: &[Arc<DFSchema>]) -> Result<Vec<Expr>> {
    input_schemas
        .iter()
        .map(|schema| {
            schema
                .fields_indices_with_qualified(qualifier)
                .into_iter()
                .map(|idx| {
                    let (q, f) = schema.qualified_field(idx);
                    Expr::Column(Column::new(q.cloned(), f.name()))
                })
                .collect::<Vec<_>>()
        })
        .find(|cols| !cols.is_empty())
        .ok_or_else(|| plan_datafusion_err!("Unknown qualifier in function argument: {qualifier}"))
}

#[cfg(test)]
mod wildcard_fn_arg_expander_tests {
    use datafusion::{arrow::array::StringViewArray, execution::session_state::SessionStateBuilder, prelude::SessionContext};

    use super::*;

    fn ctx_with_rule() -> SessionContext {
        // WildcardFnArgExpander must come before TypeCoercion.
        let rules: Vec<Arc<dyn datafusion::optimizer::AnalyzerRule + Send + Sync>> = vec![
            Arc::new(datafusion::optimizer::analyzer::resolve_grouping_function::ResolveGroupingFunction::new()),
            Arc::new(WildcardFnArgExpander),
            Arc::new(datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new()),
        ];
        let state = SessionStateBuilder::new().with_default_features().with_analyzer_rules(rules).build();
        let mut ctx = SessionContext::new_with_state(state);
        crate::read::functions::register_custom_functions(&mut ctx).unwrap();
        ctx
    }

    /// First row of the single output column.
    async fn first_json(sql: &str) -> String {
        let batches = ctx_with_rule().sql(sql).await.expect("plan ok").collect().await.expect("exec ok");
        batches[0].column(0).as_any().downcast_ref::<StringViewArray>().expect("StringViewArray").value(0).to_string()
    }

    #[test_case::test_case("SELECT jsonb_build_array(sub.*) FROM (SELECT 1 AS a, 'x' AS b, true AS c) sub"
        => r#"[1,"x",true]"#.to_string() ; "qualified wildcard expands in declared column order")]
    #[test_case::test_case("SELECT jsonb_build_array(a.*, b.*) FROM (SELECT 1 AS x, 2 AS y) a CROSS JOIN (SELECT 'p' AS p, 'q' AS q) b"
        => r#"[1,2,"p","q"]"#.to_string() ; "multiple qualifiers in one call concatenate in argument order")]
    #[test_case::test_case("SELECT jsonb_build_array(0, sub.*, 99) FROM (SELECT 1 AS a, 2 AS b) sub"
        => "[0,1,2,99]".to_string() ; "mixes wildcard with other args, positions preserved")]
    #[test_case::test_case("SELECT jsonb_build_array(jsonb_build_array(sub.*)) FROM (SELECT 1 AS a, 2 AS b) sub"
        => "[[1,2]]".to_string() ; "nested function calls expand inside out")]
    #[tokio::test]
    async fn expands_wildcard_fn_args(sql: &str) -> String {
        first_json(sql).await
    }

    /// An out-of-scope qualifier is caught by DataFusion's planner before this
    /// rule runs; the rule's own "Unknown qualifier" error is defensive.
    #[tokio::test]
    async fn unknown_qualifier_errors_clearly() {
        let ctx = ctx_with_rule();
        let err = ctx.sql("SELECT jsonb_build_array(sub.*) FROM (SELECT 1 AS a) other").await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Invalid qualifier sub"), "msg: {msg}");
    }
}

// Defer expensive scalar projections past TopK (Sort with fetch), so they are
// evaluated only on the surviving `fetch` rows:
// `Sort(fetch) → Projection(expensive)` becomes
// `Projection(expensive, rebuilt) → Sort(fetch, exprs inlined) → Projection(raw cols)`.
// Must be registered AFTER DataFusion's defaults, so `push_down_limit` has
// already folded LIMIT into `Sort.fetch`.

use std::collections::BTreeSet;

use datafusion::{
    logical_expr::{Sort, SortExpr},
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule, common_subexpr_eliminate::CommonSubexprEliminate},
};

#[derive(Debug)]
pub struct FilterSafeCse;

impl OptimizerRule for FilterSafeCse {
    fn name(&self) -> &str {
        "filter_safe_cse"
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let filtered_computation = |expr: &Expr| {
            let expr = match expr {
                Expr::Alias(a) => a.expr.as_ref(),
                other => other,
            };
            matches!(expr, Expr::AggregateFunction(a) if a.params.filter.is_some() && a.params.args.iter().any(|arg| !is_trivial(arg)))
        };
        // CSE can lift shared aggregate inputs ahead of their FILTER predicates.
        if plan.exists(|node| Ok(matches!(node, LogicalPlan::Aggregate(a) if a.aggr_expr.iter().filter(|e| filtered_computation(e)).count() > 1)))? {
            Ok(Transformed::no(plan))
        } else {
            CommonSubexprEliminate::new().rewrite(plan, config)
        }
    }
}

#[derive(Debug, Default)]
pub struct DeferExpensiveProjection;

/// Columns, literals, and aliases thereof cost nothing per-row; everything
/// else (function calls, casts, IS NULL, arithmetic) is worth deferring.
fn is_trivial(e: &Expr) -> bool {
    match e {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::Alias(a) => is_trivial(&a.expr),
        _ => false,
    }
}

impl OptimizerRule for DeferExpensiveProjection {
    fn name(&self) -> &str {
        "defer_expensive_projection"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let rewritten = defer(&plan)?;
        Ok(rewritten.map_or_else(|| Transformed::no(plan), Transformed::yes))
    }
}

/// `None` when the plan is not a `Sort(fetch)` over a projection worth deferring.
fn defer(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Sort(sort) = plan else { return Ok(None) };
    let (LogicalPlan::Projection(proj), Some(_)) = (sort.input.as_ref(), sort.fetch) else { return Ok(None) };
    if proj.expr.iter().all(is_trivial) {
        return Ok(None);
    }

    let outputs = || proj.schema.iter().zip(proj.expr.iter()).map(|((q, f), e)| (q.cloned(), f.name(), e.clone().unalias()));
    let out_map: HashMap<Column, Expr> = outputs().map(|(q, name, e)| (Column::new(q, name), e)).collect();

    let new_sort_exprs = sort
        .expr
        .iter()
        .map(|se| {
            let expr = se
                .expr
                .clone()
                .transform_up(|e| {
                    Ok(match &e {
                        Expr::Column(c) => match out_map.get(c) {
                            Some(rep) => Transformed::yes(rep.clone()),
                            None => Transformed::no(e),
                        },
                        _ => Transformed::no(e),
                    })
                })?
                .data;
            Ok(SortExpr { expr, asc: se.asc, nulls_first: se.nulls_first })
        })
        .collect::<Result<Vec<_>>>()?;

    // Ordered set, so the rewritten plan is deterministic (`column_refs` is not).
    let needed: BTreeSet<&Column> = proj.expr.iter().chain(new_sort_exprs.iter().map(|se| &se.expr)).flat_map(|e| e.column_refs()).collect();
    if needed.is_empty() {
        return Ok(None);
    }

    let min_proj = Projection::try_new(needed.into_iter().cloned().map(Expr::Column).collect(), Arc::clone(&proj.input))?;
    let new_sort = LogicalPlan::Sort(Sort { expr: new_sort_exprs, input: Arc::new(LogicalPlan::Projection(min_proj)), fetch: sort.fetch });
    // Alias each rebuilt expr to its original (qualifier, name) so the parent
    // plan's column references and the root schema are unchanged.
    let rebuilt = outputs().map(|(q, name, e)| e.alias_qualified(q, name)).collect();
    let hoisted = Projection::try_new_with_schema(rebuilt, Arc::new(new_sort), Arc::clone(&proj.schema))?;
    Ok(Some(LogicalPlan::Projection(hoisted)))
}

#[cfg(test)]
mod defer_expensive_projection_tests {
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema, TimeUnit},
        datasource::MemTable,
        execution::session_state::SessionStateBuilder,
        prelude::SessionContext,
    };

    use super::*;

    async fn plans(sql: &str, with_rule: bool) -> (String, String) {
        let builder = SessionStateBuilder::new().with_default_features();
        let builder = if with_rule { builder.with_optimizer_rule(Arc::new(DeferExpensiveProjection)) } else { builder };
        let ctx = SessionContext::new_with_state(builder.build());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        ]));
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap())).unwrap();
        let df = ctx.sql(sql).await.unwrap();
        let logical = df.clone().into_optimized_plan().unwrap().display_indent().to_string();
        let physical = datafusion::physical_plan::displayable(df.create_physical_plan().await.unwrap().as_ref()).indent(false).to_string();
        (logical, physical)
    }

    const TOPK_SQL: &str = "SELECT concat(id, name) FROM t ORDER BY timestamp DESC LIMIT 5";

    /// True when EVERY `concat` sits above `Sort:` in the optimized logical plan.
    #[test_case::test_case(TOPK_SQL, false => false ; "baseline evaluates concat below Sort, for every row in the window")]
    #[test_case::test_case(TOPK_SQL, true => true ; "defers expensive projection past topk")]
    #[test_case::test_case("SELECT upper(name) AS u, concat(id, name) FROM t ORDER BY u DESC LIMIT 3", true => true ; "inlines expensive sort key")]
    #[test_case::test_case("SELECT concat(id, name) FROM t ORDER BY timestamp DESC", true => false ; "leaves unfetched sort alone")]
    #[tokio::test]
    async fn concat_is_deferred_above_the_sort(sql: &str, with_rule: bool) -> bool {
        let plan = plans(sql, with_rule).await.0;
        let sort = plan.find("Sort:").expect(&plan);
        plan.rfind("concat").expect(&plan) < sort
    }

    /// The deferral must survive physical planning, not just logical.
    #[tokio::test]
    async fn defers_expensive_projection_past_topk() {
        let (after, phys) = plans(TOPK_SQL, true).await;
        assert!(after.contains("fetch=5"), "TopK fetch must survive the rewrite:\n{after}");
        let p_sort = phys.find("SortExec").expect(&phys);
        assert!(phys.find("concat").expect(&phys) < p_sort, "physical plan must keep concat above SortExec:\n{phys}");
        assert!(phys.contains("TopK"), "SortExec must run as TopK:\n{phys}");
    }
}

// Keep `DedupExec` fed by an order-PRESERVING merge, not an order-erasing
// coalesce: it consumes physical run structure (every version of a key arriving
// contiguously), not ordering as a logical property, so a
// `CoalescePartitionsExec` interleaving partitions drops it into unbounded
// `full-set` mode. Runs after EnforceSorting/EnforceDistribution, which may
// discharge the merge when a pushed predicate pins the sort column to a constant.

use datafusion::{common::tree_node::TransformedResult, physical_plan::coalesce_partitions::CoalescePartitionsExec};

use crate::read::DedupExec;

#[derive(Debug)]
pub struct DedupNeedsOrderedInput;

impl PhysicalOptimizerRule for DedupNeedsOrderedInput {
    fn name(&self) -> &str {
        "DedupNeedsOrderedInput"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let merged = downcast::<DedupExec>(node.as_ref())
                // No declared ordering means keep-greatest is dormant; a coalesce is fine.
                .and_then(|dedup| dedup.required_ordering().cloned())
                .and_then(|req| {
                    let child = Arc::clone(node.children()[0]);
                    let coalesce = downcast::<CoalescePartitionsExec>(child.as_ref())?;
                    Some(Arc::new(SortPreservingMergeExec::new(req, Arc::clone(coalesce.children()[0]))) as Arc<dyn ExecutionPlan>)
                });
            swap_child(node, merged)
        })
        .data()
        .and_then(unblock_ordered_legs)
        .and_then(compact_merge_inputs)
    }
}

/// The merge holds one batch per input and charges each for every buffer it
/// references, so an input pinning its sources' buffers is charged for them all.
fn compact_merge_inputs(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let merge = downcast::<DedupExec>(node.as_ref()).filter(|dedup| dedup.required_ordering().is_some()).map(|_| Arc::clone(node.children()[0]));
        let compacted = merge
            .filter(|merge| downcast::<SortPreservingMergeExec>(merge.as_ref()).is_some_and(|m| !m.input().is::<crate::read::CompactBatchesExec>()))
            .map(|merge| {
                let input = Arc::clone(merge.children()[0]);
                datafusion::physical_plan::replace_children_if_necessary(merge, vec![Arc::new(crate::read::CompactBatchesExec(input))])
            })
            .transpose()?;
        swap_child(node, compacted)
    })
    .data()
}

/// Turn a leg's blocking re-sort back into the streaming merge its own data
/// already supports.
///
/// A scan whose file groups each declare the sort ordering loses it to a
/// `CoalescePartitionsExec` (inserted to satisfy a single-partition
/// requirement), which concatenates partitions instead of merging them.
/// `EnforceSorting` then restores the ordering the only way it can from an
/// unordered input: a `SortExec` with no `fetch`, below the `LIMIT`, over the
/// whole scanned window. Measured 2026-09-15 on a three-day log-explorer read:
/// eight already-ordered file groups, coalesced, then fully re-sorted in one
/// partition — the operator that exhausted the query pool.
///
/// DataFusion's own `replace_with_order_preserving_variants` cannot reach this:
/// it does not know that the operators between the sort and the coalesce
/// (`GatedScanExec`, `OrderingProbeExec`, the Delta scan) pass ordering through.
///
/// INERT BY CONSTRUCTION. The coalesce becomes a merge only on its child's OWN
/// declared ordering — never a requirement resolved from above, which a
/// projection could misalign — and the `SortExec` is dropped only once the
/// rebuilt input PROVES it satisfies what the sort provided. Any operator that
/// fails to propagate ordering fails that proof, and the plan is returned
/// unchanged.
fn unblock_ordered_legs(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        // A sort carrying a fetch is already a bounded TopK; it is not the problem.
        // `preserve_partitioning` sorts keep their input's partition count, which a
        // merge would collapse — only the merging kind is interchangeable with one.
        let Some(sort) = downcast::<SortExec>(node.as_ref()).filter(|s| s.fetch().is_none() && !s.preserve_partitioning()) else {
            return Ok(Transformed::no(node));
        };
        let req = sort.expr().clone();
        let rebuilt = Arc::clone(sort.input()).transform_up(|inner| {
            let Some(coalesce) = downcast::<CoalescePartitionsExec>(inner.as_ref()) else {
                return Ok(Transformed::no(inner));
            };
            let source = Arc::clone(coalesce.children()[0]);
            // The child's own ordering, in the child's own schema — no index
            // translation, so nothing to get wrong.
            match source.properties().equivalence_properties().output_ordering() {
                Some(ordering) => Ok(Transformed::yes(Arc::new(SortPreservingMergeExec::new(ordering, source)) as Arc<dyn ExecutionPlan>)),
                None => Ok(Transformed::no(inner)),
            }
        })?;
        if !rebuilt.transformed {
            return Ok(Transformed::no(node));
        }
        // The proof. Only an input that already delivers EVERYTHING the sort
        // delivered may replace it: the ordering, and the sort's single output
        // partition (a repartition between coalesce and sort would widen it).
        // Anything less and we keep the sort we understand.
        let props = rebuilt.data.properties();
        match props.output_partitioning().partition_count() == 1 && props.equivalence_properties().ordering_satisfy(req.iter().cloned())? {
            true => Ok(Transformed::yes(rebuilt.data)),
            false => Ok(Transformed::no(node)),
        }
    })
    .data()
}

#[cfg(test)]
mod dedup_needs_ordered_input_tests {
    use super::*;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::{
        arrow::{
            array::{Int64Array, RecordBatch},
            datatypes::{DataType, Field, Schema},
        },
        datasource::{memory::MemorySourceConfig, source::DataSourceExec},
        physical_expr::{LexOrdering, PhysicalSortExpr, expressions::Column as PhysColumn},
    };

    fn ts_ordering() -> LexOrdering {
        LexOrdering::new(vec![PhysicalSortExpr::new(Arc::new(PhysColumn::new("ts", 0)), SortOptions { descending: true, nulls_first: false })]).unwrap()
    }

    /// Two ordered partitions, so a coalesce over them is legal but interleaves.
    fn ordered_source() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false), Field::new("id", DataType::Int64, false)]));
        let batch = |a: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![a])), Arc::new(Int64Array::from(vec![a]))]).unwrap();
        let cfg = MemorySourceConfig::try_new(&[vec![batch(2)], vec![batch(1)]], schema, None).unwrap().try_with_sort_information(vec![ts_ordering()]).unwrap();
        Arc::new(DataSourceExec::new(Arc::new(cfg)))
    }

    fn dedup_over(child: Arc<dyn ExecutionPlan>, requiring: Option<LexOrdering>) -> Arc<dyn ExecutionPlan> {
        Arc::new(DedupExec::with_tiebreak(child, vec!["ts".into(), "id".into()], None, None).unwrap().requiring(requiring))
    }

    /// Leading alphanumeric run of the child's Debug — the exec's type name.
    fn child_name(plan: &Arc<dyn ExecutionPlan>) -> String {
        format!("{:?}", plan.children()[0]).split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default().to_string()
    }

    #[test_case::test_case(true, true => "SortPreservingMergeExec" ; "restores the merge a constant sort column let the planner discharge")]
    #[test_case::test_case(true, false => "CoalescePartitionsExec" ; "leaves an ordering agnostic dedup alone")]
    #[test_case::test_case(false, true => "SortPreservingMergeExec" ; "leaves an already merged dedup alone")]
    fn rewrites_dedup_input(coalesced: bool, requires_order: bool) -> String {
        let child: Arc<dyn ExecutionPlan> = if coalesced {
            Arc::new(CoalescePartitionsExec::new(ordered_source()))
        } else {
            Arc::new(SortPreservingMergeExec::new(ts_ordering(), ordered_source()))
        };
        let plan = dedup_over(child, requires_order.then(ts_ordering));
        assert_eq!(child_name(&plan), if coalesced { "CoalescePartitionsExec" } else { "SortPreservingMergeExec" }, "precondition");

        child_name(&DedupNeedsOrderedInput.optimize(plan, &ConfigOptions::default()).unwrap())
    }

    /// Every `SortExec` anywhere in the tree.
    fn count_sorts(plan: &Arc<dyn ExecutionPlan>) -> usize {
        usize::from(downcast::<SortExec>(plan.as_ref()).is_some()) + plan.children().into_iter().map(count_sorts).sum::<usize>()
    }

    fn has_spm(plan: &Arc<dyn ExecutionPlan>) -> bool {
        downcast::<SortPreservingMergeExec>(plan.as_ref()).is_some() || plan.children().into_iter().any(has_spm)
    }

    /// The shape prod actually plans (2026-09-15 log explorer): the coalesce is
    /// buried under passthrough operators, so it is NOT the dedup's direct child
    /// and the original rule cannot see it. `EnforceSorting` has already put a
    /// fetch-less `SortExec` on top to rebuild the ordering the coalesce erased.
    ///
    /// `ordered` is whether the scan declares its per-partition ordering — the
    /// only thing that makes the rewrite provable. Without it the plan must come
    /// back byte-identical, sort and all.
    #[test_case::test_case(true, 0, true ; "ordered source: the blocking sort goes, a streaming merge replaces it")]
    #[test_case::test_case(false, 1, false ; "undeclared ordering: nothing is provable, so nothing changes")]
    fn unblocks_a_buried_coalesce(ordered: bool, want_sorts: usize, want_spm: bool) {
        let source: Arc<dyn ExecutionPlan> = match ordered {
            true => ordered_source(),
            // Same data, same partitioning — only the declaration withheld.
            false => {
                let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false), Field::new("id", DataType::Int64, false)]));
                let batch =
                    |a: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![a])), Arc::new(Int64Array::from(vec![a]))]).unwrap();
                Arc::new(DataSourceExec::new(Arc::new(MemorySourceConfig::try_new(&[vec![batch(2)], vec![batch(1)]], schema, None).unwrap())))
            }
        };
        // scan -> coalesce -> passthrough -> SortExec(no fetch) -> dedup
        let coalesced = Arc::new(CoalescePartitionsExec::new(source)) as Arc<dyn ExecutionPlan>;
        let passthrough =
            Arc::new(datafusion::physical_plan::filter::FilterExec::try_new(datafusion::physical_expr::expressions::lit(true), coalesced).unwrap());
        let sorted = Arc::new(SortExec::new(ts_ordering(), passthrough)) as Arc<dyn ExecutionPlan>;
        let plan = dedup_over(sorted, Some(ts_ordering()));
        assert_eq!(count_sorts(&plan), 1, "precondition: the blocking sort is there to begin with");

        let out = DedupNeedsOrderedInput.optimize(plan, &ConfigOptions::default()).unwrap();
        assert_eq!(count_sorts(&out), want_sorts);
        assert_eq!(has_spm(&out), want_spm);
    }

    /// A sort that already carries a fetch is a bounded TopK and costs nothing to
    /// leave alone — the rule must not touch it even over a rewritable coalesce.
    #[test]
    fn a_fetching_sort_is_left_alone() {
        let coalesced = Arc::new(CoalescePartitionsExec::new(ordered_source())) as Arc<dyn ExecutionPlan>;
        let sorted = Arc::new(SortExec::new(ts_ordering(), coalesced).with_fetch(Some(10))) as Arc<dyn ExecutionPlan>;
        let out = DedupNeedsOrderedInput.optimize(dedup_over(sorted, Some(ts_ordering())), &ConfigOptions::default()).unwrap();
        assert_eq!(count_sorts(&out), 1, "a TopK must survive the rewrite");
    }

    /// A sparse filter keeps every source batch's `List(Utf8View)` buffers alive
    /// in its coalesced output, and the merge is charged for all of them: here
    /// ~25 MB for 100 rows of ~250 B each.
    #[tokio::test]
    async fn a_merge_input_is_charged_only_the_rows_it_holds() {
        use datafusion::{
            arrow::array::{ListBuilder, StringViewBuilder},
            common::{ScalarValue, utils::memory::get_record_batch_memory_size},
            logical_expr::Operator,
            physical_expr::expressions::{BinaryExpr, Literal, binary},
            physical_plan::filter::FilterExec,
        };
        let item = Arc::new(Field::new("item", DataType::Utf8View, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::List(item), true),
        ]));
        let batch = |b: i64| {
            let mut summary = ListBuilder::new(StringViewBuilder::new());
            (0..1000).for_each(|i| summary.append_value([Some(format!("{b}-{i}-{}", "y".repeat(240)))]));
            let ts = Arc::new(Int64Array::from_iter_values((0..1000).map(|i| -(b * 1000 + i))));
            RecordBatch::try_new(schema.clone(), vec![ts, Arc::new(Int64Array::from_iter_values(0..1000)), Arc::new(summary.finish())]).unwrap()
        };
        let partitions: Vec<Vec<RecordBatch>> = (0..2).map(|p| (0..100).map(|b| batch(p * 100 + b)).collect()).collect();
        let source = Arc::new(DataSourceExec::new(Arc::new(MemorySourceConfig::try_new(&partitions, Arc::clone(&schema), None).unwrap())));
        let id_mod = Arc::new(BinaryExpr::new(Arc::new(PhysColumn::new("id", 1)), Operator::Modulo, Arc::new(Literal::new(ScalarValue::Int64(Some(1000))))));
        let one_row_per_batch = binary(id_mod, Operator::Eq, Arc::new(Literal::new(ScalarValue::Int64(Some(7)))), &schema).unwrap();
        let filtered = Arc::new(FilterExec::try_new(one_row_per_batch, source).unwrap());
        let plan = dedup_over(Arc::new(SortPreservingMergeExec::new(ts_ordering(), filtered)), Some(ts_ordering()));

        let out = DedupNeedsOrderedInput.optimize(plan, &ConfigOptions::default()).unwrap();
        let merge_input = Arc::clone(out.children()[0].children()[0]);
        let batches =
            datafusion::physical_plan::common::collect(merge_input.execute(0, Arc::new(datafusion::execution::TaskContext::default())).unwrap()).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 100, "one row per source batch");
        let charged: usize = batches.iter().map(get_record_batch_memory_size).sum();
        assert!(charged < 1 << 20, "100 rows of ~250 B charged {charged} B");
    }
}

/// Hides the declared input ordering from an `AggregateExec` fed through a
/// `DedupExec`: Parquet files can advertise sorted row groups without being
/// sorted ACROSS row-group boundaries, so closing groups early would undercount.
/// Scans and LIMITs are left alone.
#[derive(Debug)]
pub struct AggregateInputOrdering;

#[derive(Debug)]
struct UnorderedAggregateInput {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl UnorderedAggregateInput {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let mut properties = input.properties().as_ref().clone();
        properties.eq_properties.clear_orderings();
        Self { input, properties: Arc::new(properties) }
    }
}

impl datafusion::physical_plan::DisplayAs for UnorderedAggregateInput {
    fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "UnorderedAggregateInput")
    }
}

impl ExecutionPlan for UnorderedAggregateInput {
    no_physical_exprs!();
    fn name(&self) -> &'static str {
        "UnorderedAggregateInput"
    }
    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] =
            children.try_into().map_err(|_| datafusion::common::DataFusionError::Internal("UnorderedAggregateInput requires one child".into()))?;
        Ok(Arc::new(Self::new(input)))
    }
    fn execute(&self, partition: usize, context: Arc<datafusion::execution::TaskContext>) -> Result<datafusion::physical_plan::SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

impl PhysicalOptimizerRule for AggregateInputOrdering {
    fn name(&self) -> &str {
        "AggregateInputOrdering"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        fn relies_on_storage_order(plan: &Arc<dyn ExecutionPlan>) -> bool {
            if downcast::<SortExec>(plan.as_ref()).is_some() || downcast::<UnorderedAggregateInput>(plan.as_ref()).is_some() {
                return false;
            }
            downcast::<DedupExec>(plan.as_ref()).is_some() || plan.children().into_iter().any(relies_on_storage_order)
        }
        plan.transform_up(|node| {
            let unordered = downcast::<datafusion::physical_plan::aggregates::AggregateExec>(node.as_ref())
                .map(|_| Arc::clone(node.children()[0]))
                .filter(relies_on_storage_order)
                .map(|input| Arc::new(UnorderedAggregateInput::new(input)) as Arc<dyn ExecutionPlan>);
            swap_child(node, unordered)
        })
        .data()
    }
}

#[cfg(test)]
mod aggregate_input_ordering_tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::{Int64Array, TimestampMicrosecondArray},
            datatypes::{DataType, Field, TimeUnit},
            record_batch::RecordBatch,
        },
        datasource::{MemTable, source::DataSourceExec},
        physical_plan::collect,
        prelude::{SessionConfig, SessionContext},
    };

    /// A repeated bucket arrives after an older one: each bucket must be emitted
    /// once with its full count, never closed early on untrusted storage order.
    #[test_case::test_case(vec![vec![2, 1, 2, 0]] => vec![1_i64, 1, 2] ; "repeat after an older row inside one batch")]
    #[test_case::test_case(vec![vec![2, 1], vec![2, 0]] => vec![1_i64, 1, 2] ; "repeat arrives in a later batch")]
    #[tokio::test]
    async fn aggregate_does_not_close_groups_on_untrusted_storage_order(batches: Vec<Vec<i64>>) -> Vec<i64> {
        let mut ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        crate::read::functions::register_custom_functions(&mut ctx).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false)]));
        let batches = batches
            .into_iter()
            .map(|values| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(TimestampMicrosecondArray::from(values.into_iter().map(|v| v * 1_000_000).collect::<Vec<_>>()).with_timezone("UTC"))],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        ctx.register_table("events", Arc::new(MemTable::try_new(schema, vec![batches]).unwrap().with_sort_order(vec![vec![col("ts").sort(false, false)]])))
            .unwrap();
        let df = ctx.sql("SELECT time_bucket('1 second', ts) AS bucket, count(*) AS n FROM events GROUP BY 1 ORDER BY 1 DESC").await.unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        let plan = plan
            .transform_up(|node| {
                if downcast::<DataSourceExec>(node.as_ref()).is_some() {
                    return Ok(Transformed::yes(Arc::new(DedupExec::new(node, vec!["ts".into()], None)?) as Arc<dyn ExecutionPlan>));
                }
                Ok(Transformed::no(node))
            })
            .data()
            .unwrap();
        let plan = AggregateInputOrdering.optimize(plan, ctx.state().config_options()).unwrap();
        let rows = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut counts = rows.iter().flat_map(|batch| batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect::<Vec<_>>();
        counts.sort();
        counts
    }
}
