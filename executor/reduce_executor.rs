/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{borrow::Cow, collections::HashMap, sync::Arc};

use answer::{Thing, variable_value::VariableValue};
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use compiler::{
    VariablePosition,
    annotation::expression::instructions::ExpressionEvaluationError,
    executable::reduce::{ReduceInstruction, ReduceRowsExecutable},
};
use encoding::value::{
    decimal_value::{Decimal, DecimalSum},
    timezone::TimeZone,
    value::Value,
};
use paste::paste;
use resource::profile::StorageCounters;
use storage::snapshot::ReadableSnapshot;

use crate::{
    Provenance,
    batch::Batch,
    error::ReadExecutionError,
    pipeline::{PipelineExecutionError, stage::ExecutionContext},
    row::MaybeOwnedRow,
};

#[derive(Debug)]
pub(crate) struct GroupedReducer {
    rows_executable: Arc<ReduceRowsExecutable>, // for accessing input group positions
    grouped_reductions: HashMap<Vec<VariableValue<'static>>, Vec<ReducerExecutor>>,
    reused_group: Vec<VariableValue<'static>>,
    // Clone for efficient instantiation of reducers for a new group
    uninitialised_reducer_executors: Vec<ReducerExecutor>,
}

impl GroupedReducer {
    pub(crate) fn new(executable: Arc<ReduceRowsExecutable>) -> Self {
        let reducers: Vec<ReducerExecutor> = executable.reductions.iter().map(ReducerExecutor::build).collect();
        let reused_group = Vec::with_capacity(executable.input_group_positions.len());
        let mut grouped_reductions = HashMap::new();
        // Empty result sets behave different for an empty grouping
        if executable.input_group_positions.is_empty() {
            grouped_reductions.insert(Vec::new(), reducers.clone());
        }
        Self {
            rows_executable: executable,
            grouped_reductions,
            reused_group,
            uninitialised_reducer_executors: reducers,
        }
    }

    pub(crate) fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: &StorageCounters,
    ) -> Result<(), Box<PipelineExecutionError>> {
        self.reused_group.clear();
        for &pos in &self.rows_executable.input_group_positions {
            self.reused_group.push(row.get(pos).to_owned());
        }
        if !self.grouped_reductions.contains_key(&self.reused_group) {
            self.grouped_reductions.insert(self.reused_group.clone(), self.uninitialised_reducer_executors.clone());
        }
        let reducers = self.grouped_reductions.get_mut(&self.reused_group).unwrap();
        for reducer in reducers {
            reducer.accept(row, context, storage_counters);
        }
        Ok(())
    }

    pub(crate) fn finalise(self) -> Result<Batch, ReadExecutionError> {
        let Self {
            rows_executable: executable,
            uninitialised_reducer_executors: sample_reducers,
            grouped_reductions,
            ..
        } = self;
        let mut batch = Batch::new(
            (executable.input_group_positions.len() + sample_reducers.len()) as u32,
            grouped_reductions.len(),
        );
        for (group, reducers) in grouped_reductions.into_iter() {
            let reduced = reducers
                .into_iter()
                .map(|reducer| Ok(reducer.finalise()?.unwrap_or(VariableValue::None)))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|typedb_source| ReadExecutionError::ExpressionEvaluate { typedb_source })?;
            batch.append(|mut row| {
                group
                    .into_iter()
                    .chain(reduced)
                    .enumerate()
                    .for_each(|(index, value)| row.set(VariablePosition::new(index as u32), value));
                // Reducers combine many rows. provenance is pointless
                row.set_multiplicity(1);
                row.set_provenance(Provenance::INITIAL)
            });
        }
        Ok(batch)
    }
}

trait ReducerAPI {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    );

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError>;
}

fn extract_value<Snapshot: ReadableSnapshot>(
    row: &MaybeOwnedRow<'_>,
    position: VariablePosition,
    context: &ExecutionContext<Snapshot>,
    storage_counters: StorageCounters,
) -> Option<Value<'static>> {
    match row.get(position) {
        VariableValue::None => None,
        VariableValue::Value(value) => Some(value.clone().into_owned()),
        VariableValue::Thing(Thing::Attribute(attribute)) => {
            // As long as these are trivial, it's safe to unwrap
            let snapshot: &Snapshot = &context.snapshot;
            let value = attribute.get_value(snapshot, &context.thing_manager, storage_counters).unwrap();
            Some(value.clone().into_owned())
        }
        _ => unreachable!(),
    }
}

macro_rules! reducer_executor {
    ($count:ident, $($variant:ident),* $(,)?) => {
        paste! {
            #[derive(Debug, Clone)]
            enum ReducerExecutor {
                $count([<$count Executor>]),
                $($variant([<$variant Executor>])),*
            }

            impl ReducerExecutor {
                fn accept<Snapshot: ReadableSnapshot>(
                    &mut self,
                    row: &MaybeOwnedRow<'_>,
                    context: &ExecutionContext<Snapshot>,
                    storage_counters: &StorageCounters,
                ) {
                    match self {
                        Self::$count(reducer) => reducer.accept(row, context, storage_counters.clone()),
                        $(Self::$variant(reducer) => reducer.accept(row, context, storage_counters.clone())),*
                    }
                }

                fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
                    match self {
                        Self::$count(reducer) => reducer.finalise(),
                        $(Self::$variant(reducer) => reducer.finalise()),*
                    }
                }
            }

            impl ReducerExecutor {
                fn build(reduce_ir: &ReduceInstruction<VariablePosition>) -> Self {
                    match *reduce_ir {
                        ReduceInstruction::$count => ReducerExecutor::$count([<$count Executor>]::new()),
                        $(ReduceInstruction::$variant(pos) => Self::$variant([<$variant Executor>]::new(pos))),*
                    }
                }
            }
        }
    };
}

reducer_executor! {
    Count,
    CountVar,
    SumInteger, MaxInteger, MinInteger, MeanInteger, MedianInteger, StdInteger,
    SumDouble, MaxDouble, MinDouble, MeanDouble, MedianDouble, StdDouble,
    SumDecimal, MaxDecimal, MinDecimal, MeanDecimal, MedianDecimal, StdDecimal,
    MaxString, MinString,
    MaxDate, MinDate,
    MaxDateTime, MinDateTime,
    MaxDateTimeTZ, MinDateTimeTZ,
}

#[derive(Debug, Clone)]
struct CountExecutor {
    count: u64,
}

impl CountExecutor {
    fn new() -> Self {
        Self { count: 0 }
    }
}

impl ReducerAPI for CountExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        _: &ExecutionContext<Snapshot>,
        _: StorageCounters,
    ) {
        self.count += row.multiplicity();
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(Some(VariableValue::Value(Value::Integer(self.count as i64))))
    }
}

#[derive(Debug, Clone)]
struct CountVarExecutor {
    count: u64,
    target: VariablePosition,
}
impl CountVarExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { count: 0, target }
    }
}

impl ReducerAPI for CountVarExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        _: &ExecutionContext<Snapshot>,
        _: StorageCounters,
    ) {
        if &VariableValue::None != row.get(self.target) {
            self.count += row.multiplicity();
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(Some(VariableValue::Value(Value::Integer(self.count as i64))))
    }
}

macro_rules! sum_reducer_executors {
    ($($ty:ident($sum:ty) $add:expr, $finish:expr);* $(;)?) => {$(
        paste! {
            #[derive(Debug, Clone)]
            struct [< Sum $ty Executor >] {
                sum: $sum,
                target: VariablePosition,
            }

            impl [< Sum $ty Executor >] {
                fn new(target: VariablePosition) -> Self {
                    Self { sum: <$sum>::default(), target }
                }
            }

            impl ReducerAPI for [< Sum $ty Executor >] {
                fn accept<Snapshot: ReadableSnapshot>(
                    &mut self,
                    row: &MaybeOwnedRow<'_>,
                    context: &ExecutionContext<Snapshot>,
                    storage_counters: StorageCounters,
                ) {
                    if let Some(value) = extract_value(row, self.target, context, storage_counters) {
                        $add(&mut self.sum, value.[< unwrap_ $ty:lower >](), row.multiplicity());
                    }
                }

                fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
                    match $finish(self.sum) {
                        Some(sum) => Ok(Some(VariableValue::Value(Value::$ty(sum)))),
                        None => Err(ExpressionEvaluationError::CheckedOperationFailed { description: "sum" }),
                    }
                }
            }
        }
    )*};
}

// Integers and decimals are summed in a wider type and checked at the end: otherwise the order of the
// rows would decide whether a sum that fits is computed.
sum_reducer_executors! {
    Integer(i128)
        (|sum: &mut i128, value: i64, count: u64| *sum += value as i128 * count as i128),
        (|sum| i64::try_from(sum).ok());
    Double(f64) (|sum: &mut f64, value: f64, count: u64| *sum += value * count as f64), (Some);
    Decimal(DecimalSum) (DecimalSum::add), (DecimalSum::to_decimal);
}

macro_rules! minmax_reducer_executors {
    ($($ty:ident::$lower:ident($repr:ty)),* $(,)?) => {$(
        paste! {
            #[derive(Debug, Clone)]
            struct [< Min $ty Executor >] {
                min: Option<$repr>,
                target: VariablePosition,
            }

            impl [< Min $ty Executor >] {
                fn new(target: VariablePosition) -> Self {
                    Self { min: None, target }
                }
            }

            impl ReducerAPI for [< Min $ty Executor >] {
                fn accept<Snapshot: ReadableSnapshot>(
                    &mut self,
                    row: &MaybeOwnedRow<'_>,
                    context: &ExecutionContext<Snapshot>,
                    storage_counters: StorageCounters,
                ) {
                    if let Some(value) = extract_value(row, self.target, context, storage_counters).map(|v| v.[< unwrap_ $lower >]()) {
                        if let Some(current) = self.min.as_ref() {
                            if value < *current {
                                self.min = Some(value)
                            }
                        } else {
                            self.min = Some(value);
                        }
                    }
                }

                fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
                    Ok(self.min.map(|min| VariableValue::Value(Value::$ty(min))))
                }
            }

            #[derive(Debug, Clone)]
            struct [< Max $ty Executor >] {
                max: Option<$repr>,
                target: VariablePosition,
            }

            impl [< Max $ty Executor >] {
                fn new(target: VariablePosition) -> Self {
                    Self { max: None, target }
                }
            }

            impl ReducerAPI for [< Max $ty Executor >] {
                fn accept<Snapshot: ReadableSnapshot>(
                    &mut self,
                    row: &MaybeOwnedRow<'_>,
                    context: &ExecutionContext<Snapshot>,
                    storage_counters: StorageCounters,
                ) {
                    if let Some(value) = extract_value(row, self.target, context, storage_counters).map(|v| v.[< unwrap_ $lower >]()) {
                        if let Some(current) = self.max.as_ref() {
                            if value > *current {
                                self.max = Some(value)
                            }
                        } else {
                            self.max = Some(value);
                        }
                    }
                }

                fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
                    Ok(self.max.map(|max| VariableValue::Value(Value::$ty(max))))
                }
            }
        }
    )*};
}

minmax_reducer_executors! {
    Integer::integer(i64),
    Double::double(f64),
    Decimal::decimal(Decimal),
    Date::date(NaiveDate),
    DateTime::date_time(NaiveDateTime),
    DateTimeTZ::date_time_tz(DateTime<TimeZone>),
}

#[derive(Debug, Clone)]
struct MinStringExecutor {
    min: Option<String>,
    target: VariablePosition,
}

impl MinStringExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { min: None, target }
    }
}

impl ReducerAPI for MinStringExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters).map(|v| v.unwrap_string()) {
            if let Some(current) = self.min.as_ref() {
                if *value < **current {
                    self.min = Some(value.into_owned())
                }
            } else {
                self.min = Some(value.into_owned());
            }
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(self.min.map(|min| VariableValue::Value(Value::String(Cow::Owned(min)))))
    }
}

#[derive(Debug, Clone)]
struct MaxStringExecutor {
    max: Option<String>,
    target: VariablePosition,
}

impl MaxStringExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { max: None, target }
    }
}

impl ReducerAPI for MaxStringExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters).map(|v| v.unwrap_string()) {
            if let Some(current) = self.max.as_ref() {
                if *value > **current {
                    self.max = Some(value.into_owned())
                }
            } else {
                self.max = Some(value.into_owned());
            }
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(self.max.map(|max| VariableValue::Value(Value::String(Cow::Owned(max)))))
    }
}

#[derive(Debug, Clone)]
struct MeanIntegerExecutor {
    sum: i128,
    count: u64,
    target: VariablePosition,
}

impl MeanIntegerExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { sum: 0, count: 0, target }
    }
}

impl ReducerAPI for MeanIntegerExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.sum += value.unwrap_integer() as i128 * row.multiplicity() as i128;
            self.count += row.multiplicity();
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        if self.count > 0 {
            Ok(Some(VariableValue::Value(Value::Double(self.sum as f64 / self.count as f64))))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone)]
struct MeanDoubleExecutor {
    sum: f64,
    count: u64,
    target: VariablePosition,
}

impl MeanDoubleExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { sum: 0.0, count: 0, target }
    }
}

impl ReducerAPI for MeanDoubleExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.sum += value.unwrap_double() * row.multiplicity() as f64;
            self.count += row.multiplicity();
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        if self.count > 0 {
            Ok(Some(VariableValue::Value(Value::Double(self.sum / self.count as f64))))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone)]
struct MeanDecimalExecutor {
    sum: DecimalSum,
    count: u64,
    target: VariablePosition,
}

impl MeanDecimalExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { sum: DecimalSum::default(), count: 0, target }
    }
}

impl ReducerAPI for MeanDecimalExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.sum.add(value.unwrap_decimal(), row.multiplicity());
            self.count += row.multiplicity();
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        if self.count > 0 {
            Ok(Some(VariableValue::Value(Value::Decimal(self.sum.mean(self.count)))))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone)]
struct MedianIntegerExecutor {
    values: Vec<i64>,
    target: VariablePosition,
}

impl MedianIntegerExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { values: Vec::new(), target }
    }
}

impl ReducerAPI for MedianIntegerExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.values.push(value.unwrap_integer())
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        let Self { mut values, .. } = self;
        values.sort();
        let median = if values.is_empty() {
            None
        } else if values.len() % 2 == 0 {
            let pos = values.len() / 2;
            Some((values[pos - 1] as i128 + values[pos] as i128) as f64 / 2.0)
        } else {
            let pos = values.len() / 2;
            Some(values[pos] as f64)
        };
        Ok(median.map(|v| VariableValue::Value(Value::Double(v))))
    }
}

#[derive(Debug, Clone)]
struct MedianDoubleExecutor {
    values: Vec<f64>,
    target: VariablePosition,
}

impl MedianDoubleExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { values: Vec::new(), target }
    }
}

impl ReducerAPI for MedianDoubleExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.values.push(value.unwrap_double())
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        let Self { mut values, .. } = self;
        values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = if values.is_empty() {
            None
        } else if values.len() % 2 == 0 {
            let pos = values.len() / 2;
            Some((values[pos - 1] + values[pos]) / 2.0)
        } else {
            let pos = values.len() / 2;
            Some(values[pos])
        };
        Ok(median.map(|v| VariableValue::Value(Value::Double(v))))
    }
}

#[derive(Debug, Clone)]
struct MedianDecimalExecutor {
    values: Vec<Decimal>,
    target: VariablePosition,
}

impl MedianDecimalExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { values: Vec::new(), target }
    }
}

impl ReducerAPI for MedianDecimalExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.values.push(value.unwrap_decimal())
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        let Self { mut values, .. } = self;
        values.sort();
        let median = if values.is_empty() {
            None
        } else if values.len() % 2 == 0 {
            let pos = values.len() / 2;
            let mut sum = DecimalSum::default();
            sum.add(values[pos - 1], 1);
            sum.add(values[pos], 1);
            Some(sum.mean(2))
        } else {
            let pos = values.len() / 2;
            Some(values[pos])
        };
        Ok(median.map(|v| VariableValue::Value(Value::Decimal(v))))
    }
}

// Welford's algorithm on the offsets from the first value. Sums of the values and of their squares would
// overflow, and lose the difference between large values that are close together.
#[derive(Debug, Clone, Default)]
struct OffsetVariance {
    first: Option<Decimal>,
    count: u64,
    mean: f64,
    squares: f64,
}

impl OffsetVariance {
    fn add(&mut self, value: Decimal, count: u64) {
        let first = *self.first.get_or_insert(value);
        // the difference of two decimals may not fit into a decimal
        let offset = match value.checked_sub(first) {
            Some(offset) => offset.to_f64(),
            None => value.to_f64() - first.to_f64(),
        };
        self.count += count;
        let from_old_mean = offset - self.mean;
        self.mean += from_old_mean * count as f64 / self.count as f64;
        self.squares += count as f64 * from_old_mean * (offset - self.mean);
    }

    fn sample_variance(&self) -> Option<f64> {
        if self.count > 1 { Some(self.squares / (self.count - 1) as f64) } else { None }
    }
}

#[derive(Debug, Clone)]
struct StdIntegerExecutor {
    variance: OffsetVariance,
    target: VariablePosition,
}

impl StdIntegerExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { variance: OffsetVariance::default(), target }
    }
}

impl ReducerAPI for StdIntegerExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.variance.add(Decimal::from(value.unwrap_integer()), row.multiplicity());
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(self.variance.sample_variance().map(|variance| VariableValue::Value(Value::Double(variance.sqrt()))))
    }
}

#[derive(Debug, Clone)]
struct StdDoubleExecutor {
    sum: f64,
    sum_squares: f64,
    count: u64,
    target: VariablePosition,
}

impl StdDoubleExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { sum: 0.0, sum_squares: 0.0, count: 0, target }
    }
}

impl ReducerAPI for StdDoubleExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            let unwrapped = value.unwrap_double();
            self.sum_squares += (unwrapped * unwrapped) * row.multiplicity() as f64;
            self.sum += unwrapped * row.multiplicity() as f64;
            self.count += row.multiplicity();
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        if self.count > 1 {
            let sum = self.sum;
            let sum_squares = self.sum_squares;
            let n = self.count as f64;
            let mean = sum / n;
            let sample_variance: f64 = (sum_squares + n * mean * mean - 2.0 * sum * mean) / (n - 1.0);
            Ok(Some(VariableValue::Value(Value::Double(sample_variance.sqrt()))))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone)]
struct StdDecimalExecutor {
    variance: OffsetVariance,
    target: VariablePosition,
}

impl StdDecimalExecutor {
    fn new(target: VariablePosition) -> Self {
        Self { variance: OffsetVariance::default(), target }
    }
}

impl ReducerAPI for StdDecimalExecutor {
    fn accept<Snapshot: ReadableSnapshot>(
        &mut self,
        row: &MaybeOwnedRow<'_>,
        context: &ExecutionContext<Snapshot>,
        storage_counters: StorageCounters,
    ) {
        if let Some(value) = extract_value(row, self.target, context, storage_counters) {
            self.variance.add(value.unwrap_decimal(), row.multiplicity());
        }
    }

    fn finalise(self) -> Result<Option<VariableValue<'static>>, ExpressionEvaluationError> {
        Ok(self.variance.sample_variance().map(|variance| VariableValue::Value(Value::Double(variance.sqrt()))))
    }
}
