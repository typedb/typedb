/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    borrow::Cow,
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    ops::{BitAnd, Bound, RangeBounds},
};

use bytes::byte_array::ByteArray;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime};

use crate::value::{
    ValueEncodable,
    boolean_bytes::BooleanBytes,
    date_bytes::DateBytes,
    date_time_bytes::DateTimeBytes,
    date_time_tz_bytes::DateTimeTZBytes,
    decimal_bytes::DecimalBytes,
    decimal_value::{Decimal, FRACTIONAL_PART_DENOMINATOR_LOG10},
    double_bytes::DoubleBytes,
    duration_bytes::DurationBytes,
    duration_value::Duration,
    integer_bytes::IntegerBytes,
    string_bytes::StringBytes,
    struct_bytes::StructBytes,
    timezone::TimeZone,
    value_struct::StructValue,
    value_type::{ValueType, ValueTypeCategory},
};

#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Boolean(bool),
    Integer(i64),
    Double(f64),
    Decimal(Decimal),
    Date(NaiveDate),
    DateTime(NaiveDateTime),
    DateTimeTZ(DateTime<TimeZone>),
    Duration(Duration),
    String(Cow<'a, str>),
    Struct(Cow<'a, StructValue<'static>>),
}

// TODO: should we implement our own Equality, which takes into account floating point EPSILON? Otherwise, we'll transmit rounding errors throughout the language
impl Eq for Value<'_> {}

impl PartialOrd for Value<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        fn i64_to_f64_lossy(value: i64) -> f64 {
            value as f64
        }

        match (self, other) {
            (Self::Boolean(self_bool), Self::Boolean(other_bool)) => self_bool.partial_cmp(other_bool),
            (Self::Integer(self_integer), Self::Integer(other_integer)) => self_integer.partial_cmp(other_integer),
            (Self::Double(self_double), Self::Double(other_double)) => self_double.partial_cmp(other_double),
            (Self::Decimal(self_decimal), Self::Decimal(other_decimal)) => self_decimal.partial_cmp(other_decimal),
            (Self::Date(self_date), Self::Date(other_date)) => self_date.partial_cmp(other_date),
            (Self::DateTime(self_date_time), Self::DateTime(other_date_time)) => {
                self_date_time.partial_cmp(other_date_time)
            }
            (Self::DateTimeTZ(self_date_time_tz), Self::DateTimeTZ(other_date_time_tz)) => {
                self_date_time_tz.partial_cmp(other_date_time_tz)
            }
            (Self::String(self_string), Self::String(other_string)) => self_string.partial_cmp(other_string),

            // Durations and structs are unordered, but equal values must still compare as equal
            (Self::Duration(self_duration), Self::Duration(other_duration)) => {
                (self_duration == other_duration).then_some(Ordering::Equal)
            }
            (Self::Struct(self_struct), Self::Struct(other_struct)) => {
                (self_struct == other_struct).then_some(Ordering::Equal)
            }

            // Heterogeneous
            (Self::Integer(self_integer), Self::Double(other_double)) => {
                i64_to_f64_lossy(*self_integer).partial_cmp(other_double)
            }
            (Self::Double(self_double), Self::Integer(other_integer)) => {
                self_double.partial_cmp(&i64_to_f64_lossy(*other_integer))
            }

            (Self::Integer(self_integer), Self::Decimal(other_decimal)) => {
                Decimal::new(*self_integer, 0).partial_cmp(other_decimal)
            }
            (Self::Decimal(self_decimal), Self::Integer(other_integer)) => {
                self_decimal.partial_cmp(&Decimal::new(*other_integer, 0))
            }

            (Self::Double(self_double), Self::Decimal(other_decimal)) => {
                self_double.partial_cmp(&other_decimal.to_f64())
            }
            (Self::Decimal(self_decimal), Self::Double(other_double)) => {
                self_decimal.to_f64().partial_cmp(other_double)
            }

            _ => None,
        }
    }
}

impl Hash for Value<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Boolean(value) => Hash::hash(value, state),
            Value::Integer(value) => Hash::hash(value, state),
            Value::Double(_value) => Hash::hash(&self.encode_double(), state), // same bitwise representation as storage of values
            Value::Decimal(value) => Hash::hash(value, state),
            Value::Date(value) => Hash::hash(value, state),
            Value::DateTime(value) => Hash::hash(value, state),
            Value::DateTimeTZ(value) => Hash::hash(value, state),
            Value::Duration(value) => Hash::hash(value, state),
            Value::String(value) => Hash::hash(value, state),
            Value::Struct(value) => Hash::hash(value, state),
        }
    }
}

// 2^63, the lowest double past i64::MAX
const INTEGER_LIMIT: f64 = -(i64::MIN as f64);

// A decimal is compared with a double as a double, and `Decimal::to_f64` rounds, so decimals near the double are
// equal to it. This distance covers that rounding and the rounding of the cast itself. A bound may be too wide, as
// the comparison still filters what it lets through, but never too narrow.
fn decimal_comparison_error(double: f64) -> f64 {
    4.0 * f64::EPSILON * double.abs().clamp(1.0, INTEGER_LIMIT)
}

impl<'a> Value<'a> {
    pub fn as_reference(&self) -> Value<'_> {
        match *self {
            Value::Boolean(boolean) => Value::Boolean(boolean),
            Value::Integer(integer) => Value::Integer(integer),
            Value::Double(double) => Value::Double(double),
            Value::Decimal(decimal) => Value::Decimal(decimal),
            Value::Date(date) => Value::Date(date),
            Value::DateTime(date_time) => Value::DateTime(date_time),
            Value::DateTimeTZ(date_time_tz) => Value::DateTimeTZ(date_time_tz),
            Value::Duration(duration) => Value::Duration(duration),
            Value::String(ref string) => Value::String(Cow::Borrowed(string.as_ref())),
            Value::Struct(ref struct_) => Value::Struct(Cow::Borrowed(struct_.as_ref())),
        }
    }

    pub fn unwrap_boolean(self) -> bool {
        match self {
            Self::Boolean(boolean) => boolean,
            _ => panic!("Cannot unwrap Integer if not a integer value."),
        }
    }

    pub fn unwrap_integer(self) -> i64 {
        match self {
            Self::Integer(integer) => integer,
            _ => panic!("Cannot unwrap Integer if not a integer value."),
        }
    }

    pub fn unwrap_double(self) -> f64 {
        match self {
            Self::Double(double) => double,
            _ => panic!("Cannot unwrap Double if not a double value."),
        }
    }

    pub fn unwrap_decimal(self) -> Decimal {
        match self {
            Self::Decimal(decimal) => decimal,
            _ => panic!("Cannot unwrap Double if not a double value."),
        }
    }

    pub fn unwrap_date(self) -> NaiveDate {
        match self {
            Self::Date(date) => date,
            _ => panic!("Cannot unwrap Date if not a date value."),
        }
    }

    pub fn unwrap_date_time(self) -> NaiveDateTime {
        match self {
            Self::DateTime(date_time) => date_time,
            _ => panic!("Cannot unwrap DateTime if not a datetime value."),
        }
    }

    pub fn unwrap_date_time_tz(self) -> DateTime<TimeZone> {
        match self {
            Self::DateTimeTZ(date_time_tz) => date_time_tz,
            _ => panic!("Cannot unwrap DateTimeTZ if not a datetime-tz value."),
        }
    }

    pub fn unwrap_duration(self) -> Duration {
        match self {
            Self::Duration(duration) => duration,
            _ => panic!("Cannot unwrap DateTimeTZ if not a datetime-tz value."),
        }
    }

    pub fn unwrap_string(self) -> Cow<'a, str> {
        match self {
            Self::String(string) => string,
            _ => panic!("Cannot unwrap String if not a string value."),
        }
    }

    pub fn unwrap_struct(self) -> Cow<'a, StructValue<'static>> {
        match self {
            Value::Struct(struct_) => struct_,
            _ => panic!("Cannot unwrap Struct if not a struct value."),
        }
    }

    pub fn estimated_write_bytes(&self) -> usize {
        match self {
            Self::Boolean(_)
            | Self::Integer(_)
            | Self::Double(_)
            | Self::Decimal(_)
            | Self::Date(_)
            | Self::DateTime(_)
            | Self::DateTimeTZ(_)
            | Self::Duration(_) => size_of::<Self>(),
            Self::String(string) => string.len(),
            Self::Struct(struct_) => struct_.fields().values().map(Value::estimated_write_bytes).sum(),
        }
    }

    pub fn unwrap_string_ref(&self) -> &str {
        match self {
            Self::String(string) => string.as_ref(),
            _ => panic!("Cannot unwrap String if not a string value."),
        }
    }

    pub fn into_owned(self) -> Value<'static> {
        match self {
            Self::Boolean(bool) => Value::Boolean(bool),
            Self::Integer(integer) => Value::Integer(integer),
            Self::Double(double) => Value::Double(double),
            Self::Decimal(decimal) => Value::Decimal(decimal),
            Self::Date(date) => Value::Date(date),
            Self::DateTime(date_time) => Value::DateTime(date_time),
            Self::DateTimeTZ(date_time_tz) => Value::DateTimeTZ(date_time_tz),
            Self::Duration(duration) => Value::Duration(duration),
            Self::String(string) => Value::String(Cow::Owned(string.into_owned())),
            Self::Struct(struct_) => Value::Struct(Cow::Owned(struct_.into_owned())),
        }
    }

    pub fn cast(self, value_type_category: ValueTypeCategory) -> Option<Value<'static>> {
        if self.value_type().category() == value_type_category {
            return Some(self.into_owned());
        } else if !self.value_type().category().is_trivially_castable_to(value_type_category) {
            return None;
        }

        match self {
            Value::Integer(integer) => {
                debug_assert!(matches!(value_type_category, ValueTypeCategory::Double | ValueTypeCategory::Decimal));
                match value_type_category {
                    ValueTypeCategory::Double => Some(Value::Double(integer as f64)),
                    ValueTypeCategory::Decimal => Some(Value::Decimal(Decimal::new(integer, 0))),
                    _ => unreachable!(),
                }
            }
            Value::Decimal(decimal) => {
                debug_assert_eq!(value_type_category, ValueTypeCategory::Double);
                Some(Value::Double(decimal.to_f64()))
            }
            Value::Date(date) => {
                debug_assert!(matches!(value_type_category, ValueTypeCategory::DateTime));
                Some(Value::DateTime(date.and_time(NaiveTime::default())))
            }
            _ => unreachable!(),
        }
    }

    /// A value of the other type that is not above this value, for use as the lower bound of a range.
    /// `None` if there is none: all values of the other type are then within the bound. A value past the
    /// opposite limit of the other type gives that limit.
    pub fn approximate_cast_lower_bound(self, value_type_category: ValueTypeCategory) -> Option<Value<'static>> {
        if self.value_type().category() == value_type_category {
            return Some(self.into_owned());
        } else if !self.value_type().category().is_approximately_castable_to(value_type_category) {
            return None;
        } else if self.value_type().category().is_trivially_castable_to(value_type_category) {
            return self.cast(value_type_category);
        }

        match self {
            Value::Integer(_) => unreachable!("Handled by trivial cast"),
            Value::Decimal(decimal) => {
                debug_assert!(matches!(value_type_category, ValueTypeCategory::Double | ValueTypeCategory::Integer));
                match value_type_category {
                    ValueTypeCategory::Integer => Some(Value::Integer(decimal.integer_part())),
                    ValueTypeCategory::Double => Some(Value::Double(decimal.to_f64())),
                    _ => unreachable!(),
                }
            }
            Value::Double(double) => {
                let double = match value_type_category {
                    ValueTypeCategory::Decimal => double - decimal_comparison_error(double),
                    _ => double,
                };
                debug_assert!(matches!(value_type_category, ValueTypeCategory::Decimal | ValueTypeCategory::Integer));
                match value_type_category {
                    _ if double < i64::MIN as f64 => None,
                    ValueTypeCategory::Decimal if double >= INTEGER_LIMIT => Some(Value::Decimal(Decimal::MAX)),
                    ValueTypeCategory::Decimal => {
                        let integer_part = double.floor();
                        Some(Value::Decimal(Decimal::new_lower_bound_from(integer_part as i64, double - integer_part)))
                    }
                    ValueTypeCategory::Integer => Some(Value::Integer(double.floor() as i64)),
                    _ => unreachable!(),
                }
            }
            Value::Date(_) => unreachable!("Handled by trivial cast"),
            _ => unreachable!(),
        }
    }

    /// A value of the other type that is not below this value, for use as the upper bound of a range.
    /// `None` if there is none: all values of the other type are then within the bound. A value past the
    /// opposite limit of the other type gives that limit.
    pub fn approximate_cast_upper_bound(self, value_type_category: ValueTypeCategory) -> Option<Value<'static>> {
        if self.value_type().category() == value_type_category {
            return Some(self.into_owned());
        } else if !self.value_type().category().is_approximately_castable_to(value_type_category) {
            return None;
        } else if self.value_type().category().is_trivially_castable_to(value_type_category) {
            return self.cast(value_type_category);
        }

        match self {
            Value::Integer(_) => unreachable!("Handled by trivial cast"),
            Value::Decimal(decimal) => {
                debug_assert!(matches!(value_type_category, ValueTypeCategory::Double | ValueTypeCategory::Integer));
                match value_type_category {
                    ValueTypeCategory::Integer => {
                        let integer_part = decimal.integer_part();
                        if decimal.fractional_part() == 0 {
                            Some(Value::Integer(integer_part))
                        } else {
                            integer_part.checked_add(1).map(Value::Integer)
                        }
                    }
                    ValueTypeCategory::Double => {
                        // TODO: we might be able to have a tighter bound?
                        Some(Value::Double(decimal.to_f64() + 1.0 / FRACTIONAL_PART_DENOMINATOR_LOG10 as f64))
                    }
                    _ => unreachable!(),
                }
            }
            Value::Double(double) => {
                let double = match value_type_category {
                    ValueTypeCategory::Decimal => double + decimal_comparison_error(double),
                    _ => double,
                };
                debug_assert!(matches!(value_type_category, ValueTypeCategory::Decimal | ValueTypeCategory::Integer));
                match value_type_category {
                    _ if double >= INTEGER_LIMIT => None,
                    ValueTypeCategory::Decimal if double < i64::MIN as f64 => Some(Value::Decimal(Decimal::MIN)),
                    ValueTypeCategory::Decimal => {
                        let integer_part = double.floor();
                        Some(Value::Decimal(Decimal::new_upper_bound_from(integer_part as i64, double - integer_part)))
                    }
                    ValueTypeCategory::Integer => Some(Value::Integer(double.ceil() as i64)),
                    _ => unreachable!(),
                }
            }
            Value::Date(_) => unreachable!("Handled by trivial cast"),
            _ => unreachable!(),
        }
    }
}

impl ValueEncodable for Value<'_> {
    fn value_type(&self) -> ValueType {
        match self {
            Value::Boolean(_) => ValueType::Boolean,
            Value::Integer(_) => ValueType::Integer,
            Value::Double(_) => ValueType::Double,
            Value::Decimal(_) => ValueType::Decimal,
            Value::Date(_) => ValueType::Date,
            Value::DateTime(_) => ValueType::DateTime,
            Value::DateTimeTZ(_) => ValueType::DateTimeTZ,
            Value::Duration(_) => ValueType::Duration,
            Value::String(_) => ValueType::String,
            Value::Struct(struct_value) => ValueType::Struct(struct_value.definition_key().clone()),
        }
    }

    fn encode_boolean(&self) -> BooleanBytes {
        match self {
            Self::Boolean(boolean) => BooleanBytes::build(*boolean),
            _ => panic!("Cannot encode non-boolean as BooleanBytes"),
        }
    }

    fn encode_integer(&self) -> IntegerBytes {
        match self {
            Self::Integer(integer) => IntegerBytes::build(*integer),
            _ => panic!("Cannot encode non-integer as IntegerBytes"),
        }
    }

    fn encode_double(&self) -> DoubleBytes {
        match self {
            Self::Double(double) => DoubleBytes::build(*double),
            _ => panic!("Cannot encode non-double as DoubleBytes"),
        }
    }

    fn encode_decimal(&self) -> DecimalBytes {
        match self {
            Self::Decimal(decimal) => DecimalBytes::build(*decimal),
            _ => panic!("Cannot encode non-decimal as DecimalBytes"),
        }
    }

    fn encode_date(&self) -> DateBytes {
        match self {
            Self::Date(date) => DateBytes::build(*date),
            _ => panic!("Cannot encode non-date as DateBytes"),
        }
    }

    fn encode_date_time(&self) -> DateTimeBytes {
        match self {
            Self::DateTime(date_time) => DateTimeBytes::build(*date_time),
            _ => panic!("Cannot encode non-datetime as DateTimeBytes"),
        }
    }

    fn encode_date_time_tz(&self) -> DateTimeTZBytes {
        match self {
            &Self::DateTimeTZ(date_time_tz) => DateTimeTZBytes::build(date_time_tz),
            _ => panic!("Cannot encoded non-datetime as DateTimeBytes"),
        }
    }

    fn encode_duration(&self) -> DurationBytes {
        match self {
            Self::Duration(duration) => DurationBytes::build(*duration),
            _ => panic!("Cannot encoded non-duration as DurationBytes"),
        }
    }

    fn encode_string<const INLINE_LENGTH: usize>(&self) -> StringBytes<INLINE_LENGTH> {
        match self {
            Value::String(str) => StringBytes::build_ref(str),
            _ => panic!("Cannot encode non-String as StringBytes"),
        }
    }

    fn encode_struct<const INLINE_LENGTH: usize>(&self) -> StructBytes<'_, INLINE_LENGTH> {
        match self {
            Value::Struct(struct_) => StructBytes::build(struct_),
            _ => panic!("Cannot encode non-Struct as StructBytes"),
        }
    }

    fn encode_bytes<const INLINE_LENGTH: usize>(&self) -> ByteArray<INLINE_LENGTH> {
        match self {
            Value::Boolean(_) => ByteArray::copy(&self.encode_boolean().bytes()),
            Value::Integer(_) => ByteArray::copy(&self.encode_integer().bytes()),
            Value::Double(_) => ByteArray::copy(&self.encode_double().bytes()),
            Value::Decimal(_) => ByteArray::copy(&self.encode_decimal().bytes()),
            Value::Date(_) => ByteArray::copy(&self.encode_date().bytes()),
            Value::DateTime(_) => ByteArray::copy(&self.encode_date_time().bytes()),
            Value::DateTimeTZ(_) => ByteArray::copy(&self.encode_date_time_tz().bytes()),
            Value::Duration(_) => ByteArray::copy(&self.encode_duration().bytes()),
            Value::String(_) => ByteArray::copy(self.encode_string::<INLINE_LENGTH>().bytes()),
            Value::Struct(_) => ByteArray::copy(self.encode_struct::<INLINE_LENGTH>().bytes()),
        }
    }
}

impl fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Boolean(bool) => write!(f, "{bool}"),
            Value::Integer(integer) => write!(f, "{integer}"),
            Value::Double(double) => {
                if double.fract() == 0.0 {
                    write!(f, "{double}.0")
                } else {
                    write!(f, "{double}")
                }
            }
            Value::Decimal(decimal) => write!(f, "{decimal}"),
            Value::Date(date) => write!(f, "{date}"),
            Value::DateTime(datetime) => write!(f, "{}", datetime.format("%FT%T%.9f")),
            Value::DateTimeTZ(datetime_tz) => match datetime_tz.timezone() {
                TimeZone::IANA(tz) => write!(f, "{} {}", datetime_tz.format("%FT%T%.9f"), tz.name()),
                TimeZone::Fixed(_) => write!(f, "{}", datetime_tz.format("%FT%T%.9f%:z")),
            },
            Value::Duration(duration) => write!(f, "{duration}"),
            Value::String(string) => {
                let escaped = string.replace("\"", "\\\"");
                write!(f, "\"{escaped}\"")
            }
            // TODO: this string will not have field names, only field IDs!
            Value::Struct(struct_) => write!(f, "{struct_}"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ValueRestriction<'a> {
    None,
    Equality(Value<'a>),
    Range(ValueRange<'a>),
    Unsatisfiable,
}

impl<'a> ValueRestriction<'a> {
    pub fn new_range(lower: Bound<Value<'a>>, upper: Bound<Value<'a>>) -> Self {
        match (&lower, &upper) {
            (Bound::Unbounded, Bound::Unbounded) => Self::None,
            (Bound::Included(lower_value), Bound::Included(upper_value))
                if lower_value.partial_cmp(upper_value) == Some(Ordering::Equal) =>
            {
                Self::Equality(Self::wider_value(lower_value, upper_value).clone())
            }
            _ if Self::is_empty_range(&lower, &upper) => Self::Unsatisfiable,
            _ => Self::Range(ValueRange { lower, upper }),
        }
    }

    // The lowest value admitted, as a seek bound. Nothing satisfies an unsatisfiable restriction, so it is unbounded
    pub fn lower_bound(&self) -> Bound<&Value<'a>> {
        match self {
            Self::None | Self::Unsatisfiable => Bound::Unbounded,
            Self::Equality(value) => Bound::Included(value),
            Self::Range(range) => range.lower.as_ref(),
        }
    }

    fn wider_value<'v>(first: &'v Value<'a>, second: &'v Value<'a>) -> &'v Value<'a> {
        let first_category = first.value_type().category();
        let second_category = second.value_type().category();
        if first_category != second_category && first.value_type().category().is_trivially_castable_to(second_category)
        {
            second
        } else {
            first
        }
    }

    fn is_empty_range(lower: &Bound<Value<'a>>, upper: &Bound<Value<'a>>) -> bool {
        let (lower_value, upper_value, is_inclusive) = match (lower, upper) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => return false,
            (Bound::Included(lower), Bound::Included(upper)) => (lower, upper, true),
            (Bound::Included(lower) | Bound::Excluded(lower), Bound::Included(upper) | Bound::Excluded(upper)) => {
                (lower, upper, false)
            }
        };
        match lower_value.partial_cmp(upper_value) {
            Some(Ordering::Greater) => true,
            Some(Ordering::Equal) => !is_inclusive,
            Some(Ordering::Less) | None => false,
        }
    }

    fn satisfies_lower(value: &Value<'a>, lower: &Bound<Value<'a>>) -> bool {
        match lower {
            Bound::Unbounded => true,
            Bound::Included(bound) => !matches!(value.partial_cmp(bound), Some(Ordering::Less)),
            Bound::Excluded(bound) => !matches!(value.partial_cmp(bound), Some(Ordering::Less | Ordering::Equal)),
        }
    }

    fn satisfies_upper(value: &Value<'a>, upper: &Bound<Value<'a>>) -> bool {
        match upper {
            Bound::Unbounded => true,
            Bound::Included(bound) => !matches!(value.partial_cmp(bound), Some(Ordering::Greater)),
            Bound::Excluded(bound) => !matches!(value.partial_cmp(bound), Some(Ordering::Greater | Ordering::Equal)),
        }
    }

    fn tighter_bound(
        first: Bound<Value<'a>>,
        second: Bound<Value<'a>>,
        tighter_ordering: Ordering,
    ) -> Bound<Value<'a>> {
        let (first_value, second_value) = match (&first, &second) {
            (Bound::Unbounded, _) => return second,
            (_, Bound::Unbounded) => return first,
            (Bound::Included(first) | Bound::Excluded(first), Bound::Included(second) | Bound::Excluded(second)) => {
                (first, second)
            }
        };
        match first_value.partial_cmp(second_value) {
            // if Greater and we're looking for Greater, return first
            Some(ordering) if ordering == tighter_ordering => first,
            Some(Ordering::Equal) => match first {
                Bound::Excluded(_) => first,
                _ => second,
            },
            // Else use the second
            Some(_) => second,
            // Incomparable, fall back to the first
            None => first,
        }
    }
}

impl<'a> BitAnd for ValueRestriction<'a> {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self::Output {
        match (self, rhs) {
            (ValueRestriction::None, rhs) => rhs,
            (lhs, ValueRestriction::None) => lhs,
            (ValueRestriction::Unsatisfiable, _) | (_, ValueRestriction::Unsatisfiable) => {
                ValueRestriction::Unsatisfiable
            }
            (ValueRestriction::Equality(lhs), ValueRestriction::Equality(rhs)) => match lhs.partial_cmp(&rhs) {
                Some(Ordering::Equal) => ValueRestriction::Equality(Self::wider_value(&lhs, &rhs).clone()),
                Some(Ordering::Less | Ordering::Greater) => ValueRestriction::Unsatisfiable,
                // values of value types the checks never compare (e.g. string and integer) can't both be matched
                None if !lhs.value_type().category().is_trivially_castable_to(rhs.value_type().category())
                    && !rhs.value_type().category().is_trivially_castable_to(lhs.value_type().category()) =>
                {
                    ValueRestriction::Unsatisfiable
                }
                // the checks compare these by casting one to the other (e.g. date to datetime): the intersection is a
                // subset of either operand, so keep the one that casts, which can be looked up in attributes of either
                // value type, and leave the other to the checks
                None if rhs.value_type().category().is_trivially_castable_to(lhs.value_type().category()) => {
                    ValueRestriction::Equality(rhs)
                }
                None => ValueRestriction::Equality(lhs),
            },
            (ValueRestriction::Equality(eq), ValueRestriction::Range(range))
            | (ValueRestriction::Range(range), ValueRestriction::Equality(eq)) => {
                if Self::satisfies_lower(&eq, &range.lower) && Self::satisfies_upper(&eq, &range.upper) {
                    ValueRestriction::Equality(eq)
                } else {
                    ValueRestriction::Unsatisfiable
                }
            }
            (ValueRestriction::Range(lhs), ValueRestriction::Range(rhs)) => {
                let lower = Self::tighter_bound(lhs.lower, rhs.lower, Ordering::Greater);
                let upper = Self::tighter_bound(lhs.upper, rhs.upper, Ordering::Less);
                Self::new_range(lower, upper)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ValueRange<'a> {
    lower: Bound<Value<'a>>,
    upper: Bound<Value<'a>>,
}

impl<'a> ValueRange<'a> {
    pub fn into_bounds(self) -> (Bound<Value<'a>>, Bound<Value<'a>>) {
        (self.lower, self.upper)
    }
}

impl<'a> RangeBounds<Value<'a>> for ValueRange<'a> {
    fn start_bound(&self) -> Bound<&Value<'a>> {
        self.lower.as_ref()
    }

    fn end_bound(&self) -> Bound<&Value<'a>> {
        self.upper.as_ref()
    }
}

pub trait NativeValueConvertible<'a>: Sized {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory;

    fn from_db_value(value: Value<'a>) -> Result<Self, ()>;

    fn to_db_value(self) -> Value<'static>;
}

impl<'a> NativeValueConvertible<'a> for bool {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Boolean;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Boolean(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Boolean(self)
    }
}

impl<'a> NativeValueConvertible<'a> for f64 {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Double;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Double(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Double(self)
    }
}

impl<'a> NativeValueConvertible<'a> for i64 {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Integer;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Integer(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Integer(self)
    }
}

impl<'a> NativeValueConvertible<'a> for Cow<'a, str> {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::String;
    fn from_db_value(value: Value<'a>) -> Result<Self, ()> {
        match value {
            Value::String(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::String(Cow::Owned(self.into_owned()))
    }
}

impl<'a> NativeValueConvertible<'a> for Decimal {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Decimal;
    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Decimal(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Decimal(self)
    }
}

impl<'a> NativeValueConvertible<'a> for NaiveDate {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Date;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Date(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Date(self)
    }
}

impl<'a> NativeValueConvertible<'a> for NaiveDateTime {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::DateTime;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::DateTime(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::DateTime(self)
    }
}

impl<'a> NativeValueConvertible<'a> for DateTime<TimeZone> {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::DateTimeTZ;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::DateTimeTZ(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::DateTimeTZ(self)
    }
}

impl<'a> NativeValueConvertible<'a> for Duration {
    const VALUE_TYPE_CATEGORY: ValueTypeCategory = ValueTypeCategory::Duration;

    fn from_db_value(value: Value<'_>) -> Result<Self, ()> {
        match value {
            Value::Duration(value) => Ok(value),
            _ => Err(()),
        }
    }

    fn to_db_value(self) -> Value<'static> {
        Value::Duration(self)
    }
}

#[cfg(test)]
mod tests {
    use super::{Decimal, Value, ValueTypeCategory};

    fn bounds(value: Value<'static>, category: ValueTypeCategory) -> (Option<Value<'static>>, Option<Value<'static>>) {
        (value.clone().approximate_cast_lower_bound(category), value.approximate_cast_upper_bound(category))
    }

    #[test]
    fn bounds_past_the_limits_of_the_target_type() {
        use ValueTypeCategory::{Decimal as DecimalCategory, Integer};

        let (min, max) = (Value::Integer(i64::MIN), Value::Integer(i64::MAX));
        assert_eq!(bounds(Value::Double(1e300), Integer), (Some(max.clone()), None));
        assert_eq!(bounds(Value::Double(-1e300), Integer), (None, Some(min)));
        assert_eq!(bounds(Value::Decimal(Decimal::MAX), Integer), (Some(max), None));

        assert_eq!(bounds(Value::Double(1e300), DecimalCategory), (Some(Value::Decimal(Decimal::MAX)), None));
        assert_eq!(bounds(Value::Double(-1e300), DecimalCategory), (None, Some(Value::Decimal(Decimal::MIN))));

        // arithmetic on doubles can give an infinity
        assert_eq!(bounds(Value::Double(f64::INFINITY), DecimalCategory), (Some(Value::Decimal(Decimal::MAX)), None));
        assert_eq!(
            bounds(Value::Double(f64::NEG_INFINITY), DecimalCategory),
            (None, Some(Value::Decimal(Decimal::MIN)))
        );
    }

    #[test]
    fn decimal_bounds_of_a_double_enclose_every_equal_decimal() {
        for decimal in [
            "10.1",
            "-10.1",
            "0.1",
            "-0.1",
            "0.0",
            "-0.00000000000000001",
            "123456789.123456789",
            "1000000000000000000.1",
        ] {
            let decimal = Value::Decimal(decimal.parse().unwrap());
            let double = decimal.as_reference().cast(ValueTypeCategory::Double).unwrap();
            let (lower, upper) = bounds(double, ValueTypeCategory::Decimal);
            assert!(lower.unwrap() <= decimal && decimal <= upper.unwrap(), "{decimal}");
        }
    }
}
