/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{
    cmp::Ordering,
    error::Error,
    fmt,
    ops::{Add, AddAssign, Div, DivAssign, Mul, MulAssign, Neg, Sub, SubAssign},
    str::FromStr,
};

pub const FRACTIONAL_PART_DENOMINATOR_LOG10: u32 = 19;
const FRACTIONAL_PART_DENOMINATOR: u64 = 10u64.pow(FRACTIONAL_PART_DENOMINATOR_LOG10);

#[allow(clippy::assertions_on_constants)]
const _ASSERT: () = {
    assert!(FRACTIONAL_PART_DENOMINATOR > u64::MAX / 10);
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal {
    integer: i64,
    fractional: u64,
}

impl Decimal {
    pub const MIN: Self = Self::new(i64::MIN, 0);
    pub const MAX: Self = Self::new(i64::MAX, FRACTIONAL_PART_DENOMINATOR - 1);

    pub const fn new(integer: i64, fractional_parts: u64) -> Self {
        debug_assert!(fractional_parts < FRACTIONAL_PART_DENOMINATOR);
        Self { integer, fractional: fractional_parts }
    }

    pub fn new_lower_bound_from(integer: i64, fractional_double: f64) -> Self {
        debug_assert!(fractional_double <= 1.0); // just below 1.0 rounds to 1.0 in floating point
        // the double's fractional part may have more decimal places than the Decimal type can handle
        // we can therefor round it to 1/FRACTIONAL_PART_DENOMINATOR
        let fractional_parts = fractional_double * FRACTIONAL_PART_DENOMINATOR as f64;
        // a fractional part just below 1.0 can round up to a whole unit in floating point
        let fractional_parts_floor = (fractional_parts.floor() as u64).min(FRACTIONAL_PART_DENOMINATOR - 1);
        Self::new(integer, fractional_parts_floor)
    }

    pub fn new_upper_bound_from(integer: i64, fractional_double: f64) -> Self {
        debug_assert!(fractional_double <= 1.0); // just below 1.0 rounds to 1.0 in floating point
        // the double's fractional part may have more decimal places than the Decimal type can handle
        // we can therefor round it to 1/FRACTIONAL_PART_DENOMINATOR
        let fractional_parts = fractional_double * FRACTIONAL_PART_DENOMINATOR as f64;
        let fractional_parts_ceil = fractional_parts.ceil() as u64;
        if fractional_parts_ceil >= FRACTIONAL_PART_DENOMINATOR {
            // rounded up to a whole unit: carry into the integer part
            match integer.checked_add(1) {
                Some(next_integer) => Self::new(next_integer, 0),
                None => Self::MAX,
            }
        } else {
            Self::new(integer, fractional_parts_ceil)
        }
    }

    pub fn integer_part(self) -> i64 {
        self.integer
    }

    pub fn fractional_part(self) -> u64 {
        self.fractional
    }

    pub fn abs(self) -> Self {
        if self.integer >= 0 {
            self
        } else if self.fractional == 0 {
            Self { integer: -self.integer, fractional: 0 }
        } else {
            Self { integer: -self.integer - 1, fractional: FRACTIONAL_PART_DENOMINATOR - self.fractional }
        }
    }

    pub fn floor(self) -> i64 {
        self.integer
    }

    pub fn ceil(self) -> i64 {
        if self.fractional == 0 { self.integer } else { self.integer + 1 }
    }

    pub fn round(self) -> i64 {
        match Ord::cmp(&self.fractional, &(FRACTIONAL_PART_DENOMINATOR / 2)) {
            Ordering::Less => self.integer,
            Ordering::Equal => self.integer + self.integer.rem_euclid(2), // round ties to even
            Ordering::Greater => self.integer + 1,
        }
    }

    pub fn to_f64(self) -> f64 {
        self.integer as f64 + self.fractional as f64 / FRACTIONAL_PART_DENOMINATOR as f64
    }
}

impl Neg for Decimal {
    type Output = Self;

    fn neg(self) -> Self::Output {
        Self::default() - self
    }
}

impl Add for Decimal {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        let lhs = self;
        let (fractional, carry) = match lhs.fractional.overflowing_add(rhs.fractional) {
            (frac, false) if frac < FRACTIONAL_PART_DENOMINATOR => (frac, 0),
            (frac, true) if frac < FRACTIONAL_PART_DENOMINATOR => {
                (frac + 0u64.wrapping_sub(FRACTIONAL_PART_DENOMINATOR), 1)
            }
            (frac, false) => (frac - FRACTIONAL_PART_DENOMINATOR, 1),
            (_, true) => unreachable!(),
        };
        let integer = lhs.integer + rhs.integer + carry;

        Self::new(integer, fractional)
    }
}

impl Sub for Decimal {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self::Output {
        let lhs = self;
        let (fractional, carry) = match lhs.fractional.overflowing_sub(rhs.fractional) {
            (frac, false) => (frac, 0),
            (frac, true) => (frac.wrapping_add(FRACTIONAL_PART_DENOMINATOR), 1),
        };
        let integer = lhs.integer - rhs.integer - carry;

        Self::new(integer, fractional)
    }
}

impl Mul for Decimal {
    type Output = Decimal;

    fn mul(self, rhs: Self) -> Self::Output {
        let lhs = self;

        let extended_denominator = FRACTIONAL_PART_DENOMINATOR as i128;
        let fractional = (lhs.fractional as i128 * rhs.fractional as i128
            + /* rounding! */ extended_denominator / 2)
            / extended_denominator
            + lhs.fractional as i128 * rhs.integer as i128 % extended_denominator
            + lhs.integer as i128 * rhs.fractional as i128 % extended_denominator;
        let mut carry = fractional / extended_denominator;
        let mut fractional = fractional % extended_denominator;

        while fractional < 0 {
            carry -= 1;
            fractional += extended_denominator;
        }

        let integer = (lhs.integer * rhs.integer) as i128 // intentionally letting overflow occur before extending
            + lhs.fractional as i128 * rhs.integer as i128 / extended_denominator
            + lhs.integer as i128 * rhs.fractional as i128 / extended_denominator
            + carry;

        Self::new(integer as i64, fractional as u64)
    }
}

macro_rules! impl_from_integer {
    ($($int:ty),+ $(,)?) => {$(
        impl From<$int> for Decimal {
            fn from(value: $int) -> Self {
                Decimal::new(value.into(), 0)
            }
        }
    )+};
}

impl_from_integer! { u8, u16, u32, i8, i16, i32, i64 }

macro_rules! impl_integer_ops {
    (
        $($optrait:ident::$opname:ident),+ $(,)?
        for
        $types:tt
    ) => {$(impl_integer_ops! { @op $optrait::$opname for $types})+};
    (
        @op $optrait:ident::$opname:ident
        for
        { $($int:ty),+ $(,)? }
    ) => {$(
        impl $optrait<$int> for Decimal {
            type Output = Decimal;
            fn $opname(self, rhs: $int) -> Self::Output {
                $optrait::$opname(self, Decimal::new(rhs as i64, 0))
            }
        }
        impl $optrait<Decimal> for $int {
            type Output = Decimal;
            fn $opname(self, rhs: Decimal) -> Self::Output {
                $optrait::$opname(Decimal::new(self as i64, 0), rhs)
            }
        }
        impl $optrait<&Decimal> for $int {
            type Output = Decimal;
            fn $opname(self, rhs: &Decimal) -> Self::Output {
                $optrait::$opname(Decimal::new(self as i64, 0), rhs)
            }
        }
        impl $optrait<Decimal> for &$int {
            type Output = Decimal;
            fn $opname(self, rhs: Decimal) -> Self::Output {
                $optrait::$opname(Decimal::new(*self as i64, 0), rhs)
            }
        }
        impl $optrait<&Decimal> for &$int {
            type Output = Decimal;
            fn $opname(self, rhs: &Decimal) -> Self::Output {
                $optrait::$opname(Decimal::new(*self as i64, 0), rhs)
            }
        }
    )+};
}

impl_integer_ops! {
    Add::add, Sub::sub, Mul::mul
    for
    { u8, u16, u32, u64, usize, i8, i16, i32, i64, isize }
}

macro_rules! impl_ref_ops {
    ($($optrait:ident::$opname:ident),+ $(,)?) => {$(
        impl<T> $optrait<&T> for Decimal
        where
            T: Copy,
            Decimal: $optrait<T>,
        {
            type Output = <Decimal as $optrait<T>>::Output;
            fn $opname(self, rhs: &T) -> Self::Output {
                <Decimal as $optrait<T>>::$opname(self, *rhs)
            }
        }

        impl<T> $optrait<T> for &Decimal
        where
            T: Copy,
            Decimal: $optrait<T>,
        {
            type Output = <Decimal as $optrait<T>>::Output;
            fn $opname(self, rhs: T) -> Self::Output {
                <Decimal as $optrait<T>>::$opname(*self, rhs)
            }
        }
    )+};
}

impl_ref_ops! { Add::add, Sub::sub, Mul::mul }

impl Div<u64> for Decimal {
    type Output = Self;

    fn div(self, rhs: u64) -> Self::Output {
        let i128 = (self.integer as i128 * FRACTIONAL_PART_DENOMINATOR as i128 + self.fractional as i128) / rhs as i128;
        let int = i128.div_euclid(FRACTIONAL_PART_DENOMINATOR as i128) as i64;
        let frac = i128.rem_euclid(FRACTIONAL_PART_DENOMINATOR as i128) as u64;
        Decimal::new(int, frac)
    }
}

impl<T> AddAssign<T> for Decimal
where
    Self: Add<T, Output = Self>,
{
    fn add_assign(&mut self, rhs: T) {
        *self = *self + rhs
    }
}

impl<T> SubAssign<T> for Decimal
where
    Self: Sub<T, Output = Self>,
{
    fn sub_assign(&mut self, rhs: T) {
        *self = *self - rhs
    }
}

impl<T> MulAssign<T> for Decimal
where
    Self: Mul<T, Output = Self>,
{
    fn mul_assign(&mut self, rhs: T) {
        *self = *self * rhs
    }
}

impl<T> DivAssign<T> for Decimal
where
    Self: Div<T, Output = Self>,
{
    fn div_assign(&mut self, rhs: T) {
        *self = *self / rhs
    }
}

impl FromStr for Decimal {
    type Err = DecimalParseError;

    fn from_str(mut str: &str) -> Result<Self, Self::Err> {
        if str.ends_with("dec") {
            str = str.trim_end_matches("dec");
        }
        let (str, is_negative) = if str.starts_with("-") {
            (&str[1..], true)
        } else if str.starts_with("+") {
            (&str[1..], false)
        } else {
            (str, false)
        };

        let (integer_part, fractional_part) = str.split_once(".").unwrap_or((str, "0"));
        let integer = integer_part
            .parse()
            .map_err(|source| DecimalParseError::ParseIntegerPart { source, value: str.to_owned() })?;
        let parsed_fractional = fractional_part
            .parse::<u64>()
            .map_err(|source| DecimalParseError::ParseFractionalPart { source, value: str.to_owned() })?;
        let num_fractional_digits = fractional_part.len() as u32;
        if num_fractional_digits > FRACTIONAL_PART_DENOMINATOR_LOG10 {
            return Err(DecimalParseError::PrecisionExceeded { value: str.to_owned() });
        }
        let fractional = parsed_fractional * 10u64.pow(FRACTIONAL_PART_DENOMINATOR_LOG10 - num_fractional_digits);

        if is_negative { Ok(-Self::new(integer, fractional)) } else { Ok(Self::new(integer, fractional)) }
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.fractional == 0 {
            write!(f, "{}.0dec", self.integer_part())?;
        } else {
            let (is_negative, int, frac) = if self.integer_part() < 0 {
                let frac = FRACTIONAL_PART_DENOMINATOR - self.fractional_part();
                (true, (self.integer_part() + 1).abs(), frac)
            } else {
                (false, self.integer_part(), self.fractional_part())
            };

            // count number of tailing 0's that don't have to be represented
            let mut tail_0s = 0;
            let mut fractional = frac;
            while fractional % 10 == 0 {
                tail_0s += 1;
                fractional /= 10;
            }
            let sign = if is_negative { "-" } else { "" };

            let fractional_width = FRACTIONAL_PART_DENOMINATOR_LOG10 - tail_0s;
            write!(f, "{}{}.{:0width$}dec", sign, int, fractional, width = fractional_width as usize)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub enum DecimalParseError {
    ParseIntegerPart { value: String, source: std::num::ParseIntError },
    ParseFractionalPart { value: String, source: std::num::ParseIntError },
    PrecisionExceeded { value: String },
}

impl Error for DecimalParseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ParseIntegerPart { source, .. } => Some(source),
            Self::ParseFractionalPart { source, .. } => Some(source),
            Self::PrecisionExceeded { .. } => None,
        }
    }
}

impl fmt::Display for DecimalParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl fmt::Debug for DecimalParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ParseIntegerPart { value, .. } => {
                write!(f, "An error occurred while parsing the integer part of the decimal '{value}'")
            }
            Self::ParseFractionalPart { value, .. } => {
                write!(f, "An error occurred while parsing the fractional part of the decimal '{value}'")
            }
            Self::PrecisionExceeded { value, .. } => {
                write!(f, "The provided decimal '{value}' cannot be parsed without a loss of precision ")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    #[test]
    fn bounds_from_double_fraction_enclose_the_value() {
        let half = 5 * (super::FRACTIONAL_PART_DENOMINATOR / 10);
        assert_eq!(Decimal::new_lower_bound_from(10, 0.5), Decimal::new(10, half));
        assert_eq!(Decimal::new_upper_bound_from(10, 0.5), Decimal::new(10, half));
        assert_eq!(Decimal::new_lower_bound_from(10, 0.0), Decimal::new(10, 0));
        assert_eq!(Decimal::new_upper_bound_from(10, 0.0), Decimal::new(10, 0));

        let lower = Decimal::new_lower_bound_from(10, 0.1);
        let upper = Decimal::new_upper_bound_from(10, 0.1);
        assert!(lower <= upper);
        assert!(lower.to_f64() <= 10.1 && 10.1 <= upper.to_f64());

        // the largest fraction below a whole unit stays within the fractional part
        let almost_one = 1.0 - f64::EPSILON / 2.0;
        assert_eq!(Decimal::new_lower_bound_from(10, almost_one).integer_part(), 10);
        assert_eq!(Decimal::new_upper_bound_from(10, almost_one).integer_part(), 10);
        assert_eq!(Decimal::new_upper_bound_from(i64::MAX, almost_one).integer_part(), i64::MAX);
    }

    use rand::{Rng, SeedableRng, rngs::SmallRng, thread_rng};

    use super::{Decimal, DecimalParseError, FRACTIONAL_PART_DENOMINATOR};

    fn random_decimal(rng: &mut impl Rng) -> Decimal {
        Decimal { integer: rng.r#gen(), fractional: rng.gen_range(0..FRACTIONAL_PART_DENOMINATOR) }
    }

    fn random_small_decimal(rng: &mut impl Rng) -> Decimal {
        const INTEGER_MAX_ABS: i64 = (u64::MAX / FRACTIONAL_PART_DENOMINATOR) as i64;
        Decimal {
            integer: rng.gen_range(-INTEGER_MAX_ABS..=INTEGER_MAX_ABS),
            fractional: rng.gen_range(0..FRACTIONAL_PART_DENOMINATOR),
        }
    }

    #[test]
    fn parsing_from_string_errors_if_values_either_part_is_out_of_bounds() {
        assert!(matches!(
            Decimal::from_str("123456789012345678901.01").unwrap_err(),
            DecimalParseError::ParseIntegerPart { .. }
        ));

        assert!(matches!(
            Decimal::from_str("1.-123456789012345678").unwrap_err(),
            DecimalParseError::ParseFractionalPart { .. }
        ));

        assert!(matches!(
            Decimal::from_str("1.00045678901234567890").unwrap_err(),
            DecimalParseError::PrecisionExceeded { .. }
        ));
    }

    #[test]
    #[allow(clippy::assertions_on_constants)]
    fn fractional_part_overflow_is_handled_correctly() {
        let sub_one = 1 - Decimal::new(0, 1);
        assert_eq!(sub_one, Decimal::new(0, FRACTIONAL_PART_DENOMINATOR - 1));
        assert_eq!(sub_one + sub_one, 2 - Decimal::new(0, 2));

        assert!(FRACTIONAL_PART_DENOMINATOR > u64::MAX / 2);

        let u64_max_div_denom =
            Decimal::new((u64::MAX / FRACTIONAL_PART_DENOMINATOR) as i64, u64::MAX % FRACTIONAL_PART_DENOMINATOR);
        assert_eq!(
            Decimal::new(0, FRACTIONAL_PART_DENOMINATOR - 1)
                + Decimal::new(0, 0u64.wrapping_sub(FRACTIONAL_PART_DENOMINATOR)),
            u64_max_div_denom
        );

        assert_eq!(sub_one * sub_one, 1 - Decimal::new(0, 2)); // rounded to nearest
    }

    #[test]
    fn div() {
        let three_sevenths = (FRACTIONAL_PART_DENOMINATOR as u128 * 3 / 7) as u64;
        assert_eq!(Decimal::new(10, 0) / 7, Decimal::new(1, three_sevenths))
    }

    #[test]
    fn randomized_tests() {
        const fn as_i128(lhs: Decimal) -> i128 {
            lhs.integer as i128 * FRACTIONAL_PART_DENOMINATOR as i128 + lhs.fractional as i128
        }

        let seed = thread_rng().r#gen();
        let mut rng = SmallRng::seed_from_u64(seed);
        eprintln!("Running with seed: {seed}");

        let range = as_i128(Decimal::MIN)..=as_i128(Decimal::MAX);
        for _ in 0..1_000_000 {
            let lhs = random_decimal(&mut rng);
            let rhs = random_decimal(&mut rng);

            if as_i128(lhs).checked_add(as_i128(rhs)).is_some_and(|res| range.contains(&res)) {
                assert_eq!(as_i128(lhs + rhs), as_i128(lhs) + as_i128(rhs), "{:?} + {:?} != {:?}", lhs, rhs, lhs + rhs);
            }
            if as_i128(lhs).checked_sub(as_i128(rhs)).is_some_and(|res| range.contains(&res)) {
                assert_eq!(as_i128(lhs - rhs), as_i128(lhs) - as_i128(rhs), "{:?} - {:?} != {:?}", lhs, rhs, lhs - rhs);
            }

            // two random decimal numbers will almost always overflow on multiplication
            let rhs = random_small_decimal(&mut rng);

            if as_i128(lhs).checked_mul(rhs.integer as i128).is_some_and(|res| range.contains(&res))
                && as_i128(lhs).checked_mul(rhs.integer as i128 + 1).is_some_and(|res| range.contains(&res))
            {
                let lhs_i128 = as_i128(lhs);
                let rhs_i128 = as_i128(rhs);

                let sign = lhs_i128.signum() * rhs_i128.signum();

                let abs_lhs_u128 = lhs_i128.unsigned_abs();
                let abs_rhs_u128 = rhs_i128.unsigned_abs();

                let mul = unsigned_bigint_mul(as_unsigned_bigint(abs_lhs_u128), as_unsigned_bigint(abs_rhs_u128));
                let bigint_mul_result = sign
                    * ((mul[0] >= FRACTIONAL_PART_DENOMINATOR / 2) as i128
                        + mul[1] as i128
                        + mul[2] as i128 * FRACTIONAL_PART_DENOMINATOR as i128);

                assert_eq!(as_i128(lhs * rhs), bigint_mul_result, "{:?} * {:?} != {:?}", lhs, rhs, lhs * rhs);
            }

            // can only divide by u64
            let rhs = rng.gen_range(1..=FRACTIONAL_PART_DENOMINATOR);
            if as_i128(lhs).checked_div(rhs as i128).is_some_and(|res| range.contains(&res)) {
                assert_eq!(as_i128(lhs / rhs), as_i128(lhs) / rhs as i128, "{:?} / {:?} != {:?}", lhs, rhs, lhs / rhs);
            }
        }
    }

    const DENOMINATOR_U128: u128 = FRACTIONAL_PART_DENOMINATOR as u128;

    fn as_unsigned_bigint(int: u128) -> Vec<u64> {
        vec![(int % DENOMINATOR_U128) as u64, (int / DENOMINATOR_U128) as u64]
    }

    fn unsigned_bigint_mul(lhs: Vec<u64>, rhs: Vec<u64>) -> Vec<u64> {
        fn unsigned_bigint_add(lhs: Vec<u64>, rhs: Vec<u64>) -> Vec<u64> {
            let mut carry = 0;
            (0..=usize::max(lhs.len(), rhs.len()))
                .map(|index| {
                    let left = *lhs.get(index).unwrap_or(&0);
                    let right = *rhs.get(index).unwrap_or(&0);
                    let wide_res = left as u128 + right as u128 + carry as u128;
                    carry = (wide_res / DENOMINATOR_U128) as u64;
                    (wide_res % DENOMINATOR_U128) as u64
                })
                .collect()
        }

        fn bigint_mul_u64(lhs: Vec<u64>, rhs: u64) -> Vec<u64> {
            let mut buf = Vec::new();
            for (i, left) in lhs.into_iter().enumerate() {
                let mut bigint = vec![0; i];
                let wide_res = left as u128 * rhs as u128;
                bigint.extend([(wide_res % DENOMINATOR_U128) as u64, (wide_res / DENOMINATOR_U128) as u64]);
                buf = unsigned_bigint_add(buf, bigint);
            }
            buf
        }

        let mut buf = Vec::new();
        for (i, left) in lhs.into_iter().enumerate() {
            let mut bigint = vec![0; i];
            bigint.extend(bigint_mul_u64(rhs.clone(), left));
            buf = unsigned_bigint_add(buf, bigint);
        }
        buf
    }
}
