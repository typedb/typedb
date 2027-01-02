/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::{borrow::Cow, marker::PhantomData};

use encoding::value::{decimal_value::Decimal, value::NativeValueConvertible};

use crate::annotation::expression::{
    ExpressionCompileError,
    expression_compiler::ExpressionCompilationContext,
    instructions::{
        CompilableExpression, ExpressionEvaluationError, ExpressionInstruction, check_operation,
        op_codes::ExpressionOpCode,
    },
};

pub trait UnaryExpression<'a> {
    type T1: NativeValueConvertible<'a>;
    type R: NativeValueConvertible<'a>;
    const OP_CODE: ExpressionOpCode;
    fn evaluate(a1: Self::T1) -> Result<Self::R, ExpressionEvaluationError>;
}

pub struct Unary<'a, E: UnaryExpression<'a>>(PhantomData<&'a E>);

impl<'a, E: UnaryExpression<'a>> ExpressionInstruction for Unary<'a, E> {
    const OP_CODE: ExpressionOpCode = E::OP_CODE;
}

impl<'a, E: UnaryExpression<'a>> CompilableExpression for Unary<'a, E> {
    fn validate_and_append(builder: &mut ExpressionCompilationContext<'_>) -> Result<(), Box<ExpressionCompileError>> {
        let a1 = builder.pop_type_single()?.category();
        if a1 != E::T1::VALUE_TYPE_CATEGORY {
            Err(Box::new(ExpressionCompileError::ExpressionMismatchedValueType {
                op_code: E::OP_CODE,
                expected: E::T1::VALUE_TYPE_CATEGORY,
                actual: a1,
            }))?;
        }
        builder.push_type_single(E::R::VALUE_TYPE_CATEGORY.try_into_value_type().unwrap());
        builder.append_instruction(Self::OP_CODE);
        Ok(())
    }
}

macro_rules! unary_instruction {
    ( $lt:lifetime $( $name:ident($a1:ident: $t1:ty) -> $r:ty $impl_code:block )* ) => {
        paste::paste!{
            $(
            pub type $name<$lt> = Unary<$lt, [<$name Impl>]>;
            pub struct [<$name Impl>] {}
            impl<$lt> UnaryExpression<$lt> for [<$name Impl>] {
                const OP_CODE: ExpressionOpCode = ExpressionOpCode::$name;
                type T1 = $t1;
                type R = $r;
                fn evaluate($a1: $t1) -> Result<$r, ExpressionEvaluationError> {
                    $impl_code
                }
            })*
        }
    };
}

unary_instruction! { 'a
    MathAbsInteger(a1: i64) -> i64 { check_operation(i64::checked_abs(a1), "abs") }
    MathAbsDouble(a1: f64) -> f64 { Ok(f64::abs(a1)) }
    MathAbsDecimal(a1: Decimal) -> Decimal { check_operation(Decimal::checked_abs(a1), "abs") }

    MathRoundDouble(a1: f64) -> i64 { check_operation(double_to_integer(f64::round_ties_even(a1)), "round") }
    MathCeilDouble(a1: f64) -> i64 { check_operation(double_to_integer(f64::ceil(a1)), "ceil") }
    MathFloorDouble(a1: f64) -> i64 { check_operation(double_to_integer(f64::floor(a1)), "floor") }

    MathRoundDecimal(a1: Decimal) -> i64 { check_operation(Decimal::checked_round(a1), "round") }
    MathCeilDecimal(a1: Decimal) -> i64 { check_operation(Decimal::checked_ceil(a1), "ceil") }
    MathFloorDecimal(a1: Decimal) -> i64 { Ok(Decimal::floor(a1)) }

    LenString(a1: Cow<'a, str>) -> i64 {
        let len = a1.chars().count();
        len.try_into().map_err(|_| ExpressionEvaluationError::OverlongString { len })
    }

    MathLog10Integer(a1: i64) -> f64 { Ok((a1 as f64).log10()) }
    MathLog10Double(a1: f64) -> f64 { Ok(a1.log10()) }
}

fn double_to_integer(value: f64) -> Option<i64> {
    // `as` saturates. i64::MAX is not a double, so the upper limit is 2^63, excluded.
    const LIMIT: f64 = -(i64::MIN as f64);
    (-LIMIT..LIMIT).contains(&value).then_some(value as i64)
}
