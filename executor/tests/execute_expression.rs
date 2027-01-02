/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::collections::HashMap;

use answer::variable::Variable;
use compiler::annotation::expression::{
    ExpressionCompileError,
    compiled_expression::{ExecutableExpression, ExpressionValueType},
    expression_compiler::ExpressionCompilationContext,
    instructions::ExpressionEvaluationError,
};
use encoding::value::{
    decimal_value::{Decimal, FRACTIONAL_PART_DENOMINATOR_LOG10},
    value::Value,
    value_type::ValueTypeCategory,
};
use executor::read::expression_executor::{ExpressionValue, evaluate_expression};
use ir::{
    RepresentationError,
    pattern::{
        constraint::Constraint,
        variable_category::{VariableCategory, VariableOptionality},
    },
    pipeline::{ParameterRegistry, function_signature::HashMapFunctionSignatureIndex},
    translation::{PipelineTranslationContext, match_::translate_match},
};
use itertools::Itertools;
use typeql::query::stage::Stage;

#[derive(Debug)]
pub enum PatternDefitionOrExpressionCompileError {
    PatternDefinition { source: Box<RepresentationError> },
    ExpressionCompilation { source: Box<ExpressionCompileError> },
}

impl From<Box<RepresentationError>> for PatternDefitionOrExpressionCompileError {
    fn from(value: Box<RepresentationError>) -> Self {
        Self::PatternDefinition { source: value }
    }
}

impl From<Box<ExpressionCompileError>> for PatternDefitionOrExpressionCompileError {
    fn from(value: Box<ExpressionCompileError>) -> Self {
        Self::ExpressionCompilation { source: value }
    }
}

fn compile_expression_via_match(
    s: &str,
    variable_types: HashMap<&str, ExpressionValueType>,
) -> Result<
    (HashMap<String, Variable>, ExecutableExpression<Variable>, ParameterRegistry),
    PatternDefitionOrExpressionCompileError,
> {
    let query = format!("match let $x = {}; select $x;", s);
    // Avoid unbound variable errors
    let input_variable_categories = variable_types
        .iter()
        .map(|(name, _)| ((*name).to_owned(), None, (VariableCategory::Value, VariableOptionality::Required)))
        .collect();
    let (mut translation_context, _) = PipelineTranslationContext::new_function_pipeline(input_variable_categories)
        .expect("Expected function transaction context");
    let mut value_parameters = ParameterRegistry::new();
    if let Stage::Match(match_) =
        typeql::parse_query(query.as_str()).unwrap().into_structure().into_pipeline().stages.first().unwrap()
    {
        let block = translate_match(
            &mut translation_context,
            &mut value_parameters,
            &HashMapFunctionSignatureIndex::empty(),
            match_,
        )?
        .finish()?;
        let variable_mapping = variable_types
            .keys()
            .map(|&name| (name.to_owned(), translation_context.get_variable(name).unwrap()))
            .collect::<HashMap<_, _>>();
        let variable_types_mapped = variable_types
            .into_iter()
            .map(|(name, type_)| (translation_context.get_variable(name).unwrap(), type_))
            .collect::<HashMap<_, _>>();

        let expression_binding = match &block.conjunction().constraints()[0] {
            Constraint::ExpressionBinding(binding) => binding,
            _ => unreachable!(),
        };
        let compiled = ExpressionCompilationContext::compile(expression_binding.expression(), &variable_types_mapped)?;
        Ok((variable_mapping, compiled, value_parameters))
    } else {
        unreachable!();
    }
}

macro_rules! as_value {
    ($actual:expr) => {
        match $actual {
            ExpressionValue::Single(value) => value,
            _ => panic!("Called as_value on an expression that was a list"),
        }
    };
}

macro_rules! as_list {
    ($actual:expr) => {
        match $actual {
            ExpressionValue::List(list) => list,
            _ => panic!("Called as_value on an expression that was a list"),
        }
    };
}

#[test]
fn test_basic() {
    {
        let (_, expr, params) = compile_expression_via_match("3 - 5", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(-2));
    }

    {
        let (_, expr, params) = compile_expression_via_match("7.0e0 + 9.0e0", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Double(16.0));
    }

    {
        let (vars, expr, params) = compile_expression_via_match(
            "$a + $b",
            HashMap::from([
                ("a", ExpressionValueType::Single(ValueTypeCategory::Integer.try_into_value_type().unwrap())),
                ("b", ExpressionValueType::Single(ValueTypeCategory::Integer.try_into_value_type().unwrap())),
            ]),
        )
        .unwrap();
        let [a, b] = ["a", "b"].map(|name| *vars.get(name).unwrap());

        let inputs = HashMap::from([
            (a, ExpressionValue::Single(Value::Integer(2))),
            (b, ExpressionValue::Single(Value::Integer(5))),
        ]);
        let result = evaluate_expression(&expr, inputs, &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(7));
    }
}

#[test]
fn test_ops_integer_double() {
    // Integer ops
    {
        {
            let (_, expr, params) = compile_expression_via_match("12 + 4", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Integer(16));
        }
        {
            let (_, expr, params) = compile_expression_via_match("12 - 4", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Integer(8));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12 * 4", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Integer(48));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12 / 4", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(3.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12 % 5", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Integer(2));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12 ^ 4", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(f64::powf(12.0, 4.0)));
        }
    }

    // Double ops
    {
        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 + 4.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(16.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 - 4.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(8.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 * 4.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(48.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 / 4.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(3.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 % 5.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(2.0));
        }

        {
            let (_, expr, params) = compile_expression_via_match("12.0e0 ^ 4.0e0", HashMap::new()).unwrap();
            let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
            assert_eq!(as_value!(result), Value::Double(f64::powf(12.0, 4.0)));
        }
    }

    // Integer-double cast ops
    {
        let (_, expr, params) = compile_expression_via_match("12.0e0 + 4", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Double(16.0));
    }

    {
        let (_, expr, params) = compile_expression_via_match("12 + 4.0e0", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Double(16.0));
    }
}

#[test]
fn test_integer_modulo_is_euclidean() {
    for (expression, expected) in [("12 % 5", 2), ("-12 % 5", 3), ("12 % -5", 2), ("-12 % -5", 3)] {
        let (_, expr, params) = compile_expression_via_match(expression, HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(expected), "{expression}");
    }
}

#[test]
fn test_integer_modulo_by_zero_errors() {
    let (_, expr, params) = compile_expression_via_match("12 % 0", HashMap::new()).unwrap();
    let result = evaluate_expression(&expr, HashMap::new(), &params);
    assert!(matches!(result, Err(ExpressionEvaluationError::CheckedOperationFailed { .. })));
}

#[test]
fn test_integer_modulo_overflow_errors() {
    // i64::MIN % -1
    let (_, expr, params) = compile_expression_via_match("(-9223372036854775807 - 1) % -1", HashMap::new()).unwrap();
    let result = evaluate_expression(&expr, HashMap::new(), &params);
    assert!(matches!(result, Err(ExpressionEvaluationError::CheckedOperationFailed { .. })));
}

#[test]
fn test_results_past_the_limit_error() {
    const INTEGER_MIN: &str = "(-9223372036854775807 - 1)";
    const DECIMAL_MIN: &str = "(-9223372036854775807.0dec - 1.0dec)";
    for expression in [
        "9000000000000000000.0dec + 9000000000000000000.0dec".to_owned(),
        "9223372036854775807.5dec + 0.5dec".to_owned(),
        "-9000000000000000000.0dec - 9000000000000000000.0dec".to_owned(),
        "9000000000000000000.0dec * 9000000000000000000.0dec".to_owned(),
        "5000000000.0dec * 5000000000.0dec".to_owned(),
        format!("{DECIMAL_MIN} * -1.0dec"),
        format!("abs({INTEGER_MIN})"),
        format!("abs({DECIMAL_MIN})"),
        "ceil(9223372036854775807.5dec)".to_owned(),
        "round(9223372036854775807.5dec)".to_owned(),
        "ceil(1e300)".to_owned(),
        "round(1e300)".to_owned(),
        "floor(1e300)".to_owned(),
        "floor(-1e300)".to_owned(),
        "ceil(9223372036854775808.0e0)".to_owned(),
    ] {
        let (_, expr, params) = compile_expression_via_match(&expression, HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params);
        assert!(matches!(result, Err(ExpressionEvaluationError::CheckedOperationFailed { .. })), "{expression}");
    }
}

#[test]
fn test_results_at_the_limit_are_computed() {
    const HALF: u64 = 5 * 10u64.pow(FRACTIONAL_PART_DENOMINATOR_LOG10 - 1);
    for (expression, expected) in [
        ("9223372036854775807.0dec + 0.5dec", Value::Decimal(Decimal::new(i64::MAX, HALF))),
        ("-9223372036854775807.0dec - 1.0dec", Value::Decimal(Decimal::MIN)),
        ("-9223372036854775807.5dec + 9223372036854775807.5dec", Value::Decimal(Decimal::new(0, 0))),
        // the integer parts are -3 and 3074457345618258603: their product is past the limit, the result is not
        ("-2.5dec * 3074457345618258603.0dec", Value::Decimal(Decimal::new(-7686143364045646508, HALF))),
        (
            "-4611686018427387904.2dec * 1.9999999999999999999dec",
            Value::Decimal(Decimal::new(i64::MIN, 611686018427387904)),
        ),
        ("abs(-9223372036854775807)", Value::Integer(i64::MAX)),
        ("abs(-9223372036854775807.5dec)", Value::Decimal(Decimal::new(i64::MAX, HALF))),
        ("ceil(9223372036854775806.5dec)", Value::Integer(i64::MAX)),
        ("round(9223372036854775807.4dec)", Value::Integer(i64::MAX)),
        ("floor(9223372036854775807.5dec)", Value::Integer(i64::MAX)),
        ("floor(-9223372036854775808.0e0)", Value::Integer(i64::MIN)),
    ] {
        let (_, expr, params) = compile_expression_via_match(expression, HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), expected, "{expression}");
    }
}

#[test]
fn test_functions() {
    {
        let (_, expr, params) = compile_expression_via_match("floor(2.5e0)", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(2));
    }

    {
        let (_, expr, params) = compile_expression_via_match("ceil(2.5e0)", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(3));
    }

    {
        let (_, expr, params) = compile_expression_via_match("round(2.5e0)", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(2));
    }

    {
        let (_, expr, params) = compile_expression_via_match("round(3.5e0)", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(4));
    }

    let err = compile_expression_via_match("round(3.5e0, 4.5e0)", HashMap::new()).unwrap_err();
    let PatternDefitionOrExpressionCompileError::PatternDefinition { source } = err else {
        panic!("wrong error type");
    };
    assert!(matches!(*source, RepresentationError::ExpressionBuiltinArgumentCountMismatch { .. }));
}

#[test]
fn list_ops() {
    {
        let (_, expr, params) = compile_expression_via_match("[12,34]", HashMap::new()).unwrap();
        let result = evaluate_expression(&expr, HashMap::new(), &params).unwrap();
        assert_eq!(&*as_list!(result), &[Value::Integer(12), Value::Integer(34)]);
    }

    {
        let (vars, expr, params) = compile_expression_via_match(
            "$y[1]",
            HashMap::from([(
                "y",
                ExpressionValueType::List(ValueTypeCategory::Integer.try_into_value_type().unwrap()),
            )]),
        )
        .unwrap();
        let y = ["y"].into_iter().map(|name| *vars.get(name).unwrap()).exactly_one().unwrap();

        let inputs = HashMap::from([(
            y,
            ExpressionValue::List([Value::Integer(56), Value::Integer(78), Value::Integer(90)].into()),
        )]);
        let result = evaluate_expression(&expr, inputs, &params).unwrap();
        assert_eq!(as_value!(result), Value::Integer(78));
    }

    {
        let (vars, expr, params) = compile_expression_via_match(
            "$y[1..3]",
            HashMap::from([(
                "y",
                ExpressionValueType::List(ValueTypeCategory::Integer.try_into_value_type().unwrap()),
            )]),
        )
        .unwrap();
        let y = ["y"].into_iter().map(|name| *vars.get(name).unwrap()).exactly_one().unwrap();

        let inputs = HashMap::from([(
            y,
            ExpressionValue::List(
                [Value::Integer(9), Value::Integer(87), Value::Integer(65), Value::Integer(43)].into(),
            ),
        )]);
        let result = evaluate_expression(&expr, inputs, &params).unwrap();
        assert_eq!(&*as_list!(result), &[Value::Integer(87), Value::Integer(65)]);
    }
}
