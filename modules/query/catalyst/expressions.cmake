# Included from the project root; source paths remain root-relative.
lemo_module(lemo_catalyst_expressions
  modules/query/catalyst/src/connector/expressions/expression.cpp
  modules/query/catalyst/src/connector/expressions/aggregate/aggregate_func.cpp
  modules/query/catalyst/src/catalog/functions/function.cpp
  modules/query/catalyst/src/errors/data_type_errors_base.cpp
  modules/query/catalyst/src/expressions/variable_reference.cpp
  modules/query/catalyst/src/expressions/expressions_evaluator.cpp
  modules/query/catalyst/src/expressions/pretty_function_expression.cpp
  modules/query/catalyst/src/expressions/python_udaf.cpp
  modules/query/catalyst/src/expressions/native_scalar_udf.cpp
  modules/query/catalyst/src/expressions/transform_expression.cpp
  modules/query/catalyst/src/expressions/element_at.cpp
  modules/query/catalyst/src/expressions/v2_expression_builder.cpp
  modules/query/catalyst/src/expressions/variant/variant_path.cpp
  modules/query/catalyst/src/expressions/variant/variant_get.cpp
  modules/query/catalyst/src/expressions/schema_pruning.cpp
  modules/query/catalyst/src/expressions/selected_field.cpp
  modules/query/catalyst/src/expressions/projection_over_schema.cpp
  modules/query/catalyst/src/analysis/analysis_exception.cpp modules/query/catalyst/src/expressions/regexp_expressions.cpp modules/query/catalyst/src/expressions/datetime_expressions.cpp modules/query/catalyst/src/expressions/nth_value.cpp modules/query/catalyst/src/expressions/ranking_window_functions.cpp modules/query/catalyst/src/expressions/least.cpp modules/query/catalyst/src/expressions/constraint_expressions.cpp modules/query/catalyst/src/expressions/normalize_nan_and_zero.cpp modules/query/catalyst/src/expressions/replicate_rows.cpp modules/query/catalyst/src/expressions/with.cpp modules/query/catalyst/src/expressions/map_sort.cpp modules/query/catalyst/src/expressions/collation_key.cpp modules/query/catalyst/src/expressions/grouping.cpp modules/query/catalyst/src/expressions/sub_expr_utils.cpp modules/query/catalyst/src/expressions/expression_info.cpp modules/query/catalyst/src/analysis/unresolved_function.cpp modules/query/catalyst/src/util/string_utils.cpp modules/query/catalyst/src/expressions/string_expressions.cpp modules/query/catalyst/src/expressions/higher_order_functions.cpp modules/query/catalyst/src/expressions/transform_values.cpp  modules/query/catalyst/src/expressions/lambda_function.cpp modules/query/catalyst/src/analysis/alias_resolution.cpp modules/query/catalyst/src/analysis/unresolved_alias.cpp
  modules/query/catalyst/src/expressions/pretty_attribute.cpp modules/query/catalyst/src/expressions/objects/assert_not_null.cpp modules/query/catalyst/src/util/pretty_expression.cpp modules/query/catalyst/src/expressions/expr_id.cpp
  modules/query/catalyst/src/expressions/metadata.cpp modules/query/catalyst/src/expressions/type_annotations.cpp modules/query/catalyst/src/expressions/metadata_attribute.cpp
  modules/query/catalyst/src/expressions/attribute_resolution.cpp modules/query/catalyst/src/expressions/attribute_name_parser.cpp
  modules/query/catalyst/src/expressions/binary_comparison.cpp modules/query/catalyst/src/expressions/in.cpp modules/query/catalyst/src/expressions/in_set.cpp modules/query/catalyst/src/expressions/cast.cpp modules/query/catalyst/src/expressions/random_expressions.cpp modules/query/catalyst/src/expressions/format_expressions.cpp modules/query/catalyst/src/expressions/decimal_expressions.cpp modules/query/catalyst/src/expressions/parameters.cpp
  modules/query/catalyst/src/expressions/boolean_expressions.cpp modules/query/catalyst/src/expressions/commutative_expression.cpp modules/query/catalyst/src/expressions/aggregate/interfaces.cpp modules/query/catalyst/src/expressions/aggregate/native_aggregate.cpp modules/query/catalyst/src/expressions/apply_function_expression.cpp
  modules/query/catalyst/src/expressions/complex_type_creator.cpp modules/query/catalyst/src/expressions/collection_creators.cpp modules/query/catalyst/src/util/schema_utils.cpp modules/query/catalyst/src/expressions/collection_operations.cpp modules/query/catalyst/src/expressions/arithmetic.cpp modules/query/catalyst/src/expressions/math_expressions.cpp modules/query/catalyst/src/expressions/generators.cpp modules/query/catalyst/src/expressions/update_fields.cpp modules/query/catalyst/src/expressions/complex_type_extractors.cpp
  modules/query/catalyst/src/expressions/expression.cpp modules/query/catalyst/src/expressions/expects_input_types.cpp modules/query/catalyst/src/expressions/sort_order.cpp modules/query/catalyst/src/expressions/window_expressions.cpp
  modules/query/catalyst/src/expressions/named_expression.cpp modules/query/catalyst/src/expressions/attribute_set.cpp
  modules/query/catalyst/src/expressions/bound_attribute.cpp modules/query/catalyst/src/expressions/equivalent_expressions.cpp modules/query/catalyst/src/expressions/expression_set.cpp modules/query/catalyst/src/expressions/alias_helper.cpp modules/query/catalyst/src/expressions/literal.cpp modules/query/catalyst/src/expressions/coalesce.cpp modules/query/catalyst/src/expressions/conditional_expressions.cpp)
target_link_libraries(lemo_catalyst_expressions PUBLIC lemo_catalyst lemo_duckdb_types)
