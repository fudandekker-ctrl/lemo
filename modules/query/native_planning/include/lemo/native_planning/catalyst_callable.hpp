#pragma once
#include <string_view>
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
namespace lemo {
namespace catalyst { class NativeScalarUDF; class Expression; class ApplyFunctionExpression; }
// Local slot zero belongs to an indexed list lambda. The enclosing expression
// owns the snapshot, so compiling this slot needs no separate serialization.
struct BoundLambdaIndex {
    duckdb::unique_ptr<duckdb::Expression> expression;
    NativeScalarSelection selection;
};
BoundLambdaIndex bind_native_lambda_index(duckdb::Connection &);
// Qualify the permanent scalar UDF against its real native definition. This
// neither evaluates arguments nor manufactures bindings for unknown functions.
void qualify_native_scalar_udf(const catalyst::NativeScalarUDF &);
// Bind one native scalar function to argument slot zero, then freeze only its
// native definition. Native function environment provisioning stays explicit.
catalyst::NativeCallablePtr bind_native_callable(duckdb::Connection &, const std::string &schema,
    const std::string &name, catalyst::AnnotatedType argument);
// Type-only scalar binding for the complete argument sequence, including zero
// arguments. Constant-dependent binding and logical result annotations need
// their own qualified provider; this entry never evaluates actual children.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_scalar_function(
    duckdb::Connection &, const std::string &schema, const std::string &name,
    std::vector<catalyst::AnnotatedType> arguments);
// Explicit ingress identity. Generic catalog lookup cannot confer this qualification.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_query_builtin(
    duckdb::Connection &, std::string_view logical_name, std::vector<catalyst::AnnotatedType> arguments);
bool is_native_utf8_encoding_function(const catalyst::NativeScalarFunction &);
bool is_native_utf8_decoding_function(const catalyst::NativeScalarFunction &);
bool is_native_hex_function(const catalyst::NativeScalarFunction &);
bool is_native_bin_function(const catalyst::NativeScalarFunction &);
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_codepoint_reverse(duckdb::Connection &);
bool is_native_codepoint_reverse(const catalyst::NativeScalarFunction &);
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_date_text_normalization(duckdb::Connection &);
bool is_native_date_text_normalization(const catalyst::NativeScalarFunction &);
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_spark_date_format(duckdb::Connection &);
bool is_native_spark_date_format(const catalyst::NativeScalarFunction &);
bool is_native_make_date_function(const catalyst::NativeScalarFunction &);
bool is_native_unhex_function(const catalyst::NativeScalarFunction &);
bool is_native_full_match_function(const catalyst::NativeScalarFunction &);
// Numeric TRUNC uses a standard ApplyFunctionExpression; it is not Spark TruncDate.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_trunc_function(duckdb::Connection &,
    std::vector<catalyst::AnnotatedType>, catalyst::PlanningBorrow<const catalyst::Expression> frozen_precision = {});
bool is_native_trunc_function(const catalyst::NativeScalarFunction &);
void qualify_native_trunc_application(duckdb::Connection &, const catalyst::ApplyFunctionExpression &);
duckdb::unique_ptr<duckdb::Expression> compile_native_trunc_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed literal field + native DATE/TIMESTAMP/TIME/INTERVAL binding, including
// constant-NULL pruning. PG ingress type admission remains a separate boundary.
catalyst::PlanningBorrow<const catalyst::Expression> bind_native_extract_replacement(duckdb::Connection &,
    const duckdb::Value &, catalyst::PlanningBorrow<const catalyst::Expression>);
bool is_native_extract_function(const catalyst::NativeScalarFunction &);
// Qualified three-argument LIKE builtin for SQL escape expressions that the
// fixed-char standard Like node cannot represent. No generic UDF admission.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_like_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_like_function(const catalyst::NativeScalarFunction &);
// A transient view of an existing binding. Some nodes compile through a
// replacement or a frozen template instead of rebinding the actual arguments.
struct NativeStringBinding {
    catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> function;
    using Compile = duckdb::unique_ptr<duckdb::Expression> (*)(duckdb::Connection &,
        const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
    Compile compile = nullptr;
    explicit operator bool() const { return bool(function); }
};
NativeStringBinding native_string_binding(const catalyst::Expression &);
// Fixed native text Substring definition; arguments are VARCHAR/BIGINT/BIGINT.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_substring_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_substring_function(const catalyst::NativeScalarFunction &);
// Fixed native text REPEAT. Count is BIGINT; result is VARCHAR.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_repeat_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_repeat_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_repeat_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native STRPOS/INSTR definition, plain VARCHAR/VARCHAR -> BIGINT.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_instr_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_instr_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_instr_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native text REPLACE, plain VARCHAR/VARCHAR/VARCHAR -> VARCHAR.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_replace_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_replace_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_replace_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native one/two-argument text TRIM; omission preserves Unicode Zs default.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_trim_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_trim_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_trim_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native one/two-argument LTRIM; only the leading edge is trimmed.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_ltrim_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_ltrim_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_ltrim_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native one/two-argument RTRIM; only the trailing edge is trimmed.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rtrim_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_rtrim_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_rtrim_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native text LPAD: VARCHAR/INTEGER/VARCHAR -> VARCHAR, including errors.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_lpad_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_lpad_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_lpad_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native text RPAD: VARCHAR/INTEGER/VARCHAR -> VARCHAR, including errors.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rpad_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_rpad_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_rpad_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native text LEFT: VARCHAR/BIGINT -> VARCHAR, including negative counts.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_left_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_left_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_left_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Fixed native text RIGHT: VARCHAR/BIGINT -> VARCHAR, including negative counts.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_concat_ws_function(duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_concat_ws_function(const catalyst::NativeScalarFunction &);
// Native text reverse uses grapheme clusters; source Reverse's unbound adapter is codepoint-based.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_reverse_function(duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_reverse_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_reverse_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_right_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_right_function(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> compile_native_right_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Precision-independent native ROUND. Only plain signed integral/FLOAT/DOUBLE
// value types and INTEGER precision; no constant-dependent DECIMAL result.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_round_function(
    duckdb::Connection &, std::vector<catalyst::AnnotatedType>);
bool is_native_round_function(const catalyst::NativeScalarFunction &);
// Rebind complete compiled arguments through the authenticated builtin binder,
// preserving its constant-NULL pruning instead of blindly substituting slots.
duckdb::unique_ptr<duckdb::Expression> compile_native_round_function(duckdb::Connection &,
    const catalyst::NativeScalarFunction &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
// Empty optional means no key transformation is needed. Nonempty definitions
// preserve the native collation key and must be paired with first(original).
std::optional<catalyst::NativeCallablePtr> bind_native_grouping_callable(duckdb::Connection &, catalyst::AnnotatedType);
bool is_native_grouping_callable(const catalyst::NativeScalarFunction &);
// OrderedFilterCallable restores recursively to native invoke/CASE. The input
// is computed once; only TRUE inner rows call outer; NULL predicates reject.
// Leaf snapshot environment checks and native exception/volatility remain.
duckdb::unique_ptr<duckdb::Expression> restore_native_scalar_function(duckdb::Connection &, const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> restore_native_callable(duckdb::Connection &, const catalyst::NativeScalarCallable &);
} // namespace lemo
