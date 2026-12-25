#pragma once
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/constant_evaluation.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include <duckdb/planner/bound_result_modifier.hpp>
#include "lemo/duckdb/semantic.hpp"
#include <utility>
#include <vector>

namespace lemo::catalyst { class Stack; class InSubquery; class Literal; }
namespace lemo {
// Task-local expression compilation after input layout is fixed. This adapter
// owns no global relational tree, SQL parser, rows, or execution state.
class CatalystExpressionCompiler {
public:
    // Filter compilation protects checked BIGINT offsets from native affine
    // comparison rewrites that could remove observable overflow errors.
    CatalystExpressionCompiler(duckdb::Connection &connection, catalyst::AttributeSeq input,
        bool preserve_checked_arithmetic = false)
        : connection_(connection), input_(std::move(input)), preserve_checked_arithmetic_(preserve_checked_arithmetic) {}
    int32_t input_ordinal(const catalyst::ExprId &id) const { return input_.index_of(id); }
    duckdb::unique_ptr<duckdb::Expression> compile(const catalyst::Expression::Ptr &) const;
    // Query-native evaluation services for Spark UnwrapCastInBinaryComparison.
    bool can_unwrap_numeric_cast(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    std::optional<std::tuple<std::optional<duckdb::Value>, int, int, int>> unwrap_numeric_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    std::optional<std::pair<std::vector<duckdb::Value>, bool>> unwrap_temporal_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    std::optional<bool> qualify_up_cast(const duckdb::LogicalType &source, const duckdb::LogicalType &target) const;
    std::optional<std::pair<duckdb::Value,int>> rounded_decimal_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    bool is_lossless_integral_decimal_cast(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    bool is_lossless_decimal_widening(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    std::optional<duckdb::Value> unwrap_decimal_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    bool is_lossless_boolean_numeric_cast(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    std::optional<std::pair<int,int>> boolean_numeric_literal_order(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    std::optional<std::pair<int,int>> boolean_floating_literal_order(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    bool is_lossless_boolean_integral_cast(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    // Column-domain proof, distinct from failure to represent one constant.
    bool is_lossless_floating_widening(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    // Native FLOAT order endpoints after a proved FLOAT -> DOUBLE round trip.
    int floating_comparison_endpoint(const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    // Non-exact finite literal: narrowed value and compare(original, roundtrip).
    std::optional<std::pair<duckdb::Value, int>> rounded_floating_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    // Exact constant inverse under a separately proved, builtin floating widening.
    std::optional<duckdb::Value> unwrap_floating_literal(
        const execution::PlanningBorrow<const catalyst::Cast> &,
        const execution::PlanningBorrow<const catalyst::Literal> &) const;
    bool is_safe_numeric_widening(const duckdb::LogicalType &source, const duckdb::LogicalType &target) const;
    execution::PlanningBorrow<const catalyst::Cast> bind_cast(const execution::PlanningBorrow<const catalyst::Cast> &) const;
    execution::PlanningBorrow<const catalyst::BinaryComparison> bind_comparison(const execution::PlanningBorrow<const catalyst::BinaryComparison> &) const;
    execution::PlanningBorrow<const catalyst::BinaryComparison> bind_equality(const execution::PlanningBorrow<const catalyst::BinaryComparison> &) const;
    execution::PlanningBorrow<const catalyst::InSubquery> bind_in_subquery(const execution::PlanningBorrow<const catalyst::InSubquery> &) const;
    execution::PlanningBorrow<const catalyst::In> bind_in(const execution::PlanningBorrow<const catalyst::In> &) const;
    execution::PlanningBorrow<const catalyst::InSet> bind_in_set(const execution::PlanningBorrow<const catalyst::InSet> &) const;
    execution::PlanningBorrow<const catalyst::SortOrder> bind_order(const execution::PlanningBorrow<const catalyst::SortOrder> &) const;
    execution::PlanningBorrow<const catalyst::SpecifiedWindowFrame> bind_window_frame(const execution::PlanningBorrow<const catalyst::SpecifiedWindowFrame> &) const;
    execution::PlanningBorrow<const catalyst::WindowSpecDefinition> bind_window_spec(const execution::PlanningBorrow<const catalyst::WindowSpecDefinition> &) const;
    execution::PlanningBorrow<const catalyst::UpdateFields> bind_update_fields(const execution::PlanningBorrow<const catalyst::UpdateFields> &) const;
    execution::PlanningBorrow<const catalyst::Stack> bind_stack(const execution::PlanningBorrow<const catalyst::Stack> &) const;
    execution::PlanningBorrow<const catalyst::CreateNamedStruct> bind_named_struct(const execution::PlanningBorrow<const catalyst::CreateNamedStruct> &) const;
    std::optional<catalyst::AnnotatedType> find_subquery_comparison_type(
        const catalyst::AnnotatedType &, const catalyst::AnnotatedType &) const;
    std::optional<catalyst::AnnotatedType> find_unpivot_type(const std::vector<catalyst::AnnotatedType> &) const;
    std::optional<catalyst::AnnotatedType> find_set_operation_type(const std::vector<catalyst::AnnotatedType> &, bool can_contain_nulls = false) const;
    catalyst::TypeCheckResult check_grouping_type(const duckdb::LogicalType &) const;
    duckdb::BoundOrderByNode compile_order(const catalyst::SortOrder &) const;
    bool map_lookup_rewrite_keys_safe(const catalyst::CreateMap &, const catalyst::Expression::Ptr &) const;
    catalyst::ConstantEvaluation evaluate_for_folding(const catalyst::Expression::Ptr &) const;
    duckdb::Value evaluate_constant(const catalyst::Expression::Ptr &) const;
private:
    struct CompilationScope;
    // An engaged null expression is a matched reference requiring lexical capture.
    using CompileMatch = std::optional<duckdb::unique_ptr<duckdb::Expression>>;
    CompileMatch compile_scalar_and_string(const catalyst::Expression::Ptr &, CompilationScope &) const;
    CompileMatch compile_lambda_and_higher_order(const catalyst::Expression::Ptr &, CompilationScope &) const;
    CompileMatch compile_scalar_adapters(const catalyst::Expression::Ptr &, CompilationScope &) const;
    CompileMatch compile_binary_arithmetic(const catalyst::Expression::Ptr &, CompilationScope &) const;
    CompileMatch compile_arithmetic_and_predicates(const catalyst::Expression::Ptr &, CompilationScope &) const;
    CompileMatch compile_collection_and_conditional(const catalyst::Expression::Ptr &, CompilationScope &) const;
    duckdb::unique_ptr<duckdb::Expression> compile_bound(const catalyst::Expression::Ptr &, CompilationScope &) const;
    duckdb::Connection &connection_;
    const catalyst::AttributeSeq input_;
    // The owner frame fixes this input layout. Lambda parameters and captures stay local.
    mutable std::vector<duckdb::LogicalType> input_types_;
    const bool preserve_checked_arithmetic_;
};
} // namespace lemo
