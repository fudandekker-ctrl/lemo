#pragma once
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/update_fields.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/in.hpp"
#include "cspark/catalyst/expressions/in_set.hpp"
#include <duckdb/planner/bound_result_modifier.hpp>
#include "cspark/duckdb/semantic.hpp"

namespace cspark::catalyst { class Stack; class InSubquery; }
namespace cspark {
// Task-local expression compilation after input layout is fixed. This adapter
// owns no global relational tree, SQL parser, rows, or execution state.
class CatalystExpressionCompiler {
public:
    CatalystExpressionCompiler(duckdb::Connection &connection, const catalyst::AttributeSeq &input)
        : connection_(connection), input_(input) {}
    duckdb::unique_ptr<duckdb::Expression> compile(const catalyst::Expression::Ptr &) const;
    std::optional<bool> qualify_up_cast(const duckdb::LogicalType &source, const duckdb::LogicalType &target) const;
    bool is_safe_numeric_widening(const duckdb::LogicalType &source, const duckdb::LogicalType &target) const;
    std::shared_ptr<const catalyst::Cast> bind_cast(const std::shared_ptr<const catalyst::Cast> &) const;
    std::shared_ptr<const catalyst::BinaryComparison> bind_comparison(const std::shared_ptr<const catalyst::BinaryComparison> &) const;
    std::shared_ptr<const catalyst::BinaryComparison> bind_equality(const std::shared_ptr<const catalyst::BinaryComparison> &) const;
    std::shared_ptr<const catalyst::InSubquery> bind_in_subquery(const std::shared_ptr<const catalyst::InSubquery> &) const;
    std::shared_ptr<const catalyst::In> bind_in(const std::shared_ptr<const catalyst::In> &) const;
    std::shared_ptr<const catalyst::InSet> bind_in_set(const std::shared_ptr<const catalyst::InSet> &) const;
    std::shared_ptr<const catalyst::SortOrder> bind_order(const std::shared_ptr<const catalyst::SortOrder> &) const;
    std::shared_ptr<const catalyst::SpecifiedWindowFrame> bind_window_frame(const std::shared_ptr<const catalyst::SpecifiedWindowFrame> &) const;
    std::shared_ptr<const catalyst::WindowSpecDefinition> bind_window_spec(const std::shared_ptr<const catalyst::WindowSpecDefinition> &) const;
    std::shared_ptr<const catalyst::UpdateFields> bind_update_fields(const std::shared_ptr<const catalyst::UpdateFields> &) const;
    std::shared_ptr<const catalyst::Stack> bind_stack(const std::shared_ptr<const catalyst::Stack> &) const;
    std::shared_ptr<const catalyst::CreateNamedStruct> bind_named_struct(const std::shared_ptr<const catalyst::CreateNamedStruct> &) const;
    std::optional<catalyst::AnnotatedType> find_unpivot_type(const std::vector<catalyst::AnnotatedType> &) const;
    std::optional<catalyst::AnnotatedType> find_set_operation_type(const std::vector<catalyst::AnnotatedType> &, bool can_contain_nulls = false) const;
    catalyst::TypeCheckResult check_grouping_type(const duckdb::LogicalType &) const;
    duckdb::BoundOrderByNode compile_order(const catalyst::SortOrder &) const;
    bool map_lookup_rewrite_keys_safe(const catalyst::CreateMap &, const catalyst::Expression::Ptr &) const;
    catalyst::ConstantEvaluation evaluate_for_folding(const catalyst::Expression::Ptr &) const;
    duckdb::Value evaluate_constant(const catalyst::Expression::Ptr &) const;
private:
    struct CompilationScope;
    duckdb::unique_ptr<duckdb::Expression> compile_bound(const catalyst::Expression::Ptr &, CompilationScope &) const;
    duckdb::Connection &connection_;
    const catalyst::AttributeSeq input_;
};
} // namespace cspark
