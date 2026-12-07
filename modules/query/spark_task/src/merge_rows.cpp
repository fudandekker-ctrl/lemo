#include "lemo/spark_task/merge_rows.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"

#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>

namespace lemo {
namespace {
namespace d = duckdb;
namespace c = catalyst;
using NativeExpression = d::unique_ptr<d::Expression>;
using MergeExec = execution::datasources::v2::MergeRowsExec;

void bind_input_slots(NativeExpression &expression, const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression, [&](auto &reference, auto &slot) {
        slot = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings.at(reference.Index()));
    });
}

d::unique_ptr<d::LogicalOperator> validate_cardinality(d::Connection &connection, const MergeExec &node,
        d::unique_ptr<d::LogicalOperator> input, d::TableIndex index) {
    const auto attributes = node.child()->output();
    const auto bindings = input->GetColumnBindings();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attributes));
    auto source = compiler.compile(node.is_source_row_present());
    auto target = compiler.compile(node.is_target_row_present());
    for (const auto *predicate : {source.get(), target.get()}) {
        if (predicate->GetReturnType() != d::LogicalType::BOOLEAN || predicate->IsVolatile() ||
            predicate->CanThrow() || !predicate->IsConsistent())
            throw std::invalid_argument("MERGE cardinality requires stable native presence predicates");
    }
    bind_input_slots(source, bindings);
    bind_input_slots(target, bindings);
    auto matched = d::make_uniq<d::BoundConjunctionExpression>(
        d::ExpressionType::CONJUNCTION_AND, std::move(source), std::move(target));
    auto count = bind_native_aggregate(connection, "main", "count_star", {});
    auto window_count = d::make_uniq<d::BoundWindowExpression>(count->GetReturnType(),
        d::make_uniq<d::BoundAggregateFunction>(count->Function()), nullptr, std::move(count->BindInfoMutable()));
    window_count->FilterMutable() = matched->Copy();
    auto row_id = compiler.compile(node.row_id_attribute());
    if (row_id->GetReturnType() != d::LogicalType::BIGINT)
        throw std::invalid_argument("MERGE target row ID must be BIGINT");
    bind_input_slots(row_id, bindings);
    window_count->PartitionsMutable().push_back(std::move(row_id));
    window_count->WindowStartMutable() = d::WindowBoundary::UNBOUNDED_PRECEDING;
    window_count->WindowEndMutable() = d::WindowBoundary::UNBOUNDED_FOLLOWING;
    const auto count_type = window_count->GetReturnType();
    auto window = d::make_uniq<d::LogicalWindow>(index);
    window->expressions.push_back(std::move(window_count));
    window->children.push_back(std::move(input));
    auto duplicate = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        d::make_uniq<d::BoundColumnRefExpression>(count_type, d::ColumnBinding(index, d::ProjectionIndex(0))),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto invalid = d::make_uniq<d::BoundConjunctionExpression>(
        d::ExpressionType::CONJUNCTION_AND, std::move(matched), std::move(duplicate));
    auto error = bind_native_error(connection, d::make_uniq<d::BoundConstantExpression>(
        d::Value("MERGE_CARDINALITY_VIOLATION: multiple source rows matched the same target row")));
    auto guard = d::make_uniq<d::BoundCaseExpression>(std::move(invalid),
        bind_native_cast(connection, std::move(error), d::LogicalType::BOOLEAN),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)));
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(guard));
    filter->children.push_back(std::move(window));
    return filter;
}


class MergeActionCompiler {
public:
    MergeActionCompiler(d::Connection &connection, const MergeExec &node)
        : connection_(connection), compiler_(connection, c::AttributeSeq(node.child()->output())),
          output_(node.output()) {
        d::child_list_t<d::LogicalType> fields;
        for (size_t index = 0; index < output_.size(); ++index) {
            names_.push_back("v" + std::to_string(index));
            fields.emplace_back(names_.back(), output_[index]->data_type());
        }
        row_type_ = fields.empty() ? d::LogicalType::INTEGER : d::LogicalType::STRUCT(std::move(fields));
        list_type_ = d::LogicalType::LIST(row_type_);
    }

    const d::LogicalType &row_type() const { return row_type_; }

    NativeExpression compile(const MergeExec &node) {
        auto source = compile_predicate(node.is_source_row_present());
        auto target = compile_predicate(node.is_target_row_present());
        auto from_source = d::make_uniq<d::BoundCaseExpression>(target->Copy(),
            compile_group(node.matched_instructions()), compile_group(node.not_matched_instructions()));
        auto without_source = d::make_uniq<d::BoundCaseExpression>(std::move(target),
            compile_group(node.not_matched_by_source_instructions()), empty_list());
        return d::make_uniq<d::BoundCaseExpression>(std::move(source), std::move(from_source), std::move(without_source));
    }

private:
    NativeExpression compile_predicate(const c::Expression::Ptr &expression) {
        auto result = compiler_.compile(expression);
        if (result->GetReturnType() != d::LogicalType::BOOLEAN)
            throw std::invalid_argument("MERGE action predicate must produce a Boolean");
        return result;
    }

    NativeExpression empty_list() const {
        return d::make_uniq<d::BoundConstantExpression>(d::Value::LIST(row_type_, d::vector<d::Value>{}));
    }

    NativeExpression compile_row(const c::Expression::Children &row) {
        if (row.size() != output_.size()) throw std::invalid_argument("MERGE action output width differs from its plan");
        if (row.empty()) return d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(0));
        d::vector<NativeExpression> fields;
        for (size_t index = 0; index < row.size(); ++index) {
            auto field = compiler_.compile(row[index]);
            if (!field->GetReturnType().EqualsIncludingCollation(output_[index]->data_type()) ||
                !c::same_type_annotations(row[index]->type_annotations(), output_[index]->type_annotations()))
                throw std::invalid_argument("MERGE action output type differs from its plan");
            fields.push_back(std::move(field));
        }
        return bind_native_struct(connection_, names_, std::move(fields));
    }

    NativeExpression compile_group(const MergeExec::Instructions &instructions) {
        auto result = d::make_uniq<d::BoundCaseExpression>(list_type_);
        auto access = c::CurrentAccess::get();
        for (const auto &instruction : instructions) {
            if (!access.cast<const c::MergeRows::Keep>(instruction) &&
                !access.cast<const c::MergeRows::Discard>(instruction) &&
                !access.cast<const c::MergeRows::Split>(instruction))
                throw std::invalid_argument("Unknown MERGE row instruction");
            const auto outputs = instruction->outputs();
            d::vector<NativeExpression> rows;
            for (const auto &output : outputs) rows.push_back(compile_row(output));
            auto value = rows.empty() ? empty_list()
                : bind_native_scalar(connection_, "main", "list_value", std::move(rows));
            if (!value->GetReturnType().EqualsIncludingCollation(list_type_))
                throw std::invalid_argument("MERGE action list type differs from its plan");
            result->CaseChecksMutable().push_back({compile_predicate(instruction->condition()), std::move(value)});
        }
        if (result->CaseChecksMutable().empty()) return empty_list();
        result->ElseMutable() = empty_list();
        return result;
    }

    d::Connection &connection_;
    CatalystExpressionCompiler compiler_;
    execution::SparkPlan::Attributes output_;
    std::vector<std::string> names_;
    d::LogicalType row_type_;
    d::LogicalType list_type_;
};
}

d::unique_ptr<d::LogicalOperator> compile_native_merge_actions(d::Connection &connection,
        const MergeExec &node, d::unique_ptr<d::LogicalOperator> input,
        d::TableIndex unnest_index, d::TableIndex projection_index,
        std::optional<d::TableIndex> cardinality_index) {
    if (!input || unnest_index == projection_index) throw std::invalid_argument("Invalid native MERGE action input");
    input->ResolveOperatorTypes();
    const auto attributes = node.child()->output();
    const auto bindings = input->GetColumnBindings();
    if (bindings.size() != attributes.size() || input->types.size() != attributes.size())
        throw std::invalid_argument("Native MERGE action input width differs from its plan");
    for (size_t index = 0; index < attributes.size(); ++index)
        if (!input->types[index].EqualsIncludingCollation(attributes[index]->data_type()))
            throw std::invalid_argument("Native MERGE action input type differs from its plan");

    MergeActionCompiler compiler(connection, node);
    auto rows = compiler.compile(node);
    bind_input_slots(rows, bindings);
    if (node.check_cardinality()) {
        if (!cardinality_index || *cardinality_index == unnest_index || *cardinality_index == projection_index)
            throw std::invalid_argument("Invalid native MERGE cardinality index");
        input = validate_cardinality(connection, node, std::move(input), *cardinality_index);
    }
    const auto &row_type = compiler.row_type();
    auto unnest = d::make_uniq<d::BoundUnnestExpression>(row_type);
    unnest->ChildMutable() = std::move(rows);
    auto expanded = d::make_uniq<d::LogicalUnnest>(unnest_index);
    expanded->expressions.push_back(std::move(unnest));
    expanded->children.push_back(std::move(input));

    const auto output = node.output();
    d::vector<NativeExpression> projections;
    for (size_t index = 0; index < output.size(); ++index) {
        d::vector<NativeExpression> arguments;
        arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(row_type,
            d::ColumnBinding(unnest_index, d::ProjectionIndex(0))));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(index) + 1)));
        auto value = bind_native_scalar(connection, "main", "struct_extract_at", std::move(arguments));
        if (!value->GetReturnType().EqualsIncludingCollation(output[index]->data_type()))
            throw std::invalid_argument("Native MERGE action result type differs from its plan");
        projections.push_back(std::move(value));
    }
    auto result = d::make_uniq<d::LogicalProjection>(projection_index, std::move(projections));
    result->children.push_back(std::move(expanded));
    result->ResolveOperatorTypes();
    return result;
}
}
