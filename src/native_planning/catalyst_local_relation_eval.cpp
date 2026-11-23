#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
namespace cspark {
namespace d = duckdb;
namespace c = catalyst;
namespace {
using Chunks = std::vector<d::unique_ptr<d::DataChunk>>;
void scan(const c::LocalRelation &local, const std::function<void(const d::DataChunk &)> &visitor,
          std::optional<d::idx_t> row_limit = {}) {
    if (row_limit && *row_limit == 0) return;
    if (local.data()) native_local_relation_data(*local.data())->for_each_chunk(visitor, row_limit);
}
d::vector<d::LogicalType> types(const c::LogicalPlan::Attributes &attributes) {
    d::vector<d::LogicalType> result;
    for (const auto &a : attributes) result.push_back(a->data_type());
    return result;
}
d::unique_ptr<d::DataChunk> owned_chunk(d::Connection &connection, const d::DataChunk &source) {
    auto result = d::make_uniq<d::DataChunk>();
    result->Initialize(*connection.context, source.GetTypes());
    source.Copy(*result);
    result->SetChildCardinality(source.size());
    return result;
}
std::shared_ptr<const c::LocalRelationData> snapshot(std::shared_ptr<d::Connection> owner, d::vector<d::LogicalType> output_types, const Chunks &chunks) {
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (const auto &chunk : chunks) refs.push_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(std::move(owner), std::move(output_types), refs));
}
}
std::shared_ptr<const c::LocalRelationData> NativeLocalRelationEvaluator::project(const c::Project &project, const c::LocalRelation &local) const {
    CatalystExpressionCompiler compiler(*owner_, c::AttributeSeq(local.output()));
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (const auto &e : project.project_list()) expressions.push_back(compiler.compile(e));
    const auto output_types = types(project.output());
    Chunks output;
    owner_->context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*owner_->context, expressions);
        scan(local, [&](const d::DataChunk &source) {
            auto input = owned_chunk(*owner_, source);
            d::DataChunk result; result.Initialize(*owner_->context, output_types);
            if (expressions.empty()) result.SetChildCardinality(input->size());
            else executor.Execute(*input, result);
            // Borrowed scan buffers and expression results cannot outlive this
            // callback. Native Copy owns the snapshot before the next scan.
            output.push_back(owned_chunk(*owner_, result));
        });
    });
    return snapshot(owner_, output_types, output);
}
std::shared_ptr<const c::LocalRelationData> NativeLocalRelationEvaluator::filter(const c::Filter &filter, const c::LocalRelation &local) const {
    auto expression = CatalystExpressionCompiler(*owner_, c::AttributeSeq(local.output())).compile(filter.condition());
    if (expression->GetReturnType().id() != d::LogicalTypeId::BOOLEAN) throw std::invalid_argument("LocalRelation filter requires native BOOLEAN");
    Chunks output;
    owner_->context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*owner_->context, *expression);
        scan(local, [&](const d::DataChunk &source) {
            auto input = owned_chunk(*owner_, source);
            d::SelectionVector selection(input->size());
            const auto count = executor.SelectExpression(*input, selection);
            if (!count) return;
            d::DataChunk result; result.InitializeEmpty(input->GetTypes());
            result.Slice(*input, selection, count);
            output.push_back(owned_chunk(*owner_, result));
        });
    });
    return snapshot(owner_, types(local.output()), output);
}
std::shared_ptr<const c::LocalRelationData> NativeLocalRelationEvaluator::limit(const c::LocalRelation &local, int32_t limit) const {
    d::idx_t remaining = static_cast<d::idx_t>(std::max<int32_t>(0, limit));
    Chunks output;
    scan(local, [&](const d::DataChunk &source) {
        const auto count = std::min(remaining, source.size());
        if (!count) return;
        d::DataChunk result; result.InitializeEmpty(source.GetTypes());
        result.Slice(source, 0, count);
        output.push_back(owned_chunk(*owner_, result));
        remaining -= count;
    }, static_cast<d::idx_t>(std::max<int32_t>(0, limit)));
    return snapshot(owner_, types(local.output()), output);
}
} // namespace cspark
