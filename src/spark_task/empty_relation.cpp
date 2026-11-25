#include "lemo/spark_task/empty_relation.hpp"
#include <duckdb/planner/operator/logical_empty_result.hpp>

namespace lemo {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_empty_relation(
    const execution::EmptyRelationExec &empty, duckdb::TableIndex index) {
    return compile_native_empty_output(empty.output(), index);
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_empty_output(
        const execution::SparkPlan::Attributes &output, duckdb::TableIndex index) {
    namespace d = duckdb;
    d::vector<d::LogicalType> types;
    d::vector<d::ColumnBinding> bindings;
    // Consume only the frozen PP schema. The eliminated logical plan is
    // provenance: never read data, bind, plan or evaluate it here.
    for (size_t i = 0; i < output.size(); ++i) {
        if (!output[i] || !output[i]->resolved())
            throw std::invalid_argument("Native EmptyRelation requires nonnull resolved output attributes");
        types.push_back(output[i]->data_type());
        bindings.emplace_back(index, d::ProjectionIndex(i));
    }
    // Unlike LogicalColumnDataGet, LogicalEmptyResult supports empty type and
    // binding vectors. PhysicalEmptyResult simply returns FINISHED.
    auto result = d::make_uniq<d::LogicalEmptyResult>(std::move(types), std::move(bindings));
    result->estimated_cardinality = 0;
    result->ResolveOperatorTypes();
    return result;
}
} // namespace lemo
