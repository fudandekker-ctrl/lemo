#include "cspark/spark_task/range.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <limits>

namespace cspark {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_range(duckdb::Connection &connection,
    const execution::RangeExec &range, int32_t partition, NativeRangeIndexes indexes) {
    namespace d = duckdb;
    if (!connection.context) throw std::invalid_argument("Range requires a native target connection");
    if (range.range()->is_streaming())
        throw std::invalid_argument("Native Range streaming input is not supported by the batch Task backend");
    const auto output = range.output();
    if (output.size() != 1 || !output[0] || !output[0]->resolved() || output[0]->data_type() != d::LogicalType::BIGINT)
        throw std::invalid_argument("Native Range requires one resolved BIGINT output attribute");
    if (indexes.seed == indexes.parameters || indexes.seed == indexes.output || indexes.parameters == indexes.output)
        throw std::invalid_argument("Native Range requires three distinct Task table indexes");
    const auto bounds = range.partition_bounds(partition);
    // Qualification of the selected native generator, not a row generator.
    // DuckDB 2.0.0 range.cpp:202 narrows its current_idx to int64_t.
    const catalyst::BigInt difference = catalyst::BigInt(bounds.end) - bounds.start;
    catalyst::BigInt count = difference / bounds.step;
    if (difference % bounds.step != 0) ++count;
    if (count > std::numeric_limits<int64_t>::max())
        throw std::invalid_argument("Native Range partition exceeds DuckDB signed ordinal capacity");

    d::unique_ptr<d::LogicalOperator> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main","range"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context,
            d::vector<d::LogicalType>(3,d::LogicalType::BIGINT));
        if (!function->in_out_function || !function->init_local || !function->init_global)
            throw std::logic_error("Native Range requires the pinned integer in/out implementation");
        d::vector<d::unique_ptr<d::Expression>> parameters;
        for (const auto value : {bounds.start,bounds.end,bounds.step})
            parameters.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(value)));
        auto seed = d::make_uniq<d::LogicalProjection>(indexes.parameters,std::move(parameters));
        seed->children.push_back(d::make_uniq<d::LogicalDummyScan>(indexes.seed));
        // Fixed integer range init/in_out/cardinality callbacks accept null
        // bind_data; this is not a generic exemption from native binding.
        auto get = d::make_uniq<d::LogicalGet>(indexes.output,d::BoundTableFunction(function),nullptr,
            d::vector<d::LogicalType>{d::LogicalType::BIGINT},d::vector<d::Identifier>{d::Identifier(output[0]->name())});
        get->AddColumnId(0);
        get->input_table_types = d::vector<d::LogicalType>(3,d::LogicalType::BIGINT);
        get->children.push_back(std::move(seed));
        get->estimated_cardinality = count.convert_to<d::idx_t>();
        // Native range advertises INSERTION_ORDER. The Task API does not yet
        // freeze settings until execution, so require native FIXED_ORDER even
        // if preserve_insertion_order changes after compilation. No Gather or
        // external materialization: DuckDB owns this local sort and its spill.
        d::vector<d::BoundOrderByNode> ordering;
        ordering.emplace_back(bounds.step > 0 ? d::OrderType::ASCENDING : d::OrderType::DESCENDING,
            bounds.step > 0 ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST,
            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(indexes.output,d::ProjectionIndex(0))));
        result = d::make_uniq<d::LogicalOrder>(std::move(ordering));
        result->children.push_back(std::move(get));
        result->ResolveOperatorTypes();
    });
    return result;
}
} // namespace cspark
