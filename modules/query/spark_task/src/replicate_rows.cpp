#include "lemo/spark_task/replicate_rows.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
namespace lemo {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_replicate_rows(duckdb::Connection &connection,
        const execution::ReplicateRowsExec &replicate, duckdb::unique_ptr<duckdb::LogicalOperator> input,
        duckdb::TableIndex parameters, duckdb::TableIndex range, duckdb::TableIndex projection) {
    namespace d = duckdb;
    const auto require = [](bool valid, const char *message) { if (!valid) throw std::invalid_argument(message); };
    require(input && parameters != range && parameters != projection && range != projection,
        "ReplicateRows requires its input and distinct native indexes");
    input->ResolveOperatorTypes();
    const auto attributes = replicate.child()->output();
    const auto arguments = replicate.arguments();
    const auto output = replicate.output();
    require(input->types.size() == attributes.size() && arguments.size() == output.size() + 1 && !output.empty(),
        "ReplicateRows input/payload width differs");
    const auto bindings = input->GetColumnBindings();
    const catalyst::AttributeSeq input_index(attributes);
    const auto reference = [&](catalyst::Expression::Ptr expression) -> d::unique_ptr<d::Expression> {
        const auto attribute = catalyst::CurrentAccess::get().cast<const catalyst::AttributeReference>(expression);
        const auto index = attribute ? input_index.index_of(attribute->expr_id()) : -1;
        require(index >= 0 && size_t(index) < bindings.size() &&
            input->types[size_t(index)].EqualsIncludingCollation(expression->data_type()),
            "ReplicateRows requires its actual typed input occurrence");
        return d::make_uniq<d::BoundColumnRefExpression>(input->types[size_t(index)], bindings[size_t(index)]);
    };
    d::unique_ptr<d::LogicalOperator> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "range"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context,
            d::vector<d::LogicalType>(3, d::LogicalType::BIGINT));
        require(function->in_out_function && function->init_local && function->init_global,
            "ReplicateRows requires the pinned streaming range implementation");
        d::vector<d::unique_ptr<d::Expression>> expressions;
        expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));
        auto multiplier = reference(arguments[0]);
        if (multiplier->GetReturnType() != d::LogicalType::BIGINT)
            multiplier = d::BoundCastExpression::AddDefaultCastToType(std::move(multiplier), d::LogicalType::BIGINT);
        expressions.push_back(std::move(multiplier));
        expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        // Evaluate/capture the payload before replication. DuckDB's in/out
        // operator references these input vectors for every generated batch.
        for (size_t i = 1; i < arguments.size(); ++i) expressions.push_back(reference(arguments[i]));
        auto seed = d::make_uniq<d::LogicalProjection>(parameters, std::move(expressions));
        seed->children.push_back(std::move(input));
        auto get = d::make_uniq<d::LogicalGet>(range, d::BoundTableFunction(function), nullptr,
            d::vector<d::LogicalType>{d::LogicalType::BIGINT}, d::vector<d::Identifier>{d::Identifier("__replicate_ordinal")});
        get->AddColumnId(0);
        get->input_table_types = d::vector<d::LogicalType>(3, d::LogicalType::BIGINT);
        for (size_t i = 0; i < output.size(); ++i) get->projected_input.push_back(3 + i);
        get->children.push_back(std::move(seed)); get->ResolveOperatorTypes();
        const auto generated = get->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> payload;
        for (size_t i = 0; i < output.size(); ++i)
            payload.push_back(d::make_uniq<d::BoundColumnRefExpression>(output[i]->data_type(), generated.at(i + 1)));
        auto projected = d::make_uniq<d::LogicalProjection>(projection, std::move(payload));
        projected->children.push_back(std::move(get)); projected->ResolveOperatorTypes(); result = std::move(projected);
    });
    return result;
}
}
