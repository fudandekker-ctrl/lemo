#pragma once
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/execution/scalar_subquery.hpp"
namespace lemo {
// Adapt Spark's one-row/column-zero read to the existing immutable DuckDB
// collection. No query, cast, serialization, second data buffer or wait.
class NativeScalarSubqueryRuntime final : public execution::ScalarSubqueryRuntime, public execution::MergedScalarRuntime {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<NativeScalarSubqueryRuntime>;
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    NativeScalarSubqueryRuntime(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept
        : ScalarSubqueryRuntime(access) {}
    execution::PlanningBorrow<const catalyst::Literal> single_value(execution::CollectedSubqueryResult::Ptr rows,
            const duckdb::LogicalType &type, catalyst::TypeAnnotationsPtr annotations) const override {
        if (!rows || rows->row_count() != 1 || rows->types().size() != 1 ||
                !rows->types()[0].EqualsIncludingCollation(type))
            throw std::invalid_argument("native scalar extraction requires its exact one-row single-column result");
        return value_at(rows, type, annotations, 0);
    }
    execution::PlanningBorrow<const catalyst::Literal> value_at(execution::CollectedSubqueryResult::Ptr rows,
            const duckdb::LogicalType &type, catalyst::TypeAnnotationsPtr annotations, size_t index) const override {
        if (!rows || rows->row_count() != 1 || index >= rows->types().size() ||
                !rows->types()[index].EqualsIncludingCollation(type))
            throw std::invalid_argument("native scalar column differs from completed result");
        auto access = catalyst::CurrentAccess::get();
        execution::PlanningBorrow<const catalyst::Literal> value;
        native_subquery_result_data(*rows)->for_each_chunk([&](const duckdb::DataChunk &batch) {
            if (!batch.size()) return;
            if (value || batch.size() != 1 || batch.ColumnCount() != rows->types().size())
                throw std::logic_error("native scalar collection differs from completed row count");
            if (!batch.data[index].GetType().EqualsIncludingCollation(type))
                throw std::logic_error("native scalar batch type differs from completed schema");
            auto scalar = batch.GetValue(index, 0);
            // DuckDB VARCHAR extraction can return a plain string Value even
            // when the column Vector retains its exact collation.
            if (scalar.type().id() == duckdb::LogicalTypeId::VARCHAR &&
                    type.id() == duckdb::LogicalTypeId::VARCHAR &&
                    duckdb::StringType::GetCollation(scalar.type()).empty() &&
                    !duckdb::StringType::GetCollation(type).empty())
                scalar = scalar.WithType(type);
            value = catalyst::NodeFactory<catalyst::Literal>::make(access, std::move(scalar), annotations);
        }, 1);
        if (!value) throw std::logic_error("native scalar collection has no completed row");
        return value;
    }
};
} // namespace lemo
