// Native local partition metadata only; no Task execution or row/value codec.
#include "lemo/cli/native_metadata_only_query_host.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/setting_info.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>

namespace lemo {
namespace d = duckdb;
namespace c = catalyst;
namespace {

void require_time_zone(d::Connection &connection, const execution::MetadataOnlyQueryHost::Attributes &attributes,
        const std::string &zone) {
    const bool sensitive = std::any_of(attributes.begin(), attributes.end(), [](const auto &attribute) {
        return attribute->data_type().id() == d::LogicalTypeId::TIMESTAMP_TZ;
    });
    if (!sensitive) return;
    d::Value actual;
    if (!connection.context->TryGetCurrentSetting(d::Identifier("TimeZone"), actual) || actual.IsNull() ||
            actual.type().id() != d::LogicalTypeId::VARCHAR || actual.GetValue<std::string>() != zone) {
        // A different source storage timezone cannot be ignored or silently
        // installed on the shared native connection. The host must supply the
        // actual matching engine environment before casting these constants.
        throw std::invalid_argument("metadata partition timestamp cast requires native TimeZone " + zone);
    }
}

} // namespace

bool NativeMetadataOnlyQueryHost::supports_aggregate(const c::AggregateFunction &function) const {
    return native_metadata_only_aggregate(*connection().get(), function);
}

execution::PlanningBorrow<const c::LocalRelationData> NativeMetadataOnlyQueryHost::from_partition_values(
        const Attributes &attributes, const Values &rows) const {
    auto native = connection().get();
    d::vector<d::LogicalType> types;
    for (auto attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null metadata partition attribute");
        types.push_back(attribute->data_type());
    }
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    size_t offset = 0;
    while (offset < rows.size()) {
        auto chunk = d::make_uniq<d::DataChunk>();
        chunk->Initialize(*native->context, types);
        const auto count = std::min<size_t>(rows.size() - offset, size_t(chunk->GetCapacity()));
        if (count == 0) throw std::logic_error("native metadata chunk has no capacity");
        for (size_t row = 0; row < count; ++row) {
            const auto &values = rows[offset + row];
            if (values.size() != attributes.size()) throw std::invalid_argument("partition metadata row width mismatch");
            for (size_t column = 0; column < values.size(); ++column) {
                c::NativeQualification<d::Value>::validate(values[column]);
                if (values[column].IsNull()) {
                    chunk->SetValue(column, row, d::Value(types[column]));
                } else {
                    if (!values[column].type().EqualsIncludingCollation(types[column])) {
                        throw std::invalid_argument("partition metadata value does not match its schema type");
                    }
                    chunk->SetValue(column, row, values[column]);
                }
            }
        }
        chunk->SetCardinality(count);
        offset += count;
        chunks.push_back(std::move(chunk));
    }
    std::vector<std::reference_wrapper<d::DataChunk>> views;
    for (auto &chunk : chunks) views.emplace_back(*chunk);
    // The existing native collection copies these complete metadata batches;
    // no empty success or borrowed callback result stands in for real data.
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection(), std::move(types), views));
}

execution::PlanningBorrow<const c::LocalRelationData> NativeMetadataOnlyQueryHost::from_catalog_partitions(
        const Attributes &attributes, const std::vector<c::CatalogTablePartition> &partitions,
        const std::string &zone) const {
    auto native = connection().get();
    require_time_zone(*native, attributes, zone);
    const bool ansi = sql::internal::SQLConf::get()->ansi_enabled();
    Values rows;
    rows.reserve(partitions.size());
    for (const auto &partition : partitions) {
        std::vector<d::Value> values;
        for (auto attribute : attributes) {
            // Source reads the exact spec key and performs Cast(...).eval on
            // that metadata literal. The actual DuckDB binder/executor owns
            // parsing, NULL-on-error versus ANSI failure, and native types.
            auto input = d::make_uniq<d::BoundConstantExpression>(d::Value(partition.spec.at(attribute->name())));
            auto cast = bind_native_cast(*native, std::move(input), attribute->data_type(), !ansi);
            values.push_back(evaluate_native_constant(*native, *cast));
        }
        rows.push_back(std::move(values));
    }
    return from_partition_values(attributes, rows);
}

} // namespace lemo
