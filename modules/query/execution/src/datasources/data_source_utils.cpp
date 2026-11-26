// Fixed Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// DataSourceStrategy.scala:526-535, DataSourceUtils.scala:270-287.
#include "lemo/execution/datasources/data_source_utils.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include <algorithm>
namespace lemo::execution::datasources {
namespace c = catalyst;
DataSourceUtils::Expressions DataSourceUtils::normalize_exprs(const Expressions &expressions,
        const c::LogicalPlan::Attributes &attributes) {
    auto access = c::CurrentAccess::get();
    Expressions result;
    for (const auto &expression : expressions) {
        if (!expression) throw std::invalid_argument("null data source expression");
        result.push_back(expression->transform([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
            const auto reference = access.cast<const c::AttributeReference>(node);
            if (!reference) return {};
            const auto found = std::find_if(attributes.begin(), attributes.end(), [&](const auto &attribute) {
                return attribute->semantic_equals(*reference);
            });
            return reference->with_name(found == attributes.end() ? reference->name() : (*found)->name());
        }));
    }
    return result;
}
std::pair<DataSourceUtils::Expressions, DataSourceUtils::Expressions>
DataSourceUtils::get_partition_filters_and_data_filters(const c::AnnotatedType &schema,
        const Expressions &filters) {
    if (!duckdb::StructType::IsStruct(schema.native_type))
        throw std::invalid_argument("partition schema requires STRUCT/TUPLE");
    c::validate_type_annotations(schema.native_type, schema.annotations);
    std::vector<std::string> names;
    for (duckdb::idx_t i = 0; i < duckdb::StructType::GetChildCount(schema.native_type); ++i)
        names.push_back(schema.annotations ? schema.annotations->fields().at(i).name :
            (duckdb::StructType::IsUnnamed(schema.native_type) ? duckdb::TupleType::GetChildName(i) :
                duckdb::StructType::GetChildName(schema.native_type, i).GetIdentifierName()));
    auto access = c::CurrentAccess::get();
    c::Expression::Children partition_columns;
    for (const auto &filter : filters) {
        if (!filter) throw std::invalid_argument("null normalized data source filter");
        const auto columns = filter->collect<c::Expression::Ptr>([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
            const auto attribute = access.cast<const c::AttributeReference>(node);
            return attribute && std::find(names.begin(), names.end(), attribute->name()) != names.end() ?
                std::optional<c::Expression::Ptr>{attribute} : std::nullopt;
        });
        partition_columns.insert(partition_columns.end(), columns.begin(), columns.end());
    }
    const auto partition_set = c::AttributeSet::from_expressions(partition_columns);
    Expressions partitions, data;
    for (const auto &filter : filters) {
        const auto references = filter->references();
        (references.empty() || !references.subset_of(partition_set) ? data : partitions).push_back(filter);
    }
    for (const auto &filter : data)
        if (auto extracted = extract_predicates_within_output_set(filter, partition_set)) partitions.push_back(*extracted);
    return {c::ExpressionSet(std::move(partitions)).iterator(), std::move(data)};
}
} // namespace lemo::execution::datasources
