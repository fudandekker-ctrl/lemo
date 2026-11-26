// Spark 4.0.1 CatalogFileIndex.scala and ExternalCatalogUtils.scala:162-213.
// Apache License 2.0.
#include "lemo/execution/datasources/catalog_file_index.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <chrono>
#include <set>
namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
std::vector<duckdb::Value> partition_values(const c::CatalogTablePartition &partition,const c::PlanSchema &schema,
        const std::string &default_zone,PartitionValueCodec::Ptr codec) {
    c::CaseInsensitiveStringMap options(partition.storage.properties);
    auto zone = options.get("timeZone").value_or(default_zone);
    std::vector<duckdb::Value> values;
    for (const auto &field : schema.fields) {
        auto found = partition.spec.find(field.name);
        if (found == partition.spec.end()) throw std::out_of_range("catalog partition specification missing column: " + field.name);
        if (found->second == "__HIVE_DEFAULT_PARTITION__") values.emplace_back(field.data_type);
        else {
            if (!codec) throw std::logic_error("native catalog partition cast provider unavailable");
            auto value = codec->cast(found->second,field.data_type,zone);
            if (!value.type().EqualsIncludingCollation(field.data_type)) throw std::logic_error("catalog partition cast type mismatch");
            values.push_back(c::NativeQualification<duckdb::Value>::prepare(std::move(value)));
        }
    }
    return values;
}
std::vector<c::CatalogTablePartition> list_partitions(QueryExecutionSession::Ptr session,
        const c::CatalogTable &table,const FileIndex::Expressions &filters,FileIndexProvider::Ptr provider) {
    auto catalog = session->analyzer()->catalog_manager()->v1_session_catalog();
    if (!catalog) throw std::logic_error("actual SessionCatalog unavailable for CatalogFileIndex");
    if (session->sql_conf()->metastore_partition_pruning()) return catalog->list_partitions_by_filter(table.identifier,filters);
    auto partitions = catalog->list_partitions(table.identifier);
    if (filters.empty()) return partitions;
    std::set<std::string> names(table.partition_column_names.begin(),table.partition_column_names.end());
    auto access = c::CurrentAccess::get(); c::Expression::Ptr combined;
    for (const auto &filter : filters) {
        for (const auto &ref : filter->references().iterator()) if (!names.count(ref->name()))
            throw std::invalid_argument("non-partition pruning predicates not expected: " + ref->name());
        combined = combined ? c::NodeFactory<c::And>::make(access,combined,filter) : filter;
    }
    const auto schema = table.partition_schema();
    auto bound = combined->transform([&](const c::Expression::Ptr &expr)->std::optional<c::Expression::Ptr> {
        auto attr = access.cast<const c::AttributeReference>(expr); if (!attr) return {};
        auto found = std::find_if(schema.fields.begin(),schema.fields.end(),[&](const auto &field) { return field.name == attr->name(); });
        if (found == schema.fields.end()) throw std::invalid_argument("partition predicate column missing from schema");
        return c::NodeFactory<c::BoundReference>::make(access,static_cast<int32_t>(found-schema.fields.begin()),found->data_type,true,
            std::optional<c::TypeAnnotationsPtr>{found->type_annotations});
    });
    auto predicate = provider->bind_partition_predicate(bound,schema);
    if (!predicate) throw std::logic_error("native catalog partition predicate provider unavailable");
    std::vector<PartitionPath> rows;
    for (const auto &part : partitions) rows.push_back({partition_values(part,schema,session->sql_conf()->session_local_time_zone(),provider->partition_value_codec()),{}});
    auto selected = predicate->matches(rows);
    if (selected.size() != partitions.size()) throw std::logic_error("catalog partition predicate cardinality mismatch");
    std::vector<c::CatalogTablePartition> result;
    for (size_t i = 0; i < selected.size(); ++i) if (selected[i]) result.push_back(partitions[i]);
    return result;
}
}
CatalogFileIndex::GCArgs CatalogFileIndex::prepare(PlanningOwnerAccess &access,QueryExecutionSession::Ptr session,
        c::CatalogTable table,int64_t size,FileIndexProvider::Ptr provider) {
    if (!session || !provider) throw std::invalid_argument("CatalogFileIndex requires actual Session and filesystem/native provider");
    if (!table.identifier.database) throw std::invalid_argument("The table identifier must be qualified in CatalogFileIndex");
    auto cache = FileStatusCache::get_or_create(access,session,provider->file_status_cache_service());
    return {Fields({access.member(session),c::qualify_native(std::move(table)),size,access.member(cache),access.member(provider)})};
}
std::vector<std::string> CatalogFileIndex::root_paths() const {
    return table().storage.location_uri ? std::vector<std::string>{*table().storage.location_uri} : std::vector<std::string>{};
}
std::vector<QualifiedCachePath> CatalogFileIndex::root_paths(const QualifiedCachePath &resource) const {
    std::vector<QualifiedCachePath> result;
    for (const auto &root : root_paths()) result.push_back(provider()->qualify_for_cache(root,resource));
    return result;
}
std::vector<PartitionDirectory> CatalogFileIndex::list_files(const Expressions &partition_filters,const Expressions &data_filters) const {
    return filter_partitions(partition_filters)->list_files({},data_filters);
}
void CatalogFileIndex::refresh() const { file_status_cache()->invalidate_all(); }
InMemoryFileIndex::Ptr CatalogFileIndex::filter_partitions(const Expressions &filters) const {
    auto access = c::CurrentAccess::get();
    if (!table().partition_column_names.empty()) {
        const auto start = std::chrono::steady_clock::now();
        const auto selected = list_partitions(spark_session(),table(),filters,provider());
        PartitionSpec spec{partition_schema(),{}}; std::vector<std::string> roots;
        for (const auto &part : selected) {
            auto values = partition_values(part,spec.partition_columns,spark_session()->sql_conf()->session_local_time_zone(),provider()->partition_value_codec());
            auto path = provider()->path_info(part.location(),{}).qualified_path;
            roots.push_back(path); spec.partitions.push_back({std::move(values),std::move(path)});
        }
        const auto time_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count();
        return c::NodeFactory<InMemoryFileIndex>::make(access,spark_session(),std::move(roots),std::map<std::string,std::string>{},
            std::optional<c::PlanSchema>{spec.partition_columns},file_status_cache(),std::optional<PartitionSpec>{std::move(spec)},
            std::optional<int64_t>{time_ns},provider());
    }
    return c::NodeFactory<InMemoryFileIndex>::make(access,spark_session(),root_paths(),table().storage.properties,
        std::optional<c::PlanSchema>{},file_status_cache(),std::optional<PartitionSpec>{},std::optional<int64_t>{},provider());
}
bool CatalogFileIndex::equals(const FileIndex &index) const {
    auto other = dynamic_cast<const CatalogFileIndex *>(&index); return other && table().identifier == other->table().identifier;
}
size_t CatalogFileIndex::hash_code() const { return std::hash<std::string>{}(table().identifier.quoted_string()); }
}
