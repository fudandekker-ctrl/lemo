// Apache Spark 4.0.1 LogicalRelation.scala. Apache License 2.0.
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"
#include <duckdb/common/string_util.hpp>
namespace lemo::execution::datasources {
namespace c = catalyst;
LogicalRelation::GCArgs LogicalRelation::prepare(PlanningOwnerAccess &access,sql::sources::BaseRelation::Ptr relation,
        Attributes output,std::optional<c::CatalogTable> table,bool streaming,PlanningBorrow<const c::SparkDataStream> stream) {
    if (!relation) throw std::invalid_argument("LogicalRelation requires actual BaseRelation");
    for (const auto &attr : output) if (!access.cast<const c::AttributeReference>(attr))
        throw std::invalid_argument("LogicalRelation output must contain AttributeReference");
    StoredTable stored_table;
    if (table) stored_table.emplace(c::qualify_native(std::move(*table)));
    return {capture_origin(),c::LeafLike<c::LogicalPlan>::prepare_children(access,{}),
        Fields({access.member(relation),c::FieldCodec<Attributes>::store(access,std::move(output)),
            std::move(stored_table),streaming,access.member(stream),{}})};
}
namespace {
c::LogicalPlan::Attributes schema_attributes(PlanningOwnerAccess &access,const c::PlanSchema &schema) {
    c::LogicalPlan::Attributes attrs;
    // Native bound schemas already use the engine's computational types. Do
    // not install a second Char/Varchar converter or lose field annotations.
    for (const auto &field : schema.fields) attrs.push_back(c::NodeFactory<c::AttributeReference>::make(access,
        field.name,field.data_type,field.nullable,field.metadata,c::ExprId::new_expr_id(),
        std::vector<std::string>{},field.type_annotations));
    return attrs;
}
}
LogicalRelation::Ptr LogicalRelation::from_relation(PlanningOwnerAccess &access,sql::sources::BaseRelation::Ptr relation,bool streaming) {
    if (!relation) throw std::invalid_argument("LogicalRelation requires BaseRelation");
    return c::NodeFactory<LogicalRelation>::make(access,relation,schema_attributes(access,relation->schema()),
        std::optional<c::CatalogTable>{},streaming);
}
LogicalRelation::Ptr LogicalRelation::from_relation(PlanningOwnerAccess &access,sql::sources::BaseRelation::Ptr relation,c::CatalogTable table) {
    if (!relation) throw std::invalid_argument("LogicalRelation requires BaseRelation");
    return c::NodeFactory<LogicalRelation>::make(access,relation,schema_attributes(access,relation->schema()),
        std::optional<c::CatalogTable>{std::move(table)},false);
}
LogicalRelation::Attributes LogicalRelation::output() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOutput>::read(access,fields_.get<1>());
}
std::optional<c::CatalogTable> LogicalRelation::catalog_table() const {
    const auto &table = fields_.get<2>(); return table ? std::optional<c::CatalogTable>(table->get()) : std::nullopt;
}
c::AttributeMap<PlanningBorrow<const c::AttributeReference>> LogicalRelation::attribute_map() const {
    auto access = c::CurrentAccess::get();
    c::AttributeMap<PlanningBorrow<const c::AttributeReference>>::Entries entries;
    for (const auto &attr : output()) entries.emplace_back(attr,access.cast<const c::AttributeReference>(attr));
    return c::AttributeMap<PlanningBorrow<const c::AttributeReference>>(std::move(entries));
}
LogicalRelation::Ptr LogicalRelation::with_relation(sql::sources::BaseRelation::Ptr relation,Attributes output) const {
    auto access = c::CurrentAccess::get();
    auto result = c::NodeFactory<LogicalRelation>::make(access,relation,std::move(output),catalog_table(),is_streaming(),get_stream());
    result->copy_tags_from(*this); return result;
}
c::LogicalPlan::Ptr LogicalRelation::with_stream(PlanningBorrow<const c::SparkDataStream> stream) const {
    auto access = c::CurrentAccess::get();
    auto result = c::NodeFactory<LogicalRelation>::make(access,relation(),output(),catalog_table(),is_streaming(),stream);
    result->copy_tags_from(*this); return result;
}
c::LogicalPlan::Ptr LogicalRelation::new_instance() const {
    auto access = c::CurrentAccess::get(); Attributes attrs;
    for (const auto &attr : output()) attrs.push_back(access.cast<const c::AttributeReference>(attr->new_instance()));
    return with_relation(relation(),std::move(attrs));
}
c::Statistics LogicalRelation::compute_stats(const c::StatisticsOptions &) const {
    auto table = catalog_table();
    if (table && table->stats) {
        auto conf = relation()->spark_session()->sql_conf();
        return table->stats->to_plan_stats(output(),conf->cbo_enabled() || conf->plan_stats_enabled());
    }
    return c::Statistics(relation()->size_in_bytes());
}
void LogicalRelation::refresh() const {
    auto access = c::CurrentAccess::get();
    if (auto fs = access.cast<const HadoopFsRelation>(relation())) fs->location()->refresh();
}
LogicalRelation::Attributes LogicalRelation::metadata_output() const {
    auto access = c::CurrentAccess::get();
    auto &slot = fields_.get<5>();
    if (!slot) {
        Attributes result;
        if (auto fs = access.cast<const HadoopFsRelation>(relation())) {
            const bool sensitive = fs->spark_session()->sql_conf()->case_sensitive_analysis();
            Resolver resolver = [sensitive](const std::string &a,const std::string &b) {
                return sensitive ? a == b : duckdb::StringUtil::CIEquals(a,b);
            };
            auto attrs = metadata_output_without_conflicts({fs->file_format()->create_file_metadata_col()},resolver);
            result.assign(attrs.begin(),attrs.end());
        }
        slot.emplace(c::FieldCodec<Attributes>::store(access,std::move(result)));
    }
    return c::FieldRead<StoredOutput>::read(access,*slot);
}
c::LogicalPlan::Ptr LogicalRelation::with_metadata_columns() const {
    auto attrs = output(); const auto present = output_set();
    for (const auto &attr : metadata_output()) if (!present.contains(*attr)) attrs.push_back(attr);
    if (attrs.size() == output().size()) return local_self<LogicalRelation>();
    return with_relation(relation(),std::move(attrs));
}
c::LogicalPlan::Ptr LogicalRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LogicalRelation is a leaf");
    return with_relation(relation(),output());
}
c::LogicalPlan::Ptr LogicalRelation::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get(); Attributes attrs;
    for (const auto &expr : expressions) {
        auto attr = access.cast<const c::AttributeReference>(expr);
        if (!attr) throw std::invalid_argument("LogicalRelation output requires AttributeReference");
        attrs.push_back(attr);
    }
    return with_relation(relation(),std::move(attrs));
}
c::LogicalPlan::Ptr LogicalRelation::do_canonicalize() const {
    auto access = c::CurrentAccess::get(); const auto attrs = output(); Attributes normalized;
    for (const auto &attr : attrs) normalized.push_back(access.cast<const c::AttributeReference>(normalize_expressions(attr,attrs)));
    return c::NodeFactory<LogicalRelation>::make(access,relation(),std::move(normalized),
        std::optional<c::CatalogTable>{},is_streaming(),get_stream());
}
bool LogicalRelation::same_parameters(const c::LogicalPlan &node) const {
    const auto &other = static_cast<const LogicalRelation &>(node);
    if (!relation()->equals(*other.relation()) || !(catalog_table() == other.catalog_table()) ||
        is_streaming() != other.is_streaming() || get_stream() != other.get_stream()) return false;
    auto left = output(),right = other.output(); if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t LogicalRelation::parameter_hash() const {
    auto result = relation()->hash_code();
    for (const auto &attr : output()) result = result * 31 + attr->hash_code();
    if (auto table = catalog_table()) result = result * 31 + table->hash_code();
    result = result * 31 + std::hash<bool>{}(is_streaming());
    auto access = c::CurrentAccess::get(); return result * 31 + access.identity_hash(get_stream());
}
std::string LogicalRelation::arg_string(int32_t max_fields) const {
    auto table = catalog_table(); std::string result = table ? table->identifier.unquoted_string() : "";
    result += '['; auto attrs = output();
    for (size_t i = 0; i < attrs.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) { if (i) result += ','; result += attrs[i]->simple_string(max_fields); }
    if (attrs.size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "...";
    return result + "] " + relation()->to_string();
}
std::optional<LogicalRelationWithTable::Match> LogicalRelationWithTable::unapply(c::LogicalPlan::Ptr plan) {
    auto access = c::CurrentAccess::get(); auto relation = access.cast<const LogicalRelation>(plan);
    if (!relation) return {}; return Match{relation->relation(),relation->catalog_table()};
}
}
