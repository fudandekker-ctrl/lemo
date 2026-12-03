// Apache Spark 4.0.1 LogicalRelation.scala. Apache License 2.0.
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
#include <duckdb/common/string_util.hpp>
#include <algorithm>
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
    // Source case-class copy, not TreeNode.makeCopy: fresh identity/cache and
    // no inherited tags or analyzed marker. Ordinary clone has another contract.
    return c::NodeFactory<LogicalRelation>::make(access,relation(),std::move(attrs),catalog_table(),is_streaming(),get_stream());
}
c::Statistics LogicalRelation::compute_stats(const c::StatisticsOptions &) const {
    auto table = catalog_table();
    if (table && table->stats) {
        const auto conf = sql::internal::SQLConf::get();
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
            // Source builds the candidate before the conflict helper. Its
            // resolver belongs to the active query SQLConf, not the relation's
            // Session. The synchronous resolver is never retained in the LP.
            const auto candidate = fs->file_format()->create_file_metadata_col();
            Resolver resolver = [](const std::string &a,const std::string &b) {
                return sql::internal::SQLConf::get()->case_sensitive_analysis() ? a == b : duckdb::StringUtil::CIEquals(a,b);
            };
            auto attrs = metadata_output_without_conflicts({candidate},resolver);
            result.assign(attrs.begin(),attrs.end());
        }
        slot.emplace(c::FieldCodec<Attributes>::store(access,std::move(result)));
    }
    return c::FieldRead<StoredOutput>::read(access,*slot);
}
c::LogicalPlan::Ptr LogicalRelation::with_metadata_columns() const {
    const auto metadata = metadata_output();
    if (metadata.empty()) return local_self<LogicalRelation>();
    const auto present = output_set(); Attributes additions;
    for (const auto &attr : metadata) if (!present.contains(*attr)) additions.push_back(attr);
    if (additions.empty()) return local_self<LogicalRelation>();
    auto attrs = output(); attrs.insert(attrs.end(),additions.begin(),additions.end());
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
namespace {
std::string relation_columns(const c::LogicalPlan::Attributes &attrs, int32_t maximum, const std::string &separator) {
    const auto count = std::min(attrs.size(), c::diagnostic_field_count(maximum));
    std::string result = "[";
    for (size_t i = 0; i < count; ++i) { if (i) result += separator; result += attrs[i]->simple_string(maximum); }
    if (c::diagnostic_fields_truncated(attrs.size(), maximum)) {
        if (count) result += separator;
        result += "... " + std::to_string(attrs.size() - count) + " more fields";
    }
    return result + ']';
}
std::string relation_columns_full(const c::LogicalPlan::Attributes &attrs, bool json) {
    std::string result = "[";
    for (const auto &attr : attrs) { if (result.size() > 1) result += ','; result += json ? attr->to_json() : attr->as_code(); }
    return result + ']';
}
bool omit_catalog_serde() {
    const auto text = sql::internal::SQLConf::get()->get_conf_string("spark.test.noSerdeInExplain", std::string("false"));
    auto lower = duckdb::StringUtil::Lower(text.value_or("false"));
    // Scala 2.13.16 StringOps.toBoolean uses Java equalsIgnoreCase. Among
    // the letters in true/false, U+017F (LONG S -> S) adds a non-ASCII match.
    // This is only the fixed boolean grammar, not a general Unicode codec.
    const std::string long_s = u8"\u017f";
    for (auto at = lower.find(long_s); at != std::string::npos; at = lower.find(long_s, at + 1))
        lower.replace(at, long_s.size(), "s");
    if (lower == "true") return true;
    if (lower == "false") return false;
    throw std::invalid_argument("invalid boolean spark.test.noSerdeInExplain");
}
}
std::string LogicalRelation::simple_string(int32_t maximum) const {
    const auto table = catalog_table();
    const auto columns = relation_columns(output(), maximum, ",");
    return "Relation " + (table ? table->identifier.unquoted_string() : "") + columns + ' ' + relation()->to_string();
}
std::string LogicalRelation::arg_string(int32_t maximum) const {
    // Generic TreeNode Product display is independent of the custom
    // LogicalRelation.simpleString above; this leaf has no excluded children.
    std::string result = relation()->to_string();
    const auto attrs = output();
    if (!attrs.empty()) result += ", " + relation_columns(attrs, maximum, ", ");
    if (const auto table = catalog_table()) {
        result += ", " + table->identifier.to_string();
        if (table->storage.serde && !omit_catalog_serde()) result += ", " + *table->storage.serde;
    }
    result += is_streaming() ? ", true" : ", false";
    if (const auto stream = get_stream()) result += ", Stream(identity=" + std::to_string(c::CurrentAccess::get().identity_hash(stream)) + ')';
    return result;
}
std::string LogicalRelation::code_arguments() const {
    const auto provider = relation();
    const auto provider_code = "BaseRelation(identity=" + std::to_string(c::CurrentAccess::get().identity_hash(provider)) +
        ",description=" + c::AnyTreeNode::quote_json(provider->to_string()) + ')';
    const auto columns = relation_columns_full(output(), false);
    const auto table = catalog_table();
    const auto table_code = table ? "Some(" + c::catalog_metadata_description::table(*table) + ')' : "None";
    const auto stream = get_stream();
    return provider_code + ',' + columns + ',' + table_code + ',' + (is_streaming() ? "true" : "false") + ',' +
        (stream ? "Some(Stream(identity=" + std::to_string(c::CurrentAccess::get().identity_hash(stream)) + "))" : "None");
}
LogicalRelation::JsonFields LogicalRelation::json_fields() const {
    const auto columns = relation_columns_full(output(), true);
    const auto table = catalog_table();
    // Native provider/stream are opaque; existing compiler CatalogTable/Expr
    // descriptors preserve their fields, without a JVM or row-data protocol.
    return {{"relation", "null"}, {"output", columns},
        {"catalogTable", table ? c::catalog_metadata_description::table(*table) : "null"},
        {"isStreaming", is_streaming() ? "true" : "false"}, {"stream", "null"}};
}
std::optional<LogicalRelationWithTable::Match> LogicalRelationWithTable::unapply(c::LogicalPlan::Ptr plan) {
    auto access = c::CurrentAccess::get(); auto relation = access.cast<const LogicalRelation>(plan);
    if (!relation) return {}; return Match{relation->relation(),relation->catalog_table()};
}
}
