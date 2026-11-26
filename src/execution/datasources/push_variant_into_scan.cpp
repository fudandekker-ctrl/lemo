// Spark 4.0.1 PushVariantIntoScan.scala complete metadata/rewrite algorithm.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/datasources/push_variant_into_scan.hpp"
#include "lemo/catalyst/connector/read/scan.hpp"
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <duckdb/common/identifier.hpp>
namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
bool is_struct(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::STRUCT || type.id() == duckdb::LogicalTypeId::TUPLE;
}
std::vector<c::StructField> struct_fields(const c::AnnotatedType &type) {
    c::validate_type_annotations(type.native_type, type.annotations);
    if (!is_struct(type.native_type)) throw std::invalid_argument("variant struct metadata requires a STRUCT/TUPLE");
    if (type.annotations && !type.annotations->fields().empty()) return type.annotations->fields();
    std::vector<c::StructField> fields;
    for (size_t i = 0; i < duckdb::StructType::GetChildCount(type.native_type); ++i) {
        const auto name = duckdb::StructType::IsUnnamed(type.native_type) ? duckdb::TupleType::GetChildName(i) :
            duckdb::StructType::GetChildName(type.native_type, i).GetIdentifierName();
        fields.push_back({name, duckdb::StructType::GetChildType(type.native_type, i), true, {}, {}});
    }
    return fields;
}
c::AnnotatedType make_struct(const std::vector<c::StructField> &fields, bool tuple = false) {
    if (!tuple) return c::SchemaPruning::schema_type(fields);
    duckdb::vector<duckdb::LogicalType> types;
    for (const auto &field : fields) types.push_back(field.data_type);
    auto type = duckdb::LogicalType::TUPLE(std::move(types));
    return {type, c::TypeAnnotations::struct_type(type, fields)};
}
c::AnnotatedType attribute_type(c::AttributePtr attribute) { return {attribute->data_type(), attribute->type_annotations()}; }
}
c::Metadata VariantMetadata::to_metadata() const {
    c::MetadataBuilder value;
    value.put(path_key, path).put(fail_on_error_key, fail_on_error).put(time_zone_id_key, time_zone_id);
    c::MetadataBuilder metadata;
    return metadata.put(metadata_key, value.build()).build();
}
VariantMetadata VariantMetadata::from_metadata(const c::Metadata &metadata) {
    const auto &value = metadata.get<c::Metadata>(metadata_key);
    return {value.get<std::string>(path_key), value.get<bool>(fail_on_error_key), value.get<std::string>(time_zone_id_key)};
}
std::vector<c::variant::VariantPathSegment> VariantMetadata::parsed_path() const {
    return c::variant::get_parsed_path(path, fail_on_error ? "variant_get" : "try_variant_get");
}
bool VariantMetadata::is_variant_struct(const c::AnnotatedType &type) {
    if (!is_struct(type.native_type)) return false;
    const auto fields = struct_fields(type);
    return !fields.empty() && std::all_of(fields.begin(), fields.end(), [](const auto &field) { return field.metadata.contains(metadata_key); });
}
RequestedVariantField RequestedVariantField::full_variant(const c::AnnotatedType &type) {
    if (type.native_type.id() != duckdb::LogicalTypeId::VARIANT) throw std::invalid_argument("fullVariant requires the actual native VARIANT type");
    return {{"$", true, "UTC"}, type};
}
std::optional<StructPath::Path> StructPath::unapply(c::Expression::Ptr expression) {
    auto access = c::CurrentAccess::get();
    if (const auto field = access.cast<const c::GetStructField>(expression)) {
        auto path = unapply(field->child());
        if (!path) return {};
        path->second.push_back(field->ordinal());
        return path;
    }
    if (const auto attribute = access.cast<const c::Attribute>(expression)) return Path{attribute->expr_id(), {}};
    return {};
}
void VariantInRelation::add_variant_fields(c::ExprId id, const c::AnnotatedType &type,
        const std::optional<duckdb::Value> &default_value, const Path &path) {
    const bool is_null = !default_value || default_value->IsNull();
    if (type.native_type.id() == duckdb::LogicalTypeId::VARIANT && is_null) {
        auto &paths = mapping_[id];
        paths.erase(path);
        paths.emplace(path, Fields(type));
    } else if (is_struct(type.native_type) && !VariantMetadata::is_variant_struct(type)) {
        const auto fields = struct_fields(type);
        const auto *defaults = is_null ? nullptr : &duckdb::StructValue::GetChildren(*default_value);
        if (defaults && (!default_value->type().EqualsIncludingCollation(type.native_type) || defaults->size() != fields.size()))
            throw std::logic_error("variant existence-default struct does not match its schema");
        for (size_t i = 0; i < fields.size(); ++i) {
            auto child_path = path;
            child_path.push_back(static_cast<int32_t>(i));
            const auto value = defaults && !(*defaults)[i].IsNull() ? std::optional<duckdb::Value>((*defaults)[i]) : std::nullopt;
            add_variant_fields(id, {fields[i].data_type, fields[i].type_annotations}, value, child_path);
        }
    }
}
bool VariantInRelation::has_variants() const {
    return std::any_of(mapping_.begin(), mapping_.end(), [](const auto &entry) { return !entry.second.empty(); });
}
bool VariantInRelation::has_variants(c::ExprId id) const {
    const auto found = mapping_.find(id);
    return found != mapping_.end() && !found->second.empty();
}
const VariantInRelation::Fields *VariantInRelation::find_fields(Expr expression) const {
    const auto path = StructPath::unapply(expression);
    if (!path) return nullptr;
    const auto root = mapping_.find(path->first);
    if (root == mapping_.end()) return nullptr;
    const auto field = root->second.find(path->second);
    return field == root->second.end() ? nullptr : &field->second;
}
VariantInRelation::Fields *VariantInRelation::find_fields(Expr expression) {
    return const_cast<Fields *>(static_cast<const VariantInRelation *>(this)->find_fields(expression));
}
RequestedVariantField VariantInRelation::field(const c::variant::VariantGet &get) const {
    if (!get.path()->foldable()) throw std::logic_error("requested VariantGet path must be foldable");
    std::string path;
    if (const auto literal = c::CurrentAccess::get().cast<const c::Literal>(get.path())) {
        if (literal->value().IsNull()) throw std::logic_error("foldable VariantGet path unexpectedly NULL");
        path = literal->value().GetValue<std::string>();
    } else {
        if (!host_) throw c::UnsupportedScanPath("native constant folding for requested variant path is unavailable");
        path = host_->fold_path(get.path());
    }
    if (!get.time_zone_id()) throw std::logic_error("requested VariantGet has no resolved time zone");
    return {{std::move(path), get.fail_on_error(), *get.time_zone_id()}, {get.data_type(), get.type_annotations()}};
}
RequestedVariantField VariantInRelation::field(const c::Cast &cast) const {
    return {{"$", cast.mode() != c::CastMode::Try, cast_zone_}, {cast.data_type(), cast.type_annotations()}};
}
size_t VariantInRelation::ordinal(const Fields &fields, const RequestedVariantField &field) {
    const auto found = std::find(fields.requested.begin(), fields.requested.end(), field);
    if (found == fields.requested.end()) throw std::out_of_range("variant projection was not collected before rewrite");
    return static_cast<size_t>(std::distance(fields.requested.begin(), found));
}
void VariantInRelation::add_field(Fields &fields, RequestedVariantField field) {
    if (std::find(fields.requested.begin(), fields.requested.end(), field) == fields.requested.end()) fields.requested.push_back(std::move(field));
}
void VariantInRelation::collect_requested_fields(Expr expression) {
    auto access = c::CurrentAccess::get();
    if (const auto get = access.cast<const c::variant::VariantGet>(expression)) {
        if (auto fields = find_fields(get->child()); fields && get->path()->foldable()) { add_field(*fields, field(*get)); return; }
    }
    if (const auto cast = access.cast<const c::Cast>(expression)) {
        if (auto fields = find_fields(cast->child())) { add_field(*fields, field(*cast)); return; }
    }
    if ((access.cast<const c::IsNull>(expression) || access.cast<const c::IsNotNull>(expression)) &&
        StructPath::unapply(expression->children()[0])) return;
    if (const auto path = StructPath::unapply(expression)) {
        const auto root = mapping_.find(path->first);
        if (root != mapping_.end()) {
            const auto fields = root->second.find(path->second);
            if (fields != root->second.end()) add_field(fields->second, RequestedVariantField::full_variant(fields->second.original_type));
            else {
                for (auto entry = root->second.begin(); entry != root->second.end();) {
                    const bool starts_with = entry->first.size() >= path->second.size() &&
                        std::equal(path->second.begin(), path->second.end(), entry->first.begin());
                    if (starts_with) entry = root->second.erase(entry); else ++entry;
                }
            }
        }
        return;
    }
    for (auto child : expression->children()) collect_requested_fields(child);
}
c::AnnotatedType VariantInRelation::rewrite_type(c::ExprId id, const c::AnnotatedType &type, const Path &path) const {
    if (type.native_type.id() == duckdb::LogicalTypeId::VARIANT) {
        const auto root = mapping_.find(id);
        if (root == mapping_.end()) return type;
        const auto found = root->second.find(path);
        if (found == root->second.end()) return type;
        std::vector<c::StructField> requested;
        for (size_t i = 0; i < found->second.requested.size(); ++i) {
            const auto &field = found->second.requested[i];
            requested.push_back({std::to_string(i), field.target_type.native_type, true, field.path.to_metadata(), field.target_type.annotations});
        }
        if (requested.empty()) requested.push_back({"0", duckdb::LogicalType::BOOLEAN, true,
            VariantMetadata{"$.__placeholder_field__", false, "UTC"}.to_metadata(), {}});
        return make_struct(requested);
    }
    if (is_struct(type.native_type) && !VariantMetadata::is_variant_struct(type)) {
        const auto fields = struct_fields(type);
        std::vector<c::StructField> rewritten;
        for (size_t i = 0; i < fields.size(); ++i) {
            auto child_path = path;
            child_path.push_back(static_cast<int32_t>(i));
            const auto child = rewrite_type(id, {fields[i].data_type, fields[i].type_annotations}, child_path);
            rewritten.push_back({fields[i].name, child.native_type, fields[i].nullable, fields[i].metadata, child.annotations});
        }
        return make_struct(rewritten, type.native_type.id() == duckdb::LogicalTypeId::TUPLE);
    }
    return type;
}
VariantInRelation::Expr VariantInRelation::rewrite_expr(Expr expression, const AttributeMap &attributes) const {
    auto access = c::CurrentAccess::get();
    const auto rewrite_attributes = [&](Expr value) {
        return value->transform_down([&](const Expr &node) -> std::optional<Expr> {
            const auto attribute = access.cast<const c::Attribute>(node);
            if (!attribute) return {};
            const auto found = attributes.find(attribute->expr_id());
            return found == attributes.end() ? std::optional<Expr>{} : std::optional<Expr>{found->second};
        });
    };
    return expression->transform_down([&](const Expr &node) -> std::optional<Expr> {
        if (const auto get = access.cast<const c::variant::VariantGet>(node)) {
            if (const auto fields = find_fields(get->child()); fields && get->path()->foldable())
                return c::NodeFactory<c::GetStructField>::make(access, rewrite_attributes(get->child()), static_cast<int32_t>(ordinal(*fields, field(*get))));
        }
        if (const auto cast = access.cast<const c::Cast>(node)) {
            if (const auto fields = find_fields(cast->child()))
                return c::NodeFactory<c::GetStructField>::make(access, rewrite_attributes(cast->child()), static_cast<int32_t>(ordinal(*fields, field(*cast))));
        }
        if ((access.cast<const c::IsNull>(node) || access.cast<const c::IsNotNull>(node)) && StructPath::unapply(node->children()[0]))
            return rewrite_attributes(node);
        if (const auto fields = find_fields(node))
            return c::NodeFactory<c::GetStructField>::make(access, rewrite_attributes(node),
                static_cast<int32_t>(ordinal(*fields, RequestedVariantField::full_variant(fields->original_type))));
        if (const auto attribute = access.cast<const c::Attribute>(node)) {
            const auto found = attributes.find(attribute->expr_id());
            if (found != attributes.end()) return found->second;
        }
        return {};
    });
}
PushVariantIntoScan::GCArgs PushVariantIntoScan::prepare(PlanningOwnerAccess &access,
        c::CollapseProjectOptions options, VariantScanHost::Ptr host) {
    return {access.member(c::NodeFactory<c::PhysicalOperation>::make(access, std::move(options))), access.member(host)};
}
PushVariantIntoScan::Ptr PushVariantIntoScan::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushVariantIntoScan input");
    auto access = c::CurrentAccess::get();
    if (const auto subquery = access.cast<const c::Subquery>(plan); subquery && subquery->correlated()) return plan;
    if (!sql::internal::SQLConf::get()->push_variant_into_scan()) return plan;
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto operation = access.local(operation_)->unapply(node);
        if (!operation) return {};
        const auto relation = access.cast<const LogicalRelation>(operation->child);
        if (!relation) return {};
        const auto filesystem = access.cast<const HadoopFsRelation>(relation->relation());
        if (!filesystem || filesystem->file_format()->kind() != FileFormat::Kind::Parquet) return {};
        return rewrite_plan(node, operation->projects, operation->filters, relation, filesystem);
    });
}
PushVariantIntoScan::Ptr PushVariantIntoScan::rewrite_plan(const Ptr &original,
        const std::vector<c::NamedExpressionPtr> &projects, const c::Expression::Children &filters,
        LogicalRelation::Ptr relation, HadoopFsRelation::Ptr filesystem) const {
    auto access = c::CurrentAccess::get();
    const auto host = access.local(host_);
    // Spark's built-in Parquet reader understands VariantMetadata. A native
    // format name alone does not establish that contract for DuckDB readers.
    if (!host || !host->supports_projection(filesystem->file_format())) return original;
    const bool sensitive = filesystem->spark_session()->sql_conf()->case_sensitive_analysis();
    const c::LogicalPlan::Resolver resolver = [sensitive](const std::string &left, const std::string &right) {
        return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
    };
    const auto attributes = relation->resolve_schema(filesystem->data_schema(), resolver);
    const auto defaults = host->existence_default_values(attributes);
    if (defaults.size() != attributes.size()) throw std::logic_error("variant existence-default array has wrong length");
    VariantInRelation variants(host, sql::internal::SQLConf::get()->session_local_time_zone());
    for (size_t i = 0; i < attributes.size(); ++i) variants.add_variant_fields(attributes[i]->expr_id(), attribute_type(attributes[i]), defaults[i]);
    if (variants.empty()) return original;
    for (auto project : projects) variants.collect_requested_fields(project);
    for (auto filter : filters) variants.collect_requested_fields(filter);
    if (!variants.has_variants()) return original;
    VariantInRelation::AttributeMap mapping;
    c::PlanSchema schema;
    for (auto attribute : attributes) {
        c::AttributePtr replacement = attribute;
        if (variants.has_variants(attribute->expr_id())) {
            const auto type = variants.rewrite_type(attribute->expr_id(), attribute_type(attribute));
            replacement = c::NodeFactory<c::AttributeReference>::make(access, attribute->name(), type.native_type,
                attribute->nullable(), attribute->metadata(), c::ExprId::new_expr_id(), attribute->qualifier(), type.annotations);
        } else if (!access.cast<const c::AttributeReference>(attribute)) {
            throw std::logic_error("resolved variant schema output is not AttributeReference");
        }
        mapping.insert_or_assign(attribute->expr_id(), replacement);
        schema.fields.push_back({attribute->name(), replacement->data_type(), attribute->nullable(), attribute->metadata(), replacement->type_annotations()});
    }
    c::LogicalPlan::Attributes output;
    for (auto attribute : relation->output()) {
        const auto found = mapping.find(attribute->expr_id());
        output.push_back(found == mapping.end() ? attribute : found->second);
    }
    Ptr rewritten = relation->with_relation(filesystem->with_data_schema(std::move(schema)), std::move(output));
    if (!filters.empty()) {
        auto condition = variants.rewrite_expr(filters.front(), mapping);
        for (size_t i = 1; i < filters.size(); ++i) condition = c::NodeFactory<c::And>::make(access, condition, variants.rewrite_expr(filters[i], mapping));
        rewritten = c::NodeFactory<c::Filter>::make(access, condition, rewritten);
    }
    std::vector<c::NamedExpressionPtr> rewritten_projects;
    for (auto project : projects) {
        const auto expression = variants.rewrite_expr(project, mapping);
        const auto named = access.cast<const c::NamedExpression>(expression);
        rewritten_projects.push_back(named ? named : c::NodeFactory<c::Alias>::make(access,
            expression, project->name(), project->expr_id(), project->qualifier()));
    }
    return c::NodeFactory<c::Project>::make(access, std::move(rewritten_projects), rewritten);
}
} // namespace lemo::execution::datasources
