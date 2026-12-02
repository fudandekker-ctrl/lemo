#include "lemo/catalyst/catalog/cluster_by_spec.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include <yyjson.hpp>
namespace lemo::catalyst {
std::string ClusterBySpec::to_json() const {
    std::string text = "[";
    for (auto name : column_names()) {
        if (text.size() > 1) text += ',';
        text += '[';
        const auto &parts = name->field_names();
        for (size_t i = 0; i < parts.size(); ++i) { if (i) text += ','; text += AnyTreeNode::quote_json(parts[i]); }
        text += ']';
    }
    return text + ']';
}
ClusterBySpec::Ptr ClusterBySpec::from_property(PlanningOwnerAccess &access, const std::string &json) {
    using namespace duckdb_yyjson;
    std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> document(yyjson_read_opts(const_cast<char *>(json.data()), json.size(), 0, nullptr, nullptr), yyjson_doc_free);
    if (!document) throw std::invalid_argument("invalid clusterBy JSON property");
    const auto root = yyjson_doc_get_root(document.get());
    if (!yyjson_is_arr(root)) throw std::invalid_argument("clusterBy JSON property requires arrays of string arrays");
    std::vector<PlanningBorrow<const connector::NamedReference>> names;
    for (size_t i = 0; i < yyjson_arr_size(root); ++i) {
        const auto value = yyjson_arr_get(root, i); if (!yyjson_is_arr(value)) throw std::invalid_argument("clusterBy JSON property requires string arrays");
        std::vector<std::string> parts;
        for (size_t j = 0; j < yyjson_arr_size(value); ++j) {
            const auto part = yyjson_arr_get(value, j); if (!yyjson_is_str(part)) throw std::invalid_argument("clusterBy JSON property requires non-null string parts");
            parts.emplace_back(yyjson_get_str(part), yyjson_get_len(part));
        }
        names.push_back(NodeFactory<connector::FieldReference>::make(access, std::move(parts)));
    }
    return NodeFactory<ClusterBySpec>::make(access, std::move(names));
}
namespace {
std::string column_text(PlanningOwnerAccess &access, const std::vector<std::string> &parts) {
    return NodeFactory<UnresolvedAttribute>::make(access, parts)->name();
}
std::vector<std::string> normalized_path(PlanningOwnerAccess &access, const std::vector<std::string> &parts, const PlanSchema &schema, const FieldNameEquality &resolver) {
    if (parts.empty()) throw std::invalid_argument("clusterBy column path is empty");
    auto fields = schema.fields; std::vector<std::string> result;
    for (size_t i = 0; i < parts.size(); ++i) {
        const auto field = std::find_if(fields.begin(), fields.end(), [&](const StructField &value) { return resolver(value.name, parts[i]); });
        const auto schema_text = [&] { return object_plan_description::schema_fields_text(schema.fields); };
        if (field == fields.end()) {
            const std::vector<std::string> prefix(parts.begin(), parts.begin() + i + 1);
            throw AnalysisException("_LEGACY_ERROR_TEMP_3060", "", {{"i", column_text(access, prefix)}, {"schema", schema_text()}}, {}, "clustering column not found in native schema");
        }
        result.push_back(field->name);
        if (i + 1 == parts.size()) break;
        auto type = field->data_type; auto annotations = field->type_annotations;
        if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY) {
            const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
            type = element;
            annotations = annotations ? annotations->children().at(0) : TypeAnnotationsPtr{};
        }
        if (!duckdb::StructType::IsStruct(type)) {
            throw AnalysisException("_LEGACY_ERROR_TEMP_3061", "", {{"e", "_LEGACY_ERROR_TEMP_3062: non-struct clustering column path " + column_text(access, result)}, {"schema", schema_text()}}, {}, "clustering path descends through a non-struct native type");
        }
        fields = (annotations ? annotations : TypeAnnotations::native_empty(type))->fields();
    }
    return result;
}
}
ClusterBySpec::Ptr ClusterBySpec::normalize(PlanningOwnerAccess &access, const PlanSchema &schema, Ptr spec, const FieldNameEquality &resolver) {
    if (!spec) throw std::invalid_argument("missing clustering specification");
    if (schema.fields.empty()) return spec;
    if (!resolver) throw std::invalid_argument("missing clustering name resolver");
    std::vector<PlanningBorrow<const connector::NamedReference>> names;
    std::vector<std::string> texts;
    for (auto name : spec->column_names()) {
        const auto path = normalized_path(access, name->field_names(), schema, resolver);
        const auto text = column_text(access, path);
        texts.push_back(text);
        names.push_back(NodeFactory<connector::FieldReference>::make(access, path));
    }
    // Source normalizes all paths before checking duplicate names.
    const bool case_sensitive = !resolver("a", "A");
    if (!case_sensitive) for (auto &text : texts) for (auto &ch : text) if (ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
    std::sort(texts.begin(), texts.end());
    for (size_t i = 1; i < texts.size(); ++i) if (texts[i] == texts[i - 1]) {
        std::string quoted = "`"; for (char ch : texts[i]) { quoted += ch; if (ch == '`') quoted += ch; } quoted += '`';
        throw AnalysisException("COLUMN_ALREADY_EXISTS", "42711", {{"columnName", quoted}}, {}, "duplicate clustering column");
    }
    return NodeFactory<ClusterBySpec>::make(access, std::move(names));
}
std::pair<std::string, std::string> ClusterBySpec::to_property(PlanningOwnerAccess &access, const PlanSchema &schema, Ptr spec, const FieldNameEquality &resolver) {
    return {"clusteringColumns", normalize(access, schema, spec, resolver)->to_json()};
}
ClusterBySpec::Ptr ClusterBySpec::extract_cluster_by_spec(PlanningOwnerAccess &access, const std::vector<PlanningBorrow<const connector::Transform>> &transforms) {
    for (auto transform : transforms) {
        if (!transform) throw std::invalid_argument("null partition transform");
        if (transform->name() != "cluster_by") continue;
        std::vector<PlanningBorrow<const connector::NamedReference>> names;
        for (auto argument : transform->arguments()) {
            const auto name = access.cast<const connector::NamedReference>(argument);
            if (!name) throw std::invalid_argument("cluster_by arguments require NamedReference");
            names.push_back(name);
        }
        return NodeFactory<ClusterBySpec>::make(access, std::move(names));
    }
    return {};
}
PlanningBorrow<const connector::Transform> ClusterBySpec::extract_cluster_by_transform(PlanningOwnerAccess &access, const PlanSchema &schema, Ptr spec, const FieldNameEquality &resolver) {
    const auto normalized = normalize(access, schema, spec, resolver);
    const auto names = normalized->column_names(); connector::Expression::Children arguments(names.begin(), names.end());
    return NodeFactory<connector::ApplyTransform>::make(access, "cluster_by", std::move(arguments));
}
ClusterBySpec::Ptr ClusterBySpec::from_column_names(PlanningOwnerAccess &access, const std::vector<std::string> &names, const ParseIdentifier &parse) {
    if (!parse) throw UnsupportedMetadataOperation("native multipart identifier parser is not provided");
    std::vector<PlanningBorrow<const connector::NamedReference>> result;
    for (const auto &name : names) result.push_back(NodeFactory<connector::FieldReference>::make(access, parse(name)));
    return NodeFactory<ClusterBySpec>::make(access, std::move(result));
}
} // namespace lemo::catalyst
