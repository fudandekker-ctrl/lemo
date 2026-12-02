// Spark 4.0.1 basicLogicalOperators.scala:127–253, pinned 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache-2.0.
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/project_schema_expression_description.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/util/string_utils.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>
namespace lemo::catalyst {
namespace {
struct ProjectErrorFormatter final : sql::errors::DataTypeErrorsBase {};
using Path = std::vector<std::string>;
using Provider = PlanningBorrow<const ProjectSchemaExpressionDescription>;
struct SchemaField { std::string name; Expression::Ptr expression; Metadata metadata; };
Expression::Ptr require_expression(Expression::Ptr expression) {
    if (!expression) throw std::invalid_argument("native Project schema AST provider returned no expression");
    return expression;
}
Provider require_provider(Provider provider) {
    if (!provider) throw UnsupportedMetadataOperation("Project schema reconciliation requires a qualified native expression AST provider");
    return provider;
}
std::vector<StructField> struct_fields(const AnnotatedType &type) {
    return (type.annotations ? type.annotations : TypeAnnotations::native_empty(type.native_type))->fields();
}
AnnotatedType element(const AnnotatedType &type) {
    const auto native = type.native_type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type.native_type) : duckdb::ArrayType::GetChildType(type.native_type);
    return AnnotatedType(native, type.annotations ? type.annotations->children().at(0) : TypeAnnotationsPtr{});
}
bool contains_null(const AnnotatedType &type) { return !type.annotations || *type.annotations->contains_null(); }
AnnotatedType map_child(const AnnotatedType &type, size_t i) { return AnnotatedType(i == 0 ? duckdb::MapType::KeyType(type.native_type) : duckdb::MapType::ValueType(type.native_type), type.annotations ? type.annotations->children().at(i) : TypeAnnotationsPtr{}); }
Path append(Path path, const std::string &name) { path.push_back(name); return path; }
bool name_matches(const std::string &a, const std::string &b, bool sensitive) {
    if (sensitive || a == b) return a == b;
    const auto ascii = [](const std::string &value) { return std::all_of(value.begin(), value.end(), [](unsigned char ch) { return ch < 128; }); };
    if (!ascii(a) || !ascii(b)) throw UnsupportedMetadataOperation("Unicode Project schema matching requires a source-compatible native resolver");
    return duckdb::Identifier(a) == duckdb::Identifier(b);
}
NamedExpressionPtr new_column(Expression::Ptr expression, const std::string &name, const Metadata &metadata, const Metadata &original) {
    const auto merged = MetadataBuilder{}.with_metadata(original).with_metadata(metadata).build();
    auto access = CurrentAccess::get();
    if (const auto attribute = access.cast<const Attribute>(expression)) return attribute->with_name(name)->with_metadata(merged);
    return NodeFactory<Alias>::make(access, expression, name, ExprId::new_expr_id(), std::vector<std::string>{}, merged.empty() ? std::optional<Metadata>{} : std::optional<Metadata>(merged));
}
[[noreturn]] void schema_error(const std::string &condition, std::map<std::string, std::string> parameters) {
    // Fixed common/utils error-conditions.json from the same Spark commit.
    const auto base = condition.substr(0, condition.find('.'));
    const auto state = base == "UNRESOLVED_COLUMN" || base == "UNRESOLVED_FIELD" ? "42703" : base == "AMBIGUOUS_COLUMN_OR_FIELD" ? "42702" : "42000";
    throw AnalysisException(condition, state, std::move(parameters), CurrentOrigin::get(), condition);
}
std::vector<NamedExpressionPtr> reorder(const std::vector<SchemaField> &, const std::vector<StructField> &, const Path &, const sql::internal::SQLConf &, Provider);
Expression::Ptr reconcile(Expression::Ptr column, const Path &path, const AnnotatedType &target, bool nullable, const sql::internal::SQLConf &conf, Provider provider) {
    const ProjectErrorFormatter formatter;
    if (column->nullable() && !nullable) schema_error("NULLABLE_COLUMN_OR_FIELD", {{"name", formatter.to_sql_id(path)}});
    const AnnotatedType source(column->data_type(), column->type_annotations());
    using I = duckdb::LogicalTypeId;
    if (duckdb::StructType::IsStruct(source.native_type) && duckdb::StructType::IsStruct(target.native_type)) {
        auto ast = require_provider(provider); std::vector<SchemaField> fields;
        const auto input = struct_fields(source);
        for (size_t i = 0; i < input.size(); ++i) fields.push_back({input[i].name, require_expression(ast->struct_field(column, i, column->nullable())), input[i].metadata});
        const auto reordered = reorder(fields, struct_fields(target), path, conf, provider);
        const auto value = require_expression(ast->create_struct(reordered));
        return column->nullable() ? require_expression(ast->if_null_else(column, target, value)) : value;
    }
    const auto array = [](const auto &type) { return type.id() == I::LIST || type.id() == I::ARRAY; };
    if (array(source.native_type) && array(target.native_type)) {
        if (contains_null(source) && !contains_null(target)) schema_error("NOT_NULL_CONSTRAINT_VIOLATION.ARRAY_ELEMENT", {{"columnPath", formatter.to_sql_id(path)}});
        auto ast = require_provider(provider); const auto parameter = require_expression(ast->lambda_variable("x", element(source), contains_null(source)));
        const auto body = reconcile(parameter, append(path, "element"), element(target), contains_null(target), conf, provider);
        return require_expression(ast->array_transform(column, parameter, body));
    }
    if (source.native_type.id() == I::MAP && target.native_type.id() == I::MAP) {
        if (contains_null(source) && !contains_null(target)) schema_error("NOT_NULL_CONSTRAINT_VIOLATION.MAP_VALUE", {{"columnPath", formatter.to_sql_id(path)}});
        auto ast = require_provider(provider);
        const auto key = require_expression(ast->lambda_variable("key", map_child(source, 0), false));
        const auto value = require_expression(ast->lambda_variable("value", map_child(source, 1), contains_null(source)));
        const auto new_key = reconcile(key, append(path, "key"), map_child(target, 0), false, conf, provider);
        const auto new_value = reconcile(value, append(path, "value"), map_child(target, 1), contains_null(target), conf, provider);
        const auto keys = require_expression(ast->array_transform(require_expression(ast->map_keys(column)), key, new_key));
        const auto values = require_expression(ast->array_transform(require_expression(ast->map_values(column)), value, new_value));
        return require_expression(ast->map_from_arrays(keys, values));
    }
    // Source primitive equality is DataType equality; scalar empty/unknown annotations carry no distinct facts.
    if (source.native_type.EqualsIncludingCollation(target.native_type)) return column;
    const auto ast = require_provider(provider);
    if (ast->can_ansi_store_assign(source, target)) return require_expression(ast->cast_ansi(column, target, conf.session_local_time_zone()));
    schema_error("INVALID_COLUMN_OR_FIELD_DATA_TYPE", {{"name", formatter.to_sql_id(path)}, {"type", source.native_type.ToString()}, {"expectedType", target.native_type.ToString()}});
}
std::vector<NamedExpressionPtr> reorder(const std::vector<SchemaField> &fields, const std::vector<StructField> &expected, const Path &path, const sql::internal::SQLConf &conf, Provider provider) {
    std::vector<NamedExpressionPtr> result; const ProjectErrorFormatter formatter; auto access = CurrentAccess::get();
    for (const auto &field : expected) {
        std::vector<const SchemaField *> matched;
        for (const auto &candidate : fields) if (name_matches(candidate.name, field.name, conf.case_sensitive_analysis())) matched.push_back(&candidate);
        if (matched.empty()) {
            if (field.nullable) {
                const auto null_value = NodeFactory<Literal>::make(access, duckdb::Value(field.data_type), field.type_annotations);
                result.push_back(new_column(null_value, field.name, field.metadata, {}));
            } else if (path.empty()) {
                std::vector<Path> candidates; for (const auto &candidate : fields) candidates.push_back({candidate.name});
                const auto proposals = StringUtils::order_suggested_identifiers_by_similarity(field.name, candidates);
                std::map<std::string, std::string> parameters{{"objectName", formatter.to_sql_id(field.name)}};
                if (!proposals.empty()) { std::string text; for (size_t i = 0; i < std::min<size_t>(proposals.size(), 5); ++i) { if (i) text += ", "; text += formatter.to_sql_id(proposals[i]); } parameters.emplace("proposal", text); }
                schema_error(proposals.empty() ? "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION" : "UNRESOLVED_COLUMN.WITH_SUGGESTION", std::move(parameters));
            } else {
                std::map<std::string, std::string> parameters{{"fieldName", formatter.to_sql_id(field.name)}, {"columnPath", formatter.to_sql_id(path)}};
                if (!fields.empty()) { std::string text; for (const auto &candidate : fields) { if (!text.empty()) text += ", "; text += formatter.to_sql_id(candidate.name); } parameters.emplace("proposal", text); }
                schema_error(fields.empty() ? "UNRESOLVED_FIELD.WITHOUT_SUGGESTION" : "UNRESOLVED_FIELD.WITH_SUGGESTION", std::move(parameters));
            }
        } else if (matched.size() > 1) {
            schema_error("AMBIGUOUS_COLUMN_OR_FIELD", {{"name", formatter.to_sql_id(append(path, field.name))}, {"n", std::to_string(matched.size())}});
        } else {
            const auto original = matched.front();
            const auto expression = reconcile(original->expression, append(path, original->name), AnnotatedType(field.data_type, field.type_annotations), field.nullable, conf, provider);
            result.push_back(new_column(expression, field.name, field.metadata, original->metadata));
        }
    }
    return result;
}
}
PlanningBorrow<const Project> Project::match_schema(PlanningOwnerAccess &access, Ptr plan, const PlanSchema &schema, std::shared_ptr<sql::internal::SQLConf> conf, Provider provider) {
    if (!plan || !plan->resolved()) throw std::invalid_argument("Project.matchSchema requires a resolved input plan");
    if (!conf) throw std::invalid_argument("Project.matchSchema requires actual SQLConf");
    std::vector<SchemaField> fields; for (auto attribute : plan->output()) fields.push_back({attribute->name(), attribute, attribute->metadata()});
    return NodeFactory<Project>::make(access, reorder(fields, schema.fields, {}, *conf, provider), plan);
}
} // namespace lemo::catalyst
