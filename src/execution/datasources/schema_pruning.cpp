// Spark 4.0.1 execution/datasources/SchemaPruning.scala; Apache-2.0.
#include "lemo/execution/datasources/schema_pruning.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/catalyst/expressions/projection_over_schema.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/util/schema_utils.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <unordered_map>

namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {

using Expr = c::Expression::Ptr;
using Exprs = c::Expression::Children;
using Named = std::vector<c::NamedExpressionPtr>;
using Attributes = c::LogicalPlan::Attributes;

int64_t count_leaves(const duckdb::LogicalType &type) {
    if (type.id() == duckdb::LogicalTypeId::LIST) return count_leaves(duckdb::ListType::GetChildType(type));
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return count_leaves(duckdb::ArrayType::GetChildType(type));
    if (type.id() == duckdb::LogicalTypeId::MAP) {
        return count_leaves(duckdb::MapType::KeyType(type)) + count_leaves(duckdb::MapType::ValueType(type));
    }
    if (duckdb::StructType::IsStruct(type)) {
        int64_t count = 0;
        for (size_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i)
            count += count_leaves(duckdb::StructType::GetChildType(type, i));
        return count;
    }
    return 1;
}

int64_t count_leaves(const c::PlanSchema &schema) {
    int64_t count = 0;
    for (const auto &field : schema.fields) count += count_leaves(field.data_type);
    return count;
}

c::PlanSchema fields_schema(const Attributes &attributes) {
    c::PlanSchema schema;
    for (auto attribute : attributes) {
        schema.fields.push_back({attribute->name(), attribute->data_type(), attribute->nullable(),
            attribute->metadata(), attribute->type_annotations()});
    }
    return schema;
}

Expr normalize_attribute_names(Expr expression,
        const std::unordered_map<c::ExprId, std::string, c::ExprIdHash> &names) {
    return expression->transform_down([&](const Expr &node) -> std::optional<Expr> {
        auto access = c::CurrentAccess::get();
        auto attribute = access.cast<const c::AttributeReference>(node);
        if (!attribute) return {};
        auto found = names.find(attribute->expr_id());
        return found == names.end() ? std::nullopt : std::optional<Expr>(attribute->with_name(found->second));
    });
}

Attributes pruned_output(const Attributes &original, const c::PlanSchema &schema) {
    auto access = c::CurrentAccess::get();
    std::unordered_map<std::string, PlanningBorrow<const c::AttributeReference>> names;
    for (auto attribute : original) {
        auto reference = access.cast<const c::AttributeReference>(attribute);
        if (!reference) throw std::logic_error("LogicalRelation output must be AttributeReference");
        names.insert_or_assign(reference->name(), reference);
    }
    Attributes output;
    for (const auto &field : schema.fields) {
        auto found = names.find(field.name);
        if (found != names.end()) {
            auto attribute = found->second;
            // Source withDataType preserves ExprId, name, qualifier, nullability
            // and root metadata. Native nested annotations accompany that type.
            output.push_back(c::NodeFactory<c::AttributeReference>::make(access, attribute->name(), field.data_type,
                attribute->nullable(), attribute->metadata(), attribute->expr_id(), attribute->qualifier(), field.type_annotations));
        } else {
            output.push_back(c::NodeFactory<c::AttributeReference>::make(access, field.name, field.data_type,
                field.nullable, field.metadata, c::ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
        }
    }
    return output;
}

c::LogicalPlan::Ptr prune_physical_columns(LogicalRelation::Ptr relation, const Named &projects,
        const Exprs &filters, HadoopFsRelation::Ptr filesystem, bool sensitive, bool enabled) {
    auto access = c::CurrentAccess::get();
    std::unordered_map<c::ExprId, std::string, c::ExprIdHash> names;
    for (auto attribute : relation->output()) names.insert_or_assign(attribute->expr_id(), attribute->name());
    Named normalized_projects;
    for (auto project : projects) {
        auto named = access.cast<const c::NamedExpression>(normalize_attribute_names(project, names));
        if (!named) throw std::logic_error("schema pruning normalization lost NamedExpression");
        normalized_projects.push_back(named);
    }
    Exprs normalized_filters;
    for (auto filter : filters) normalized_filters.push_back(normalize_attribute_names(filter, names));
    const auto requested = c::SchemaPruning::identify_root_fields(normalized_projects, normalized_filters, sensitive);
    if (std::none_of(requested.begin(), requested.end(), [](const auto &field) { return !field.derived_from_att; })) return {};

    auto data_schema = filesystem->data_schema();
    const auto format = filesystem->file_format()->kind();
    const bool prune_data = enabled && (format == FileFormat::Kind::Parquet || format == FileFormat::Kind::Orc);
    c::PlanSchema pruned_data;
    pruned_data.fields = prune_data ? c::SchemaPruning::prune_schema(data_schema.fields, requested, sensitive) : data_schema.fields;

    Attributes metadata;
    for (auto attribute : relation->output()) {
        auto reference = access.cast<const c::AttributeReference>(attribute);
        if (reference && c::FileSourceMetadataAttribute::unapply(reference)) metadata.push_back(reference);
    }
    const auto metadata_schema = fields_schema(metadata);
    c::PlanSchema pruned_metadata;
    pruned_metadata.fields = metadata_schema.fields.empty() ? metadata_schema.fields :
        c::SchemaPruning::prune_schema(metadata_schema.fields, requested, sensitive);
    if (count_leaves(data_schema) <= count_leaves(pruned_data) &&
            count_leaves(metadata_schema) <= count_leaves(pruned_metadata)) return {};

    auto pruned_base = filesystem->with_data_schema(pruned_data);
    c::PlanSchema final_schema;
    final_schema.fields = c::SchemaPruning::merge_schemas(pruned_base->schema().fields, pruned_metadata.fields);
    auto leaf = relation->with_relation(pruned_base, pruned_output(relation->output(), final_schema));
    leaf->copy_tags_from(*relation);

    const auto projection_schema = c::SchemaPruning::merge_schemas(pruned_data.fields, pruned_metadata.fields);
    auto projection = c::NodeFactory<c::ProjectionOverSchema>::make(access,
        c::SchemaPruning::schema_type(projection_schema), relation->output_set());
    auto rewrite = [&](const Expr &expression) {
        return expression->transform_down([&](const Expr &node) { return projection->unapply(node); });
    };
    c::LogicalPlan::Ptr child = leaf;
    // ScanOperation supplies bottom-most filters first. Rebuild in source order.
    for (auto filter : normalized_filters) child = c::NodeFactory<c::Filter>::make(access, rewrite(filter), child);
    Named rewritten;
    for (auto project : normalized_projects) {
        auto named = access.cast<const c::NamedExpression>(rewrite(project));
        if (!named) throw std::logic_error("schema projection rewrite lost NamedExpression");
        rewritten.push_back(named);
    }
    std::vector<std::string> output_names;
    for (auto project : projects) output_names.push_back(project->name());
    return c::NodeFactory<c::Project>::make(access,
        c::schema_utils::restore_original_output_names(rewritten, output_names), child);
}

} // namespace

SchemaPruning::Ptr SchemaPruning::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null SchemaPruning input");
    auto access = c::CurrentAccess::get();
    auto operation = c::NodeFactory<c::ScanOperation>::make(access);
    const auto conf = sql::internal::SQLConf::get();
    const bool sensitive = conf->case_sensitive_analysis();
    const bool enabled = conf->nested_schema_pruning_enabled();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        auto candidate = operation->unapply(node);
        if (!candidate) return {};
        auto relation = access.cast<const LogicalRelation>(candidate->child);
        if (!relation) return {};
        auto filesystem = access.cast<const HadoopFsRelation>(relation->relation());
        if (!filesystem) return {};
        Exprs filters;
        if (!candidate->filters_to_push_down.empty()) {
            Expr combined = candidate->filters_to_push_down.front();
            for (size_t i = 1; i < candidate->filters_to_push_down.size(); ++i)
                combined = c::NodeFactory<c::And>::make(access, combined, candidate->filters_to_push_down[i]);
            filters.push_back(combined);
        }
        filters.insert(filters.end(), candidate->filters_stay_up.begin(), candidate->filters_stay_up.end());
        auto pruned = prune_physical_columns(relation, candidate->projects, filters, filesystem, sensitive, enabled);
        return pruned ? std::optional<Ptr>(pruned) : std::nullopt;
    });
}

} // namespace lemo::execution::datasources
