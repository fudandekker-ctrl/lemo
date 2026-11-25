// C++ translation of Spark 4.0.1 PushDownUtils.scala; Apache 2.0.
#include "lemo/execution/datasources/v2/push_down_utils.hpp"
#include "lemo/catalyst/expressions/v2_expression_builder.hpp"
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <unordered_map>
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
PushDownUtils::FiltersResult PushDownUtils::push_filters(PlanningBorrow<const c::ScanBuilder> builder,
        const Expressions &filters, LegacyFilterTranslation::Ptr legacy) {
    if (!builder) throw std::invalid_argument("pushFilters requires the actual ScanBuilder");
    auto access = c::CurrentAccess::get();
    if (auto source = access.cast<const c::SupportsPushDownFilters>(builder)) {
        if (!legacy) throw c::UnsupportedScanPath("V1 external filter translation/rebuild provider unavailable");
        LegacyFilterTranslation::Mapping mapping;
        V1Filters translated;
        Expressions untranslated, residual;
        for (auto expression : filters) {
            auto filter = legacy->translate_with_mapping(expression, mapping, true);
            if (filter) translated.push_back(filter); else untranslated.push_back(expression);
        }
        for (auto filter : source->push_filters(translated)) {
            auto expression = legacy->rebuild(filter, mapping);
            if (!expression) throw std::logic_error("V1 filter rebuild returned no original expression");
            residual.push_back(expression);
        }
        residual.insert(residual.end(), untranslated.begin(), untranslated.end());
        return {source->pushed_filters(), std::move(residual)};
    }
    if (auto source = access.cast<const c::SupportsPushDownV2Filters>(builder)) {
        c::V2FilterMapping mapping;
        V2Filters translated;
        Expressions untranslated, residual;
        for (auto expression : filters) {
            auto filter = c::translate_filter_v2_with_mapping(expression, &mapping);
            if (filter) translated.push_back(filter); else untranslated.push_back(expression);
        }
        for (auto predicate : source->push_predicates(translated))
            residual.push_back(c::rebuild_expression_from_filter(predicate, mapping));
        residual.insert(residual.end(), untranslated.begin(), untranslated.end());
        return {source->pushed_predicates(), std::move(residual)};
    }
    if (auto source = access.cast<const FileScanFilterPushdown>(builder)) {
        auto residual = source->push_file_filters(filters);
        return {source->pushed_file_filters(), std::move(residual)};
    }
    return {V1Filters{}, filters};
}
bool PushDownUtils::push_table_sample(PlanningBorrow<const c::ScanBuilder> builder, double lower, double upper,
        bool replacement, int64_t seed) {
    if (!builder) throw std::invalid_argument("pushTableSample requires ScanBuilder");
    auto source = c::CurrentAccess::get().cast<const c::SupportsPushDownTableSample>(builder);
    return source && source->push_table_sample(lower, upper, replacement, seed);
}
std::pair<bool, bool> PushDownUtils::push_limit(PlanningBorrow<const c::ScanBuilder> builder, int32_t limit) {
    if (!builder) throw std::invalid_argument("pushLimit requires ScanBuilder");
    auto source = c::CurrentAccess::get().cast<const c::SupportsPushDownLimit>(builder);
    return source && source->push_limit(limit) ? std::make_pair(true, source->is_partially_pushed()) : std::make_pair(false, false);
}
bool PushDownUtils::push_offset(PlanningBorrow<const c::ScanBuilder> builder, int32_t offset) {
    if (!builder) throw std::invalid_argument("pushOffset requires ScanBuilder");
    auto source = c::CurrentAccess::get().cast<const c::SupportsPushDownOffset>(builder);
    return source && source->push_offset(offset);
}
std::pair<bool, bool> PushDownUtils::push_top_n(PlanningBorrow<const c::ScanBuilder> builder,
        const c::SupportsPushDownTopN::Ordering &ordering, int32_t limit) {
    if (!builder) throw std::invalid_argument("pushTopN requires ScanBuilder");
    auto source = c::CurrentAccess::get().cast<const c::SupportsPushDownTopN>(builder);
    return source && source->push_top_n(ordering, limit) ? std::make_pair(true, source->is_partially_pushed()) : std::make_pair(false, false);
}
c::LogicalPlan::Attributes PushDownUtils::to_output_attrs(const c::PlanSchema &schema,
        PlanningBorrow<const c::DataSourceV2Relation> relation) {
    if (!relation) throw std::invalid_argument("toOutputAttrs requires actual source relation");
    auto access = c::CurrentAccess::get();
    std::unordered_map<std::string, c::AttributePtr> original;
    for (auto attribute : relation->output()) original.insert_or_assign(attribute->name(), attribute);
    c::LogicalPlan::Attributes output;
    for (const auto &field : schema.fields) {
        auto found = original.find(field.name);
        if (found == original.end()) throw std::out_of_range("scan readSchema introduced an unknown field: " + field.name);
        auto attribute = c::NodeFactory<c::AttributeReference>::make(access, field.name, field.data_type, field.nullable, field.metadata);
        auto annotated = attribute->with_type_annotations(field.type_annotations);
        output.push_back(annotated->with_expr_id(found->second->expr_id()));
    }
    return output;
}
PushDownUtils::PrunedColumns PushDownUtils::prune_columns(PlanningBorrow<const c::ScanBuilder> builder,
        PlanningBorrow<const c::DataSourceV2Relation> relation, const std::vector<c::NamedExpressionPtr> &projects,
        const Expressions &filters) {
    if (!builder || !relation) throw std::invalid_argument("pruneColumns requires its actual builder and relation");
    c::Expression::Children expressions(projects.begin(), projects.end());
    expressions.insert(expressions.end(), filters.begin(), filters.end());
    c::AttributeSet required;
    for (auto expression : expressions) required = required.united(expression->references());
    c::LogicalPlan::Attributes needed;
    for (auto attribute : relation->output()) if (required.contains(*attribute)) needed.push_back(attribute);
    if (auto source = c::CurrentAccess::get().cast<const c::SupportsPushDownRequiredColumns>(builder)) {
        c::PlanSchema schema;
        if (sql::internal::SQLConf::get()->nested_schema_pruning_enabled()) {
            c::SchemaPruning::Schema full;
            for (auto attribute : relation->output()) full.push_back({attribute->name(), attribute->data_type(), attribute->nullable(),
                attribute->metadata(), attribute->type_annotations()});
            const auto roots = c::SchemaPruning::identify_root_fields(projects, filters,
                sql::internal::SQLConf::get()->case_sensitive_analysis());
            const auto pruned = roots.empty() ? c::SchemaPruning::Schema{} : c::SchemaPruning::prune_schema(full, roots,
                sql::internal::SQLConf::get()->case_sensitive_analysis());
            for (const auto &field : pruned)
                for (auto attribute : needed) if (attribute->name() == field.name) { schema.fields.push_back(field); break; }
        } else {
            for (auto attribute : needed) schema.fields.push_back({attribute->name(), attribute->data_type(), attribute->nullable(),
                attribute->metadata(), attribute->type_annotations()});
        }
        source->prune_columns(schema);
        auto scan = builder->build();
        if (!scan) throw std::logic_error("pruned ScanBuilder returned no Scan");
        return {scan, to_output_attrs(scan->read_schema(), relation)};
    }
    auto scan = builder->build();
    if (!scan) throw std::logic_error("ScanBuilder returned no Scan");
    return {scan, relation->output()};
}
} // namespace lemo::execution::datasources::v2
