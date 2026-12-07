// Apache Spark 4.0.1 ViewResolution.scala and Analyzer companion configuration
// policy; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/view_resolution.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/analysis/get_column_by_ordinal.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/common/string_util.hpp>
#include <algorithm>
#include <limits>
#include <set>
#include <unordered_map>
namespace lemo::catalyst {
void Analyzer::retain_resolution_configs_for_analysis(const sql::internal::SQLConf::Ptr &target,
        const sql::internal::SQLConf::Ptr &existing, const std::string &version) {
    if (!target || !existing) throw std::invalid_argument("null analysis SQLConf");
    static const std::set<std::string> retained{
        "spark.sql.hive.convertMetastoreParquet", "spark.sql.hive.convertMetastoreOrc",
        "spark.sql.hive.convertInsertingPartitionedTable", "spark.sql.hive.convertInsertingUnpartitionedTable",
        "spark.sql.hive.convertMetastoreCtas", "spark.sql.planChangeLog.level", "spark.sql.expressionTreeChangeLog.level"};
    const auto values = existing->get_all_confs();
    {
        std::lock_guard<std::recursive_mutex> lock(target->settings_->mutex);
        for (const auto &[key, value] : values)
            if (retained.count(key) || key.compare(0, 18, "spark.sql.catalog.") == 0) target->settings_->values[key] = value;
    }
    try_set_ansi_value(target, version);
}
void Analyzer::try_set_ansi_value(const sql::internal::SQLConf::Ptr &target, const std::string &version) {
    if (!target) throw std::invalid_argument("null analysis SQLConf");
    if (sql::internal::SQLConf::get()->assume_ansi_false_if_not_persisted()) {
        std::lock_guard<std::recursive_mutex> lock(target->settings_->mutex);
        if (!target->settings_->values.count("spark.sql.ansi.enabled"))
            target->settings_->values["spark.sql.ansi.enabled"] = version.compare(0, 2, "4.") == 0 ? "true" : "false";
    }
}
std::shared_ptr<sql::internal::SQLConf> View::effective_sql_conf(const std::map<std::string,std::string> &configs,
        bool temporary, const std::string &version) {
    using sql::internal::SQLConf;
    const auto active = SQLConf::get();
    if (active->use_current_sql_configs_for_view() && !temporary) return active;
    auto captured = SQLConf::create_native_safe();
    {
        std::lock_guard<std::recursive_mutex> lock(captured->settings_->mutex);
        captured->settings_->values = configs;
    }
    Analyzer::retain_resolution_configs_for_analysis(captured, active, version);
    return captured;
}
std::string ViewResolution::column_resolution_key(const std::string &name) {
    return sql::internal::SQLConf::get()->case_sensitive_analysis() ? name : duckdb::StringUtil::Lower(name);
}
LogicalPlan::Ptr ViewResolution::project_saved_output(const CatalogTable &view, ViewSchemaMode mode, LogicalPlan::Ptr body) {
    if (!body) throw std::logic_error("persistent view body builder returned null");
    if (mode == ViewSchemaMode::Evolution) return body;
    if (mode == ViewSchemaMode::Unsupported)
        throw std::invalid_argument("persistent view projection requires an effective schema mode");

    const auto &fields = view.schema.fields;
    if (fields.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw UnsupportedAnalysisPath("persistent view has too many columns");
    const auto saved_count = view.properties.find("view.query.out.numCols");
    const bool has_saved_names = saved_count != view.properties.end() && saved_count->second != "0";
    if (has_saved_names && saved_count->second != std::to_string(fields.size()))
        throw UnsupportedAnalysisPath("persistent view column counts do not match");
    const bool by_position = !has_saved_names && std::any_of(fields.begin(), fields.end(), [](const StructField &field) {
        return field.name.size() > 2 && field.name.compare(0, 2, "_c") == 0 &&
            field.name.find_first_not_of("0123456789", 2) == std::string::npos;
    });

    std::vector<std::string> query_names;
    query_names.reserve(fields.size());
    std::unordered_map<std::string, int32_t> counts;
    for (size_t index = 0; !by_position && index < fields.size(); ++index) {
        if (!has_saved_names) {
            query_names.push_back(fields[index].name);
        } else {
            const auto name = view.properties.find("view.query.out.col." + std::to_string(index));
            if (name == view.properties.end())
                throw UnsupportedAnalysisPath("persistent view is missing a saved query column name");
            query_names.push_back(name->second);
        }
        ++counts[column_resolution_key(query_names.back())];
    }

    auto access = CurrentAccess::get();
    Project::ProjectList projection;
    std::unordered_map<std::string, int32_t> ordinals;
    for (size_t index = 0; index < fields.size(); ++index) {
        const auto &field = fields[index];
        Expression::Ptr value;
        if (by_position) {
            value = NodeFactory<GetColumnByOrdinal>::make(access, static_cast<int32_t>(index), field.data_type);
        } else {
            const auto &name = query_names[index];
            const auto key = column_resolution_key(name);
            value = NodeFactory<GetViewColumnByNameAndOrdinal>::make(access, view.identifier.to_string(),
                name, ordinals[key]++, counts.at(key));
        }
        if (mode == ViewSchemaMode::Binding)
            value = NodeFactory<UpCast>::make(access, value, UpCast::Target{field.data_type});
        else if (mode == ViewSchemaMode::Compensation)
            value = NodeFactory<Cast>::make(access, value, field.data_type, CastMode::Native,
                std::nullopt, field.type_annotations);
        projection.push_back(NodeFactory<Alias>::make(access, value, field.name, ExprId::new_expr_id(),
            std::vector<std::string>{}, field.metadata));
    }
    return NodeFactory<Project>::make(access, std::move(projection), body);
}
PlanningBorrow<const View> ViewResolution::resolve(PlanningBorrow<const View> view,
        const ResolveChild &resolve_child, const CheckChild &check_child) {
    if (!view || !resolve_child || !check_child) throw std::invalid_argument("ViewResolution requires view and original Analyzer callbacks");
    const auto context = AnalysisContext::get()->values();
    const auto maximum = context.max_nested_view_depth == -1 ? sql::internal::SQLConf::get()->max_nested_view_depth()
        : context.max_nested_view_depth;
    const auto &desc = view->desc();
    const auto names = desc.view_catalog_and_namespace();
    const auto views = desc.view_referred_temp_view_names();
    const auto functions = desc.view_referred_temp_function_names();
    AnalysisContext::ViewMetadata metadata{names, views,
        std::set<std::string>(functions.begin(), functions.end()), desc.view_referred_temp_variable_names(), desc.collation};
    const auto child = AnalysisContext::with_analysis_context(metadata, maximum, [&] {
        const auto nested = AnalysisContext::get()->values();
        if (nested.nested_view_depth > nested.max_nested_view_depth)
            throw QueryCompilationErrors::view_depth_exceeds_max_resolution_depth_error(desc.identifier, nested.max_nested_view_depth, *view);
        return sql::internal::SQLConf::with_existing_conf(
            View::effective_sql_conf(desc.view_sql_configs(), view->is_temp_view(), desc.create_version), [&] {
                auto result = resolve_child(view->child());
                if (!result) throw std::logic_error("view Analyzer returned null plan");
                return result;
            });
    });
    // Both source environments have been restored. Check eagerly here: an
    // unresolved view body must never leak into the caller's later iterations.
    check_child(child);
    return CurrentOrigin::with_origin(view->origin(), [&] {
        auto access = CurrentAccess::get();
        const auto result = NodeFactory<View>::make(access, view->desc(), view->is_temp_view(), child);
        result->copy_tags_from(*view);
        return result;
    });
}
} // namespace lemo::catalyst
