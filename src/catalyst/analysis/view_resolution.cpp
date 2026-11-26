// Apache Spark 4.0.1 ViewResolution.scala and Analyzer companion configuration
// policy; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/view_resolution.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <set>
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
        if (nested.nested_view_depth > nested.max_nested_view_depth) {
            std::string name;
            for (const auto &part : desc.identifier.name_parts()) {
                if (!name.empty()) name += '.';
                name += '`';
                for (char c : part) { name += c; if (c == '`') name += c; }
                name += '`';
            }
            throw AnalysisException("VIEW_EXCEED_MAX_NESTED_DEPTH", "",
                {{"viewName", name}, {"maxNestedDepth", std::to_string(nested.max_nested_view_depth)}}, view->origin(),
                "view exceeds maximum nested resolution depth");
        }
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
