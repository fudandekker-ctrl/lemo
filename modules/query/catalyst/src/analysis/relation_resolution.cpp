/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/view_resolution.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::catalyst {
RelationResolution::BaseGCArgs RelationResolution::prepare_base(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,NameComparator comparator,LookupCatalogSettings settings,RelationResolutionSettings relation_settings) {
    auto lookup=prepare_lookup_base(access,std::move(settings));
    const auto session=catalog?catalog->v1_session_catalog():PlanningBorrow<const SessionCatalog>{};
    if (!catalog || !comparator) throw std::invalid_argument("invalid RelationResolution dependencies");
    return {std::move(lookup),{access.member(catalog),FieldCodec<NameComparator>::store(access,comparator),FieldCodec<RelationResolutionSettings>::store(access,std::move(relation_settings)),access.member(session)}};
}
bool RelationResolution::is_referred_temp_view_name(const std::vector<std::string> &parts) const {
    for (const auto &name : AnalysisContext::get()->values().referred_temp_view_names) {
        if (name.size() != parts.size()) continue;
        bool equal = true;
        for (size_t i = 0; i < name.size(); ++i) equal &= name_comparator()(name[i], parts[i]);
        if (equal) return true;
    }
    return false;
}
std::vector<std::string> RelationResolution::expand_identifier(const std::vector<std::string> &parts) const {
    const auto &context = AnalysisContext::get()->values();
    if (context.catalog_and_namespace.empty() || is_referred_temp_view_name(parts)) return parts;
    if (parts.empty()) throw std::invalid_argument("empty view relation identifier");
    if (parts.size() == 1) {
        auto result = context.catalog_and_namespace; result.push_back(parts[0]); return result;
    }
    if (catalog_manager()->is_catalog_registered(parts[0])) return parts;
    auto result = parts; result.insert(result.begin(), context.catalog_and_namespace[0]); return result;
}
std::optional<LogicalPlan::Ptr> RelationResolution::resolve_relation(
        const PlanningBorrow<const UnresolvedRelation> &u, std::optional<TimeTravelSpec> time_travel) const {
    if (!u) throw std::invalid_argument("null UnresolvedRelation");
    const auto options = settings();
    std::function<std::optional<int64_t>(const std::string &, const std::string &)> parse_timestamp;
    if (options.parse_timestamp)
        parse_timestamp = [&](const std::string &value, const std::string &zone) {
            return options.parse_timestamp(value, zone);
        };
    const auto options_spec = time_travel_spec_from_options(u->options(), options.timestamp_key,
        options.version_key, options.session_time_zone, parse_timestamp);
    if (time_travel && options_spec)
        throw AnalysisException("MULTIPLE_TIME_TRAVEL_SPEC", "42K0E", {}, Origin{}, "Multiple time travel specifications");
    if (!time_travel) time_travel = options_spec;
    // Streaming nodes and actual temporary View expansion are separate source branches.
    if (u->is_streaming()) throw UnsupportedAnalysisPath("RelationResolution StreamingRelationV2/V1 streaming relation");
    const auto temp_view = lookup_temp_view(u->multipart_identifier());
    if (temp_view) {
        if (time_travel)
            throw AnalysisException("UNSUPPORTED_FEATURE.TIME_TRAVEL", "0A000",
                {{"relationId", quote_resolution_name(u->multipart_identifier())}}, u->origin(),
                "Time travel on a temporary view is not supported");
        throw UnsupportedAnalysisPath("RelationResolution SessionCatalog.getTempViewRelation");
    }
    const auto located = catalog_and_identifier(expand_identifier(u->multipart_identifier()));
    if (!located) return {};
    const auto &catalog = located->first;
    const auto &id = located->second;
    auto parts = id->name_space();
    parts.insert(parts.begin(), catalog->name()); parts.push_back(id->name());
    const AnalysisContext::RelationCacheKey key{parts, time_travel};
    const auto cache = AnalysisContext::get()->values().relation_cache;
    if (!cache) throw std::logic_error("null AnalysisContext relation cache");
    auto tag_for_connect = [&](LogicalPlan::Ptr plan) {
        if (const auto plan_id = u->get_tag_value(LogicalPlan::plan_id_tag)) {
            plan = plan->clone();
            plan->set_tag_value(LogicalPlan::plan_id_tag, *plan_id);
        }
        return plan;
    };
    const auto write_privileges = u->options().get(UnresolvedRelation::required_write_privileges);
    const auto found = cache->lookup(key);
    if (found) {
        if (!*found) throw std::logic_error("null cached relation");
        if (write_privileges) {
            auto access = CurrentAccess::get();
            const auto alias = access.cast<const SubqueryAlias>(*found);
            if (alias && access.cast<const View>(alias->child()))
                throw UnsupportedAnalysisPath("persistent view only supports ordinary read relations");
        }
        auto fresh = (*found)->transform([](const LogicalPlan::Ptr &plan) -> std::optional<LogicalPlan::Ptr> {
            if (const auto multi=CurrentAccess::get().cast<const MultiInstanceRelation>(plan)) {
                auto replacement = multi->new_instance();
                if (!replacement) throw std::logic_error("null MultiInstanceRelation.newInstance");
                replacement->copy_tags_from(*plan);
                return replacement;
            }
            return {};
        });
        return tag_for_connect(std::move(fresh));
    }
    const auto table = CatalogV2Util::load_table(catalog, *id, time_travel, write_privileges);
    if (!table) {
        if (!options.build_persistent_view_body || !CatalogV2Util::is_session_catalog(catalog) ||
                id->name_space().size() != 1)
            return {};
        const TableIdentifier requested(id->name(), id->name_space().front(), catalog->name());
        const auto view = lookup_persistent_view(requested);
        if (!view) return {};
        if (time_travel || write_privileges)
            throw UnsupportedAnalysisPath("persistent view only supports ordinary read relations");
        if (!view->view_text)
            throw UnsupportedAnalysisPath("persistent view has no supported SQL representation");
        const auto conf = sql::internal::SQLConf::get();
        auto mode = view->view_schema_mode(conf->view_schema_binding_enabled());
        if (mode == ViewSchemaMode::Unsupported)
            mode = conf->view_schema_compensation() ? ViewSchemaMode::Compensation : ViewSchemaMode::Binding;
        const auto body = sql::internal::SQLConf::with_existing_conf(
            View::effective_sql_conf(view->view_sql_configs(), false, view->create_version),
            [&] { return ViewResolution::project_saved_output(*view, mode, options.build_persistent_view_body(*view)); });
        auto access = CurrentAccess::get();
        const auto loaded_view = NodeFactory<View>::make(access, *view, false, body);
        const auto alias = NodeFactory<SubqueryAlias>::make(access, parts, loaded_view);
        cache->insert_or_assign(key, alias);
        return tag_for_connect(alias);
    }
    auto loaded = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<SubqueryAlias>::make(planning_access,parts,
        DataSourceV2Relation::create(planning_access, table, catalog, id, u->clear_write_privileges()->options())); }();
    cache->insert_or_assign(key, loaded);
    return tag_for_connect(std::move(loaded));
}
std::optional<CatalogTable> RelationResolution::lookup_persistent_view(const TableIdentifier &name) const {
    const auto lookup = settings().lookup_persistent_view;
    auto view = lookup ? lookup(name) : v1_session_catalog()->lookup_persistent_view(name);
    if (!view) return {};
    const auto matches = name_comparator();
    const auto &actual = view->identifier;
    if (view->table_type != CatalogTableType::VIEW || !actual.database || !name.database ||
            !matches(*actual.database, *name.database) || !matches(actual.table, name.table) ||
            (actual.catalog && (!name.catalog || !matches(*actual.catalog, *name.catalog))))
        throw UnsupportedAnalysisPath("session catalog returned invalid persistent view metadata");
    return view;
}
std::optional<PlanningBorrow<const TemporaryViewRelation>> RelationResolution::lookup_temp_view(
        const std::vector<std::string> &parts) const {
    const auto &context = AnalysisContext::get()->values();
    if (!context.catalog_and_namespace.empty() && !is_referred_temp_view_name(parts)) return {};
    return v1_session_catalog()->get_raw_local_or_global_temp_view(parts);
}
} // namespace lemo::catalyst
