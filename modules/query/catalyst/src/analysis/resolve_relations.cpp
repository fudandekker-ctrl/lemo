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
#include "lemo/catalyst/analysis/resolve_relations.hpp"
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
namespace lemo::catalyst {
namespace {
LogicalPlan::Ptr resolve_ddl_temp_view(PlanningOwnerAccess &access,
        const std::vector<std::string> &name, const TemporaryViewRelation &view, bool allow_temp,
        const std::string &command, const Origin &origin) {
    if (!allow_temp)
        throw AnalysisException("EXPECT_PERMANENT_VIEW_NOT_TEMP", "42809",
            {{"viewName", quote_resolution_name(name)}, {"operation", command}},
            origin, "Expected a permanent view, but the identifier resolves to a temporary view");
    return NodeFactory<ResolvedTempView>::make(access, Identifier::of(
        std::vector<std::string>(name.begin(), name.end() - 1), name.back()), view.table_meta());
}

LogicalPlan::Ptr lookup_ddl_target(const RelationResolution &relations,
        const std::vector<std::string> &name, bool view_only = false) {
    const auto located = relations.catalog_and_identifier(relations.expand_identifier(name));
    if (!located) return {};
    const auto &[catalog, identifier] = *located;
    const bool session_catalog = CatalogV2Util::is_session_catalog(catalog);
    if (view_only && !session_catalog)
        throw UnsupportedAnalysisPath("ResolveRelations view lookup requires the session catalog");
    auto access = CurrentAccess::get();
    const auto &names = identifier->name_space();
    if (session_catalog && names.size() == 1) {
        const TableIdentifier requested(identifier->name(), names.front(), catalog->name());
        if (const auto view = relations.v1_session_catalog()->lookup_persistent_view(requested)) {
            const auto &name = view->identifier;
            if (view->table_type != CatalogTableType::VIEW || !name.database ||
                    !relations.matches_name(*name.database, names.front()) ||
                    !relations.matches_name(name.table, identifier->name()) ||
                    (name.catalog && !relations.matches_name(*name.catalog, catalog->name())))
                throw UnsupportedAnalysisPath("session catalog returned invalid persistent view metadata");
            return NodeFactory<ResolvedPersistentView>::make(access, catalog,
                Identifier::of({*name.database}, name.table), *view);
        }
    }
    const auto table = CatalogV2Util::load_table(catalog, *identifier);
    if (!table) return {};
    return ResolvedTable::create(access, as_table_catalog(catalog), identifier, table);
}
} // namespace
ResolveRelations::GCArgs ResolveRelations::prepare(PlanningOwnerAccess &access,PlanningBorrow<const RelationResolution> relations,
        ViewResolution::ResolveChild resolve, ViewResolution::CheckChild check, EvaluateTimestamp timestamp) {
    std::string name="org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations";
    if (!relations) throw std::invalid_argument("null ResolveRelations RelationResolution");
    if (bool(resolve) != bool(check)) throw std::invalid_argument("ViewResolution requires both original Analyzer callbacks");
    return {std::move(name),{access.member(relations), FieldCodec<ViewResolution::ResolveChild>::store(access, resolve),
        FieldCodec<ViewResolution::CheckChild>::store(access, check), FieldCodec<EvaluateTimestamp>::store(access, timestamp)}};
}
LogicalPlan::Ptr ResolveRelations::resolve_views(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    if (const auto view = access.cast<const View>(plan); view && !view->child()->resolved()) {
        if (!resolve_child() || !check_child()) throw UnsupportedAnalysisPath("ViewResolution original Analyzer callbacks unavailable");
        return ViewResolution::resolve(view, resolve_child(), check_child());
    }
    if (const auto alias = access.cast<const SubqueryAlias>(plan); alias && access.cast<const View>(alias->child()))
        return alias->with_new_children(LogicalPlan::Children{resolve_views(alias->child())});
    return plan;
}
std::optional<LogicalPlan::Ptr> ResolveRelations::resolve_relation(
        const PlanningBorrow<const UnresolvedRelation> &input, std::optional<TimeTravelSpec> spec) const {
    auto relation = relation_resolution()->resolve_relation(input, std::move(spec));
    if (relation) {
        if (!*relation) throw std::logic_error("null resolved relation");
        if (const auto bridge = AnalysisContext::get()->get_single_pass_resolver_bridge_state())
            bridge->insert_or_assign(input, *relation);
    }
    return relation;
}
LogicalPlan::Ptr ResolveRelations::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveRelations plan");
    // Source resolves catalog-produced View roots immediately in resolveViews,
    // before their children enter the outer bottom-up walk. Pre-existing
    // unresolved View input still requires ingress qualification; retain this
    // guard rather than traversing its body under the caller's environment.
    if (plan->exists([](const Ptr &p) {
        const auto view = CurrentAccess::get().cast<const View>(p);
        return view && !view->resolved();
    })) throw UnsupportedAnalysisPath("ResolveRelations pre-existing unresolved View input is not qualified");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &) { return true; }, rule_id(),
        [&](const Ptr &node) -> std::optional<Ptr> {
            if (const auto input = CurrentAccess::get().cast<const UnresolvedRelation>(node)) {
                const auto relation = resolve_relation(input);
                return relation ? std::optional<Ptr>(resolve_views(*relation)) : std::nullopt;
            }
            const auto access = CurrentAccess::get();
            if (const auto travel = access.cast<const RelationTimeTravel>(node)) {
                const auto input = access.cast<const UnresolvedRelation>(travel->relation());
                if (!input) return {};
                std::optional<TimeTravelSpec> spec;
                if (const auto timestamp = travel->timestamp()) {
                    const auto expression = *timestamp;
                    if (!expression->resolved() || SubqueryExpression<LogicalPlan>::has_subquery(*expression))
                        return {};
                    if (travel->version())
                        throw AnalysisException("INVALID_TIME_TRAVEL_SPEC", "42K0E", {}, travel->origin(),
                            "Cannot specify both version and timestamp");
                    const auto evaluate = evaluate_timestamp();
                    if (!evaluate) return {};
                    spec = AsOfTimestamp{evaluate(expression)};
                } else if (travel->version()) {
                    spec = AsOfVersion{*travel->version()};
                } else {
                    return {};
                }
                // The single-pass bridge keys only on the unresolved input.
                return relation_resolution()->resolve_relation(input, spec);
            }
            if (const auto table = access.cast<const UnresolvedTable>(node)) {
                const auto &name = table->multipart_identifier();
                const auto relations = relation_resolution();
                if (relations->lookup_temp_view(name)) {
                    const auto suffix = table->suggest_alternative() ? "USE_ALTER_VIEW" : "NO_ALTERNATIVE";
                    throw AnalysisException(std::string("EXPECT_TABLE_NOT_VIEW.") + suffix, "42809",
                        {{"viewName", quote_resolution_name(name)}, {"operation", table->command_name()}},
                        table->origin(), "Expected a table, but the identifier resolves to a temporary view");
                }
                const auto resolved = lookup_ddl_target(*relations, name);
                if (const auto view = access.cast<const ResolvedPersistentView>(resolved)) {
                    auto qualified_name = view->identifier()->name_space();
                    qualified_name.insert(qualified_name.begin(), view->catalog()->name());
                    qualified_name.push_back(view->identifier()->name());
                    const auto suffix = table->suggest_alternative() ? "USE_ALTER_VIEW" : "NO_ALTERNATIVE";
                    throw AnalysisException(std::string("EXPECT_TABLE_NOT_VIEW.") + suffix, "42809",
                        {{"viewName", quote_resolution_name(qualified_name)}, {"operation", table->command_name()}},
                        table->origin(), "Expected a table, but the identifier resolves to a persistent view");
                }
                if (resolved) return resolved;
                return {};
            }
            if (const auto target = access.cast<const UnresolvedTableOrView>(node)) {
                const auto &name = target->multipart_identifier();
                if (name.empty()) return {};
                const auto relations = relation_resolution();
                if (const auto view = relations->lookup_temp_view(name))
                    return resolve_ddl_temp_view(access, name, **view, target->allow_temp_view(),
                        target->command_name(), target->origin());
                if (const auto resolved = lookup_ddl_target(*relations, name)) return resolved;
                return {};
            }
            if (const auto target = access.cast<const UnresolvedView>(node)) {
                const auto &name = target->multipart_identifier();
                if (name.empty()) return {};
                const auto relations = relation_resolution();
                if (const auto view = relations->lookup_temp_view(name))
                    return resolve_ddl_temp_view(access, name, **view, target->allow_temp(),
                        target->command_name(), target->origin());
                const auto resolved = lookup_ddl_target(*relations, name, true);
                if (const auto table = access.cast<const ResolvedTable>(resolved)) {
                    const auto &identifier = table->identifier();
                    auto qualified_name = identifier->name_space();
                    const auto catalog = access.cast<const CatalogPlugin>(table->catalog());
                    if (catalog) qualified_name.insert(qualified_name.begin(), catalog->name());
                    qualified_name.push_back(identifier->name());
                    const auto suffix = target->suggest_alternative() ? "USE_ALTER_TABLE" : "NO_ALTERNATIVE";
                    throw AnalysisException(std::string("EXPECT_VIEW_NOT_TABLE.") + suffix, "42809",
                        {{"tableName", quote_resolution_name(qualified_name)}, {"operation", target->command_name()}},
                        target->origin(), "Expected a view, but the identifier resolves to a table");
                }
                if (resolved) return resolved;
            }
            return {};
        });
}
} // namespace lemo::catalyst
