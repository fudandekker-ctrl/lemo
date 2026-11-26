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
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/project_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/view_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/analysis/resolver/metadata_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
namespace lemo::catalyst {
namespace {
std::string sql_expression(const Expression::Ptr &expression) {
    return "\"" + to_pretty_sql(expression) + "\"";
}
std::string expression_list(const std::vector<AttributePtr> &expressions) {
    std::string result;
    for (const auto &expression : expressions) {
        if (!result.empty()) result += ", ";
        result += sql_expression(expression);
    }
    return result;
}
}
Resolver::BaseGCArgs Resolver::prepare_base(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,Extensions extensions,Extensions metadata_extensions,ResolverSettings settings){
    auto scopes=NodeFactory<NameScopeStack>::make(access,settings.name_scope);
    auto ctes=NodeFactory<CteRegistry>::make(access);
    auto logger=NodeFactory<PlanLogger>::make(access,settings.plan_logger);
    PlanningBorrow<const RelationResolution> relations;
    if(catalog)relations=NodeFactory<RelationResolution>::make(access,catalog,settings.name_scope.name_comparator,settings.lookup_catalog);
    PlanningBorrow<const FunctionResolution> functions;
    auto expressions=NodeFactory<ExpressionResolver>::make(access,scopes,functions,logger,settings.name_scope.lateral_column_alias_implicit_enabled,settings.limit_evaluator,settings.expression_types);
    auto projects=NodeFactory<ProjectResolver>::make(access,scopes,expressions,settings.name_scope.lateral_column_alias_implicit_enabled);
    PlanningBorrow<const RelationMetadataProvider> metadata;
    if(relations)metadata=NodeFactory<MetadataResolver>::make(access,catalog,relations,metadata_extensions,settings.lookup_catalog);
    auto unions=NodeFactory<UnionResolver>::make(access,scopes,expressions,settings.union_wider_type,settings.union_cast,settings.union_ansi_enabled);
    PlanningBorrow<const ViewResolver> views;
    if(catalog)views=NodeFactory<ViewResolver>::make(access,catalog,ctes);
    for(const auto &extension:extensions)if(!extension)throw std::invalid_argument("null ResolverExtension");
    for(const auto &extension:metadata_extensions)if(!extension)throw std::invalid_argument("null metadata ResolverExtension");
    StoredExtensions stored_extensions,stored_metadata;
    for(const auto &extension:extensions)stored_extensions.push_back(access.member(extension));
    for(const auto &extension:metadata_extensions)stored_metadata.push_back(access.member(extension));
    return {{access.member(catalog),std::move(stored_extensions),std::move(stored_metadata),FieldCodec<ResolverSettings>::store(access,std::move(settings)),access.member(scopes),access.member(ctes),access.member(logger),access.member(relations),access.member(functions),access.member(expressions),access.member(projects),access.member(metadata),access.member(views),access.member(unions)}};
}
void Resolver::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);LogicalPlanResolver::Trace(v);fields_.Trace(v);}
PlanningBorrow<const CatalogManager> Resolver::catalog_manager()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
PlanningBorrow<const PlanLogger> Resolver::plan_logger()const{auto access=CurrentAccess::get();return access.local(fields_.get<6>());}
PlanningBorrow<const RelationResolution> Resolver::relation_resolution()const{auto access=CurrentAccess::get();return access.local(fields_.get<7>());}
PlanningBorrow<const ExpressionResolver> Resolver::get_expression_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<9>());}
PlanningBorrow<const ProjectResolver> Resolver::project_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<10>());}
PlanningBorrow<const RelationMetadataProvider> Resolver::relation_metadata_provider()const{auto access=CurrentAccess::get();return access.local(fields_.get<11>());}
PlanningBorrow<const ViewResolver> Resolver::get_view_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<12>());}
PlanningBorrow<const UnionResolver> Resolver::get_union_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<13>());}
PlanningBorrow<const ExpressionIdAssigner> Resolver::expression_id_assigner()const{return get_expression_resolver()->get_expression_id_assigner();}
LogicalPlan::Ptr Resolver::lookup_metadata_and_resolve(const LogicalPlan::Ptr &plan,
    PlanningBorrow<const AnalyzerBridgeState> bridge) const {
    if (!plan) throw std::invalid_argument("null metadata analysis input");
    plan_logger()->log_plan_resolution_event(plan, "Lookup metadata and resolve");
    if (!relation_resolution() || !relation_metadata_provider())
        throw UnsupportedAnalysisPath("Resolver metadata requires CatalogManager");
    if(bridge){auto access=CurrentAccess::get();auto provider=NodeFactory<BridgedRelationMetadataProvider>::make(access,catalog_manager(),relation_resolution(),std::move(bridge),settings().lookup_catalog);fields_.get<11>()=access.member(PlanningBorrow<const RelationMetadataProvider>(provider));}
    relation_metadata_provider()->resolve(plan);
    return resolve(plan);
}
LogicalPlan::Ptr Resolver::resolve(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null logical analysis input");
    return CurrentOrigin::with_origin(plan->origin(), [&]() -> LogicalPlan::Ptr {
        plan_logger()->log_plan_resolution_event(plan, "Unresolved plan");
        LogicalPlan::Ptr result;
        if (auto with = CurrentAccess::get().cast<const UnresolvedWith>(plan)) result = resolve_with(with);
        else if (auto relation = CurrentAccess::get().cast<const UnresolvedRelation>(plan)) result = resolve_relation(relation);
        else if (auto project = CurrentAccess::get().cast<const Project>(plan)) result = project_resolver()->resolve(local_self<Resolver>(),project);
        else if (auto filter = CurrentAccess::get().cast<const Filter>(plan)) {
            auto child = resolve(filter->child());
            auto condition = get_expression_resolver()->resolve_expression_tree_in_operator(filter->condition(), plan);
            if (condition->data_type() != duckdb::LogicalType::BOOLEAN)
                throw AnalysisException("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "42K09",
                    {{"sqlExpr", sql_expression(condition)}, {"filter", sql_expression(condition)},
                     {"type", "\"" + condition->data_type().ToString() + "\""}}, plan->origin(), "Filter is not BOOLEAN");
            result = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Filter>::make(planning_access,condition, child); }();
        } else if (auto columns = CurrentAccess::get().cast<const UnresolvedSubqueryColumnAliases>(plan)) {
            result = resolve_subquery_column_aliases(columns);
        } else if (auto alias = CurrentAccess::get().cast<const SubqueryAlias>(plan)) {
            result = alias->make_copy({resolve(alias->child())});
            auto qualifier = alias->identifier().qualifier;
            qualifier.push_back(alias->alias());
            LogicalPlan::Attributes output;
            for (const auto &attribute : get_name_scopes()->top()->output()) output.push_back(attribute->with_qualifier(qualifier));
            get_name_scopes()->overwrite_top(std::move(output));
        } else if (auto view = CurrentAccess::get().cast<const View>(plan)) {
            if (!get_view_resolver()) throw UnsupportedAnalysisPath("ViewResolver requires CatalogManager");
            result = get_view_resolver()->resolve(local_self<Resolver>(), view);
        } else if (auto limit = CurrentAccess::get().cast<const GlobalLimit>(plan)) {
            const auto child = resolve(limit->child());
            const auto expression = get_expression_resolver()->resolve_limit_expression(limit->limit_expr(), plan);
            auto access = CurrentAccess::get();
            result = NodeFactory<GlobalLimit>::make(access, expression, child);
        } else if (auto limit = CurrentAccess::get().cast<const LocalLimit>(plan)) {
            const auto child = resolve(limit->child());
            const auto expression = get_expression_resolver()->resolve_limit_expression(limit->limit_expr(), plan);
            auto access = CurrentAccess::get();
            result = NodeFactory<LocalLimit>::make(access, expression, child);
        } else if (auto distinct = CurrentAccess::get().cast<const Distinct>(plan)) {
            result = with_resolved_children(distinct, [&](const LogicalPlan::Ptr &child) { return resolve(child); });
        } else if (auto union_plan = CurrentAccess::get().cast<const Union>(plan)) {
            result = get_union_resolver()->resolve(local_self<Resolver>(), union_plan);
        } else if (auto definition = CurrentAccess::get().cast<const CTERelationDef>(plan)) {
            result = handle_leaf_operator([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CTERelationRef>::make(planning_access,definition->id(), true,
                definition->output(), definition->is_streaming(), std::nullopt, false); }());
        } else if (auto table = CurrentAccess::get().cast<const UnresolvedInlineTable>(plan)) {
            result = resolve_inline_table(table);
        } else if (CurrentAccess::get().cast<const ResolvedInlineTable>(plan) || CurrentAccess::get().cast<const LocalRelation>(plan) || CurrentAccess::get().cast<const OneRowRelation>(plan)) {
            result = handle_leaf_operator(plan);
        } else {
            auto delegated = try_delegate_resolution_to_extension(plan);
            if (!delegated) handle_unmatched_operator(plan);
            result = *delegated;
        }
        if (!result->children().empty() && !result->missing_input().empty()) throw_missing_attributes_error(result);
        if (!result->resolved())
            throw CatalystInternalError("Failed to resolve operator in single-pass: " + result->simple_string(), result->origin());
        plan_logger()->log_plan_resolution(plan, result);
        if (auto tag = plan->get_tag_value(LogicalPlan::plan_id_tag)) result->set_tag_value(LogicalPlan::plan_id_tag, *tag);
        return result;
    });
}
LogicalPlan::Ptr Resolver::resolve_subquery_column_aliases(const PlanningBorrow<const UnresolvedSubqueryColumnAliases> &aliases) const {
    const auto child = resolve(aliases->child());
    const auto output = get_name_scopes()->top()->output();
    if (aliases->output_column_names().size() != output.size())
        throw QueryCompilationErrors::alias_number_not_match_column_number_error(aliases->output_column_names().size(), output.size(), aliases->origin());
    Project::ProjectList projected;
    LogicalPlan::Attributes new_output;
    auto access = CurrentAccess::get();
    for (size_t index = 0; index < output.size(); ++index) {
        const auto alias = NodeFactory<Alias>::make(access, output[index], aliases->output_column_names()[index]);
        const auto mapped = expression_id_assigner()->map_expression(alias);
        projected.push_back(mapped); new_output.push_back(mapped->to_attribute());
    }
    CurrentOrigin::with_origin(aliases->origin(), [&] { get_name_scopes()->overwrite_top(std::move(new_output)); });
    return NodeFactory<Project>::make(access, std::move(projected), child);
}
LogicalPlan::Ptr Resolver::resolve_inline_table(const PlanningBorrow<const UnresolvedInlineTable> &table) const {
    UnresolvedInlineTable::Rows rows;
    const auto original_rows = table->rows();
    for (const auto &row : original_rows) {
        Expression::Children resolved;
        for (const auto &expression : row)
            resolved.push_back(get_expression_resolver()->resolve_expression_tree_in_operator(expression, table));
        rows.push_back(std::move(resolved));
    }
    const auto native = settings().inline_tables;
    if (!native) throw UnsupportedAnalysisPath("Resolver native inline table binding/evaluation is not configured");
    auto access = CurrentAccess::get();
    const auto with_expressions = NodeFactory<UnresolvedInlineTable>::make(access, table->names(), std::move(rows));
    const auto result = native->evaluate_unresolved_inline_table(*with_expressions);
    return CurrentOrigin::with_origin(table->origin(), [&] { return resolve(result); });
}
void Resolver::handle_unmatched_operator(const LogicalPlan::Ptr &plan) const {
    // Fixed source's companion allowlist includes precisely this concrete V2
    // node, not every NamedRelation or unknown/failed resolver path. Streaming
    // relation classes are not in the current permanent node domain.
    if (CurrentAccess::get().cast<const DataSourceV2Relation>(plan))
        throw ExplicitlyUnsupportedResolverFeature("unsupported operator: org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation");
    throw AnalysisException("UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE", "0A000",
        {{"feature", plan->node_name() + " operator resolution"}}, plan->origin(), "Unsupported single-pass operator: " + plan->node_name());
}
LogicalPlan::Ptr Resolver::resolve_with(const PlanningBorrow<const UnresolvedWith> &with) const {
    std::vector<LogicalPlan::Attributes> child_outputs;
    for (const auto &relation : with->cte_relations()) {
        auto resolved = get_name_scopes()->with_new_scope([&] {
            return expression_id_assigner()->with_new_mapping([&] {
                return get_cte_registry()->with_new_scope([&] {
                    auto plan = resolve(relation.second);
                    child_outputs.push_back(get_name_scopes()->top()->output());
                    return plan;
                });
            });
        });
        get_cte_registry()->current_scope()->register_cte(relation.first, [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(planning_access,resolved); }());
    }
    auto child = get_cte_registry()->with_new_scope([&] { return resolve(with->child()); });
    child_outputs.push_back(get_name_scopes()->top()->output());
    ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(child_outputs);
    if (get_cte_registry()->current_scope()->is_root())
        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<WithCTE>::make(planning_access,child, get_cte_registry()->current_scope()->get_known_ctes()); }();
    return child;
}
LogicalPlan::Ptr Resolver::resolve_relation(const PlanningBorrow<const UnresolvedRelation> &relation) const {
    try {
        const auto resolve_metadata = [&]() -> LogicalPlan::Ptr {
            auto definition = get_cte_registry()->resolve_cte_name(relation->name());
            if (definition) {
                plan_logger()->log_plan_resolution_event(*definition, "CTE definition resolved");
                return resolve([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<SubqueryAlias>::make(planning_access,relation->name(), *definition); }());
            }
            if (!relation_metadata_provider()) throw UnsupportedAnalysisPath(
                "RelationMetadataProvider for non-CTE relation: " + relation->name());
            auto metadata = relation_metadata_provider()->get_relation_with_resolved_metadata(relation);
            if (!metadata) throw AnalysisException("TABLE_OR_VIEW_NOT_FOUND", "42P01",
                {{"relationName", quote_resolution_name(relation->multipart_identifier())}}, relation->origin(), "Table or view not found");
            plan_logger()->log_plan_resolution_event(*metadata, "Relation metadata retrieved");
            return resolve(*metadata);
        };
        const auto views = get_view_resolver();
        return views ? views->with_source_unresolved_relation(relation, resolve_metadata) : resolve_metadata();
    } catch (const AnalysisException &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters, relation->origin(), error.what());
    }
}
LogicalPlan::Ptr Resolver::handle_leaf_operator(const LogicalPlan::Ptr &leaf) const {
    LogicalPlan::Ptr result;
    if (expression_id_assigner()->is_leftmost_branch() && !CurrentAccess::get().cast<const CTERelationRef>(leaf)) {
        expression_id_assigner()->create_mapping(leaf->output());
        result = leaf;
    } else if (const auto relation = CurrentAccess::get().cast<const MultiInstanceRelation>(leaf)) {
        result = relation->new_instance();
        expression_id_assigner()->create_mapping(result->output(), leaf->output());
    } else {
        expression_id_assigner()->create_mapping();
        result = AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
            return leaf->transform_expressions_up([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                if (auto named = CurrentAccess::get().cast<const NamedExpression>(expression)) {
                    auto mapped = expression_id_assigner()->map_expression(named);
                    if (mapped == named) throw CatalystInternalError("Leaf operator expression ID was not reassigned", expression->origin());
                    return mapped;
                }
                return {};
            });
        });
    }
    get_name_scopes()->overwrite_top(result->output());
    return result;
}
std::optional<LogicalPlan::Ptr> Resolver::try_delegate_resolution_to_extension(const LogicalPlan::Ptr &plan) const {
    auto result = DelegatesResolutionToExtensions::try_delegate_resolution_to_extension(plan, *this);
    if (result && CurrentAccess::get().cast<const LeafNode>(*result)) *result = handle_leaf_operator(*result);
    return result;
}
void Resolver::throw_missing_attributes_error(const LogicalPlan::Ptr &plan) const {
    const auto input = plan->input_set().to_seq();
    const auto missing = plan->missing_input().to_seq();
    IdentifierMap<AttributePtr> by_name;
    for (const auto &attribute : input) by_name.put(attribute->name(), attribute);
    std::vector<AttributePtr> same_name;
    for (const auto &attribute : missing) if (by_name.contains(attribute->name())) same_name.push_back(attribute);
    std::map<std::string, std::string> parameters{{"missingAttributes", expression_list(missing)},
        {"input", expression_list(input)}, {"operator", plan->simple_string()}};
    if (!same_name.empty()) parameters.emplace("operation", expression_list(same_name));
    throw AnalysisException(same_name.empty() ? "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT" :
        "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION", "XX000", std::move(parameters),
        CurrentOrigin::get(), "Missing resolved attributes");
}
} // namespace lemo::catalyst
