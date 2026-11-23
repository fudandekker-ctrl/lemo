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
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/project_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/metadata_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"
namespace cspark::catalyst {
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
Resolver::Resolver(std::shared_ptr<CatalogManager> catalog, Extensions extensions,
                   Extensions metadata_extensions, ResolverSettings settings)
    : catalog_manager_(std::move(catalog)), extensions_(std::move(extensions)),
      metadata_resolver_extensions_(std::move(metadata_extensions)), settings_(std::move(settings)),
      scopes_(settings_.name_scope), plan_logger_(settings_.plan_logger),
      relation_resolution_(catalog_manager_ ? std::make_unique<RelationResolution>(catalog_manager_,
          settings_.name_scope.name_comparator, settings_.lookup_catalog) : nullptr),
      expression_resolver_(std::make_unique<ExpressionResolver>(*this, function_resolution_, plan_logger_)),
      expression_id_assigner_(expression_resolver_->get_expression_id_assigner()),
      project_resolver_(std::make_unique<ProjectResolver>(*this, *expression_resolver_)),
      relation_metadata_provider_(relation_resolution_ ? std::make_unique<MetadataResolver>(catalog_manager_,
          *relation_resolution_, metadata_resolver_extensions_, settings_.lookup_catalog) : nullptr) {
    for (const auto &extension : extensions_) if (!extension) throw std::invalid_argument("null ResolverExtension");
    for (const auto &extension : metadata_resolver_extensions_) if (!extension) throw std::invalid_argument("null metadata ResolverExtension");
}
Resolver::~Resolver() = default;
LogicalPlan::Ptr Resolver::lookup_metadata_and_resolve(const LogicalPlan::Ptr &plan,
    std::shared_ptr<AnalyzerBridgeState> bridge) {
    if (!plan) throw std::invalid_argument("null metadata analysis input");
    plan_logger_.log_plan_resolution_event(plan, "Lookup metadata and resolve");
    if (!relation_resolution_ || !relation_metadata_provider_)
        throw UnsupportedAnalysisPath("Resolver metadata requires CatalogManager");
    if (bridge) relation_metadata_provider_ = std::make_unique<BridgedRelationMetadataProvider>(
        catalog_manager_, *relation_resolution_, std::move(bridge), settings_.lookup_catalog);
    relation_metadata_provider_->resolve(plan);
    return resolve(plan);
}
LogicalPlan::Ptr Resolver::resolve(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null logical analysis input");
    return CurrentOrigin::with_origin(plan->origin(), [&]() -> LogicalPlan::Ptr {
        plan_logger_.log_plan_resolution_event(plan, "Unresolved plan");
        LogicalPlan::Ptr result;
        if (auto with = std::dynamic_pointer_cast<const UnresolvedWith>(plan)) result = resolve_with(with);
        else if (auto relation = std::dynamic_pointer_cast<const UnresolvedRelation>(plan)) result = resolve_relation(relation);
        else if (auto project = std::dynamic_pointer_cast<const Project>(plan)) result = project_resolver_->resolve(project);
        else if (auto filter = std::dynamic_pointer_cast<const Filter>(plan)) {
            auto child = resolve(filter->child());
            auto condition = expression_resolver_->resolve_expression_tree_in_operator(filter->condition(), plan);
            if (condition->data_type() != duckdb::LogicalType::BOOLEAN)
                throw AnalysisException("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "42K09",
                    {{"sqlExpr", sql_expression(condition)}, {"filter", sql_expression(condition)},
                     {"type", "\"" + condition->data_type().ToString() + "\""}}, plan->origin(), "Filter is not BOOLEAN");
            result = std::make_shared<Filter>(condition, child);
        } else if (auto alias = std::dynamic_pointer_cast<const SubqueryAlias>(plan)) {
            result = alias->make_copy({resolve(alias->child())});
            auto qualifier = alias->identifier().qualifier;
            qualifier.push_back(alias->alias());
            LogicalPlan::Attributes output;
            for (const auto &attribute : scopes_.top()->output()) output.push_back(attribute->with_qualifier(qualifier));
            scopes_.overwrite_top(std::move(output));
        } else if (auto distinct = std::dynamic_pointer_cast<const Distinct>(plan)) {
            result = with_resolved_children(distinct, [&](const LogicalPlan::Ptr &child) { return resolve(child); });
        } else if (auto definition = std::dynamic_pointer_cast<const CTERelationDef>(plan)) {
            result = handle_leaf_operator(std::make_shared<CTERelationRef>(definition->id(), true,
                definition->output(), definition->is_streaming(), std::nullopt, false));
        } else if (dynamic_cast<const LocalRelation *>(plan.get()) || dynamic_cast<const OneRowRelation *>(plan.get())) {
            result = handle_leaf_operator(plan);
        } else {
            auto delegated = try_delegate_resolution_to_extension(plan);
            if (!delegated) throw AnalysisException("UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE", "0A000",
                {{"feature", plan->node_name() + " operator resolution"}}, plan->origin(),
                "Unsupported single-pass operator: " + plan->node_name());
            result = *delegated;
        }
        if (!result->children().empty() && !result->missing_input().empty()) throw_missing_attributes_error(result);
        if (!result->resolved())
            throw CatalystInternalError("Failed to resolve operator in single-pass: " + result->simple_string(), result->origin());
        plan_logger_.log_plan_resolution(plan, result);
        if (auto tag = plan->get_tag_value(LogicalPlan::plan_id_tag)) result->set_tag_value(LogicalPlan::plan_id_tag, *tag);
        return result;
    });
}
LogicalPlan::Ptr Resolver::resolve_with(const std::shared_ptr<const UnresolvedWith> &with) {
    std::vector<LogicalPlan::Attributes> child_outputs;
    for (const auto &relation : with->cte_relations()) {
        auto resolved = scopes_.with_new_scope([&] {
            return expression_id_assigner_.with_new_mapping([&] {
                return cte_registry_.with_new_scope([&] {
                    auto plan = resolve(relation.second);
                    child_outputs.push_back(scopes_.top()->output());
                    return plan;
                });
            });
        });
        cte_registry_.current_scope()->register_cte(relation.first, std::make_shared<CTERelationDef>(resolved));
    }
    auto child = cte_registry_.with_new_scope([&] { return resolve(with->child()); });
    child_outputs.push_back(scopes_.top()->output());
    ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(child_outputs);
    if (cte_registry_.current_scope()->is_root())
        return std::make_shared<WithCTE>(child, cte_registry_.current_scope()->get_known_ctes());
    return child;
}
LogicalPlan::Ptr Resolver::resolve_relation(const std::shared_ptr<const UnresolvedRelation> &relation) {
    try {
        auto definition = cte_registry_.resolve_cte_name(relation->name());
        if (definition) {
            plan_logger_.log_plan_resolution_event(*definition, "CTE definition resolved");
            return resolve(std::make_shared<SubqueryAlias>(relation->name(), *definition));
        }
        if (!relation_metadata_provider_) throw UnsupportedAnalysisPath(
            "RelationMetadataProvider for non-CTE relation: " + relation->name());
        auto metadata = relation_metadata_provider_->get_relation_with_resolved_metadata(relation);
        if (!metadata) throw AnalysisException("TABLE_OR_VIEW_NOT_FOUND", "42P01",
            {{"relationName", quote_resolution_name(relation->multipart_identifier())}}, relation->origin(), "Table or view not found");
        plan_logger_.log_plan_resolution_event(*metadata, "Relation metadata retrieved");
        return resolve(*metadata);
    } catch (const AnalysisException &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters, relation->origin(), error.what());
    }
}
LogicalPlan::Ptr Resolver::handle_leaf_operator(const LogicalPlan::Ptr &leaf) {
    LogicalPlan::Ptr result;
    if (expression_id_assigner_.is_leftmost_branch() && !dynamic_cast<const CTERelationRef *>(leaf.get())) {
        expression_id_assigner_.create_mapping(leaf->output());
        result = leaf;
    } else if (const auto *relation = dynamic_cast<const MultiInstanceRelation *>(leaf.get())) {
        result = relation->new_instance();
        expression_id_assigner_.create_mapping(result->output(), leaf->output());
    } else {
        expression_id_assigner_.create_mapping();
        result = AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
            return leaf->transform_expressions_up([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                if (auto named = std::dynamic_pointer_cast<const NamedExpression>(expression)) {
                    auto mapped = expression_id_assigner_.map_expression(named);
                    if (mapped == named) throw CatalystInternalError("Leaf operator expression ID was not reassigned", expression->origin());
                    return mapped;
                }
                return {};
            });
        });
    }
    scopes_.overwrite_top(result->output());
    return result;
}
std::optional<LogicalPlan::Ptr> Resolver::try_delegate_resolution_to_extension(const LogicalPlan::Ptr &plan) {
    auto result = DelegatesResolutionToExtensions::try_delegate_resolution_to_extension(plan, *this);
    if (result && dynamic_cast<const LeafNode *>(result->get())) *result = handle_leaf_operator(*result);
    return result;
}
void Resolver::throw_missing_attributes_error(const LogicalPlan::Ptr &plan) {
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
} // namespace cspark::catalyst
