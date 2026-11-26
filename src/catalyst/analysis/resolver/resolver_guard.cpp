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
#include "lemo/catalyst/analysis/resolver/resolver_guard.hpp"
#include "lemo/catalyst/analysis/resolver/identifier_map.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_inline_table.hpp"
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/conditional_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/sql_scripting_local_variable_manager.hpp"
namespace lemo::catalyst {
namespace {
const IdentifierMap<bool> &unsupported_attribute_names() {
    static const auto names = [] {
        IdentifierMap<bool> result;
        for (const auto *name : {"current_date", "current_timestamp", "current_user", "user",
                                 "session_user", "grouping__id", "_metadata"}) result.put(name, true);
        return result;
    }();
    return names;
}
} // namespace
ResolverGuardSettings ResolverGuardSettings::from_current_sql_conf() {
    const auto conf = sql::internal::SQLConf::get();
    ResolverGuardSettings result;
    result.case_sensitive_analysis = conf->case_sensitive_analysis();
    if (result.case_sensitive_analysis) return result;
    const auto inference = conf->hive_case_sensitive_inference_mode();
    if (inference == "NEVER_INFER") result.case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::NEVER_INFER;
    else if (inference == "INFER_ONLY") result.case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::INFER_ONLY;
    else if (inference == "INFER_AND_SAVE") result.case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::INFER_AND_SAVE;
    else throw std::invalid_argument("unknown Hive case-sensitive inference mode");
    if (result.case_sensitive_inference_mode != HiveCaseSensitiveInferenceMode::NEVER_INFER) return result;
    result.legacy_inline_cte_in_commands = conf->legacy_inline_cte_in_commands();
    if (result.legacy_inline_cte_in_commands) return result;
    const auto precedence = conf->legacy_cte_precedence_policy();
    if (precedence == "CORRECTED") result.legacy_cte_precedence_policy = LegacyBehaviorPolicy::CORRECTED;
    else if (precedence == "LEGACY") result.legacy_cte_precedence_policy = LegacyBehaviorPolicy::LEGACY;
    else if (precedence == "EXCEPTION") result.legacy_cte_precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
    else throw std::invalid_argument("unknown CTE precedence policy");
    return result;
}
ResolverGuard::BaseGCArgs ResolverGuard::prepare_base(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, ResolverGuardSettings settings) {
    if (!catalog) throw std::invalid_argument("null ResolverGuard CatalogManager");
    return {{access.member(catalog), FieldCodec<ResolverGuardSettings>::store(access, std::move(settings))}};
}
void ResolverGuard::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
PlanningBorrow<const CatalogManager> ResolverGuard::catalog_manager() const {
    auto access = CurrentAccess::get();
    return access.local(fields_.get<0>());
}
bool ResolverGuard::apply(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolverGuard plan");
    return check_conf_values() && check_variables() && check_operator(*plan);
}
bool ResolverGuard::check_conf_values() const {
    return !settings().case_sensitive_analysis &&
        settings().case_sensitive_inference_mode == HiveCaseSensitiveInferenceMode::NEVER_INFER &&
        !settings().legacy_inline_cte_in_commands &&
        settings().legacy_cte_precedence_policy == LegacyBehaviorPolicy::CORRECTED;
}
bool ResolverGuard::check_variables() const {
    if (!catalog_manager()->temp_variable_manager()->is_empty()) return false;
    const auto local = SqlScriptingLocalVariableManager::get();
    return !local || local->is_empty();
}
bool ResolverGuard::check_operator(const LogicalPlan &plan) const {
    if (const auto *node = dynamic_cast<const UnresolvedWith *>(&plan)) {
        if (node->allow_recursion()) return false;
        for (const auto &definition : node->cte_relations())
            if (!check_operator(*definition.second)) return false;
        return check_operator(*node->child());
    }
    if (const auto *node = dynamic_cast<const Project *>(&plan)) {
        if (!check_operator(*node->child())) return false;
        for (const auto &expression : node->project_list())
            if (!check_expression(*expression)) return false;
        return true;
    }
    if (const auto *node = dynamic_cast<const Filter *>(&plan))
        return check_operator(*node->child()) && check_expression(*node->condition());
    if (const auto *node = dynamic_cast<const UnresolvedSubqueryColumnAliases *>(&plan)) return check_operator(*node->child());
    if (const auto *node = dynamic_cast<const SubqueryAlias *>(&plan)) return check_operator(*node->child());
    if (const auto *node = dynamic_cast<const GlobalLimit *>(&plan))
        return check_operator(*node->child()) && check_expression(*node->limit_expr());
    if (const auto *node = dynamic_cast<const LocalLimit *>(&plan))
        return check_operator(*node->child()) && check_expression(*node->limit_expr());
    if (const auto *node = dynamic_cast<const Distinct *>(&plan)) return check_operator(*node->child());
    if (const auto *node = dynamic_cast<const View *>(&plan)) return check_operator(*node->child());
    if (dynamic_cast<const UnresolvedRelation *>(&plan)) return true;
    if (const auto *node = dynamic_cast<const UnresolvedInlineTable *>(&plan)) {
        for (const auto &row : node->rows()) for (const auto &expression : row) if (!check_expression(*expression)) return false;
        return true;
    }
    if (const auto *node = dynamic_cast<const ResolvedInlineTable *>(&plan)) {
        for (const auto &row : node->rows()) for (const auto &expression : row) if (!check_expression(*expression)) return false;
        return true;
    }
    if (const auto *node = dynamic_cast<const LocalRelation *>(&plan)) {
        for (const auto &attribute : node->output()) if (!check_expression(*attribute)) return false;
        return true;
    }
    if (dynamic_cast<const OneRowRelation *>(&plan)) return true;
    if (const auto *node = dynamic_cast<const Union *>(&plan)) {
        if (node->by_name() || node->allow_missing_col()) return false;
        for (const auto &child : node->children()) if (!check_operator(*child)) return false;
        return true;
    }
    // Source default is false, including descriptors not yet ported. Never use
    // node_name() or a generic resolved/children shortcut to expand the whitelist.
    return false;
}
bool ResolverGuard::check_expression(const Expression &expression) const {
    if (const auto *node = dynamic_cast<const Alias *>(&expression)) return check_expression(*node->child());
    if (const auto *node = dynamic_cast<const BinaryArithmetic *>(&expression))
        return check_expression(*node->left()) && check_expression(*node->right());
    if (const auto *node = dynamic_cast<const ConditionalExpression *>(&expression)) {
        for (const auto &child : node->children()) if (!check_expression(*child)) return false;
        return true;
    }
    if (const auto *node = dynamic_cast<const Cast *>(&expression)) return check_expression(*node->child());
    if (dynamic_cast<const UnresolvedStar *>(&expression)) return true;
    if (const auto *node = dynamic_cast<const UnresolvedAlias *>(&expression)) return check_expression(*node->child());
    if (const auto *node = dynamic_cast<const UnresolvedAttribute *>(&expression)) {
        if (node->name_parts().empty()) throw std::out_of_range("UnresolvedAttribute nameParts.head");
        return !unsupported_attribute_names().contains(node->name_parts().front()) &&
            !node->get_tag_value(LogicalPlan::plan_id_tag).has_value();
    }
    if (dynamic_cast<const PredicateMarker *>(&expression)) {
        if (dynamic_cast<const SubqueryExpression<LogicalPlan> *>(&expression)) return false;
        for (const auto &child : expression.children()) if (!check_expression(*child)) return false;
        return true;
    }
    if (dynamic_cast<const GetViewColumnByNameAndOrdinal *>(&expression)) return true;
    if (dynamic_cast<const Literal *>(&expression) || dynamic_cast<const AttributeReference *>(&expression)) return true;
    if (const auto *node = dynamic_cast<const CreateNamedStruct *>(&expression)) {
        for (const auto &child : node->children()) if (!check_expression(*child)) return false;
        return true;
    }
    return false;
}
} // namespace lemo::catalyst
