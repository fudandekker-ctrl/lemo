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
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto literal(int n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
auto name(const std::string &text) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{text}); }
auto alias(Expression::Ptr child, const std::string &text) { return std::make_shared<Alias>(std::move(child), text); }
bool same_attributes(const LogicalPlan::Attributes &left, const LogicalPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
void names_and_ids() {
    auto attribute = std::make_shared<AttributeReference>("col", duckdb::LogicalType::INTEGER);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto same_alias = alias(literal(1), "constant");
    auto inner = std::make_shared<Project>(Project::ProjectList{name("COL"), same_alias}, input);
    auto outer = std::make_shared<Project>(Project::ProjectList{name("col"), same_alias}, inner);
    outer->set_tag_value(LogicalPlan::plan_id_tag, int64_t{42});
    Resolver resolver(nullptr);
    auto result = std::dynamic_pointer_cast<const Project>(resolver.resolve(outer));
    check(result && result->resolved() && result->missing_input().empty(), "actual resolver resolves nested project trees");
    auto resolved_inner = std::dynamic_pointer_cast<const Project>(result->child());
    check(result->output()[0]->expr_id() == attribute->expr_id() &&
          resolved_inner->output()[0]->name() == "COL", "leftmost input identity and query spelling are retained");
    check(result->output()[1]->expr_id() != resolved_inner->output()[1]->expr_id(),
          "shared alias ID is reassigned in the upper project through the unique assigner");
    check(result->get_tag_value(LogicalPlan::plan_id_tag) == 42 &&
          same_attributes(resolver.get_name_scopes().top()->output(), result->output()),
          "plan tag and final scope expose resolved project identity");
    ResolutionValidator{}.validate_plan(result);
    Resolver implicit(nullptr);
    auto unresolved = std::make_shared<Project>(Project::ProjectList{std::make_shared<UnresolvedAlias>(literal(8))},
                                               std::make_shared<OneRowRelation>());
    auto named = std::dynamic_pointer_cast<const Project>(implicit.resolve(unresolved));
    check(named->project_list()[0]->name() == "8", "AliasResolver uses real AliasResolution for implicit literal name");
}
void subquery_copy_and_attribute_metadata() {
    auto metadata = MetadataBuilder().put("__dataset_id", int64_t{1})
        .put("__col_position", int64_t{0}).put("user_note", std::string("keep")).build();
    auto attribute = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER, true, metadata);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto source = std::make_shared<SubqueryAlias>("table_alias", input);
    source->set_analyzed();
    Resolver resolver(nullptr);
    auto result = std::dynamic_pointer_cast<const SubqueryAlias>(resolver.resolve(source));
    check(result != source && !result->analyzed() && source->analyzed() && result->child() == input,
          "source case-class copy creates a fresh unanalyzed alias even when child is unchanged");
    check(result->output()[0]->qualifier() == std::vector<std::string>{"table_alias"},
          "subquery alias exposes qualified output after fresh copy");
    Resolver reference_resolver(nullptr);
    auto resolved = std::dynamic_pointer_cast<const Project>(reference_resolver.resolve(
        std::make_shared<Project>(Project::ProjectList{attribute}, input)));
    auto output = resolved->output()[0];
    check(output->expr_id() == attribute->expr_id() && output->metadata().contains("user_note") &&
          !output->metadata().contains("__dataset_id") && !output->metadata().contains("__col_position"),
          "resolved attribute strips only source self-join metadata while keeping identity and user annotations");
}
void lateral_project_chain() {
    auto a = alias(literal(1), "a"), b = alias(name("a"), "b"), c = alias(name("b"), "c");
    auto input = std::make_shared<OneRowRelation>();
    auto original = std::make_shared<Project>(Project::ProjectList{a, b, c}, input);
    Resolver resolver(nullptr);
    auto top = std::dynamic_pointer_cast<const Project>(resolver.resolve(original));
    auto level_one = std::dynamic_pointer_cast<const Project>(top->child());
    auto level_zero = std::dynamic_pointer_cast<const Project>(level_one->child());
    check(level_zero && level_zero->child() == input && level_zero->project_list().size() == 1 &&
          level_one->project_list().size() == 2, "real LCA dependencies produce one projection per referenced level");
    check(dynamic_cast<const AttributeReference *>(top->project_list()[0].get()) &&
          dynamic_cast<const AttributeReference *>(top->project_list()[1].get()) &&
          dynamic_cast<const Alias *>(top->project_list()[2].get()),
          "referenced aliases are replaced by attributes only in final project");
    check(top->output()[0]->expr_id() == a->expr_id() && top->output()[1]->expr_id() == b->expr_id() &&
          top->missing_input().empty() && level_one->missing_input().empty(),
          "LCA layers keep original alias IDs without missing references");
    ResolutionValidator{}.validate_plan(top);
    check(resolver.get_name_scopes().top()->output().size() == 3,
          "child scope is restored then overwritten with only final user output");
    ResolverSettings disabled; disabled.name_scope.lateral_column_alias_implicit_enabled = false;
    Resolver without_lca(nullptr, {}, {}, disabled);
    try { without_lca.resolve(original); throw std::runtime_error("disabled LCA was accepted"); }
    catch (const AnalysisException &error) { check(error.condition.find("UNRESOLVED_COLUMN") == 0, "disabled LCA misses normally without prohibited registry call"); }
}
void diagnostics_and_failure() {
    Origin location; location.line = 7; location.start_position = 12;
    Expression::Ptr missing = CurrentOrigin::with_origin(location, [] { return name("missing"); });
    Resolver resolver(nullptr);
    auto outer_scope = resolver.get_name_scopes().top();
    try {
        resolver.resolve(std::make_shared<Project>(Project::ProjectList{alias(missing, "x")},
                                                  std::make_shared<OneRowRelation>()));
        throw std::runtime_error("unresolved column was accepted");
    } catch (const AnalysisException &error) {
        check(error.sql_state == "42703" && error.origin.line == 7 && error.origin.start_position == 12,
              "NameTarget diagnostic receives source attribute position at resolver boundary");
    }
    check(resolver.get_name_scopes().top() == outer_scope && !CurrentOrigin::get().line,
          "project failure restores name scope and thread origin; failed resolver is discarded");
    Resolver bad_filter(nullptr);
    try { bad_filter.resolve(std::make_shared<Filter>(literal(1), std::make_shared<OneRowRelation>()));
          throw std::runtime_error("nonboolean filter was accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "filter rejects nonboolean after child resolution"); }
    Resolver generic(nullptr);
    try { generic.resolve(std::make_shared<Filter>(std::make_shared<Coalesce>(Expression::Children{Literal::true_literal()}),
                                                  std::make_shared<OneRowRelation>()));
          throw std::runtime_error("generic native type preparation was skipped"); }
    catch (const UnsupportedAnalysisPath &) {}
    Resolver metadata(nullptr);
    try { metadata.lookup_metadata_and_resolve(std::make_shared<OneRowRelation>());
          throw std::runtime_error("missing metadata provider was bypassed"); }
    catch (const UnsupportedAnalysisPath &) {}
    Resolver owner(nullptr);
    PlanLogger logger;
    ExpressionResolver expressions(owner, {}, logger);
    check(&expressions.get_name_scopes() == &owner.get_name_scopes(), "expression resolver borrows actual owner scopes");
    auto already_resolved = literal(4);
    already_resolved->set_tag_value(ExpressionResolver::SINGLE_PASS_SUBTREE_BOUNDARY, std::monostate{});
    already_resolved->set_tag_value(ExpressionResolver::SINGLE_PASS_IS_LCA, std::monostate{});
    check(expressions.resolve(already_resolved) == already_resolved &&
          !already_resolved->get_tag_value(ExpressionResolver::SINGLE_PASS_SUBTREE_BOUNDARY) &&
          already_resolved->get_tag_value(ExpressionResolver::SINGLE_PASS_IS_LCA).has_value() &&
          expressions.get_expression_resolution_context_stack().empty(),
          "real consumer pops only boundary before requiring or pushing operator context");
    auto input_attr = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER);
    owner.get_name_scopes().overwrite_top({input_attr});
    try { expressions.resolve_expression_tree_in_operator(name("x"), std::make_shared<OneRowRelation>());
          throw std::runtime_error("missing mapping was auto-initialized"); }
    catch (const CatalystInternalError &) {}
}
class ReplaceExtension : public ResolverExtension {
public:
    ReplaceExtension(std::string label, LogicalPlan::Ptr result) : label_(std::move(label)), result_(std::move(result)) {}
    std::string name() const override { return label_; }
    std::optional<LogicalPlan::Ptr> resolve_operator(const LogicalPlan::Ptr &, LogicalPlanResolver &) const override {
        ++calls; return result_ ? std::optional<LogicalPlan::Ptr>(result_) : std::nullopt;
    }
    mutable size_t calls = 0;
private:
    const std::string label_;
    const LogicalPlan::Ptr result_;
};
void result_guards() {
    auto source = std::make_shared<Repartition>(2, true, std::make_shared<OneRowRelation>());
    for (bool same_name : {false, true}) {
        auto input = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER);
        auto missing = std::make_shared<AttributeReference>(same_name ? "x" : "missing", duckdb::LogicalType::INTEGER);
        auto broken = std::make_shared<Project>(Project::ProjectList{missing},
            std::make_shared<LocalRelation>(LogicalPlan::Attributes{input}));
        Resolver resolver(nullptr, {std::make_shared<ReplaceExtension>("broken", broken)});
        try { resolver.resolve(source); throw std::runtime_error("extension missing input was accepted"); }
        catch (const AnalysisException &error) {
            check(error.condition == (same_name ? "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION" :
                  "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT"),
                  "post-dispatch result guard distinguishes same-name foreign identity from missing name");
        }
    }
    Resolver generic(nullptr);
    auto unsupported = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<Coalesce>(
        Expression::Children{literal(1), literal(2)}), "x")}, std::make_shared<OneRowRelation>());
    try { generic.resolve(unsupported); throw std::runtime_error("children-resolved was treated as native binding"); }
    catch (const UnsupportedAnalysisPath &) {}
    Resolver lambda(nullptr);
    auto variable = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"arg"});
    try { lambda.resolve(std::make_shared<Project>(Project::ProjectList{variable}, std::make_shared<OneRowRelation>()));
          throw std::runtime_error("unresolved lambda was accepted"); }
    catch (const ExplicitlyUnsupportedResolverFeature &) {}
}
void extensions_and_logging() {
    auto source = std::make_shared<Repartition>(2, true, std::make_shared<OneRowRelation>());
    auto noop = std::make_shared<ReplaceExtension>("none", nullptr);
    auto first = std::make_shared<ReplaceExtension>("first", std::make_shared<OneRowRelation>());
    auto second = std::make_shared<ReplaceExtension>("second", std::make_shared<OneRowRelation>());
    Resolver ambiguous(nullptr, {noop, first, second});
    try { ambiguous.resolve(source); throw std::runtime_error("ambiguous extensions were accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "AMBIGUOUS_RESOLVER_EXTENSION" &&
          error.parameters.at("extensions") == "first, second", "ambiguous extension names retain source order"); }
    check(noop->calls == 1 && first->calls == 1 && second->calls == 1,
          "each extension is invoked once even after a match");
    auto output = std::make_shared<AttributeReference>("v", duckdb::LogicalType::INTEGER);
    auto unique = std::make_shared<ReplaceExtension>("only", std::make_shared<LocalRelation>(LogicalPlan::Attributes{output}));
    size_t plans = 0, expressions = 0;
    ResolverSettings settings;
    settings.plan_logger.plan_level = PlanChangeLogLevel::Info;
    settings.plan_logger.expression_level = PlanChangeLogLevel::Debug;
    settings.plan_logger.sink = [&](PlanChangeLogLevel level, const std::string &) {
        if (level == PlanChangeLogLevel::Info) ++plans;
        else if (level == PlanChangeLogLevel::Debug) ++expressions;
    };
    Resolver resolver(nullptr, {unique}, {}, settings);
    auto result = resolver.resolve(std::make_shared<Project>(Project::ProjectList{name("v")}, source));
    check(result->resolved() && unique->calls == 1 && plans == 4 && expressions == 2,
          "extension leaf initializes mapping and scope; plan/expression logging retains separate levels");
}
}
int main() {
    try { names_and_ids(); subquery_copy_and_attribute_metadata(); lateral_project_chain(); diagnostics_and_failure(); result_guards(); extensions_and_logging();
          std::cout << "Single-pass resolver composition contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
