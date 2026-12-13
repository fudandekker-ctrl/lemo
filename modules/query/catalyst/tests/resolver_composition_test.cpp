#include "gtest_runner.hpp"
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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/resolver/alias_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/project_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto literal(int n) { return make_node<Literal>(duckdb::Value::INTEGER(n)); }
auto name(const std::string &text) { return make_node<UnresolvedAttribute>(std::vector<std::string>{text}); }
auto alias(Expression::Ptr child, const std::string &text) { return make_node<Alias>(std::move(child), text); }
auto make_resolver(Resolver::Extensions extensions={},Resolver::Extensions metadata={},ResolverSettings settings={}){return make_node<Resolver>(PlanningBorrow<const CatalogManager>{},std::move(extensions),std::move(metadata),std::move(settings));}
bool same_attributes(const LogicalPlan::Attributes &left, const LogicalPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
void names_and_ids() {
    auto attribute = make_node<AttributeReference>("col", duckdb::LogicalType::INTEGER);
    auto input = make_node<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto same_alias = alias(literal(1), "constant");
    auto inner = make_node<Project>(Project::ProjectList{name("COL"), same_alias}, input);
    auto outer = make_node<Project>(Project::ProjectList{name("col"), same_alias}, inner);
    outer->set_tag_value(LogicalPlan::plan_id_tag, int64_t{42});
    auto resolver=make_resolver();
    auto result = CurrentAccess::get().cast<const Project>(resolver->resolve(outer));
    check(result && result->resolved() && result->missing_input().empty(), "actual resolver resolves nested project trees");
    auto resolved_inner = CurrentAccess::get().cast<const Project>(result->child());
    check(result->output().at(0)->expr_id() == attribute->expr_id() &&
          resolved_inner->output().at(0)->name() == "COL", "leftmost input identity and query spelling are retained");
    check(result->output().at(1)->expr_id() != resolved_inner->output().at(1)->expr_id(),
          "shared alias ID is reassigned in the upper project through the unique assigner");
    check(result->get_tag_value(LogicalPlan::plan_id_tag) == 42 &&
          same_attributes(resolver->get_name_scopes()->top()->output(), result->output()),
          "plan tag and final scope expose resolved project identity");
    make_node<ResolutionValidator>()->validate_plan(result);
    auto implicit=make_resolver();
    auto unresolved = make_node<Project>(Project::ProjectList{make_node<UnresolvedAlias>(literal(8))},
                                               make_node<OneRowRelation>());
    auto named = CurrentAccess::get().cast<const Project>(implicit->resolve(unresolved));
    check(named->project_list()[0]->name() == "8", "AliasResolver uses real AliasResolution for implicit literal name");
}
void subquery_copy_and_attribute_metadata() {
    auto metadata = MetadataBuilder().put("__dataset_id", int64_t{1})
        .put("__col_position", int64_t{0}).put("user_note", std::string("keep")).build();
    auto attribute = make_node<AttributeReference>("x", duckdb::LogicalType::INTEGER, true, metadata);
    auto input = make_node<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto source = make_node<SubqueryAlias>("table_alias", input);
    source->set_analyzed();
    auto resolver=make_resolver();
    auto result = CurrentAccess::get().cast<const SubqueryAlias>(resolver->resolve(source));
    check(result != source && !result->analyzed() && source->analyzed() && result->child() == input,
          "source case-class copy creates a fresh unanalyzed alias even when child is unchanged");
    check(result->output().at(0)->qualifier() == std::vector<std::string>{"table_alias"},
          "subquery alias exposes qualified output after fresh copy");
    auto reference_resolver=make_resolver();
    auto resolved = CurrentAccess::get().cast<const Project>(reference_resolver->resolve(
        make_node<Project>(Project::ProjectList{attribute}, input)));
    auto output = resolved->output().at(0);
    check(output->expr_id() == attribute->expr_id() && output->metadata().contains("user_note") &&
          !output->metadata().contains("__dataset_id") && !output->metadata().contains("__col_position"),
          "resolved attribute strips only source self-join metadata while keeping identity and user annotations");
}
void lateral_project_chain() {
    auto a = alias(literal(1), "a"), b = alias(name("a"), "b"), c = alias(name("b"), "c");
    auto input = make_node<OneRowRelation>();
    auto original = make_node<Project>(Project::ProjectList{a, b, c}, input);
    auto resolver=make_resolver();
    auto top = CurrentAccess::get().cast<const Project>(resolver->resolve(original));
    auto level_one = CurrentAccess::get().cast<const Project>(top->child());
    auto level_zero = CurrentAccess::get().cast<const Project>(level_one->child());
    check(level_zero && level_zero->child() == input && level_zero->project_list().size() == 1 &&
          level_one->project_list().size() == 2, "real LCA dependencies produce one projection per referenced level");
    check(CurrentAccess::get().cast<const AttributeReference>(top->project_list()[0]) &&
          CurrentAccess::get().cast<const AttributeReference>(top->project_list()[1]) &&
          CurrentAccess::get().cast<const Alias>(top->project_list()[2]),
          "referenced aliases are replaced by attributes only in final project");
    check(top->output().at(0)->expr_id() == a->expr_id() && top->output().at(1)->expr_id() == b->expr_id() &&
          top->missing_input().empty() && level_one->missing_input().empty(),
          "LCA layers keep original alias IDs without missing references");
    make_node<ResolutionValidator>()->validate_plan(top);
    check(resolver->get_name_scopes()->top()->output().size() == 3,
          "child scope is restored then overwritten with only final user output");
    ResolverSettings disabled; disabled.name_scope.lateral_column_alias_implicit_enabled = false;
    auto without_lca=make_resolver({}, {}, disabled);
    try { without_lca->resolve(original); throw std::runtime_error("disabled LCA was accepted"); }
    catch (const AnalysisException &error) { check(error.condition.find("UNRESOLVED_COLUMN") == 0, "disabled LCA misses normally without prohibited registry call"); }
}
void diagnostics_and_failure() {
    Origin location; location.line = 7; location.start_position = 12;
    Expression::Ptr missing = CurrentOrigin::with_origin(location, [] { return name("missing"); });
    auto resolver=make_resolver();
    auto outer_scope = resolver->get_name_scopes()->top();
    try {
        resolver->resolve(make_node<Project>(Project::ProjectList{alias(missing, "x")},
                                                  make_node<OneRowRelation>()));
        throw std::runtime_error("unresolved column was accepted");
    } catch (const AnalysisException &error) {
        check(error.sql_state == "42703" && error.origin.line == 7 && error.origin.start_position == 12,
              "NameTarget diagnostic receives source attribute position at resolver boundary");
    }
    check(resolver->get_name_scopes()->top() == outer_scope && !CurrentOrigin::get().line,
          "project failure restores name scope and thread origin; failed resolver is discarded");
    auto bad_filter=make_resolver();
    try { bad_filter->resolve(make_node<Filter>(literal(1), make_node<OneRowRelation>()));
          throw std::runtime_error("nonboolean filter was accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "filter rejects nonboolean after child resolution"); }
    auto generic=make_resolver();
    try { generic->resolve(make_node<Filter>(make_node<Coalesce>(Expression::Children{Literal::true_literal()}),
                                                  make_node<OneRowRelation>()));
          throw std::runtime_error("generic native type preparation was skipped"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto metadata=make_resolver();
    try { metadata->lookup_metadata_and_resolve(make_node<OneRowRelation>());
          throw std::runtime_error("missing metadata provider was bypassed"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto owner=make_resolver();
    auto logger=make_node<PlanLogger>();
    auto expressions=make_node<ExpressionResolver>(owner->get_name_scopes(),PlanningBorrow<const FunctionResolution>{},logger,true);
    check(expressions->get_name_scopes()==owner->get_name_scopes(),"expression resolver borrows actual owner scopes");
    auto already_resolved = literal(4);
    already_resolved->set_tag_value(ExpressionResolver::SINGLE_PASS_SUBTREE_BOUNDARY, std::monostate{});
    already_resolved->set_tag_value(ExpressionResolver::SINGLE_PASS_IS_LCA, std::monostate{});
    check(expressions->resolve(already_resolved) == already_resolved &&
          !already_resolved->get_tag_value(ExpressionResolver::SINGLE_PASS_SUBTREE_BOUNDARY) &&
          already_resolved->get_tag_value(ExpressionResolver::SINGLE_PASS_IS_LCA).has_value() &&
          expressions->get_expression_resolution_context_stack().empty(),
          "real consumer pops only boundary before requiring or pushing operator context");
    auto input_attr = make_node<AttributeReference>("x", duckdb::LogicalType::INTEGER);
    owner->get_name_scopes()->overwrite_top({input_attr});
    try { expressions->resolve_expression_tree_in_operator(name("x"), make_node<OneRowRelation>());
          throw std::runtime_error("missing mapping was auto-initialized"); }
    catch (const CatalystInternalError &) {}
}
class ReplaceExtension final : public ResolverExtension {
    struct GCArgs{std::tuple<std::string,cppgc::Member<const LogicalPlan>,size_t> fields;};friend struct lemo::catalyst::NodeFactory<ReplaceExtension>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::string name,LogicalPlan::Ptr plan){return {{std::move(name),access.member(plan),0}};}
public:
    ReplaceExtension(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ResolverExtension(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ResolverExtension::Trace(v);fields_.Trace(v);}
    std::string name()const override{return fields_.get<0>();}
    std::optional<LogicalPlan::Ptr> resolve_operator(const LogicalPlan::Ptr &,const LogicalPlanResolver &)const override{
        ++fields_.get<2>();auto access=CurrentAccess::get();auto result=access.local(fields_.get<1>());return result?std::optional<LogicalPlan::Ptr>(result):std::nullopt;
    }
    size_t calls()const{return fields_.get<2>();}
private:mutable PlanningFields<std::string,cppgc::Member<const LogicalPlan>,size_t> fields_;
};
class LogCounts final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<LogCounts>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    LogCounts(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::tuple<size_t,size_t>{0,0}){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void log(PlanChangeLogLevel level)const{if(level==PlanChangeLogLevel::Info)++fields_.get<0>();else if(level==PlanChangeLogLevel::Debug)++fields_.get<1>();}
    size_t plans()const{return fields_.get<0>();}size_t expressions()const{return fields_.get<1>();}
private:mutable PlanningFields<size_t,size_t> fields_;
};
void result_guards() {
    auto source = make_node<Repartition>(2, true, make_node<OneRowRelation>());
    for (bool same_name : {false, true}) {
        auto input = make_node<AttributeReference>("x", duckdb::LogicalType::INTEGER);
        auto missing = make_node<AttributeReference>(same_name ? "x" : "missing", duckdb::LogicalType::INTEGER);
        auto broken = make_node<Project>(Project::ProjectList{missing},
            make_node<LocalRelation>(LogicalPlan::Attributes{input}));
        auto resolver=make_resolver({make_node<ReplaceExtension>("broken", broken)});
        try { resolver->resolve(source); throw std::runtime_error("extension missing input was accepted"); }
        catch (const AnalysisException &error) {
            check(error.condition == (same_name ? "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION" :
                  "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT"),
                  "post-dispatch result guard distinguishes same-name foreign identity from missing name");
        }
    }
    auto generic=make_resolver();
    auto unsupported = make_node<Project>(Project::ProjectList{alias(make_node<Coalesce>(
        Expression::Children{literal(1), literal(2)}), "x")}, make_node<OneRowRelation>());
    try { generic->resolve(unsupported); throw std::runtime_error("children-resolved was treated as native binding"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto lambda=make_resolver();
    auto variable = make_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"arg"});
    try { lambda->resolve(make_node<Project>(Project::ProjectList{variable}, make_node<OneRowRelation>()));
          throw std::runtime_error("unresolved lambda was accepted"); }
    catch (const ExplicitlyUnsupportedResolverFeature &) {}
}
void extensions_and_logging() {
    auto source = make_node<Repartition>(2, true, make_node<OneRowRelation>());
    auto noop = make_node<ReplaceExtension>("none", nullptr);
    auto first = make_node<ReplaceExtension>("first", make_node<OneRowRelation>());
    auto second = make_node<ReplaceExtension>("second", make_node<OneRowRelation>());
    auto ambiguous=make_resolver({noop, first, second});
    try { ambiguous->resolve(source); throw std::runtime_error("ambiguous extensions were accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "AMBIGUOUS_RESOLVER_EXTENSION" &&
          error.parameters.at("extensions") == "first, second", "ambiguous extension names retain source order"); }
    check(noop->calls() == 1 && first->calls() == 1 && second->calls() == 1,
          "each extension is invoked once even after a match");
    auto output = make_node<AttributeReference>("v", duckdb::LogicalType::INTEGER);
    auto unique = make_node<ReplaceExtension>("only", make_node<LocalRelation>(LogicalPlan::Attributes{output}));
    auto counts=make_node<LogCounts>();
    ResolverSettings settings;
    settings.plan_logger.plan_level = PlanChangeLogLevel::Info;
    settings.plan_logger.expression_level = PlanChangeLogLevel::Debug;
    auto access=CurrentAccess::get();
    settings.plan_logger.sink=PlanningClosure<void(PlanChangeLogLevel,const std::string &)>::make(access,counts,[](PlanningOwnerAccess &,const PlanningBorrow<const LogCounts> &captured,PlanChangeLogLevel level,const std::string &){captured->log(level);});
    auto resolver=make_resolver({unique}, {}, settings);
    auto result = resolver->resolve(make_node<Project>(Project::ProjectList{name("v")}, source));
    check(result->resolved() && unique->calls() == 1 && counts->plans() == 4 && counts->expressions() == 2,
          "extension leaf initializes mapping and scope; plan/expression logging retains separate levels");
}
void helper_owner_guards(){
    auto access=CurrentAccess::get();const auto first=make_resolver(),second=make_resolver();
    const auto scope=first->get_name_scopes(),foreign_scope=second->get_name_scopes();
    const auto first_top=scope->top(),second_top=foreign_scope->top();
    const auto expressions=first->get_expression_resolver();
    auto project_helper=NodeFactory<ProjectResolver>::make(access,scope,expressions,true);
    auto project=NodeFactory<Project>::make(access,Project::ProjectList{alias(literal(1),"a")},NodeFactory<OneRowRelation>::make(access));
    bool rejected=false;try{project_helper->resolve(second,project);}catch(const std::invalid_argument &){rejected=true;}
    check(rejected && scope->top()==first_top && foreign_scope->top()==second_top,"Project helper rejects another owner before entering or overwriting either scope");
    auto alias_helper=NodeFactory<AliasResolver>::make(access,scope,expressions->get_expression_id_assigner());
    // Same scope deliberately isolates the expression-ID authority check.
    auto logger=NodeFactory<PlanLogger>::make(access);
    auto foreign_expressions=NodeFactory<ExpressionResolver>::make(access,scope,PlanningBorrow<const FunctionResolution>{},logger,true);
    auto foreign_project_helper=NodeFactory<ProjectResolver>::make(access,scope,foreign_expressions,true);
    rejected=false;try{foreign_project_helper->resolve(first,project);}catch(const std::invalid_argument &){rejected=true;}
    check(rejected && scope->top()==first_top,"Project helper also checks the actual expression resolver when scope identity agrees");
    auto unresolved=NodeFactory<UnresolvedAlias>::make(access,literal(2));
    rejected=false;try{alias_helper->resolve(foreign_expressions,unresolved);}catch(const std::invalid_argument &){rejected=true;}
    check(rejected && expressions->get_expression_resolution_context_stack().empty() && foreign_expressions->get_expression_resolution_context_stack().empty() && scope->top()==first_top,"Alias helper rejects a different assigner even with the same scope before resolution mutation");
    rejected=false;try{alias_helper->handle_resolved_alias(foreign_expressions,alias(literal(3),"b"));}catch(const std::invalid_argument &){rejected=true;}
    check(rejected,"resolved Alias entry enforces the same owner authority");
}

}

TEST(CatalystResolverComposition, NamesAndIds) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { names_and_ids(); });
}

TEST(CatalystResolverComposition, SubqueryCopyAndAttributeMetadata) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subquery_copy_and_attribute_metadata(); });
}

TEST(CatalystResolverComposition, LateralProjectChain) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { lateral_project_chain(); });
}

TEST(CatalystResolverComposition, DiagnosticsAndFailure) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { diagnostics_and_failure(); });
}

TEST(CatalystResolverComposition, ResultGuards) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { result_guards(); });
}

TEST(CatalystResolverComposition, ExtensionsAndLogging) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { extensions_and_logging(); });
}

TEST(CatalystResolverComposition, HelperOwnerGuards) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { helper_owner_guards(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
