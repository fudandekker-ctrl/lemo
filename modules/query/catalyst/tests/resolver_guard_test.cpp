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
#include "lemo/catalyst/analysis/resolver/resolver_guard.hpp"
#include "lemo/catalyst/analysis/resolver/resolver_runner.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/sql_scripting_local_variable_manager.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class GuardPlugin final : public CatalogPlugin {
    struct GCArgs {};friend struct NodeFactory<GuardPlugin>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    GuardPlugin(PlanningOwnerAccess &access,GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, CaseInsensitiveStringMap) const override { throw std::logic_error("guard must not initialize catalogs"); }
    std::string name() const override { throw std::logic_error("guard must not look up metadata"); }
};
class GuardSession final : public SessionCatalog {
    struct GCArgs {BaseGCArgs base;};friend struct NodeFactory<GuardSession>;
    static GCArgs prepare(PlanningOwnerAccess &access) {return {prepare_base(access)};}
public:
    GuardSession(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SessionCatalog(access,std::move(args.base)) {}
    std::string get_current_database() const override { throw std::logic_error("guard must not read namespace"); }
    void set_current_database(const std::string &) const override { throw std::logic_error("guard must not alter namespace"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override {
        throw std::logic_error("guard must not alter namespace");
    }
};
class ProbeCatalog final : public CatalogManager {
    struct GCArgs {BaseGCArgs base;std::tuple<size_t,bool> fields;};
    friend struct NodeFactory<ProbeCatalog>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto plugin=make<GuardPlugin>();auto session=make<GuardSession>();auto settings=make<CatalogManagerSettings>();
        return {prepare_base(access,plugin,session,settings),{0,false}};
    }
public:
    ProbeCatalog(PlanningOwnerAccess &access,GCArgs &&args) noexcept : CatalogManager(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {CatalogManager::Trace(v);fields_.Trace(v);}
    PlanningBorrow<const TempVariableManager> temp_variable_manager() const override {
        ++fields_.get<0>();if(fields_.get<1>())throw std::domain_error("state read failure");
        return CatalogManager::temp_variable_manager();
    }
    size_t reads() const {return fields_.get<0>();}
    void set_fail(bool value) const {fields_.get<1>()=value;}
private:mutable PlanningFields<size_t,bool> fields_;
};
struct Fixture {
    PlanningBorrow<const ProbeCatalog> catalog = make<ProbeCatalog>();
    bool accepts(const LogicalPlan::Ptr &plan, ResolverGuardSettings settings = {}) {
        return make<ResolverGuard>(catalog,settings)->apply(plan);
    }
};
auto one_row() { return make<OneRowRelation>(); }
auto integer(int value = 1) { return make<Literal>(duckdb::Value::INTEGER(value)); }
auto attribute(std::vector<std::string> parts) { return make<UnresolvedAttribute>(std::move(parts)); }
auto project(Expression::Ptr expression, LogicalPlan::Ptr child = one_row()) {
    return make<Project>(Project::ProjectList{make<Alias>(std::move(expression), "x")}, std::move(child));
}
VariableDefinition definition() { return {Identifier::of({"session"}, "v"), "1", integer()}; }
void configuration_and_variables() {
    Fixture f;
    std::vector<ResolverGuardSettings> rejected(6);
    rejected[0].case_sensitive_analysis = true;
    rejected[1].case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::INFER_ONLY;
    rejected[2].case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::INFER_AND_SAVE;
    rejected[3].legacy_inline_cte_in_commands = true;
    rejected[4].legacy_cte_precedence_policy = LegacyBehaviorPolicy::LEGACY;
    rejected[5].legacy_cte_precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
    f.catalog->set_fail(true);
    for (auto settings : rejected) check(!f.accepts(one_row(), settings), "each unsupported conf gate short circuits before state read");
    check(f.catalog->reads() == 0, "configuration rejection does not inspect variables");
    try { f.accepts(one_row()); throw std::runtime_error("state failure swallowed"); }
    catch (const std::domain_error &) {}
    f.catalog->set_fail(false);
    check(f.accepts(one_row()), "source default configuration accepts one row");
    auto variables = f.catalog->temp_variable_manager();
    variables->create({"v"}, definition(), false);
    check(!f.accepts(project(attribute({"é"}))), "variable rejection precedes identifier inspection");
    auto local = make<TempVariableManager>(); local->create({"v"}, definition(), false);
    SqlScriptingLocalVariableManager::create(local)->run_with([&] {
        check(!f.accepts(one_row()), "session variables disqualify even unrelated query");
    });
    variables->clear();
    SqlScriptingLocalVariableManager::create(local)->run_with([&] {
        check(!f.accepts(one_row()), "nonempty script-local state independently disqualifies");
        SqlScriptingLocalVariableManager::create(nullptr)->run_with([&] {
            check(f.accepts(one_row()), "absent local manager passes source forall");
        });
        local->clear();
        check(f.accepts(one_row()), "present empty local manager passes");
    });
    check(!SqlScriptingLocalVariableManager::get(), "guard does not leave local context installed");
}
void operators_and_names() {
    Fixture f;
    auto relation = make<UnresolvedRelation>(std::vector<std::string>{"not_loaded"});
    check(f.accepts(relation), "unresolved relation shape passes without metadata lookup");
    auto x = make<AttributeReference>("x", duckdb::LogicalType::INTEGER, true);
    check(f.accepts(make<LocalRelation>(LogicalPlan::Attributes{x})), "local outputs use expression whitelist");
    check(f.accepts(make<Distinct>(make<Union>(LogicalPlan::Children{one_row(), relation}))),
          "ordinary union and distinct recurse");
    check(!f.accepts(make<Union>(LogicalPlan::Children{one_row(), relation}, true, false)), "by-name union rejected");
    check(!f.accepts(make<Union>(LogicalPlan::Children{one_row(), relation}, true, true)), "missing-column union rejected");
    auto unsupported = make<Repartition>(2, true, one_row());
    check(unsupported->resolved() && !f.accepts(unsupported), "resolved operator outside whitelist still rejected");
    check(!f.accepts(make<Union>(LogicalPlan::Children{one_row(), unsupported})), "all union children checked");
    check(!f.accepts(project(integer(), unsupported)), "project child checked");
    auto alias = make<SubqueryAlias>("t", one_row());
    check(f.accepts(alias) && !f.accepts(make<SubqueryAlias>("t", unsupported)), "subquery alias recurses");
    auto good = make<GlobalLimit>(integer(), make<LocalLimit>(integer(), alias));
    check(f.accepts(good), "global and local limits inspect child and expression");
    check(!f.accepts(make<GlobalLimit>(attribute({"current_date"}), one_row())), "global limit expression checked");
    check(!f.accepts(make<LocalLimit>(integer(), unsupported)), "local limit child checked");
    UnresolvedWith::Relations definitions{{"c", alias}};
    check(f.accepts(make<UnresolvedWith>(relation, definitions)), "CTE definitions and body accepted");
    check(!f.accepts(make<UnresolvedWith>(relation, definitions, true)), "recursive CTE rejected");
    check(!f.accepts(make<UnresolvedWith>(unsupported, definitions)), "CTE body checked after definitions");
    definitions.emplace_back("unused", make<SubqueryAlias>("unused", unsupported));
    check(!f.accepts(make<UnresolvedWith>(one_row(), definitions)), "even unused CTE definition checked");
    for (const auto &name : {"CURRENT_DATE", "current_timestamp", "current_user", "USER", "session_user", "grouping__id", "_METADATA"}) {
        check(!f.accepts(project(attribute({name}))), "source unsupported attribute name case folding");
    }
    check(f.accepts(project(attribute({"table", "current_date"}))), "source checks first name part, not last");
    auto tagged = attribute({"ordinary"}); tagged->set_tag_value(LogicalPlan::plan_id_tag, int64_t{0});
    check(!f.accepts(project(tagged)), "PLAN_ID_TAG value zero is still present");
    check(f.accepts(project(attribute({"table", "ordinary"}))), "multipart ordinary attribute accepted");
    auto unicode = attribute({"é"});
    try { f.accepts(project(unicode)); throw std::runtime_error("unsupported identifier folding silently accepted"); }
    catch (const UnsupportedMetadataOperation &) {}
}
void expressions_and_real_runner() {
    Fixture f;
    const auto one = integer(), two = integer(2);
    std::vector<Expression::Ptr> accepted{
        one,
        make<UnresolvedAlias>(one),
        make<Add>(one, two),
        make<If>(Literal::true_literal(), one, two),
        make<Cast>(one, duckdb::LogicalType::BIGINT),
        make<And>(Literal::true_literal(), Literal::false_literal()),
        make<CreateNamedStruct>(Expression::Children{make<Literal>(duckdb::Value("a")), one})
    };
    for (const auto &expression : accepted) check(f.accepts(project(expression)), "source expression category checks children without native evaluation");
    auto rejected = attribute({"current_date"});
    for (const auto &expression : std::vector<Expression::Ptr>{
        make<Add>(one, rejected), make<If>(Literal::true_literal(), one, rejected),
        make<Cast>(rejected, duckdb::LogicalType::BIGINT),
        make<And>(Literal::true_literal(), rejected),
        make<CreateNamedStruct>(Expression::Children{one, rejected}),
        make<UnaryMinus>(one), make<Exists>(one_row()), make<ScalarSubquery>(one_row())}) {
        check(!f.accepts(project(expression)), "unsupported nested child/category or subquery rejected");
    }
    check(!f.accepts(make<Filter>(make<Exists>(one_row()), one_row())), "EXISTS predicate itself rejected");
    check(f.accepts(make<Filter>(Literal::true_literal(), one_row())), "ordinary filter shape accepted");
    check(!f.accepts(project(make<InSubquery>(Expression::Children{one},
        make<ListQuery>(project(one))))), "IN predicate rejects its unsupported ListQuery child");
    auto parsed = make<Project>(Project::ProjectList{make<UnresolvedAlias>(one)}, one_row());
    check(f.accepts(parsed), "supported guarded subset reaches real runner");
    auto runner=make<ResolverRunner>(make<Resolver>(f.catalog));
    auto resolved = runner->resolve(parsed);
    check(resolved->resolved() && !resolved->analyzed(), "actual resolver, validator and cleanup succeed without premature analyzed mark");
}
} // namespace

TEST(CatalystResolverGuard, ConfigurationAndVariables) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { configuration_and_variables(); });
}

TEST(CatalystResolverGuard, OperatorsAndNames) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { operators_and_names(); });
}

TEST(CatalystResolverGuard, ExpressionsAndRealRunner) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { expressions_and_real_runner(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
