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
#include "cspark/catalyst/analysis/resolver/resolver_guard.hpp"
#include "cspark/catalyst/analysis/resolver/resolver_runner.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/sql_scripting_local_variable_manager.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override { throw std::logic_error("guard must not initialize catalogs"); }
    std::string name() const override { throw std::logic_error("guard must not look up metadata"); }
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { throw std::logic_error("guard must not read namespace"); }
    void set_current_database(const std::string &) override { throw std::logic_error("guard must not alter namespace"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override {
        throw std::logic_error("guard must not alter namespace");
    }
};
class ProbeCatalog final : public CatalogManager {
public:
    ProbeCatalog() : CatalogManager(std::make_shared<Plugin>(), std::make_shared<Session>()) {}
    TempVariableManager &temp_variable_manager() override {
        ++reads;
        if (fail) throw std::domain_error("state read failure");
        return CatalogManager::temp_variable_manager();
    }
    size_t reads = 0;
    bool fail = false;
};
struct Fixture {
    std::shared_ptr<ProbeCatalog> catalog = std::make_shared<ProbeCatalog>();
    bool accepts(const LogicalPlan::Ptr &plan, ResolverGuardSettings settings = {}) {
        return ResolverGuard(catalog, settings).apply(plan);
    }
};
auto one_row() { return std::make_shared<OneRowRelation>(); }
auto integer(int value = 1) { return std::make_shared<Literal>(duckdb::Value::INTEGER(value)); }
auto attribute(std::vector<std::string> parts) { return std::make_shared<UnresolvedAttribute>(std::move(parts)); }
auto project(Expression::Ptr expression, LogicalPlan::Ptr child = one_row()) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(expression), "x")}, std::move(child));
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
    f.catalog->fail = true;
    for (auto settings : rejected) check(!f.accepts(one_row(), settings), "each unsupported conf gate short circuits before state read");
    check(f.catalog->reads == 0, "configuration rejection does not inspect variables");
    try { f.accepts(one_row()); throw std::runtime_error("state failure swallowed"); }
    catch (const std::domain_error &) {}
    f.catalog->fail = false;
    check(f.accepts(one_row()), "source default configuration accepts one row");
    auto &variables = f.catalog->temp_variable_manager();
    variables.create({"v"}, definition(), false);
    check(!f.accepts(project(attribute({"é"}))), "variable rejection precedes identifier inspection");
    auto local = std::make_shared<TempVariableManager>(); local->create({"v"}, definition(), false);
    SqlScriptingLocalVariableManager::create(local).run_with([&] {
        check(!f.accepts(one_row()), "session variables disqualify even unrelated query");
    });
    variables.clear();
    SqlScriptingLocalVariableManager::create(local).run_with([&] {
        check(!f.accepts(one_row()), "nonempty script-local state independently disqualifies");
        SqlScriptingLocalVariableManager::create(nullptr).run_with([&] {
            check(f.accepts(one_row()), "absent local manager passes source forall");
        });
        local->clear();
        check(f.accepts(one_row()), "present empty local manager passes");
    });
    check(!SqlScriptingLocalVariableManager::get(), "guard does not leave local context installed");
}
void operators_and_names() {
    Fixture f;
    auto relation = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"not_loaded"});
    check(f.accepts(relation), "unresolved relation shape passes without metadata lookup");
    auto x = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER, true);
    check(f.accepts(std::make_shared<LocalRelation>(LogicalPlan::Attributes{x})), "local outputs use expression whitelist");
    check(f.accepts(std::make_shared<Distinct>(std::make_shared<Union>(LogicalPlan::Children{one_row(), relation}))),
          "ordinary union and distinct recurse");
    check(!f.accepts(std::make_shared<Union>(LogicalPlan::Children{one_row(), relation}, true, false)), "by-name union rejected");
    check(!f.accepts(std::make_shared<Union>(LogicalPlan::Children{one_row(), relation}, true, true)), "missing-column union rejected");
    auto unsupported = std::make_shared<Repartition>(2, true, one_row());
    check(unsupported->resolved() && !f.accepts(unsupported), "resolved operator outside whitelist still rejected");
    check(!f.accepts(std::make_shared<Union>(LogicalPlan::Children{one_row(), unsupported})), "all union children checked");
    check(!f.accepts(project(integer(), unsupported)), "project child checked");
    auto alias = std::make_shared<SubqueryAlias>("t", one_row());
    check(f.accepts(alias) && !f.accepts(std::make_shared<SubqueryAlias>("t", unsupported)), "subquery alias recurses");
    auto good = std::make_shared<GlobalLimit>(integer(), std::make_shared<LocalLimit>(integer(), alias));
    check(f.accepts(good), "global and local limits inspect child and expression");
    check(!f.accepts(std::make_shared<GlobalLimit>(attribute({"current_date"}), one_row())), "global limit expression checked");
    check(!f.accepts(std::make_shared<LocalLimit>(integer(), unsupported)), "local limit child checked");
    UnresolvedWith::Relations definitions{{"c", alias}};
    check(f.accepts(std::make_shared<UnresolvedWith>(relation, definitions)), "CTE definitions and body accepted");
    check(!f.accepts(std::make_shared<UnresolvedWith>(relation, definitions, true)), "recursive CTE rejected");
    check(!f.accepts(std::make_shared<UnresolvedWith>(unsupported, definitions)), "CTE body checked after definitions");
    definitions.emplace_back("unused", std::make_shared<SubqueryAlias>("unused", unsupported));
    check(!f.accepts(std::make_shared<UnresolvedWith>(one_row(), definitions)), "even unused CTE definition checked");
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
        std::make_shared<UnresolvedAlias>(one),
        std::make_shared<Add>(one, two),
        std::make_shared<If>(Literal::true_literal(), one, two),
        std::make_shared<Cast>(one, duckdb::LogicalType::BIGINT),
        std::make_shared<And>(Literal::true_literal(), Literal::false_literal()),
        std::make_shared<CreateNamedStruct>(Expression::Children{std::make_shared<Literal>(duckdb::Value("a")), one})
    };
    for (const auto &expression : accepted) check(f.accepts(project(expression)), "source expression category checks children without native evaluation");
    auto rejected = attribute({"current_date"});
    for (const auto &expression : std::vector<Expression::Ptr>{
        std::make_shared<Add>(one, rejected), std::make_shared<If>(Literal::true_literal(), one, rejected),
        std::make_shared<Cast>(rejected, duckdb::LogicalType::BIGINT),
        std::make_shared<And>(Literal::true_literal(), rejected),
        std::make_shared<CreateNamedStruct>(Expression::Children{one, rejected}),
        std::make_shared<UnaryMinus>(one), std::make_shared<Exists>(one_row()), std::make_shared<ScalarSubquery>(one_row())}) {
        check(!f.accepts(project(expression)), "unsupported nested child/category or subquery rejected");
    }
    check(!f.accepts(std::make_shared<Filter>(std::make_shared<Exists>(one_row()), one_row())), "EXISTS predicate itself rejected");
    check(f.accepts(std::make_shared<Filter>(Literal::true_literal(), one_row())), "ordinary filter shape accepted");
    check(!f.accepts(project(std::make_shared<InSubquery>(Expression::Children{one},
        std::make_shared<ListQuery>(project(one))))), "IN predicate rejects its unsupported ListQuery child");
    auto parsed = std::make_shared<Project>(Project::ProjectList{std::make_shared<UnresolvedAlias>(one)}, one_row());
    check(f.accepts(parsed), "supported guarded subset reaches real runner");
    ResolverRunner runner(std::make_shared<Resolver>(f.catalog));
    auto resolved = runner.resolve(parsed);
    check(resolved->resolved() && !resolved->analyzed(), "actual resolver, validator and cleanup succeed without premature analyzed mark");
}
} // namespace
int main() {
    try { configuration_and_variables(); operators_and_names(); expressions_and_real_runner(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
