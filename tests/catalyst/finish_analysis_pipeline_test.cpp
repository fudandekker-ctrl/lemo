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
#include "cspark/catalyst/optimizer/finish_analysis.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/analysis/resolved_inline_table.hpp"
#include "cspark/catalyst/current_user_context.hpp"
#include "cspark/catalyst/expressions/current_context.hpp"
#include "cspark/catalyst/expressions/current_time.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_map.hpp"
#include "cspark/native_planning/catalyst_current_time.hpp"
#include "cspark/native_planning/catalyst_special_datetime.hpp"
#include "cspark/native_planning/catalyst_as_of_join.hpp"
#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/native_planning/catalyst_collation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Exception = std::exception, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Exception &) { rejected = true; }
    check(rejected, message);
}
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return database; }
    void set_current_database(const std::string &name) override { database = name; }
    void set_current_database_with_name_check(const std::string &name, const std::function<void(const std::string &)> &check_name) override { check_name(name); database = name; }
    std::string database = "default";
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<Expr> &) override { ++warnings; }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { ++warnings; }
    void join_not_found_for_join_hint(const HintInfo &) override { ++warnings; }
    void join_hint_not_supported(const HintInfo &, const std::string &) override { ++warnings; }
    void hint_overridden(const HintInfo &) override { ++warnings; }
    size_t warnings = 0;
};
class Owner final : public Optimizer {
public:
    explicit Owner(std::shared_ptr<CatalogManager> catalog) : Optimizer(std::move(catalog)) {}
};
class FinishBatch final : public RuleExecutor<LogicalPlan> {
public:
    explicit FinishBatch(std::shared_ptr<const Optimizer::FinishAnalysis> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "FinishAnalysisPipelineFixture"; }
    std::vector<Batch> batches() const override { return {{"Finish Analysis", fixed_point(1), {rule_}}}; }
    RuleExecutorSettings settings() const override { RuleExecutorSettings s; s.testing = true; return s; }
private:
    const std::shared_ptr<const Optimizer::FinishAnalysis> rule_;
};
FinishAnalysisServices services(const std::shared_ptr<d::Connection> &connection) {
    FinishAnalysisServices s;
    s.hint_errors = std::make_shared<Handler>();
    s.map_sort = std::make_shared<cspark::NativeMapSortBackend>(connection);
    s.current_time = std::make_shared<cspark::NativeCurrentTimeProvider>(connection);
    s.special_datetime = std::make_shared<cspark::NativeSpecialDatetimeConverter>(connection);
    s.as_of_join = std::make_shared<cspark::NativeAsOfJoinBackend>(connection);
    s.inline_tables = std::make_shared<cspark::NativeInlineTableEvaluator>(connection);
    s.collation_join = std::make_shared<cspark::NativeCollationJoinBackend>(connection);
    return s;
}
auto project(Expression::Children expressions, Plan child = std::make_shared<OneRowRelation>()) {
    Project::ProjectList outputs;
    for (auto &e : expressions) outputs.push_back(std::make_shared<Alias>(e, "v"));
    return std::make_shared<Project>(std::move(outputs), std::move(child));
}
Expr selected(const Plan &plan, size_t index = 0) {
    const auto p = std::dynamic_pointer_cast<const Project>(plan);
    check(bool(p), "expected Project");
    const auto alias = std::dynamic_pointer_cast<const Alias>(p->project_list().at(index));
    check(bool(alias), "expected Alias output");
    return alias->child();
}
std::shared_ptr<const Literal> literal(const Expr &e) {
    const auto value = std::dynamic_pointer_cast<const Literal>(e);
    check(bool(value), "expected finalized Literal");
    return value;
}
auto wrapped(Plan child) {
    auto function = std::make_shared<SQLFunction>(FunctionIdentifier("identity"), std::nullopt,
        AnnotatedType(child->output().front()->data_type()), std::string("value"), std::nullopt, std::nullopt,
        true, std::nullopt, false, std::map<std::string, std::string>{}, std::nullopt, 0);
    return std::make_shared<SQLFunctionNode>(function, std::make_shared<SubqueryAlias>("held_alias", std::move(child)));
}
void nested_context(const Optimizer::FinishAnalysis &rule) {
    auto inner = std::make_shared<ScalarSubquery>(wrapped(project({std::make_shared<CurrentUser>()})));
    auto middle = project({inner});
    auto outer_attr = std::make_shared<AttributeReference>("outer", d::LogicalType::INTEGER, false);
    auto outer = std::make_shared<OuterReference>(outer_attr);
    auto hint = std::make_shared<HintInfo>(); hint->strategy = BROADCAST;
    auto scalar = std::make_shared<ScalarSubquery>(wrapped(middle), Expression::Children{outer}, ExprId::new_expr_id(), Expression::Children{}, hint);
    auto host = project({scalar, std::make_shared<CurrentCatalog>()}, std::make_shared<LocalRelation>(LogicalPlan::Attributes{outer_attr}));
    const auto before = host->output();
    CurrentUserContext::Scope scope(std::string("pg_alice"));
    const auto result = rule.apply(host);
    const auto done = std::dynamic_pointer_cast<const ScalarSubquery>(selected(result));
    check(done && done->expr_id() == scalar->expr_id() && done->hint() == hint && done->outer_attrs().size() == 1 && done->outer_attrs()[0] == outer,
        "outer scalar identity, hint and correlation fields retained");
    auto nested = std::dynamic_pointer_cast<const ScalarSubquery>(selected(done->plan()));
    check(nested && nested->expr_id() == inner->expr_id(), "held nested scalar identity retained");
    check(literal(selected(nested->plan()))->value().GetValue<std::string>() == "pg_alice", "recursive FinishAnalysis consumes trusted PG user inside held plans");
    check(literal(selected(result, 1))->value().GetValue<std::string>() == "spark_catalog", "current catalog supplied by owning Optimizer");
    check(result->output()[0]->expr_id() == before[0]->expr_id() && result->output()[1]->expr_id() == before[1]->expr_id(), "outer output identity retained");
    check(scalar->plan() != done->plan() && inner->plan() != nested->plan() && selected(host) == scalar, "held rewrites leave original immutable plans intact");
}
void introduced_subquery(const Optimizer::FinishAnalysis &rule) {
    auto hint = std::make_shared<HintInfo>(); hint->strategy = SHUFFLE_MERGE;
    auto exists = std::make_shared<Exists>(wrapped(project({std::make_shared<CurrentCatalog>()})), Expression::Children{}, ExprId::new_expr_id(), Expression::Children{}, hint);
    const auto result = rule.apply(project({exists}));
    const auto test = std::dynamic_pointer_cast<const IsNotNull>(selected(result));
    check(bool(test), "source RewriteNonCorrelatedExists lowering used");
    const auto scalar = std::dynamic_pointer_cast<const ScalarSubquery>(test->child());
    check(scalar && scalar->expr_id() == exists->expr_id() && scalar->hint() == hint, "introduced scalar retains Exists identity/hint");
    check(!scalar->plan()->exists([](const Plan &p) { return dynamic_cast<const SubqueryAlias *>(p.get()) || dynamic_cast<const SQLFunctionNode *>(p.get()); }),
        "newly introduced scalar plan receives finish cleanup");
    bool catalog_literal = false;
    scalar->plan()->foreach([&](const Plan &p) {
        for (const auto &e : p->expressions()) e->foreach([&](const Expr &part) {
            const auto value = std::dynamic_pointer_cast<const Literal>(part);
            if (value && value->data_type() == d::LogicalType::VARCHAR && value->value().GetValue<std::string>() == "spark_catalog") catalog_literal = true;
        });
    });
    check(catalog_literal, "newly introduced scalar receives current-context replacement");
}
void time_and_inline(const Optimizer::FinishAnalysis &rule, const FinishAnalysisServices &s) {
    auto nested = std::make_shared<ScalarSubquery>(wrapped(project({std::make_shared<CurrentTimestamp>()})));
    auto result = rule.apply(project({std::make_shared<CurrentTimestamp>(), nested}));
    const auto top = literal(selected(result))->value();
    const auto subquery = std::dynamic_pointer_cast<const ScalarSubquery>(selected(result, 1));
    check(subquery && d::Value::NotDistinctFrom(top, literal(selected(subquery->plan()))->value()), "same current timestamp snapshot reaches held plans");
    auto output = std::make_shared<AttributeReference>("t", d::LogicalType::TIMESTAMP_TZ, false);
    auto table = std::make_shared<ResolvedInlineTable>(ResolvedInlineTable::Rows{{std::make_shared<CurrentTimestamp>()}, {std::make_shared<CurrentTimestamp>()}}, LogicalPlan::Attributes{output});
    auto host = project({std::make_shared<CurrentTimestamp>()}, table);
    auto finalized = std::dynamic_pointer_cast<const Project>(rule.apply(host));
    auto local = std::dynamic_pointer_cast<const LocalRelation>(finalized->child());
    check(local && local->output()[0] == output && local->data() && local->data()->row_count() == 2, "ComputeCurrentTime precedes real native EvalInlineTables");
    auto snapshot = literal(selected(finalized));
    auto expected = std::make_shared<ResolvedInlineTable>(ResolvedInlineTable::Rows{{snapshot}, {snapshot}}, LogicalPlan::Attributes{output});
    check(local->data()->equals(*s.inline_tables->evaluate(*expected)), "native inline payload rows agree with owning finish timestamp snapshot");
}
void map_and_guards(const Owner &owner, const FinishAnalysisServices &s, const Optimizer::FinishAnalysis &rule) {
    auto key = std::make_shared<AttributeReference>("m", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER));
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, 7);
    check(rule.apply(aggregate) == aggregate && rule.apply(repartition) == repartition, "full fold preserves native ordered MAP grouping/repartition without added projection or gather");
    check(rule.apply(input) == input, "ordinary finalized leaf identity retained");
    rejects<std::invalid_argument>([&] { rule.apply({}); }, "null plan rejected");
    const std::vector<std::function<void(FinishAnalysisServices &)>> omissions{
        [](auto &x) { x.hint_errors.reset(); }, [](auto &x) { x.map_sort.reset(); }, [](auto &x) { x.current_time.reset(); },
        [](auto &x) { x.special_datetime.reset(); }, [](auto &x) { x.as_of_join.reset(); }, [](auto &x) { x.inline_tables.reset(); }, [](auto &x) { x.collation_join.reset(); }};
    for (const auto &omit : omissions) {
        auto incomplete = s; omit(incomplete);
        rejects<std::invalid_argument>([&] { Optimizer::FinishAnalysis invalid(owner, incomplete); }, "incomplete semantic services cannot install reduced FinishAnalysis");
    }
    Owner no_catalog(nullptr);
    rejects<UnsupportedOptimizerPath>([&] { Optimizer::FinishAnalysis invalid(no_catalog, s); }, "missing owner catalog rejected");
    rejects<UnsupportedOptimizerPath>([&] { owner.default_batches(); }, "complete default Optimizer remains explicitly unavailable");
}
void handler_ownership(const Owner &owner, FinishAnalysisServices s) {
    auto handler = std::make_shared<Handler>(); std::weak_ptr<Handler> weak = handler;
    s.hint_errors = handler;
    auto rule = std::make_shared<Optimizer::FinishAnalysis>(owner, s);
    handler.reset(); s.hint_errors.reset();
    check(!weak.expired(), "FinishAnalysis owns referenced hint handler");
    auto input = project({std::make_shared<Literal>(d::Value::INTEGER(1))});
    rule->apply(std::make_shared<ResolvedHint>(input, HintInfo{BROADCAST}));
    check(weak.lock()->warnings > 0, "real hint cleanup uses live diagnostic collaborator");
    rule.reset();
    check(weak.expired(), "hint collaborator released with owning FinishAnalysis");
}
}
int main() { cspark::test::initialize_planner_conf();
    try {
        d::DuckDB database(nullptr);
        auto connection = std::make_shared<d::Connection>(database);
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        Owner owner(manager); auto s = services(connection);
        auto rule = std::make_shared<Optimizer::FinishAnalysis>(owner, s);
        check(rule->rule_name() == "org.apache.spark.sql.catalyst.optimizer.Optimizer$FinishAnalysis", "canonical source rule identity");
        nested_context(*rule); introduced_subquery(*rule); time_and_inline(*rule, s); map_and_guards(owner, s, *rule); handler_ownership(owner, s);
        auto wrapper = std::make_shared<SubqueryAlias>("batch", project({std::make_shared<Literal>(d::Value::INTEGER(1))}));
        const auto result = FinishBatch(rule).execute(wrapper);
        check(!dynamic_cast<const SubqueryAlias *>(result.get()), "actual source FixedPoint(1) batch consumes composed finish rule");
        std::cout << "Complete FinishAnalysis composition contracts passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
