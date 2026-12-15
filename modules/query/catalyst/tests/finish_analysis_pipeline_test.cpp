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
#include "lemo/catalyst/optimizer/finish_analysis.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/sql_function_node.hpp"
#include "lemo/catalyst/analysis/resolved_inline_table.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/expressions/current_context.hpp"
#include "lemo/catalyst/expressions/current_time.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/native_planning/catalyst_current_time.hpp"
#include "lemo/native_planning/catalyst_special_datetime.hpp"
#include "lemo/native_planning/catalyst_as_of_join.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <atomic>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Exception = std::exception, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Exception &) { rejected = true; }
    check(rejected, message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string>fields;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),std::tuple<std::string>("default")};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check)const override{check(name);set_current_database(name);}
private:mutable PlanningFields<std::string>fields_;
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
private:PlanningFields<>fields_;
};
std::atomic<size_t> observed_warnings{0}, observed_destructions{0};
class Handler final : public HintErrorHandler {
    struct GCArgs{std::tuple<size_t,bool>fields;};friend struct NodeFactory<Handler>;
    static GCArgs prepare(PlanningOwnerAccess &,bool observe=false){return {{0,observe}};}
    void warning()const{++fields_.get<0>();if(fields_.get<1>())++observed_warnings;}
public:
    Handler(PlanningOwnerAccess &access,GCArgs &&args)noexcept:HintErrorHandler(access),fields_(std::move(args.fields)){}
    ~Handler()override{if(fields_.get<1>())++observed_destructions;}
    void Trace(cppgc::Visitor *v)const override{HintErrorHandler::Trace(v);fields_.Trace(v);}
    void hint_not_recognized(const std::string &,const std::vector<Expr> &)const override{warning();}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{warning();}
    void join_not_found_for_join_hint(const HintInfo &)const override{warning();}
    void join_hint_not_supported(const HintInfo &,const std::string &)const override{warning();}
    void hint_overridden(const HintInfo &)const override{warning();}
private:mutable PlanningFields<size_t,bool>fields_;
};
class Owner final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Owner>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,OptimizerSettings settings={}){return {prepare_base(access,catalog,std::move(settings)),{}};}
public:
    Owner(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    using Optimizer::finish_analysis_batch;
private:PlanningFields<>fields_;
};
class FinishBatch final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const Optimizer::FinishAnalysis>>fields;};friend struct NodeFactory<FinishBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Optimizer::FinishAnalysis> rule){return {{access.member(rule)}};}
public:
    FinishBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "FinishAnalysisPipelineFixture";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"Finish Analysis",fixed_point(1),{access.local(fields_.get<0>())}}};}
    RuleExecutorSettings settings()const override{RuleExecutorSettings s;s.testing=true;return s;}
private:PlanningFields<cppgc::Member<const Optimizer::FinishAnalysis>>fields_;
};
FinishAnalysisServices services(const lemo::NativePlanningConnection &connection) {
    FinishAnalysisServices s;
    s.hint_errors = make<Handler>();
    s.map_sort = make<lemo::NativeMapSortBackend>(connection);
    s.current_time = make<lemo::NativeCurrentTimeProvider>(connection);
    s.special_datetime = make<lemo::NativeSpecialDatetimeConverter>(connection);
    s.as_of_join = make<lemo::NativeAsOfJoinBackend>(connection);
    s.inline_tables = make<lemo::NativeInlineTableEvaluator>(connection);
    s.collation_join = make<lemo::NativeCollationJoinBackend>(connection);
    return s;
}
auto project(Expression::Children expressions, Plan child = make<OneRowRelation>()) {
    Project::ProjectList outputs;
    for (auto &e : expressions) outputs.push_back(make<Alias>(e, "v"));
    return make<Project>(std::move(outputs), std::move(child));
}
Expr selected(const Plan &plan, size_t index = 0) {
    const auto p = cast<const Project>(plan);
    check(bool(p), "expected Project");
    const auto alias = cast<const Alias>(p->project_list()[index]);
    check(bool(alias), "expected Alias output");
    return alias->child();
}
PlanningBorrow<const Literal> literal(const Expr &e) {
    const auto value = cast<const Literal>(e);
    check(bool(value), "expected finalized Literal");
    return value;
}
auto wrapped(Plan child) {
    auto function = std::make_shared<SQLFunction>(FunctionIdentifier("identity"), std::nullopt,
        AnnotatedType(child->output().at(0)->data_type()), std::string("value"), std::nullopt, std::nullopt,
        true, std::nullopt, false, std::map<std::string, std::string>{}, std::nullopt, 0);
    return make<SQLFunctionNode>(function, make<SubqueryAlias>("held_alias", std::move(child)));
}
void nested_context(const Optimizer::FinishAnalysis &rule) {
    auto inner = make<ScalarSubquery>(wrapped(project({make<CurrentUser>()})));
    auto middle = project({inner});
    auto outer_attr = make<AttributeReference>("outer", d::LogicalType::INTEGER, false);
    auto outer = make<OuterReference>(outer_attr);
    auto hint = std::make_shared<HintInfo>(); hint->strategy = BROADCAST;
    auto scalar = make<ScalarSubquery>(wrapped(middle), Expression::Children{outer}, ExprId::new_expr_id(), Expression::Children{}, hint);
    check(scalar->hint() && scalar->hint() != hint && *scalar->hint() == *hint,"scalar owns the complete native hint value independently of caller control block");
    auto host = project({scalar, make<CurrentCatalog>()}, make<LocalRelation>(LogicalPlan::Attributes{outer_attr}));
    const auto before = host->output();
    CurrentUserContext::Scope scope(std::string("pg_alice"));
    const auto result = rule.apply(host);
    const auto done = cast<const ScalarSubquery>(selected(result));
    check(done && done->expr_id() == scalar->expr_id() && done->hint() && *done->hint() == *hint && scalar->hint() && *done->hint() == *scalar->hint() && done->outer_attrs().size() == 1 && done->outer_attrs()[0] == outer,
        "outer scalar identity, hint and correlation fields retained");
    auto nested = cast<const ScalarSubquery>(selected(done->plan()));
    check(nested && nested->expr_id() == inner->expr_id(), "held nested scalar identity retained");
    check(literal(selected(nested->plan()))->value().GetValue<std::string>() == "pg_alice", "recursive FinishAnalysis consumes trusted PG user inside held plans");
    check(literal(selected(result, 1))->value().GetValue<std::string>() == "spark_catalog", "current catalog supplied by owning Optimizer");
    check(result->output().at(0)->expr_id() == before.at(0)->expr_id() && result->output().at(1)->expr_id() == before.at(1)->expr_id(), "outer output identity retained");
    check(scalar->plan() != done->plan() && inner->plan() != nested->plan() && selected(host) == scalar, "held rewrites leave original immutable plans intact");
}
void introduced_subquery(const Optimizer::FinishAnalysis &rule) {
    auto hint = std::make_shared<HintInfo>(); hint->strategy = SHUFFLE_MERGE;
    auto exists = make<Exists>(wrapped(project({make<CurrentCatalog>()})), Expression::Children{}, ExprId::new_expr_id(), Expression::Children{}, hint);
    check(exists->hint() && exists->hint() != hint && *exists->hint() == *hint,"Exists owns the complete native hint value independently of caller control block");
    const auto result = rule.apply(project({exists}));
    const auto test = cast<const IsNotNull>(selected(result));
    check(bool(test), "source RewriteNonCorrelatedExists lowering used");
    const auto scalar = cast<const ScalarSubquery>(test->child());
    check(scalar && scalar->expr_id() == exists->expr_id() && scalar->hint() && *scalar->hint() == *hint && exists->hint() && *scalar->hint() == *exists->hint(), "introduced scalar retains Exists identity/hint");
    check(!scalar->plan()->exists([](const Plan &p) { return dynamic_cast<const SubqueryAlias *>(p.operator->()) || dynamic_cast<const SQLFunctionNode *>(p.operator->()); }),
        "newly introduced scalar plan receives finish cleanup");
    bool catalog_literal = false;
    scalar->plan()->foreach([&](const Plan &p) {
        for (const auto &e : p->expressions()) e->foreach([&](const Expr &part) {
            const auto value = cast<const Literal>(part);
            if (value && value->data_type() == d::LogicalType::VARCHAR && value->value().GetValue<std::string>() == "spark_catalog") catalog_literal = true;
        });
    });
    check(catalog_literal, "newly introduced scalar receives current-context replacement");
}
void time_and_inline(const Optimizer::FinishAnalysis &rule, const FinishAnalysisServices &s) {
    auto nested = make<ScalarSubquery>(wrapped(project({make<CurrentTimestamp>()})));
    auto result = rule.apply(project({make<CurrentTimestamp>(), nested}));
    const auto top = literal(selected(result))->value();
    const auto subquery = cast<const ScalarSubquery>(selected(result, 1));
    check(subquery && d::Value::NotDistinctFrom(top, literal(selected(subquery->plan()))->value()), "same current timestamp snapshot reaches held plans");
    auto output = make<AttributeReference>("t", d::LogicalType::TIMESTAMP_TZ, false);
    auto table = make<ResolvedInlineTable>(ResolvedInlineTable::Rows{{make<CurrentTimestamp>()}, {make<CurrentTimestamp>()}}, LogicalPlan::Attributes{output});
    auto host = project({make<CurrentTimestamp>()}, table);
    auto finalized = cast<const Project>(rule.apply(host));
    auto local = cast<const LocalRelation>(finalized->child());
    check(local && local->output().at(0) == output && local->data() && local->data()->row_count() == 2, "ComputeCurrentTime precedes real native EvalInlineTables");
    auto snapshot = literal(selected(finalized));
    auto expected = make<ResolvedInlineTable>(ResolvedInlineTable::Rows{{snapshot}, {snapshot}}, LogicalPlan::Attributes{output});
    check(local->data()->equals(*s.inline_tables->evaluate(*expected)), "native inline payload rows agree with owning finish timestamp snapshot");
}
void map_and_guards(PlanningBorrow<const CatalogManager> manager, const Owner &owner, const FinishAnalysisServices &s, const Optimizer::FinishAnalysis &rule) {
    auto key = make<AttributeReference>("m", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER));
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = make<RepartitionByExpression>(Expression::Children{key}, input, 7);
    check(rule.apply(aggregate) == aggregate && rule.apply(repartition) == repartition, "full fold preserves native ordered MAP grouping/repartition without added projection or gather");
    check(rule.apply(input) == input, "ordinary finalized leaf identity retained");
    rejects<std::invalid_argument>([&] { rule.apply({}); }, "null plan rejected");
    const std::vector<std::function<void(FinishAnalysisServices &)>> omissions{
        [](auto &x) { x.hint_errors={}; }, [](auto &x) { x.map_sort={}; }, [](auto &x) { x.current_time={}; },
        [](auto &x) { x.special_datetime={}; }, [](auto &x) { x.as_of_join={}; }, [](auto &x) { x.inline_tables={}; }, [](auto &x) { x.collation_join={}; }};
    for (const auto &omit : omissions) {
        auto incomplete = s; omit(incomplete);
        rejects<std::invalid_argument>([&] { make<Optimizer::FinishAnalysis>(PlanningBorrow<const CatalogManager>{},incomplete); }, "missing services retain precedence over missing catalog");
        rejects<std::invalid_argument>([&] { make<Optimizer::FinishAnalysis>(manager,incomplete); }, "incomplete semantic services cannot install reduced FinishAnalysis");
    }
    rejects<UnsupportedOptimizerPath>([&] { make<Optimizer::FinishAnalysis>(PlanningBorrow<const CatalogManager>{},s); }, "missing owner catalog rejected");
    rejects<UnsupportedOptimizerPath>([&] { owner.default_batches(); }, "complete default Optimizer remains explicitly unavailable");
}
void handler_ownership(lemo::execution::PlanningHeapHost &heap,const lemo::NativePlanningConnection &connection){
    const auto destroyed=observed_destructions.load(),warnings=observed_warnings.load();
    auto root=heap.export_root([&](PlanningOwnerAccess &){
        auto manager=make<CatalogManager>(make<Plugin>(),make<Session>(),make<CatalogManagerSettings>());
        auto s=services(connection);s.hint_errors=make<Handler>(true);
        return make<Optimizer::FinishAnalysis>(manager,s);
    });
    heap.collect();
    check(observed_destructions==destroyed,"FinishAnalysis child rule retains its hint handler across collection");
    heap.invoke([&](PlanningOwnerAccess &access){
        auto rule=access.borrow(root);auto input=project({make<Literal>(d::Value::INTEGER(1))});
        rule->apply(make<ResolvedHint>(input,HintInfo{BROADCAST}));
    });
    check(observed_warnings>warnings,"real hint cleanup uses live diagnostic collaborator");
    root={};heap.collect();
    check(observed_destructions==destroyed+1,"hint collaborator is released with the final owning rule graph");
}
void on_demand_batch_guards(const lemo::NativePlanningConnection &connection) {
    auto manager = make<CatalogManager>(make<Plugin>(), make<Session>(), make<CatalogManagerSettings>());
    auto unconfigured = make<Owner>(manager);
    rejects<UnsupportedOptimizerPath>([&] { unconfigured->finish_analysis_batch(); },
        "missing service context refuses actual Finish Analysis batch assembly");
    const auto complete = services(connection);
    const std::vector<std::function<void(FinishAnalysisServices &)>> omissions{
        [](auto &x) { x.hint_errors={}; }, [](auto &x) { x.map_sort={}; }, [](auto &x) { x.current_time={}; },
        [](auto &x) { x.special_datetime={}; }, [](auto &x) { x.as_of_join={}; },
        [](auto &x) { x.inline_tables={}; }, [](auto &x) { x.collation_join={}; }};
    for (const auto &omit : omissions) {
        OptimizerServices::Arguments args;
        args.finish_analysis = complete;
        omit(args.finish_analysis);
        OptimizerSettings settings;
        settings.services = make<OptimizerServices>(std::move(args));
        auto owner = make<Owner>(manager, std::move(settings));
        rejects<std::invalid_argument>([&] { owner->finish_analysis_batch(); },
            "on-demand batch cannot publish an incomplete semantic rule group");
    }
}
void on_demand_batch_ownership(lemo::execution::PlanningHeapHost &heap,
    const lemo::NativePlanningConnection &connection) {
    const auto destroyed = observed_destructions.load(), warnings = observed_warnings.load();
    auto owner_root = heap.export_root([&](PlanningOwnerAccess &) {
        auto manager = make<CatalogManager>(make<Plugin>(), make<Session>(), make<CatalogManagerSettings>());
        OptimizerServices::Arguments args;
        args.finish_analysis = services(connection);
        args.finish_analysis.hint_errors = make<Handler>(true);
        OptimizerSettings settings;
        settings.services = make<OptimizerServices>(std::move(args));
        return make<Owner>(manager, std::move(settings));
    });
    heap.collect();
    check(observed_destructions == destroyed, "optimizer retains its service context across owner frames");
    auto rule_root = heap.export_root([&](PlanningOwnerAccess &access) {
        const auto batch = access.borrow(owner_root)->finish_analysis_batch();
        check(batch.name == "Finish Analysis" && batch.rules.size() == 1 &&
            batch.strategy.kind == Optimizer::Strategy::Kind::FixedPoint && batch.strategy.max_iterations == 1,
            "on-demand access preserves the actual Finish Analysis batch contract");
        const auto rule = cast<const Optimizer::FinishAnalysis>(batch.rules.at(0));
        check(bool(rule), "on-demand assembly constructs the complete concrete FinishAnalysis rule");
        return rule;
    });
    owner_root = {};
    heap.collect();
    check(observed_destructions == destroyed, "assembled rule retains services after optimizer release");
    heap.invoke([&](PlanningOwnerAccess &access) {
        const auto rule = access.borrow(rule_root);
        nested_context(*rule);
        FinishAnalysisServices oracle;
        oracle.inline_tables = make<lemo::NativeInlineTableEvaluator>(connection);
        time_and_inline(*rule, oracle);
        rule->apply(make<ResolvedHint>(project({make<Literal>(d::Value::INTEGER(1))}), HintInfo{BROADCAST}));
    });
    check(observed_warnings > warnings, "assembled rule uses the retained hint collaborator after collection");
    rule_root = {};
    heap.collect();
    check(observed_destructions == destroyed + 1, "on-demand services are released with their final rule root");
}
void on_demand_connection_ownership(lemo::execution::PlanningHeapHost &heap, d::DuckDB &database) {
    std::weak_ptr<d::Connection> connection_lifetime;
    auto rule_root = heap.export_root([&](PlanningOwnerAccess &) {
        // Only the rule graph may retain this connection after the frame exits.
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        connection_lifetime = connection.get();
        auto manager = make<CatalogManager>(make<Plugin>(), make<Session>(), make<CatalogManagerSettings>());
        OptimizerServices::Arguments args;
        args.finish_analysis = services(connection);
        OptimizerSettings settings;
        settings.services = make<OptimizerServices>(std::move(args));
        auto owner = make<Owner>(manager, std::move(settings));
        const auto batch = owner->finish_analysis_batch();
        const auto rule = cast<const Optimizer::FinishAnalysis>(batch.rules.at(0));
        check(bool(rule), "actual batch publishes the concrete FinishAnalysis rule");
        return rule;
    });
    heap.collect();
    check(!connection_lifetime.expired(), "rule dependencies alone retain the native connection across collection");
    heap.invoke([&](PlanningOwnerAccess &access) {
        const auto rule = access.borrow(rule_root);
        auto output = make<AttributeReference>("n", d::LogicalType::INTEGER, false);
        auto table = make<ResolvedInlineTable>(ResolvedInlineTable::Rows{
            {make<Literal>(d::Value::INTEGER(7))}, {make<Literal>(d::Value::INTEGER(11))}},
            LogicalPlan::Attributes{output});
        const auto result = cast<const Project>(rule->apply(project({make<CurrentTimestamp>()}, table)));
        check(bool(result), "retained rule preserves the Project result");
        const auto timestamp = literal(selected(result));
        check(timestamp->data_type() == d::LogicalType::TIMESTAMP_TZ && !timestamp->value().IsNull(),
            "retained native time provider produces an actual nonnull timestamp");
        const auto local = cast<const LocalRelation>(result->child());
        check(local && local->output().at(0) == output && local->data() && local->data()->row_count() == 2,
            "retained native inline evaluator materializes both rows with the original output identity");
        const auto data = lemo::native_local_relation_data(*local->data());
        std::vector<int32_t> values;
        data->for_each_chunk([&](const d::DataChunk &chunk) {
            for (d::idx_t row = 0; row < chunk.size(); ++row)
                values.push_back(chunk.GetValue(0, row).GetValue<int32_t>());
        });
        check(values == std::vector<int32_t>({7, 11}), "native result rows match the fixed inline input values");
    });
    // Result data and temporary time snapshots may retain the same connection;
    // finish their owner frame before checking the final rule root's release.
    rule_root.reset();
    heap.collect();
    check(connection_lifetime.expired(), "final rule root release also releases its underlying native connection");
}
}

static int run_contract(int scenario) {
    lemo::test::initialize_planner_conf();
    try {
        d::DuckDB database(nullptr);
        auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        lemo::execution::PlanningHeapHost heap;
        if (scenario == 5) {
            handler_ownership(heap, connection);
        } else if (scenario == 7) {
            on_demand_batch_ownership(heap, connection);
        } else {
            heap.invoke([&](PlanningOwnerAccess &) {
                auto manager = make<CatalogManager>(make<Plugin>(), make<Session>(), make<CatalogManagerSettings>());
                auto owner = make<Owner>(manager);
                auto s = services(connection);
                auto rule = make<Optimizer::FinishAnalysis>(manager, s);
                check(rule->rule_name() == "org.apache.spark.sql.catalyst.optimizer.Optimizer$FinishAnalysis",
                    "canonical source rule identity");
                switch (scenario) {
                case 0: nested_context(*rule); break;
                case 1: introduced_subquery(*rule); break;
                case 2: time_and_inline(*rule, s); break;
                case 3: map_and_guards(manager, *owner, s, *rule); break;
                case 6: on_demand_batch_guards(connection); break;
                case 4: {
                    auto wrapper = make<SubqueryAlias>("batch", project({make<Literal>(d::Value::INTEGER(1))}));
                    const auto result = make<FinishBatch>(rule)->execute(wrapper);
                    check(!dynamic_cast<const SubqueryAlias *>(result.operator->()),
                        "actual source FixedPoint(1) batch consumes composed finish rule");
                    break;
                }
                default: throw std::invalid_argument("unknown FinishAnalysis scenario");
                }
            });
        }
        heap.close();
        return 0;
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n'; return 1;
    }
    return 0;
}

TEST(CatalystFinishAnalysisPipeline, OrderedCleanupAndFailureBeforePublication) {
    const int status = run_contract(4);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, NestedContext) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, IntroducedSubquery) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, TimeAndInline) {
    const int status = run_contract(2);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, MapAndGuards) {
    const int status = run_contract(3);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, HandlerOwnershipAcrossCollection) {
    const int status = run_contract(5);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystFinishAnalysisPipeline, OnDemandBatchRejectsMissingServices) {
    const int status = run_contract(6);
    if (!HasFailure()) EXPECT_EQ(status, 0);
}

TEST(CatalystFinishAnalysisPipeline, OnDemandBatchOwnershipAcrossCollection) {
    const int status = run_contract(7);
    if (!HasFailure()) EXPECT_EQ(status, 0);
}

TEST(CatalystFinishAnalysisPipeline, OnDemandRuleOwnsAndReleasesNativeConnection) {
    try {
        lemo::test::initialize_planner_conf();
        d::DuckDB database(nullptr);
        lemo::execution::PlanningHeapHost heap;
        on_demand_connection_ownership(heap, database);
        heap.close();
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what();
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
