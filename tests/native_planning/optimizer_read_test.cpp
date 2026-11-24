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
#include "cspark/native_planning/catalyst_optimizer_settings.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/native_planning/catalyst_optimizer_read.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "../native_query_fixture.hpp"
#include <algorithm>
#include <iostream>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Left, class Right> bool same_output(const std::shared_ptr<Left> &left, const std::shared_ptr<Right> &right) {
    const auto a = left->output(), b = right->output();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (!a[i] || !b[i] || !a[i]->fast_equals(*b[i])) return false;
    return true;
}
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("native optimizer expected refusal was not preserved");
}
void configure_exclusions(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for (const auto *name : {"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization",
            "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"}) {
        if (!excluded.empty()) excluded += ",";
        excluded += std::string("org.apache.spark.sql.catalyst.optimizer.") + name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
}
// Metadata collaborators only. No view/catalog lookup is fabricated by the
// read query, and no testing Analyzer stage or checker replaces the real one.
class Session final : public c::SessionCatalog {
public:
    Session() : SessionCatalog(std::make_shared<c::SimpleFunctionRegistry>()) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override { throw std::logic_error("not used"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override { throw std::logic_error("not used"); }
};
class Plugin final : public c::CatalogPlugin {
public:
    void initialize(std::string, c::CaseInsensitiveStringMap) override { throw std::logic_error("not used"); }
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
struct Fixture {
    std::shared_ptr<d::Connection> connection;
    std::shared_ptr<Session> session = std::make_shared<Session>();
    std::shared_ptr<c::CatalogManager> manager = std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(), session);
    std::shared_ptr<Handler> hints = std::make_shared<Handler>();
    std::shared_ptr<sql::internal::SQLConf> conf;
    std::shared_ptr<sql::ExperimentalMethods> extensions = std::make_shared<sql::ExperimentalMethods>();
    int splits = 0;
    explicit Fixture(d::DuckDB &database) : connection(std::make_shared<d::Connection>(database)), conf(test::initialize_planner_conf()) {
        configure_exclusions(conf);
    }
    c::OptimizerSettings settings() { return make_native_read_optimizer_settings(connection, manager, hints, conf); }
    LP scan() {
        Schema schema{{7,"key",{TypeKind::BigInt},false}, {31,"optional",{TypeKind::Varchar},true},
            {42,"flag",{TypeKind::Boolean},true}};
        TableDefinition fixed({"must_not_open.parquet"}, schema);
        fixed.snapshot = SourceSnapshot{"read-optimizer-fixture", 3, "hdfs://metadata/snapshot-3.json", 42};
        auto query = test::scan_query_fixture("fixed_table", fixed);
        auto provider = make_native_fixed_read_builder(TableCatalog{{"fixed_table", fixed}}, [this](physical::SourcePartitionDomain) {
            ++splits;
            throw std::runtime_error("optimizer must never plan source partitions");
            return std::vector<physical::PhysicalSourcePartition>{};
        });
        auto projected = std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(*connection, query, provider));
        return projected->child();
    }
};
LP project(c::Expression::Ptr expression, const LP &input) {
    return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(std::move(expression), "result")}, input);
}
std::shared_ptr<const c::Window> ranking_window(d::Connection &connection,const LP &input,
        bool partitioned=false,bool raw=false,bool wrong_frame=false) {
    const auto key=input->output().front();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
    const auto order=compiler.bind_order(std::make_shared<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    std::shared_ptr<const c::RankingWindowFunction> function=std::make_shared<c::RowNumber>();
    if(!raw)function=bind_native_ranking_window(connection,function);
    auto frame=std::make_shared<c::SpecifiedWindowFrame>(wrong_frame?c::RangeFrame:c::RowFrame,
        std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
    c::Expression::Children partitions;if(partitioned)partitions.push_back(key);
    auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
    auto expression=std::make_shared<c::WindowExpression>(function,spec);
    return std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(expression,"ranking")},
        partitions,c::SortOrder::Ordering{order},input);
}
void hash_window_profile(Fixture &f) {
    const auto input=f.scan();const auto prototype=ranking_window(*f.connection,input);
    const auto alias=std::dynamic_pointer_cast<const c::Alias>(prototype->window_expressions().front());
    const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
    const auto make=[&](c::Expression::Children partitions,const LP &child) {
        auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,prototype->order_spec(),expression->window_spec()->frame_specification());
        return std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(
            std::make_shared<c::WindowExpression>(expression->window_function(),spec),"hash_rank")},partitions,prototype->order_spec(),child);
    };
    for(bool tuple:{false,true}) {
        c::Expression::Children partitions{input->output()[0]};if(tuple)partitions.push_back(input->output()[1]);
        const auto typed=make(partitions,std::make_shared<c::RepartitionByExpression>(partitions,input,4));
        const auto upper=std::make_shared<c::Project>(c::Project::ProjectList{typed->output().back()},typed);
        validate_native_optimizer_read_plan(*f.connection,upper,c::OptimizerReadPhase::Before);
        e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
        const auto optimized=optimizer.execute(upper);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        check(f.splits==0,"Hash Window optimizer proof discovered source partitions");
        for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
            auto wrong=partitions;wrong[0]=input->output()[1];
            rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
                make(partitions,std::make_shared<c::RepartitionByExpression>(wrong,input,4)),phase);});
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,
                make({std::make_shared<c::Literal>(d::Value::BIGINT(1))},input),phase);});
        }
    }
}
void window_profile(Fixture &f) {
    hash_window_profile(f);
    const auto input=f.scan();
    const auto window=ranking_window(*f.connection,input);
    const auto raw_alias=std::make_shared<c::SubqueryAlias>("window_alias",window);
    validate_native_optimizer_read_plan(*f.connection,raw_alias,c::OptimizerReadPhase::Before);
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    const auto actual=optimizer.execute(raw_alias);
    validate_native_optimizer_read_plan(*f.connection,actual,c::OptimizerReadPhase::After);
    check(bool(std::dynamic_pointer_cast<const c::Window>(actual)) && actual->output().size()==input->output().size()+1 && f.splits==0,
        "real Window optimizer/FinishAnalysis changed the root or discovered source partitions");
    const auto alias=std::dynamic_pointer_cast<const c::Alias>(window->window_expressions().front());
    const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
    const auto group_limit=std::make_shared<c::WindowGroupLimit>(c::Expression::Children{},window->order_spec(),expression->window_function(),2,input);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,group_limit,phase);});
        // After proof consumes the actual FinishAnalysis child; the raw
        // fixture scan still contains its original SubqueryAlias qualifier.
        const auto phase_input=phase==c::OptimizerReadPhase::Before?input:actual->children().at(0);
        validate_native_optimizer_read_plan(*f.connection,ranking_window(*f.connection,phase_input,true),phase);
        if(phase==c::OptimizerReadPhase::After)
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,
                ranking_window(*f.connection,input,true),phase);});
        rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,ranking_window(*f.connection,input,false,false,true),phase);});
        const auto phase_window=phase==c::OptimizerReadPhase::Before?window:
            std::dynamic_pointer_cast<const c::Window>(actual);
        for(const LP &outside:std::vector<LP>{
                std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(c::Rand::from_seed(1),"random")},phase_window),
                std::make_shared<c::Sort>(phase_window->order_spec(),false,phase_window),
                std::make_shared<c::Repartition>(1,true,phase_window),
                c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(2)),phase_window)})
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,outside,phase);});
        const auto hidden=ranking_window(*f.connection,phase_window->child(),true);
        validate_native_optimizer_read_plan(*f.connection,
            std::make_shared<c::Project>(c::Project::ProjectList{hidden->output().back()},hidden),phase);
        const auto foreign=std::make_shared<c::AttributeReference>("foreign",d::LogicalType::BIGINT,false);
        rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
            std::make_shared<c::Project>(c::Project::ProjectList{foreign},phase_window),phase);});
    }
    const auto upper=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(window->output().back(),"kept_ranking")},window);
    const auto filtered=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(window->output()[1]),window);
    const auto chain=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(filtered->output().back(),"renamed_ranking"),
        std::make_shared<c::Alias>(filtered->output()[1],"kept_optional")},filtered);
    const auto qualified=std::make_shared<c::Project>(c::Project::ProjectList{window->output().back()},
        std::make_shared<c::SubqueryAlias>("inner_window",window));
    for(const LP &consumer:std::vector<LP>{upper,filtered,chain,
            std::make_shared<c::SubqueryAlias>("outer_window",qualified)}) {
        validate_native_optimizer_read_plan(*f.connection,consumer,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer.execute(consumer);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        auto body=optimized;size_t consumers=0;
        while(std::dynamic_pointer_cast<const c::Project>(body) || std::dynamic_pointer_cast<const c::Filter>(body)) {
            ++consumers;check(body->children().size()==1,"optimized Window consumer has invalid unary arity");
            body=body->children()[0];
        }
        check(consumers>0 && bool(std::dynamic_pointer_cast<const c::Window>(body)) && f.splits==0,
            "actual Window optimizer removed consumers/Window or discovered fixed partitions");
        rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,
            std::make_shared<c::SubqueryAlias>("leftover",optimized),c::OptimizerReadPhase::After);});
    }
}
void limit_profile(Fixture &f) {
    auto source=f.scan();
    const auto limit=c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(3)),source);
    const auto offset=std::make_shared<c::Offset>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),limit);
    validate_native_optimizer_read_plan(*f.connection,offset,c::OptimizerReadPhase::Before);
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    const auto result=optimizer.execute(offset);
    validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
    const auto expected=source->output(),actual=result->output();
    check(expected.size()==actual.size(),"default Limit optimization changed output width");
    for(size_t i=0;i<actual.size();++i)
        check(actual[i]->expr_id()==expected[i]->expr_id() && actual[i]->data_type().EqualsIncludingCollation(expected[i]->data_type()),
            "default Limit optimization changed its actual source slot identity/type");
    if(f.conf->ansi_enabled()) {
        // Original EliminateOffsets creates a bound Add, then original folding
        // consumes it. Keep that intermediate expression in its bound scope.
        const auto nested=std::make_shared<c::Offset>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),
            std::make_shared<c::Offset>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),source));
        const auto combined=optimizer.execute(nested);
        const auto remaining=std::dynamic_pointer_cast<const c::Offset>(combined);
        check(remaining && c::IntegerLiteral::unapply(*remaining->offset_expr())==std::optional<int32_t>(2),
            "default native EliminateOffsets/ConstantFolding did not retain actual INTEGER offset sum");
    }
    const auto same_limit_output=[](const LP &left,const LP &right) {
        const auto a=left->output(),b=right->output();
        if(a.size()!=b.size())return false;
        for(size_t i=0;i<a.size();++i)
            if(!a[i]->with_qualifier({})->fast_equals(*b[i]->with_qualifier({})))return false;
        return true;
    };
    const auto integer=[](int32_t value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); };
    const auto nested_local=std::make_shared<c::LocalLimit>(integer(3),
        std::make_shared<c::LocalLimit>(integer(7),source));
    const auto nested_global=std::make_shared<c::GlobalLimit>(integer(3),
        std::make_shared<c::GlobalLimit>(integer(7),source));
    const auto nested_complete=c::Limit::apply(integer(3),c::Limit::apply(integer(7),source));
    // Exercise the actual factory/default SparkOptimizer batches: the smaller
    // outer count cannot take the redundant-outer-limit shortcut.
    for(const LP &nested:std::vector<LP>{nested_local,nested_global,nested_complete}) {
        validate_native_optimizer_read_plan(*f.connection,nested,c::OptimizerReadPhase::Before);
        const auto combined=optimizer.execute(nested);
        validate_native_optimizer_read_plan(*f.connection,combined,c::OptimizerReadPhase::After);
        check(same_limit_output(combined,nested),"default nested Limit changed output identity/type");
        size_t limits=0;
        combined->foreach([&](const LP &node) {
            c::Expression::Ptr count;
            if(auto local=std::dynamic_pointer_cast<const c::LocalLimit>(node))count=local->limit_expr();
            if(auto global=std::dynamic_pointer_cast<const c::GlobalLimit>(node))count=global->limit_expr();
            if(count) {
                ++limits;
                check(c::IntegerLiteral::unapply(*count)==std::optional<int32_t>(3),
                    "native Least/default folding must retain exact minimum INTEGER count");
            }
        });
        check(limits>0 && limits<=2,"default nested Limit must retain a legal bounded plan");
    }
    // Optional exclusion preserves a legal plan. LimitPushDown may independently
    // simplify limits, so do not require the redundant original tree to remain.
    const auto prior=f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior+
        ",org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
    const auto conservative=optimizer.execute(nested_complete);
    validate_native_optimizer_read_plan(*f.connection,conservative,c::OptimizerReadPhase::After);
    check(same_limit_output(conservative,nested_complete),"EliminateLimits exclusion changed legal output");
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior);
    // The installed service is the real native binder, not a nominal callback:
    // the bound descriptor must retain operands, INTEGER type and binding proof.
    const auto settings=f.settings();
    const auto description=std::make_shared<c::Least>(c::Expression::Children{integer(7),integer(3)});
    check(bool(settings.services->bind_least),"default native optimizer did not install Least service");
    auto missing_settings=settings;
    auto missing_services=std::make_shared<c::OptimizerServices>(*settings.services);
    missing_services->bind_least={}; missing_settings.services=missing_services;
    e::SparkOptimizer missing_binder(f.manager,f.session,f.extensions,missing_settings);
    rejects<c::UnsupportedOptimizerPath>([&]{missing_binder.execute(nested_local);});
    const auto bound=settings.services->bind_least(description);
    check(bound && bound->binding_matches_input() && bound->children()==description->children() &&
        bound->data_type()==d::LogicalType::INTEGER,"factory Least service lost native operand/type proof");
    const auto folded=settings.services->constant_evaluator(bound);
    check(folded.value() && folded.value()->type()==d::LogicalType::INTEGER &&
        folded.value()->GetValue<int32_t>()==3,"factory Least service must execute actual native minimum");
    check(f.splits==0,"Limit capability proof or default optimization requested source partitions");
}
// A metadata-only foreign function exercises capability refusal; it is never
// admitted to the read plan or represented as a native executable function.
class ForeignEmptyAggregate final : public c::AggregateFunction {
public:
    const Children &children() const override { static const Children empty; return empty; }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BIGINT; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state",d::LogicalType::BLOB}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "ForeignEmptyAggregateFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<ForeignEmptyAggregate>(); }
};
void mixed_aggregate_filter_profile(Fixture &f) {
    const auto input=f.scan();
    const auto count=bind_native_count(*f.connection,input->output()[0]);
    // MAX is order-independent in the native definition; floating SUM is not.
    const auto maximum=bind_native_max(*f.connection,input->output()[0]);
    check(!maximum->order_dependent(),"mixed FALSE MAX requires actual order-independent native definition");
    const auto floating_sum=bind_native_sum(*f.connection,std::make_shared<c::Literal>(d::Value::DOUBLE(1.0)));
    check(floating_sum->order_dependent(),"floating SUM must retain its native order-dependent qualification");
    const auto rejected_sum=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{},
        c::Aggregate::AggregateList{std::make_shared<c::Alias>(floating_sum->to_aggregate_expression(false,c::Literal::false_literal()),"unqualified_sum")},input);
    rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,rejected_sum,c::OptimizerReadPhase::Before);});
    const auto ordinary=bind_native_count_star(*f.connection)->to_aggregate_expression();
    const auto false_count=count->to_aggregate_expression(false,c::Literal::false_literal());
    const auto false_max=maximum->to_aggregate_expression(false,c::Literal::false_literal());
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    for(const bool grouped:{false,true}) {
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList results;
        if(grouped) { groups.push_back(input->output()[0]); results.push_back(input->output()[0]); }
        results.push_back(std::make_shared<c::Alias>(false_count,"false_count"));
        results.push_back(std::make_shared<c::Alias>(false_max,"false_max"));
        results.push_back(std::make_shared<c::Alias>(ordinary,"ordinary_count"));
        const auto plan=std::make_shared<c::Aggregate>(groups,results,input);
        validate_native_optimizer_read_plan(*f.connection,plan,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer.execute(plan);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        const auto actual=std::dynamic_pointer_cast<const c::Aggregate>(optimized);
        check(actual && actual->aggregate_expressions().size()==results.size(),"mixed aggregate default optimizer changed result arity");
        const auto count_alias=std::dynamic_pointer_cast<const c::Alias>(actual->aggregate_expressions()[grouped?1:0]);
        const auto max_alias=std::dynamic_pointer_cast<const c::Alias>(actual->aggregate_expressions()[grouped?2:1]);
        const auto count_literal=count_alias?std::dynamic_pointer_cast<const c::Literal>(count_alias->child()):nullptr;
        const auto max_literal=max_alias?std::dynamic_pointer_cast<const c::Literal>(max_alias->child()):nullptr;
        check(count_literal && count_literal->value().type()==d::LogicalType::BIGINT && !count_literal->value().IsNull() &&
            count_literal->value().GetValue<int64_t>()==0,"default FALSE COUNT must use native typed empty result");
        check(max_literal && max_literal->value().type()==d::LogicalType::BIGINT && max_literal->value().IsNull(),
            "default FALSE MAX must retain native typed NULL empty result");
        check(c::AggregateExpression::contains_aggregate(*actual->aggregate_expressions().back()),
            "mixed default rewrite must retain an actual aggregate phase");
        for(size_t i=0;i<results.size();++i)
            check(actual->aggregate_expressions()[i]->expr_id()==results[i]->expr_id() &&
                actual->aggregate_expressions()[i]->data_type()==results[i]->data_type(),
                "mixed aggregate rewrite changed public Alias/Attribute identity or type");
        auto missing_settings=f.settings();
        auto missing_services=std::make_shared<c::OptimizerServices>(*missing_settings.services);
        missing_services->empty_aggregate={}; missing_settings.services=missing_services;
        e::SparkOptimizer missing(f.manager,f.session,f.extensions,missing_settings);
        rejects<c::UnsupportedOptimizerPath>([&]{missing.execute(plan);});
        const auto prior=f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior+
            ",org.apache.spark.sql.catalyst.optimizer.EliminateAggregateFilter");
        validate_native_optimizer_read_plan(*f.connection,optimizer.execute(plan),c::OptimizerReadPhase::After);
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior);
    }
    // Removing the last function needs a separate group-only lowering contract.
    // Do not widen the current mandatory After proof while installing a service.
    for(const c::Aggregate::AggregateList &results:std::vector<c::Aggregate::AggregateList>{
            {std::make_shared<c::Alias>(false_count,"only_false")},
            {std::make_shared<c::Alias>(false_count,"false_count"),std::make_shared<c::Alias>(false_max,"false_max")}}) {
        const auto plan=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{},results,input);
        validate_native_optimizer_read_plan(*f.connection,plan,c::OptimizerReadPhase::Before);
        rejects<c::UnsupportedOptimizerPath>([&]{optimizer.execute(plan);});
    }
    const auto settings=f.settings();
    check(bool(settings.services->empty_aggregate),"default native optimizer lacks empty aggregate service");
    rejects<c::UnsupportedOptimizerPath>([&]{settings.services->empty_aggregate(ForeignEmptyAggregate());});
    auto stale=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(count->with_new_children({input->output()[1]}));
    rejects<std::invalid_argument>([&]{settings.services->empty_aggregate(*stale);});
    check(f.splits==0,"aggregate empty result/default optimization must not split fixed input");
}
void coalesce_profile(Fixture &f) {
    const auto input = f.scan();
    e::SparkOptimizer optimizer(f.manager, f.session, f.extensions, f.settings());
    for (int32_t count : {1, 2, 7}) {
        const auto plan = std::make_shared<c::Repartition>(count, false, input);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto result = optimizer.execute(plan);
        const auto actual = std::dynamic_pointer_cast<const c::Repartition>(result);
        check(actual && !actual->shuffle() && actual->num_partitions() == count,
            "default Optimizer must retain narrow Coalesce count");
        // FinishAnalysis removes the raw SubqueryAlias qualifier. Preserve
        // every other actual attribute field, including identity and metadata.
        const auto before = input->output(), after = actual->output();
        check(before.size() == after.size(), "default Coalesce optimization changed output width");
        for (size_t i = 0; i < before.size(); ++i)
            check(before[i]->with_qualifier({})->fast_equals(*after[i]->with_qualifier({})),
                "default Coalesce optimization changed actual output beyond alias qualification");
        validate_native_optimizer_read_plan(*f.connection, result, c::OptimizerReadPhase::After);
        const auto upper = std::make_shared<c::Project>(c::Project::ProjectList{plan->output()[0]}, plan);
        validate_native_optimizer_read_plan(*f.connection, upper, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer.execute(upper), c::OptimizerReadPhase::After);
        const auto filtered = std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(plan->output()[1]), plan);
        const auto chain = std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(std::make_shared<c::IsNull>(filtered->output()[1]), "computed"),
            std::make_shared<c::Alias>(filtered->output()[0], "key")}, filtered);
        validate_native_optimizer_read_plan(*f.connection, chain, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer.execute(chain), c::OptimizerReadPhase::After);
        for (const auto &outside : std::vector<LP>{
                std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(c::Rand::from_seed(1), "random")}, plan),
                c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(1)), plan),
                std::make_shared<c::Repartition>(1, false, plan)})
            for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
                rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, outside, phase); });
    }
    const auto random = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Rand::from_seed(0), "random")}, input);
    const auto limit = c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(2)), input);
    for (const auto &outside : std::vector<LP>{random, limit, std::make_shared<c::OneRowRelation>(),
            std::make_shared<c::Repartition>(1, true, input)})
        for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
            rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection,
                std::make_shared<c::Repartition>(2, false, outside), phase); });
    check(f.splits == 0, "Coalesce qualification must not discover or split actual sources");
}
void union_profile(Fixture &f) {
    const auto first=f.scan(),second=f.scan();
    const auto input=std::make_shared<c::Union>(c::LogicalPlan::Children{first,second,first});
    validate_native_optimizer_read_plan(*f.connection,input,c::OptimizerReadPhase::Before);
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    const auto result=optimizer.execute(input);
    const auto actual=std::dynamic_pointer_cast<const c::Union>(result);
    check(actual && actual->children().size()==3,"default Union ALL optimization removed a repeated branch occurrence");
    validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
    check(actual->output()[0]->expr_id()==input->output()[0]->expr_id() && f.splits==0,
        "Union optimization changed first output identity or discovered partitions");
    for(const auto &outside:std::vector<LP>{
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,second},true,false),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,second},true,true),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first}),
            std::make_shared<c::Union>(c::LogicalPlan::Children{first,std::make_shared<c::OneRowRelation>()})})
        for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After})
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,outside,phase);});
    const auto random=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Rand::from_seed(0),"random")},first);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        try { validate_native_optimizer_read_plan(*f.connection,std::make_shared<c::Union>(c::LogicalPlan::Children{random,random}),phase);
            throw std::runtime_error("nondeterministic Union branch was admitted"); }
        catch(const c::UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find("deterministic")!=std::string::npos,
                "Union must refuse Task-context-dependent P/F before expression lowering");
        }
    }
    const auto aliases=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(input->output()[1],"duplicate"),
        std::make_shared<c::Alias>(input->output()[0],"duplicate")},input);
    const auto filtered=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(input->output()[1]),input);
    const auto chain=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(std::make_shared<c::IsNull>(filtered->output()[1]),"computed"),
        std::make_shared<c::Alias>(filtered->output()[0],"key")},filtered);
    for(const LP &consumer:std::vector<LP>{aliases,filtered,chain}) {
        validate_native_optimizer_read_plan(*f.connection,consumer,c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection,optimizer.execute(consumer),c::OptimizerReadPhase::After);
    }
    // Before already accepts qualifier-only SubqueryAlias. The real
    // FinishAnalysis must remove it before the After proof is evaluated.
    const auto raw_alias=std::make_shared<c::SubqueryAlias>("union_input",input);
    const auto alias_filter=std::make_shared<c::Filter>(
        std::make_shared<c::IsNotNull>(raw_alias->output()[1]),raw_alias);
    const auto alias_consumer=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(std::make_shared<c::IsNull>(alias_filter->output()[1]),"computed"),
        std::make_shared<c::Alias>(alias_filter->output()[0],"key")},alias_filter);
    for(const LP &raw:std::vector<LP>{raw_alias,alias_consumer}) {
        validate_native_optimizer_read_plan(*f.connection,raw,c::OptimizerReadPhase::Before);
        const auto prepared=optimizer.execute(raw);
        check(!prepared->exists([](const LP &node){return bool(std::dynamic_pointer_cast<const c::SubqueryAlias>(node));}),
            "real FinishAnalysis did not remove the raw Union alias wrapper");
        validate_native_optimizer_read_plan(*f.connection,prepared,c::OptimizerReadPhase::After);
    }
    const auto upper_random=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::Rand::from_seed(1),"random")},input);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        try { validate_native_optimizer_read_plan(*f.connection,upper_random,phase);
            throw std::runtime_error("nondeterministic Union consumer was admitted"); }
        catch(const c::UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find("deterministic Project/Filter consumers")!=std::string::npos,
                "Union must refuse its actual nondeterministic root chain before expression lowering");
        }
        for(const LP &outside:std::vector<LP>{
                c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(1)),input),
                std::make_shared<c::Repartition>(1,false,input),
                std::make_shared<c::Union>(c::LogicalPlan::Children{input,first})})
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,outside,phase);});
    }
    check(f.splits==0,"Union consumer qualification or optimization discovered source partitions");
    const auto narrow=std::make_shared<c::Project>(c::Project::ProjectList{second->output()[0]},second);
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
        std::make_shared<c::Union>(c::LogicalPlan::Children{first,narrow}),c::OptimizerReadPhase::Before);});
}
void original_default_chain(Fixture &f) {
    auto settings = f.settings();
    e::SparkOptimizer optimizer(f.manager, f.session, f.extensions, settings);
    const auto batches = optimizer.default_batches();
    std::vector<std::string> actual;
    for (const auto &batch : batches) { check(!batch.rules.empty(), "no executable identity/empty group"); actual.push_back(batch.name); }
    const std::vector<std::string> expected{
        "Finish Analysis", "Rewrite With expression", "Eliminate Distinct", "Inline CTE", "Union", "LocalRelation early",
        "Pullup Correlated Expressions", "Subquery", "Replace Operators", "Aggregate",
        "Operator Optimization before Inferring Filters", "Infer Filters", "Operator Optimization after Inferring Filters",
        "Push extra predicate through join", "Clean Up Temporary CTE Info", "Early Filter and Projection Push-Down",
        "Update CTE Relation Stats", "Join Reorder", "Eliminate Sorts", "Distinct Aggregate Rewrite", "LocalRelation",
        "Optimize One Row Plan", "Check Cartesian Products", "RewriteSubquery", "NormalizeFloatingNumbers",
        "ReplaceUpdateFieldsExpression", "MergeScalarSubqueries", "Pushdown Filters from PartitionPruning",
        "Cleanup filters that cannot be pushed down", "Extract Python UDFs", "Infer window group limit", "Replace CTE with Repartition"};
    check(actual == expected, "original nonempty default groups retain complete source order");
    const auto scan_batch = std::find(actual.begin(), actual.end(), "Early Filter and Projection Push-Down") - actual.begin();
    check(batches[scan_batch].strategy.kind == e::SparkOptimizer::Strategy::Kind::Once &&
        batches[scan_batch].rules.size() == 1 && batches[scan_batch].rules[0]->rule_name() ==
        "org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown", "real Scan rule remains in original Once position");
    check(batches[10].strategy.kind == e::SparkOptimizer::Strategy::Kind::FixedPoint &&
        batches[10].rules == batches[12].rules, "two original Operator fixed-point rounds share concrete rules");
    auto source = f.scan();
    auto key = source->output()[0];
    auto bound = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(source->output())).bind_comparison(
        std::make_shared<c::GreaterThan>(key, std::make_shared<c::Literal>(d::Value::BIGINT(2))));
    auto filtered = std::make_shared<c::Filter>(bound, source);
    auto input = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(filtered->output()[1], "same"),
        std::make_shared<c::Alias>(filtered->output()[1], "same"), filtered->output()[0]}, filtered);
    const auto optimized = optimizer.execute(input);
    check(!optimized->exists([](const LP &node) { return bool(std::dynamic_pointer_cast<const c::DataSourceV2Relation>(node)) ||
        bool(std::dynamic_pointer_cast<const c::SubqueryAlias>(node)); }), "real FinishAnalysis and V2 scan preparation consumed raw inputs");
    check(optimized->exists([](const LP &node) { return bool(std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(node)); }),
        "default chain actually produced permanent ScanRelation");
    check(optimized->output().size() == 3 && optimized->output()[0]->expr_id() == input->output()[0]->expr_id() &&
        optimized->output()[1]->expr_id() == input->output()[1]->expr_id(), "duplicate alias names retain distinct ExprIds and original output order");
    check(f.splits == 0, "optimizer performed no partition planning or source reading");
    // Re-optimization is legal on the real closure and does not create builders
    // for already prepared scans or invent a new logical stage.
    validate_native_optimizer_read_plan(*f.connection, optimizer.execute(optimized), c::OptimizerReadPhase::After);
    for (const auto &condition : {c::Literal::true_literal(), c::Literal::false_literal(),
            std::make_shared<const c::Literal>(d::Value(d::LogicalType::BOOLEAN))}) {
        auto value = optimizer.execute(std::make_shared<c::Filter>(condition, f.scan()));
        if (condition == c::Literal::true_literal())
            check(std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(value) != nullptr, "true Filter removed by actual optimizer");
        else check(std::dynamic_pointer_cast<const c::LocalRelation>(value) != nullptr, "false/NULL Filter becomes legal empty LocalRelation");
    }
    auto literal = std::make_shared<c::Literal>(d::Value::BIGINT(7));
    validate_native_optimizer_read_plan(*f.connection, optimizer.execute(project(literal, std::make_shared<c::OneRowRelation>())),
        c::OptimizerReadPhase::After);
}
void count_one_shuffle_profile(Fixture &f) {
    const auto source = f.scan();
    const auto projected = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(source->output()[1], "same"),
        std::make_shared<c::Alias>(source->output()[1], "same"), source->output()[0]}, source);
    const auto input = std::make_shared<c::Repartition>(1, true,
        std::make_shared<c::Repartition>(1, true, projected));
    validate_native_optimizer_read_plan(*f.connection, input, c::OptimizerReadPhase::Before);
    e::SparkOptimizer optimizer(f.manager, f.session, f.extensions, f.settings());
    const auto optimized = optimizer.execute(input);
    const auto repartition = std::dynamic_pointer_cast<const c::Repartition>(optimized);
    check(repartition && repartition->num_partitions() == 1 && repartition->shuffle() &&
        !std::dynamic_pointer_cast<const c::Repartition>(repartition->child()),
        "original default CollapseRepartition must retain only the outer count-one Shuffle");
    check(same_output(optimized, input), "default optimization preserves original child Schema/ExprIds");
    validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
    e::SparkPlannerSettings settings;
    settings.join_selection.join_selection.num_shuffle_partitions = 2;
    e::SparkPlannerBackend backend; backend.hint_error_handler = f.hints;
    const auto planner = std::make_shared<e::SparkPlanner>(settings, backend, f.extensions);
    const auto physical = planner->plan(optimized).next();
    const auto exchange = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(physical);
    check(exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::REPARTITION_BY_NUM &&
        std::dynamic_pointer_cast<const c::SinglePartition>(exchange->output_partitioning()) &&
        same_output(exchange, optimized),
        "original seven-strategy Planner must produce a genuine SinglePartition ShuffleExchange");
    for (const auto &child : std::vector<LP>{source, repartition->child()}) {
        for (const auto &outside : std::vector<LP>{std::make_shared<c::Repartition>(2, true, child),
                std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{}, child, 1)}) {
            for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
                rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, outside, phase); });
            rejects<c::UnsupportedOptimizerPath>([&] { optimizer.execute(outside); });
        }
    }
    const auto fields = projected->output();
    const auto hash_input = std::make_shared<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{fields[2], fields[0], fields[2]}, projected, 4);
    const auto hash_optimized = optimizer.execute(hash_input);
    validate_native_optimizer_read_plan(*f.connection, hash_optimized, c::OptimizerReadPhase::After);
    const auto hash_physical = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(planner->plan(hash_optimized).next());
    const auto hash_partitioning = hash_physical ? std::dynamic_pointer_cast<const c::HashPartitioning>(hash_physical->output_partitioning()) : nullptr;
    check(hash_partitioning && hash_partitioning->num_partitions() == 4 && hash_partitioning->expressions().size() == 3 &&
        hash_partitioning->expressions()[0]->semantic_equals(*fields[2]) &&
        hash_partitioning->expressions()[1]->semantic_equals(*fields[0]) &&
        hash_partitioning->expressions()[2]->semantic_equals(*fields[2]) && same_output(hash_physical, hash_optimized),
        "default Optimizer/Planner lost Hash key order, duplicate occurrence, count or child output");
    for (const auto &outside : std::vector<LP>{
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{fields[0]}, projected, std::nullopt),
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{fields[0]}, projected, 4097),
            std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{c::Literal::true_literal()}, projected, 4)})
        for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
            rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, outside, phase); });
    check(f.splits == 0, "profile/optimizer/Planner must not invoke partition planning or source reading");
}
void inner_join_profile(Fixture &f) {
    const auto left=f.scan(), right=f.scan();
    auto visible=left->output();const auto fields=right->output();visible.insert(visible.end(),fields.begin(),fields.end());
    const auto equality=CatalystExpressionCompiler(*f.connection,c::AttributeSeq(visible)).bind_equality(
        std::make_shared<c::EqualTo>(left->output()[0],right->output()[0]));
    const auto inner=std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>(),equality,
        c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});
    validate_native_optimizer_read_plan(*f.connection,inner,c::OptimizerReadPhase::Before);
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    const auto optimized=optimizer.execute(inner);
    validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
    const auto before=inner->output(), after=optimized->output();
    check(before.size()==after.size(),"Inner Join output width changed");
    // FinishAnalysis removes SubqueryAlias qualifiers, as in the original
    // Spark rule. Output identity/type/metadata and occurrence remain exact.
    for(size_t i=0;i<before.size();++i)
        check(before[i]->with_qualifier({})->fast_equals(*after[i]->with_qualifier({})),
            "Inner Join output identity/type/metadata changed beyond alias qualification");
    check(optimized->exists([](const LP &node) {
        const auto join=std::dynamic_pointer_cast<const c::Join>(node);
        return join && bool(std::dynamic_pointer_cast<const c::Inner>(join->join_type())) && !join->hint().is_empty();
    }),"default Optimizer lost ordinary Inner Join output or permanent strategy hint");
    const auto outer=std::make_shared<c::Join>(left,right,std::make_shared<c::LeftOuter>(),equality);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After})
        rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,outer,phase);});
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
        std::make_shared<c::Join>(left,left,std::make_shared<c::Inner>(),equality),c::OptimizerReadPhase::Before);});
    check(f.splits==0,"Inner Join optimizer qualification read or split source data");
}
void sort_profile(Fixture &f) {
    const auto source=f.scan();CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(source->output()));
    const auto order=compiler.bind_order(std::make_shared<c::SortOrder>(source->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,f.settings());
    for(const bool global:{false,true}) {
        const auto input=std::make_shared<c::Sort>(c::SortOrder::Ordering{order},global,source);
        validate_native_optimizer_read_plan(*f.connection,input,c::OptimizerReadPhase::Before);
        const auto output=optimizer.execute(input);
        validate_native_optimizer_read_plan(*f.connection,output,c::OptimizerReadPhase::After);
        const auto sorted=std::dynamic_pointer_cast<const c::Sort>(output);
        check(sorted && sorted->global()==global && sorted->order().size()==1 &&
            sorted->order()[0]->direction()==order->direction() && sorted->order()[0]->null_ordering()==order->null_ordering(),
            "default Optimizer lost actual Sort scope/direction/NULL semantics");
    }
    check(f.splits==0,"Sort optimizer read or split source data");
}
class Escape final : public c::Rule<c::LogicalPlan> {
public:
    Escape() : Rule("NativeOptimizerOutsideReadProbe") {}
    Ptr apply(const Ptr &plan) const override {
        if (std::dynamic_pointer_cast<const c::Distinct>(plan)) return plan;
        return std::make_shared<c::Distinct>(plan);
    }
};
void closure_and_guards(Fixture &f) {
    auto source = f.scan();
    auto flag = source->output()[2];
    auto equality = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(source->output())).bind_equality(
        std::make_shared<c::EqualNullSafe>(flag, c::Literal::false_literal()));
    auto expression = std::make_shared<c::If>(std::make_shared<c::Not>(flag), equality, c::Literal::true_literal());
    auto plan = project(expression, source);
    validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
    auto settings = f.settings();
    // Capability proof must remain active with every optional rule/test check disabled.
    settings.rule_executor.testing = false;
    settings.rule_executor.full_validation = false;
    settings.rule_executor.lightweight_validation = false;
    settings.rule_executor.lightweight_validation_provider = {};
    e::SparkOptimizer optimizer(f.manager, f.session, f.extensions, settings);
    validate_native_optimizer_read_plan(*f.connection, optimizer.execute(plan), c::OptimizerReadPhase::After);
    auto wrong = std::make_shared<sql::internal::SQLConf>();
    sql::internal::SQLConf::with_existing_conf(wrong, [&] { rejects<c::UnsupportedOptimizerPath>([&] { optimizer.execute(plan); }); });
    for (const auto &change : std::vector<std::pair<std::string,std::string>>{
            {"spark.sql.caseSensitive", "true"}, {"spark.sql.ansi.enabled", f.conf->ansi_enabled() ? "false" : "true"}}) {
        const auto prior = f.conf->get_conf_string(change.first);
        f.conf->set_conf_string(change.first, change.second);
        rejects<c::UnsupportedOptimizerPath>([&] { optimizer.execute(plan); });
        if (prior) f.conf->set_conf_string(change.first, *prior); else f.conf->unset_conf(change.first);
    }
    rejects<c::UnsupportedOptimizerPath>([&] { optimizer.execute(std::make_shared<c::Distinct>(plan)); });
    auto escaped = project(std::make_shared<c::AttributeReference>("foreign", d::LogicalType::BOOLEAN), source);
    rejects<std::invalid_argument>([&] { optimizer.execute(escaped); });
    auto stale = *equality->native_binding(); stale.can_throw = !stale.can_throw;
    rejects<std::invalid_argument>([&] { optimizer.execute(project(equality->with_native_binding(stale), source)); });
    // Actual extension executes through ExperimentalMethods in the original
    // user batch; post-proof refuses its unsupported output.
    f.extensions->set_extra_optimizations({std::make_shared<Escape>()});
    rejects<c::UnsupportedOptimizerPath>([&] { optimizer.execute(plan); });
    f.extensions->set_extra_optimizations({});
    // Explicit exclusion of another optional rule retains a correct conservative
    // plan and all required preparation/proof stages.
    auto excluded = f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *excluded + ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding");
    validate_native_optimizer_read_plan(*f.connection, optimizer.execute(plan), c::OptimizerReadPhase::After);
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *excluded);
    rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, source, c::OptimizerReadPhase::After); });
}
class ForeignScan final : public c::Scan {
public:
    explicit ForeignScan(c::PlanSchema schema) : schema_(std::move(schema)) {}
    c::PlanSchema read_schema() const override { return schema_; }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override { throw std::logic_error("identity check must not request a Batch"); }
private:
    const c::PlanSchema schema_;
};
void fixed_scan_identity(Fixture &f) {
    auto source = f.scan();
    const auto raw = std::dynamic_pointer_cast<const c::DataSourceV2Relation>(
        std::dynamic_pointer_cast<const c::SubqueryAlias>(source)->child());
    const auto table = std::dynamic_pointer_cast<const NativeQueryTable>(raw->table());
    auto built = table->new_scan_builder(raw->options())->build();
    validate_native_fixed_scan(*built, table->relation());
    auto other = table->relation(); other.table = "foreign";
    rejects<c::UnsupportedScanPath>([&] { validate_native_fixed_scan(*built, other); });
    auto stale = table->relation(); stale.definition.schema[0].nullable = !stale.definition.schema[0].nullable;
    rejects<std::invalid_argument>([&] { validate_native_fixed_scan(*built, stale); });
    auto stale_snapshot = table->relation(); ++stale_snapshot.definition.snapshot->snapshot_id;
    rejects<std::invalid_argument>([&] { validate_native_fixed_scan(*built, stale_snapshot); });
    auto foreign = std::make_shared<ForeignScan>(built->read_schema());
    rejects<c::UnsupportedScanPath>([&] { validate_native_fixed_scan(*foreign, table->relation()); });
    auto foreign_plan = std::make_shared<c::DataSourceV2ScanRelation>(raw, foreign, raw->output());
    rejects<c::UnsupportedScanPath>([&] {
        validate_native_optimizer_read_plan(*f.connection, foreign_plan, c::OptimizerReadPhase::After);
    });
    check(f.splits == 0, "native Scan proof never invokes partition policy");
}
std::shared_ptr<const c::LocalRelationData> native_data(const std::shared_ptr<d::Connection> &connection, const std::string &sql) {
    auto result = connection->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    const auto types = result->GetTypes();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk : chunks) refs.push_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection, types, refs));
}
void real_local_relation(Fixture &f) {
    auto attribute = std::make_shared<c::AttributeReference>("k", d::LogicalType::BIGINT, false);
    auto input = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{attribute},
        native_data(f.connection, "SELECT i::BIGINT FROM range(3) t(i)"));
    auto comparison = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(input->output())).bind_comparison(
        std::make_shared<c::GreaterThan>(attribute, std::make_shared<c::Literal>(d::Value::BIGINT(1))));
    auto filtered = std::make_shared<c::Filter>(comparison, input);
    auto plan = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(attribute, "same"), std::make_shared<c::Alias>(attribute, "same")}, filtered);
    e::SparkOptimizer optimizer(f.manager, f.session, f.extensions, f.settings());
    auto result = std::dynamic_pointer_cast<const c::LocalRelation>(optimizer.execute(plan));
    check(result && result->data() && result->data()->row_count() == 1 && result->output().size() == 2 &&
        result->data()->equals(*native_data(f.connection, "SELECT 2::BIGINT, 2::BIGINT")),
        "original LocalRelation groups consume native buffers and preserve duplicate projection values");
}
void cbo_configuration_profile(Fixture &f) {
    const auto make_scan=[&](uint64_t rows,bool known=true) {
        TableDefinition fixed({"cbo-must-not-open.parquet"},{{7,"key",{TypeKind::BigInt},false}});
        TableStatistics facts; facts.rows=rows; facts.rows_known=known; fixed.statistics=facts;
        BoundRelation bound{9,"cbo_table","c",fixed};
        bound.definition.files.clear();
        auto provider=make_native_fixed_read_builder({{"cbo_table",fixed}},[&](physical::SourcePartitionDomain) {
            ++f.splits;throw std::runtime_error("CBO must not split sources");
            return std::vector<physical::PhysicalSourcePartition>{};
        });
        auto table=std::make_shared<NativeQueryTable>(bound,provider);
        auto relation=c::DataSourceV2Relation::create(table);
        auto scan=table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
        return std::make_shared<c::DataSourceV2ScanRelation>(relation,scan,relation->output());
    };
    const auto make_plan=[&](bool known=true) {
        auto large=make_scan(10000),medium=make_scan(100),small=make_scan(1,known);
        auto fields=large->output();fields.push_back(medium->output()[0]);fields.push_back(small->output()[0]);
        CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(fields));
        auto ab=compiler.bind_equality(std::make_shared<c::EqualTo>(fields[0],fields[1]));
        auto bc=compiler.bind_equality(std::make_shared<c::EqualTo>(fields[1],fields[2]));
        LP inner=std::make_shared<c::Join>(large,medium,std::make_shared<c::Inner>(),ab);
        return std::make_shared<c::Join>(inner,small,std::make_shared<c::Inner>(),bc);
    };
    auto defaults=f.settings();
    check(!defaults.services->statistics.cbo_enabled && !defaults.services->join_reorder.join_reorder_enabled,
        "CBO factory defaults must remain disabled");
    const std::string cbo="spark.sql.cbo.enabled",reorder="spark.sql.cbo.joinReorder.enabled";
    for(const auto enabled:std::vector<std::pair<bool,bool>>{{false,false},{true,false},{false,true},{true,true}}) {
        f.conf->set_conf_string(cbo,enabled.first?"true":"false");
        f.conf->set_conf_string(reorder,enabled.second?"true":"false");
        auto settings=f.settings();
        unsigned searches=0;
        auto observed=std::make_shared<c::OptimizerServices>(*settings.services);
        observed->join_reorder.debug_log=[&](const std::string &){++searches;};settings.services=observed;
        check(settings.services->statistics.cbo_enabled==enabled.first &&
            settings.services->join_reorder.star_schema.statistics.cbo_enabled==enabled.first &&
            settings.services->reorder_join.star_schema.statistics.cbo_enabled==enabled.first,
            "all first statistics consumers must share the query CBO snapshot");
        auto plan=make_plan();e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,settings);
        const auto result=optimizer.execute(plan);
        validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
        check(same_output(result,plan),"CBO changed ordered public output identity");
        check(searches==(enabled.first && enabled.second?1U:0U),"default DP must require both independent switches");
        if(enabled.first && enabled.second) {
            const auto medium=plan->left()->children()[1]->output()[0],small=plan->right()->output()[0];
            check(result->exists([&](const LP &node) {
                const auto join=std::dynamic_pointer_cast<const c::Join>(node);
                return join && join->output().size()==2 && join->output_set().contains(*medium) && join->output_set().contains(*small);
            }),"default DP must select the lower-cardinality medium/small intermediate join");
        }
    }
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","2");
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.star.filter","true");
    auto threshold=f.settings();
    unsigned bounded_searches=0;
    auto bounded_services=std::make_shared<c::OptimizerServices>(*threshold.services);
    bounded_services->join_reorder.debug_log=[&](const std::string &){++bounded_searches;};
    threshold.services=bounded_services;
    check(threshold.services->join_reorder.dp_threshold==2 && threshold.services->join_reorder.dp_star_filter,
        "factory must propagate threshold and star filter without synthesizing column statistics");
    e::SparkOptimizer bounded(f.manager,f.session,f.extensions,threshold);
    validate_native_optimizer_read_plan(*f.connection,bounded.execute(make_plan()),c::OptimizerReadPhase::After);
    validate_native_optimizer_read_plan(*f.connection,bounded.execute(make_plan(false)),c::OptimizerReadPhase::After);
    check(bounded_searches==0,"three fixed sources must not enter DP above the configured threshold");
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","12");
    auto star_settings=f.settings();
    unsigned star_searches=0;
    auto star_services=std::make_shared<c::OptimizerServices>(*star_settings.services);
    star_services->join_reorder.debug_log=[&](const std::string &){++star_searches;};star_settings.services=star_services;
    e::SparkOptimizer star_optimizer(f.manager,f.session,f.extensions,star_settings);
    validate_native_optimizer_read_plan(*f.connection,star_optimizer.execute(make_plan()),c::OptimizerReadPhase::After);
    check(star_searches==1,"star filter with unknown column statistics must keep ordinary DP enumeration");
    star_searches=0;
    validate_native_optimizer_read_plan(*f.connection,star_optimizer.execute(make_plan(false)),c::OptimizerReadPhase::After);
    check(star_searches==0,"unknown fixed source rows must retain conservative no-search behavior");
    const auto frozen=f.settings();
    e::SparkOptimizer optimizer(f.manager,f.session,f.extensions,frozen);
    for(const auto &change:std::vector<std::pair<std::string,std::string>>{
            {cbo,"false"},{reorder,"false"},{"spark.sql.cbo.joinReorder.dp.threshold","3"},
            {"spark.sql.cbo.joinReorder.card.weight","0.4"},{"spark.sql.cbo.joinReorder.dp.star.filter","false"},
            {"spark.sql.cbo.starJoinFTRatio","-2"}}) {
        const auto prior=f.conf->get_conf_string(change.first);
        f.conf->set_conf_string(change.first,change.second);
        rejects<c::UnsupportedOptimizerPath>([&]{optimizer.execute(make_plan());});
        const auto next=f.settings();
        e::SparkOptimizer fresh(f.manager,f.session,f.extensions,next);
        validate_native_optimizer_read_plan(*f.connection,fresh.execute(make_plan()),c::OptimizerReadPhase::After);
        if(prior)f.conf->set_conf_string(change.first,*prior);else f.conf->unset_conf(change.first);
    }
    f.conf->set_conf_string("spark.sql.cbo.starJoinFTRatio","NaN");
    e::SparkOptimizer nan_ratio(f.manager,f.session,f.extensions,f.settings());
    validate_native_optimizer_read_plan(*f.connection,nan_ratio.execute(make_plan()),c::OptimizerReadPhase::After);
    f.conf->set_conf_string("spark.sql.cbo.starJoinFTRatio","0.9");
    rejects<c::UnsupportedOptimizerPath>([&]{nan_ratio.execute(make_plan());});
    for(const auto *key:{"spark.sql.cbo.enabled","spark.sql.cbo.joinReorder.enabled",
            "spark.sql.cbo.joinReorder.dp.threshold","spark.sql.cbo.joinReorder.card.weight",
            "spark.sql.cbo.joinReorder.dp.star.filter","spark.sql.cbo.starJoinFTRatio"})f.conf->unset_conf(key);
    check(f.splits==0,"CBO configuration/DP must not split or read fixed sources");
}
void factory_contract(Fixture &f) {
    rejects<std::invalid_argument>([&] { make_native_read_optimizer_settings({}, f.manager, f.hints, f.conf); });
    const auto configured = f.conf->get_all_confs();
    auto settings = f.settings();
    check(f.conf->get_all_confs() == configured, "factory never implicitly edits SQLConf exclusions");
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    rejects<c::UnsupportedOptimizerPath>([&] { f.settings(); });
    configure_exclusions(f.conf);
    std::weak_ptr<d::Connection> weak;
    c::ConstantEvaluator retained;
    d::DuckDB temporary(nullptr);
    {
        auto owner = std::make_shared<d::Connection>(temporary); weak = owner;
        auto independent = make_native_read_optimizer_settings(owner, f.manager, f.hints, f.conf);
        retained = independent.services->constant_evaluator;
    }
    check(!weak.expired(), "retained optimizer helper independently owns its native connection");
    auto result = retained(std::make_shared<c::Literal>(d::Value::BIGINT(11)));
    check(result.value() && result.value()->GetValue<int64_t>() == 11, "retained provider performs real native folding");
    retained = {}; check(weak.expired(), "no hidden owner cycle remains after helper release");
    std::function<void(const LP &, c::OptimizerReadPhase)> retained_proof;
    {
        auto owner = std::make_shared<d::Connection>(temporary); weak = owner;
        auto independent = make_native_read_optimizer_settings(owner, f.manager, f.hints, f.conf);
        retained_proof = independent.validate_read_plan;
    }
    check(!weak.expired(), "standalone mandatory proof owns connection without service side-slot");
    retained_proof(std::make_shared<c::OneRowRelation>(), c::OptimizerReadPhase::Before);
    retained_proof = {};
    check(weak.expired(), "proof releases connection when its last typed callback is dropped");
}
} // namespace
int main() {
    try {
        d::DuckDB database(nullptr);
        for (const bool ansi : {false, true}) {
            Fixture fixture(database);
            fixture.conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
            original_default_chain(fixture); window_profile(fixture); union_profile(fixture); coalesce_profile(fixture); limit_profile(fixture); mixed_aggregate_filter_profile(fixture); count_one_shuffle_profile(fixture); inner_join_profile(fixture); sort_profile(fixture); closure_and_guards(fixture); fixed_scan_identity(fixture);
            real_local_relation(fixture); cbo_configuration_profile(fixture); factory_contract(fixture);
        }
        std::cout << "Original native read SparkOptimizer default assembly contracts passed\n";
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
