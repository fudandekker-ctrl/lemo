#include "../../../../tests/experimental_methods_access.hpp"
#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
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
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/catalyst/optimizer/like_simplification.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/optimizer/recursive_cte_scope.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <limits>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include <algorithm>
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
using namespace catalyst;
using LP = c::LogicalPlan::Ptr;
template<class T,class... Args> auto node(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
auto fixed_builder(TableCatalog catalog,NativeFixedSplitProvider split){auto access=CurrentAccess::get();return make_native_fixed_read_builder(access,std::move(catalog),std::move(split));}
auto native_settings(NativePlanningConnection connection,PlanningBorrow<const c::CatalogManager> manager,PlanningBorrow<const c::HintErrorHandler> hints,const std::shared_ptr<sql::internal::SQLConf> &conf){auto access=CurrentAccess::get();return make_native_read_optimizer_settings(access,std::move(connection),manager,hints,c::NativeSQLConfLease::acquire(conf));}
class Counter final:public e::PlanningHeapObject {
    struct GCArgs{std::tuple<unsigned> fields;};friend struct NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Counter(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment()const{++fields_.get<0>();}void reset()const{fields_.get<0>()=0;}unsigned value()const{return fields_.get<0>();}
private:mutable PlanningFields<unsigned> fields_;
};
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Left, class Right> bool same_output(const Left &left, const Right &right) {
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
private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,node<c::SimpleFunctionRegistry>())};}
public:Session(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override { throw std::logic_error("not used"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override { throw std::logic_error("not used"); }
};
class Plugin final : public c::CatalogPlugin {
    struct GCArgs{};friend struct NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&) noexcept:c::CatalogPlugin(access){}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("not used"); }
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public c::HintErrorHandler {
    struct GCArgs{};friend struct NodeFactory<Handler>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Handler(PlanningOwnerAccess &access,GCArgs &&) noexcept:c::HintErrorHandler(access){}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
auto native_conf(){
    test::initialize_planner_conf();
    auto conf=c::NativeSQLConfLease::create().get();
    sql::internal::SQLConf::set_sql_conf_getter([conf]{return conf;});
    return conf;
}
struct Fixture {
    d::DuckDB &database;
    NativePlanningConnection lease;
    std::shared_ptr<d::Connection> connection;
    PlanningBorrow<const Session> session = node<Session>();
    PlanningBorrow<const c::CatalogManager> manager = node<c::CatalogManager>(node<Plugin>(), session);
    PlanningBorrow<const Handler> hints = node<Handler>();
    std::shared_ptr<sql::internal::SQLConf> conf;
    PlanningBorrow<const sql::ExperimentalMethods> extensions = node<sql::ExperimentalMethods>();
    PlanningBorrow<const Counter> splits=node<Counter>();
    explicit Fixture(d::DuckDB &database) : database(database), lease(NativePlanningConnection::create(std::make_unique<d::Connection>(database))),connection(lease.get()), conf(native_conf()) {
        configure_exclusions(conf);
    }
    c::OptimizerSettings settings() { return native_settings(lease, manager, hints, conf); }
    LP scan(LogicalType key_type = {LogicalTypeId::BigInt}) {
        LogicalSchema schema{{7,"key",key_type,false}, {31,"optional",{LogicalTypeId::Varchar},true},
            {42,"flag",{LogicalTypeId::Boolean},true}};
        TableDefinition fixed({"must_not_open.parquet"}, schema);
        fixed.snapshot = SourceSnapshot{"read-optimizer-fixture", 3, "hdfs://metadata/snapshot-3.json", 42};
        auto query = test::scan_query_fixture("fixed_table", fixed);
        auto provider = fixed_builder(TableCatalog{{"fixed_table", fixed}}, closure<NativeFixedSplitProvider>(splits,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &splits,physical::SourcePartitionDomain) {
            splits->increment();
            throw std::runtime_error("optimizer must never plan source partitions");
            return std::vector<physical::PhysicalSourcePartition>{};
        }));
        auto projected = cast_node<const c::Project>(build_catalyst_query(*connection, query, provider));
        return projected->child();
    }
};
LP project(c::Expression::Ptr expression, const LP &input) {
    return node<c::Project>(c::Project::ProjectList{node<c::Alias>(std::move(expression), "result")}, input);
}
void deep_optimizer_validation(Fixture &f) {
    const auto leaf = node<c::OneRowRelation>();
    const auto predicate = node<c::Literal>(d::Value::BOOLEAN(true));
    const auto wrap = [&](LP plan) {
        for (size_t depth = 0; depth < 96; ++depth) plan = node<c::Filter>(predicate,plan);
        return plan;
    };
    const auto valid = wrap(leaf);
    const auto invalid = wrap(node<c::Filter>(node<c::Literal>(d::Value::INTEGER(1)),leaf));
    for (const auto phase : {c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        validate_native_optimizer_read_plan(*f.connection,valid,phase);
        try {
            validate_native_optimizer_read_plan(*f.connection,invalid,phase);
            throw std::runtime_error("deep invalid Filter was accepted");
        } catch (const std::invalid_argument &error) {
            check(std::string(error.what()) == "native read Filter requires a BOOLEAN condition",
                "deep optimizer validation reports the innermost Filter condition");
        }
    }
}
void materialized_cte_boundary(Fixture &f) {
    const auto input=f.scan();
    const auto definition=node<c::CTERelationDef>(input,c::CTERelationDef::new_id(),std::nullopt,false,true);
    auto reference=node<c::CTERelationRef>(definition->id(),true,definition->output(),false);
    auto body=node<c::Project>(c::Project::ProjectList{reference->output().front()},reference);
    auto plan=node<c::WithCTE>(body,c::WithCTE::Definitions{definition});
    validate_native_optimizer_read_plan(*f.connection,plan,c::OptimizerReadPhase::Before);
    validate_native_analyzer_read_plan(*f.connection,plan);
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    auto optimized=optimizer->execute(plan);
    check(!optimized->tree_pattern_bits().contains_pattern(c::TreePattern::CTE),"default native optimizer lowers retained materialized CTE");
    validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,plan,c::OptimizerReadPhase::After);});
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,reference,c::OptimizerReadPhase::Before);});
    const auto nested=node<c::Subquery>(reference,false);
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,nested,c::OptimizerReadPhase::Before);});
    nested->set_tag_value(c::recursive_cte_scope,c::LogicalPlan::Children{definition});
    const auto nested_result=optimizer->execute(nested);
    check(nested_result->tree_pattern_bits().contains_pattern(c::TreePattern::CTE),
        "recursive optimization leaves inherited references for lexical-owner lowering");
    validate_native_optimizer_read_plan(*f.connection,nested_result,c::OptimizerReadPhase::After);
    const auto scalar=node<c::ScalarSubquery>(project(reference->output().front(),reference));
    const auto consumer=project(scalar,node<c::OneRowRelation>());
    const auto rule=node<c::Optimizer::OptimizeSubqueries>(*optimizer);
    rejects<std::invalid_argument>([&]{rule->apply(consumer);});
    const auto scoped=node<c::WithCTE>(consumer,c::WithCTE::Definitions{definition});
    check(rule->apply(scoped)->tree_pattern_bits().contains_pattern(c::TreePattern::CTE),
        "OptimizeSubqueries can use the enclosing definition without expanding the reference");
    auto wrong=node<c::CTERelationRef>(definition->id(),true,c::LogicalPlan::Attributes{},false);
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,node<c::WithCTE>(wrong,c::WithCTE::Definitions{definition}),c::OptimizerReadPhase::Before);});
    check(f.splits->value()==0,"CTE qualification/lowering performs no data scans or partition planning");
}
void optimizer_diagnostic_contract(Fixture &f) {
    std::vector<std::string> records;
    LogContext context;context.request_id="optimizer-diagnostic-request";
    CompilationDiagnosticScope scope(context,[&](LogRecord record) {records.push_back(record.str());});
    const auto plan=node<c::ReturnAnswer>(f.scan());
    for (const auto phase : {c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        rejects<c::UnsupportedOptimizerPath>([&] {validate_native_optimizer_read_plan(*f.connection,plan,phase);});
        const auto &record=records.back();
        check(record.find("node=ReturnAnswer")!=std::string::npos &&
            record.find(phase==c::OptimizerReadPhase::Before?"phase=before":"phase=after")!=std::string::npos &&
            record.find("source_line")!=std::string::npos && record.find("optimizer-diagnostic-request")!=std::string::npos,
            "native rejection identifies actual node, phase, source and request");
    }
    check(records.size()==2,"recursive plan checking emits one diagnostic per failure");
}
void subquery_optimizer_boundary(Fixture &f) {
    const auto input=f.scan();
    const auto child=project(input->output().front(),input);
    const auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    // Spark OptimizeSubqueries invokes this exact recursive optimizer entry.
    // Both boundary modes remain wrappers; they grant no outer scope.
    for (const bool correlated : {false,true}) {
        const auto boundary=node<c::Subquery>(child,correlated);
        validate_native_optimizer_read_plan(*f.connection,boundary,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer->execute(boundary);
        const auto result=cast_node<const c::Subquery>(optimized);
        check(result && result->correlated()==correlated,"recursive optimizer retains Subquery boundary metadata");
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        for (const auto phase : {c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
            rejects<c::UnsupportedOptimizerPath>([&] {
                validate_native_optimizer_read_plan(*f.connection,
                    node<c::Subquery>(node<c::ReturnAnswer>(result->child()),correlated),phase);
            });
            rejects<std::invalid_argument>([&] {
                const auto outside=node<c::AttributeReference>("outside",d::LogicalType::BIGINT,false);
                validate_native_optimizer_read_plan(*f.connection,
                    node<c::Subquery>(project(node<c::OuterReference>(outside),result->child()),correlated),phase);
            });
            rejects<std::invalid_argument>([&] {
                validate_native_optimizer_read_plan(*f.connection,
                    project(result->output().front(),result),phase);
            });
        }
    }
    // Exercise the production rule, not only a hand-made boundary. The
    // original child contains an unprepared source that must be optimized.
    const auto scalar=node<c::ScalarSubquery>(child);
    const auto expression_plan=project(scalar,node<c::OneRowRelation>());
    const auto rule=node<c::Optimizer::OptimizeSubqueries>(*optimizer);
    const auto rewritten=rule->apply(expression_plan);
    bool found=false;
    rewritten->expressions().front()->foreach([&](const c::Expression::Ptr &expression) {
        if (const auto sub=cast_node<const c::ScalarSubquery>(expression)) {
            found=true;
            check(!cast_node<const c::Subquery>(sub->plan()),"OptimizeSubqueries consumes its temporary boundary");
            validate_native_optimizer_read_plan(*f.connection,sub->plan(),c::OptimizerReadPhase::After);
        }
    });
    check(found,"OptimizeSubqueries retains the scalar expression");

    // Same fixed source and output type, different native SUM arguments.
    const auto sum = [&](c::Expression::Ptr argument) {
        const auto call = bind_native_sum(*f.connection, argument)->to_aggregate_expression();
        const auto result = node<c::Alias>(call, "total");
        return node<c::ScalarSubquery>(node<c::Aggregate>(c::Expression::Children{},
            c::Aggregate::AggregateList{result}, input));
    };
    const auto total = sum(input->output().front());
    const auto units = sum(node<c::Literal>(d::Value::BIGINT(1)));
    const auto pair = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(total, "total"), node<c::Alias>(units, "units")}, node<c::OneRowRelation>());
    const auto result = cast_node<const c::Project>(rule->apply(pair));
    for (size_t i = 0; i < 2; ++i) {
        const auto alias = cast_node<const c::Alias>(result->project_list()[i]);
        const auto item = cast_node<const c::ScalarSubquery>(alias->child());
        check(item && item->expr_id() == (i == 0 ? total : units)->expr_id(), "scalar occurrence retains its ID");
        const auto aggregate = cast_node<const c::Aggregate>(item->plan());
        check(aggregate && aggregate->aggregate_expressions().size() == 1, "one optimized global aggregate");
        const auto output = cast_node<const c::Alias>(aggregate->aggregate_expressions().front());
        const auto call = cast_node<const c::AggregateExpression>(output->child());
        check(call && call->aggregate_function()->references().empty() == (i == 1),
            "native SUM(key) and SUM(1) must not reuse each other's input");
    }
}
// Boundary probes retain the production validator and full Spark batches.
void scalar_reuse_validation(Fixture &f, int fault) {
    CancellationSource cancellation;
    NativePlanningCancellationScope cancellation_scope(CancellationContext{}.with(cancellation.token()));
    // This scope stays alive across execute, including both validation phases.
    f.lease = cancellation_scope.create_connection(std::make_unique<d::Connection>(f.database));
    f.connection = f.lease.get();
    auto settings = f.settings();
    auto outer = f.scan();
    auto inner = f.scan();
    const auto key = inner->output()[0];
    auto comparison = settings.services->values().decorrelation.domain.bind_comparison(
        node<c::EqualTo>(key, node<c::OuterReference>(outer->output()[0])));
    auto filtered = node<c::Filter>(comparison, inner);
    auto sum = node<c::Alias>(bind_native_sum(*f.connection, key)->to_aggregate_expression(), "sum_value");
    c::Expression::Ptr aggregate_result = sum;
    if (fault == 3) {
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq({}));
        auto cast = compiler.bind_cast(node<c::Cast>(node<c::Literal>(d::Value("17")), d::LogicalType::BIGINT, c::CastMode::Native));
        auto corrupt = *cast->native_binding();
        corrupt.can_throw = !corrupt.can_throw;
        aggregate_result = node<c::Alias>(cast->with_native_binding(corrupt), "sum_value");
    }
    auto aggregate = node<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{
        cast_node<const c::NamedExpression>(aggregate_result)}, filtered);
    auto scalar = node<c::ScalarSubquery>(aggregate, c::Expression::Children{outer->output()[0]});
    auto plan = node<c::Project>(c::Project::ProjectList{node<c::Alias>(scalar, "one"), node<c::Alias>(scalar, "two")}, outer);
    auto before = node<Counter>(), after = node<Counter>(), root_after = node<Counter>();
    using Validator = decltype(settings.validate_read_plan);
    using Captures = std::tuple<Validator, PlanningBorrow<const Counter>, PlanningBorrow<const Counter>,
        QualifiedNative<NativePlanningConnection>, int, PlanningBorrow<const Counter>, c::AttributePtr>;
    settings.validate_read_plan = closure<Validator>(Captures{settings.validate_read_plan, before, after, qualify_native(f.lease), fault, root_after, plan->output()[0]},
        [](PlanningOwnerAccess &, const Captures &captures, const LP &input, c::OptimizerReadPhase phase) {
            (phase == c::OptimizerReadPhase::Before ? std::get<1>(captures) : std::get<2>(captures))->increment();
            const auto output = input->output();
            const bool root = phase == c::OptimizerReadPhase::After && !output.empty() &&
                output[0]->expr_id() == std::get<6>(captures)->expr_id();
            if (root) std::get<5>(captures)->increment();
            if (root && std::get<4>(captures) == 1) {
                auto changed = std::get<3>(captures).get().get()->Query("SET SESSION default_order='DESC'");
                if (changed->HasError()) throw std::runtime_error(changed->GetError());
            }
            std::get<0>(captures)(input, phase);
        });
    auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
    if (fault == 2) cancellation.cancel();
    bool rejected = false;
    try {
        auto result = optimizer->execute(plan);
        check(fault == 0, "optimizer boundary must reject the selected actual fault");
        check(same_output(plan, result), "repeated scalar preserves public output attributes");
        result->foreach([](const LP &p) {
            for (const auto &expression : p->expressions())
                check(!c::ScalarSubquery::has_correlated_scalar_subquery(*expression),
                    "complete optimizer lowers both correlated scalar occurrences");
        });
        auto joins = result->collect<LP>([](const LP &p)->std::optional<LP> {
            return cast_node<const c::Join>(p) ? std::optional<LP>(p) : std::nullopt;
        });
        check(joins.size() == 1, "full optimizer reuses the repeated SUM result");
    } catch (const Cancelled &) {
        if (fault != 2) throw;
        rejected = true;
    } catch (const std::invalid_argument &error) {
        if (fault != 1 && fault != 3) throw;
        if (fault == 1 && std::string(error.what()).find("native binding environment:") != 0) throw;
        if (fault == 3 && std::string(error.what()).find("native read Cast binding changed") == std::string::npos) throw;
        rejected = true;
    }
    testing::Test::RecordProperty("boundary_observation", "fault=" + std::to_string(fault) +
        " before=" + std::to_string(before->value()) + " after=" + std::to_string(after->value()) +
        " root_after=" + std::to_string(root_after->value()) + " rejected=" + std::to_string(rejected));
    check(rejected == (fault != 0), "actual optimizer refusal matches the selected boundary");
    check(before->value() > 0, "execute enters the production Before validator");
    if (fault == 0 || fault == 1) check(after->value() > 0, "execute reaches production After validator");
    else check(after->value() == 0, "invalid input is rejected before After");
    check(root_after->value() == ((fault == 0 || fault == 1) ? 1u : 0u),
        "stable and drift scenarios reach the outermost After boundary exactly once");
    check(f.splits->value() == 0, "planning boundary never enumerates source partitions");
}
void recursive_domain_join_boundary(Fixture &f) {
    const auto outer=f.scan();
    const auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    const auto child=optimizer->execute(f.scan());
    const auto domain=cast_node<const c::AttributeReference>(outer->output().front()->new_instance());
    const auto placeholder=node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child);
    const auto boundary=node<c::Subquery>(placeholder,true);
    // Spark OptimizeSubqueries returns the placeholder to its enclosing rule.
    const auto optimized=optimizer->execute(boundary);
    check(bool(cast_node<const c::Subquery>(optimized)),"recursive optimizer retains Subquery boundary");
    check(optimized->exists([](const LP &p){return bool(cast_node<const c::DomainJoin>(p));}),
        "recursive optimization preserves domain for enclosing correlated rewrite");
    for (const auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        validate_native_optimizer_read_plan(*f.connection,optimized,phase);
        rejects<c::UnsupportedOptimizerPath>([&] {
            validate_native_optimizer_read_plan(*f.connection,cast_node<const c::Subquery>(optimized)->child(),phase);
        });
        const auto invalid=[&](const LP &p) {
            rejects<std::invalid_argument>([&] {
                validate_native_optimizer_read_plan(*f.connection,node<c::Subquery>(p,true),phase);
            });
        };
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{child->output().front()},child));
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{domain,domain},child));
        const auto nested_domain=cast_node<const c::AttributeReference>(domain->new_instance());
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{nested_domain},placeholder));
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child,node<c::LeftOuter>()));
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child,node<c::LeftOuter>(),node<c::Literal>(d::Value::INTEGER(1))));
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child,node<c::Inner>(),c::Literal::true_literal()));
        const auto foreign=f.scan()->output().front();
        const auto bad_condition=node<c::IsNull>(foreign);
        invalid(node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child,node<c::LeftOuter>(),bad_condition));
        const auto valid=node<c::DomainJoin>(c::LogicalPlan::Attributes{domain},child,node<c::LeftOuter>(),node<c::IsNull>(domain));
        validate_native_optimizer_read_plan(*f.connection,node<c::Subquery>(valid,true),phase);
    }
    c::LogicalPlan::Attributes visible=outer->output();visible.push_back(domain);
    const auto condition=CatalystExpressionCompiler(*f.connection,c::AttributeSeq(visible)).bind_comparison(
        node<c::EqualNullSafe>(domain,outer->output().front()));
    const auto rewritten=c::DecorrelateInnerQuery::rewrite_domain_joins(outer,placeholder,{condition},{});
    check(!rewritten->exists([](const LP &p){return bool(cast_node<const c::DomainJoin>(p));}),
        "enclosing domain rewrite eliminates the placeholder");
    validate_native_optimizer_read_plan(*f.connection,rewritten,c::OptimizerReadPhase::Before);
}
PlanningBorrow<const c::Window> ranking_window(d::Connection &connection,const LP &input,
        bool partitioned=false,bool raw=false,bool wrong_frame=false) {
    const auto key=input->output().front();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
    const auto order=compiler.bind_order(node<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    PlanningBorrow<const c::RankingWindowFunction> function=node<c::RowNumber>();
    if(!raw)function=bind_native_ranking_window(connection,function);
    auto frame=node<c::SpecifiedWindowFrame>(wrong_frame?c::RangeFrame:c::RowFrame,
        node<c::UnboundedPreceding>(),node<c::CurrentRow>());
    c::Expression::Children partitions;if(partitioned)partitions.push_back(key);
    auto spec=node<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
    auto expression=node<c::WindowExpression>(function,spec);
    return node<c::Window>(c::Window::WindowExpressions{node<c::Alias>(expression,"ranking")},
        partitions,c::SortOrder::Ordering{order},input);
}
void hash_window_profile(Fixture &f) {
    const auto input=f.scan();const auto prototype=ranking_window(*f.connection,input);
    const auto alias=cast_node<const c::Alias>(prototype->window_expressions().front());
    const auto expression=cast_node<const c::WindowExpression>(alias->child());
    const auto make=[&](c::Expression::Children partitions,const LP &child) {
        auto spec=node<c::WindowSpecDefinition>(partitions,prototype->order_spec(),expression->window_spec()->frame_specification());
        return node<c::Window>(c::Window::WindowExpressions{node<c::Alias>(
            node<c::WindowExpression>(expression->window_function(),spec),"hash_rank")},partitions,prototype->order_spec(),child);
    };
    for(bool tuple:{false,true}) {
        c::Expression::Children partitions{input->output()[0]};if(tuple)partitions.push_back(input->output()[1]);
        const auto typed=make(partitions,node<c::RepartitionByExpression>(partitions,input,4));
        const auto upper=node<c::Project>(c::Project::ProjectList{typed->output().back()},typed);
        validate_native_optimizer_read_plan(*f.connection,upper,c::OptimizerReadPhase::Before);
        auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
        const auto optimized=optimizer->execute(upper);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        check(f.splits->value()==0,"Hash Window optimizer proof discovered source partitions");
        const auto prepared_input = optimizer->execute(input);
        for (const auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
            const auto phase_input = phase == c::OptimizerReadPhase::Before ? input : prepared_input;
            const c::Expression::Children different_distribution{phase_input->output()[1]};
            // The logical child can have its own distribution. Physical
            // preparation is responsible for satisfying the Window keys.
            validate_native_optimizer_read_plan(*f.connection,
                make(partitions, node<c::RepartitionByExpression>(different_distribution, phase_input, 4)), phase);
            rejects<c::UnsupportedOptimizerPath>([&] {
                validate_native_optimizer_read_plan(*f.connection,
                    make({node<c::Literal>(d::Value::BIGINT(1))}, phase_input), phase);
            });
        }
    }
}
void window_profile(Fixture &f) {
    hash_window_profile(f);
    const auto input=f.scan();
    const auto window=ranking_window(*f.connection,input);
    const auto raw_alias=node<c::SubqueryAlias>("window_alias",window);
    validate_native_optimizer_read_plan(*f.connection,raw_alias,c::OptimizerReadPhase::Before);
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    const auto actual=optimizer->execute(raw_alias);
    validate_native_optimizer_read_plan(*f.connection,actual,c::OptimizerReadPhase::After);
    check(bool(cast_node<const c::Window>(actual)) && actual->output().size()==input->output().size()+1 && f.splits->value()==0,
        "real Window optimizer/FinishAnalysis changed the root or discovered source partitions");
    const auto alias=cast_node<const c::Alias>(window->window_expressions().front());
    const auto expression=cast_node<const c::WindowExpression>(alias->child());
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        // After proof consumes the actual FinishAnalysis child; the raw
        // fixture scan still contains its original SubqueryAlias qualifier.
        const auto phase_input=phase==c::OptimizerReadPhase::Before?input:actual->children()[0];
        const auto group_limit = node<c::WindowGroupLimit>(c::Expression::Children{}, window->order_spec(),
            expression->window_function(), 2, phase_input);
        validate_native_optimizer_read_plan(*f.connection, group_limit, phase);
        const auto invalid_group_limit = node<c::WindowGroupLimit>(c::Expression::Children{}, window->order_spec(),
            node<c::Literal>(d::Value::INTEGER(1)), 2, phase_input);
        rejects<std::invalid_argument>([&] {
            validate_native_optimizer_read_plan(*f.connection, invalid_group_limit, phase);
        });
        validate_native_optimizer_read_plan(*f.connection,ranking_window(*f.connection,phase_input,true),phase);
        if(phase==c::OptimizerReadPhase::After)
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,
                ranking_window(*f.connection,input,true),phase);});
        rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,ranking_window(*f.connection,phase_input,false,false,true),phase);});
        const auto phase_window=phase==c::OptimizerReadPhase::Before?window:
            cast_node<const c::Window>(actual);
        const auto random = node<c::Project>(
            c::Project::ProjectList{node<c::Alias>(c::Rand::from_seed(1), "random")}, phase_window);
        rejects<c::UnsupportedOptimizerPath>([&] {
            validate_native_optimizer_read_plan(*f.connection, random, phase);
        });
        for(const LP &consumer:std::vector<LP>{
                node<c::Sort>(phase_window->order_spec(),false,phase_window),
                node<c::Repartition>(1,true,phase_window),
                c::Limit::apply(node<c::Literal>(d::Value::INTEGER(2)),phase_window)})
            validate_native_optimizer_read_plan(*f.connection, consumer, phase);
        const auto hidden=ranking_window(*f.connection,phase_window->child(),true);
        validate_native_optimizer_read_plan(*f.connection,
            node<c::Project>(c::Project::ProjectList{hidden->output().back()},hidden),phase);
        const auto foreign=node<c::AttributeReference>("foreign",d::LogicalType::BIGINT,false);
        rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
            node<c::Project>(c::Project::ProjectList{foreign},phase_window),phase);});
    }
    const auto upper=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(window->output().back(),"kept_ranking")},window);
    const auto filtered=node<c::Filter>(node<c::IsNotNull>(window->output()[1]),window);
    const auto chain=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(filtered->output().back(),"renamed_ranking"),
        node<c::Alias>(filtered->output()[1],"kept_optional")},filtered);
    const auto qualified=node<c::Project>(c::Project::ProjectList{window->output().back()},
        node<c::SubqueryAlias>("inner_window",window));
    for(const LP &consumer:std::vector<LP>{upper,filtered,chain,
            node<c::SubqueryAlias>("outer_window",qualified)}) {
        validate_native_optimizer_read_plan(*f.connection,consumer,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer->execute(consumer);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        auto body=optimized;size_t consumers=0;
        while(cast_node<const c::Project>(body) || cast_node<const c::Filter>(body)) {
            ++consumers;check(body->children().size()==1,"optimized Window consumer has invalid unary arity");
            body=body->children()[0];
        }
        check(consumers>0 && bool(cast_node<const c::Window>(body)) && f.splits->value()==0,
            "actual Window optimizer removed consumers/Window or discovered fixed partitions");
        rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,
            node<c::SubqueryAlias>("leftover",optimized),c::OptimizerReadPhase::After);});
    }
}
void limit_profile(Fixture &f) {
    auto source=f.scan();
    const auto limit=c::Limit::apply(node<c::Literal>(d::Value::INTEGER(3)),source);
    const auto offset=node<c::Offset>(node<c::Literal>(d::Value::INTEGER(1)),limit);
    validate_native_optimizer_read_plan(*f.connection,offset,c::OptimizerReadPhase::Before);
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    const auto result=optimizer->execute(offset);
    validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
    const auto expected=source->output(),actual=result->output();
    check(expected.size()==actual.size(),"default Limit optimization changed output width");
    for(size_t i=0;i<actual.size();++i)
        check(actual[i]->expr_id()==expected[i]->expr_id() && actual[i]->data_type().EqualsIncludingCollation(expected[i]->data_type()),
            "default Limit optimization changed its actual source slot identity/type");
    if(f.conf->ansi_enabled()) {
        // Original EliminateOffsets creates a bound Add, then original folding
        // consumes it. Keep that intermediate expression in its bound scope.
        const auto nested=node<c::Offset>(node<c::Literal>(d::Value::INTEGER(1)),
            node<c::Offset>(node<c::Literal>(d::Value::INTEGER(1)),source));
        const auto combined=optimizer->execute(nested);
        const auto remaining=cast_node<const c::Offset>(combined);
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
    const auto integer=[](int32_t value) { return node<c::Literal>(d::Value::INTEGER(value)); };
    const auto nested_local=node<c::LocalLimit>(integer(3),
        node<c::LocalLimit>(integer(7),source));
    const auto nested_global=node<c::GlobalLimit>(integer(3),
        node<c::GlobalLimit>(integer(7),source));
    const auto nested_complete=c::Limit::apply(integer(3),c::Limit::apply(integer(7),source));
    // Exercise the actual factory/default SparkOptimizer batches: the smaller
    // outer count cannot take the redundant-outer-limit shortcut.
    for(const LP &nested:std::vector<LP>{nested_local,nested_global,nested_complete}) {
        validate_native_optimizer_read_plan(*f.connection,nested,c::OptimizerReadPhase::Before);
        const auto combined=optimizer->execute(nested);
        validate_native_optimizer_read_plan(*f.connection,combined,c::OptimizerReadPhase::After);
        check(same_limit_output(combined,nested),"default nested Limit changed output identity/type");
        size_t limits=0;
        combined->foreach([&](const LP &node) {
            c::Expression::Ptr count;
            if(auto local=cast_node<const c::LocalLimit>(node))count=local->limit_expr();
            if(auto global=cast_node<const c::GlobalLimit>(node))count=global->limit_expr();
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
    const auto conservative=optimizer->execute(nested_complete);
    validate_native_optimizer_read_plan(*f.connection,conservative,c::OptimizerReadPhase::After);
    check(same_limit_output(conservative,nested_complete),"EliminateLimits exclusion changed legal output");
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior);
    // The installed service is the real native binder, not a nominal callback:
    // the bound descriptor must retain operands, INTEGER type and binding proof.
    const auto settings=f.settings();
    const auto description=node<c::Least>(c::Expression::Children{integer(7),integer(3)});
    check(bool(settings.services->values().bind_least),"default native optimizer did not install Least service");
    auto missing_settings=settings;
    auto missing_args=settings.services->values();
    missing_args.bind_least={}; missing_settings.services=node<c::OptimizerServices>(std::move(missing_args));
    auto missing_binder=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,missing_settings);
    rejects<c::UnsupportedOptimizerPath>([&]{missing_binder->execute(nested_local);});
    const auto bound=settings.services->values().bind_least(description);
    check(bound && bound->binding_matches_input() && bound->children().to_vector()==description->children().to_vector() &&
        bound->data_type()==d::LogicalType::INTEGER,"factory Least service lost native operand/type proof");
    const auto folded=settings.services->values().constant_evaluator(bound);
    check(folded.value() && folded.value()->type()==d::LogicalType::INTEGER &&
        folded.value()->GetValue<int32_t>()==3,"factory Least service must execute actual native minimum");
    check(f.splits->value()==0,"Limit capability proof or default optimization requested source partitions");
}
// A metadata-only foreign function exercises capability refusal; it is never
// admitted to the read plan or represented as a native executable function.
class ForeignEmptyAggregate final : public c::AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const c::Expression>>> fields;};friend struct NodeFactory<ForeignEmptyAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &){return {capture_origin(),{std::vector<cppgc::Member<const c::Expression>>{}}};}
public:
    ForeignEmptyAggregate(PlanningOwnerAccess &access,GCArgs &&args) noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    PlanningChildrenView<const c::Expression> children()const override{return member_view(fields_.get<0>());}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BIGINT; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state",d::LogicalType::BLOB}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "ForeignEmptyAggregateFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return node<ForeignEmptyAggregate>(); }
private: PlanningFields<std::vector<cppgc::Member<const c::Expression>>> fields_;
};
void mixed_aggregate_filter_profile(Fixture &f) {
    const auto input=f.scan();
    const auto count=bind_native_count(*f.connection,input->output()[0]);
    // MAX is order-independent in the native definition; floating SUM is not.
    const auto maximum=bind_native_max(*f.connection,input->output()[0]);
    check(!maximum->order_dependent(),"mixed FALSE MAX requires actual order-independent native definition");
    const auto floating_sum=bind_native_sum(*f.connection,node<c::Literal>(d::Value::DOUBLE(1.0)));
    check(floating_sum->order_dependent(),"floating SUM must retain its native order-dependent qualification");
    const auto filtered_sum=node<c::Aggregate>(c::LogicalPlan::Expressions{},
        c::Aggregate::AggregateList{node<c::Alias>(floating_sum->to_aggregate_expression(false,c::Literal::false_literal()),"filtered_sum")},input);
    validate_native_optimizer_read_plan(*f.connection, filtered_sum, c::OptimizerReadPhase::Before);
    const auto empty_sum = f.settings().services->values().empty_aggregate(*floating_sum);
    check(empty_sum.type() == d::LogicalType::DOUBLE && empty_sum.IsNull(),
        "native empty floating SUM returns a typed NULL before any ordered accumulation");
    const auto ordinary=bind_native_count_star(*f.connection)->to_aggregate_expression();
    const auto false_count=count->to_aggregate_expression(false,c::Literal::false_literal());
    const auto false_max=maximum->to_aggregate_expression(false,c::Literal::false_literal());
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    for(const bool grouped:{false,true}) {
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList results;
        if(grouped) { groups.push_back(input->output()[0]); results.push_back(input->output()[0]); }
        results.push_back(node<c::Alias>(false_count,"false_count"));
        results.push_back(node<c::Alias>(false_max,"false_max"));
        results.push_back(node<c::Alias>(ordinary,"ordinary_count"));
        const auto plan=node<c::Aggregate>(groups,results,input);
        validate_native_optimizer_read_plan(*f.connection,plan,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer->execute(plan);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        const auto actual=cast_node<const c::Aggregate>(optimized);
        check(actual && actual->aggregate_expressions().size()==results.size(),"mixed aggregate default optimizer changed result arity");
        const auto count_alias=cast_node<const c::Alias>(actual->aggregate_expressions()[grouped?1:0]);
        const auto max_alias=cast_node<const c::Alias>(actual->aggregate_expressions()[grouped?2:1]);
        const auto count_literal=count_alias?cast_node<const c::Literal>(count_alias->child()):nullptr;
        const auto max_literal=max_alias?cast_node<const c::Literal>(max_alias->child()):nullptr;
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
        auto missing_args=missing_settings.services->values();
        missing_args.empty_aggregate={}; missing_settings.services=node<c::OptimizerServices>(std::move(missing_args));
        auto missing=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,missing_settings);
        rejects<c::UnsupportedOptimizerPath>([&]{missing->execute(plan);});
        const auto prior=f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior+
            ",org.apache.spark.sql.catalyst.optimizer.EliminateAggregateFilter");
        validate_native_optimizer_read_plan(*f.connection,optimizer->execute(plan),c::OptimizerReadPhase::After);
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules",*prior);
    }
    // A global constant Aggregate still represents the single empty-group result.
    for(const c::Aggregate::AggregateList &results:std::vector<c::Aggregate::AggregateList>{
            {node<c::Alias>(false_count,"only_false")},
            {node<c::Alias>(false_count,"false_count"),node<c::Alias>(false_max,"false_max")}}) {
        const auto plan=node<c::Aggregate>(c::LogicalPlan::Expressions{},results,input);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto optimized = optimizer->execute(plan);
        validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
        const auto aggregate = cast_node<const c::Aggregate>(optimized);
        check(aggregate && same_output(plan, optimized),
            "all-FALSE global aggregate preserves its result row and output identity");
        for (size_t i = 0; i < results.size(); ++i) {
            const auto alias = cast_node<const c::Alias>(aggregate->aggregate_expressions()[i]);
            const auto literal = alias ? cast_node<const c::Literal>(alias->child()) : nullptr;
            const auto expected = i == 0 ? d::Value::BIGINT(0) : d::Value(d::LogicalType::BIGINT);
            check(literal && literal->value().type() == expected.type() &&
                d::Value::NotDistinctFrom(literal->value(), expected),
                "all-FALSE aggregate retains native COUNT and MAX empty results");
        }
    }
    const auto settings=f.settings();
    check(bool(settings.services->values().empty_aggregate),"default native optimizer lacks empty aggregate service");
    rejects<c::UnsupportedOptimizerPath>([&]{settings.services->values().empty_aggregate(*node<ForeignEmptyAggregate>());});
    auto stale=cast_node<const c::NativeAggregateFunction>(count->with_new_children({input->output()[1]}));
    rejects<std::invalid_argument>([&]{settings.services->values().empty_aggregate(*stale);});
    check(f.splits->value()==0,"aggregate empty result/default optimization must not split fixed input");
}
void coalesce_profile(Fixture &f) {
    const auto input = f.scan();
    auto optimizer=node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
    for (int32_t count : {1, 2, 7}) {
        const auto plan = node<c::Repartition>(count, false, input);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto result = optimizer->execute(plan);
        const auto actual = cast_node<const c::Repartition>(result);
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
        const auto upper = node<c::Project>(c::Project::ProjectList{plan->output()[0]}, plan);
        validate_native_optimizer_read_plan(*f.connection, upper, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer->execute(upper), c::OptimizerReadPhase::After);
        const auto filtered = node<c::Filter>(node<c::IsNotNull>(plan->output()[1]), plan);
        const auto chain = node<c::Project>(c::Project::ProjectList{
            node<c::Alias>(node<c::IsNull>(filtered->output()[1]), "computed"),
            node<c::Alias>(filtered->output()[0], "key")}, filtered);
        validate_native_optimizer_read_plan(*f.connection, chain, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer->execute(chain), c::OptimizerReadPhase::After);
        const auto random_consumer = node<c::Project>(c::Project::ProjectList{
            node<c::Alias>(c::Rand::from_seed(1), "random")}, plan);
        for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
            rejects<c::UnsupportedOptimizerPath>([&] {
                validate_native_optimizer_read_plan(*f.connection, random_consumer, phase);
            });
        for (const auto &consumer : std::vector<LP>{
                c::Limit::apply(node<c::Literal>(d::Value::INTEGER(1)), plan), node<c::Repartition>(1, false, plan)}) {
            validate_native_optimizer_read_plan(*f.connection, consumer, c::OptimizerReadPhase::Before);
            validate_native_optimizer_read_plan(*f.connection, optimizer->execute(consumer), c::OptimizerReadPhase::After);
        }
    }
    const auto random = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(c::Rand::from_seed(0), "random")}, input);
    const auto limit = c::Limit::apply(node<c::Literal>(d::Value::INTEGER(2)), input);
    for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
        rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection,
            node<c::Repartition>(2, false, random), phase); });
    for (const auto &producer : std::vector<LP>{limit, node<c::OneRowRelation>(), node<c::Repartition>(1, true, input)}) {
        const auto grouped = node<c::Repartition>(2, false, producer);
        validate_native_optimizer_read_plan(*f.connection, grouped, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer->execute(grouped), c::OptimizerReadPhase::After);
    }
    check(f.splits->value() == 0, "Coalesce qualification must not discover or split actual sources");
}
void expand_profile(Fixture &f) {
    auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
    for (const LP &seed : std::vector<LP>{f.scan(), node<c::Range>(0, 6, 1, 3),
            node<c::Range>(0, 0, 1, 3), node<c::OneRowRelation>()}) {
        const auto key = node<c::AttributeReference>("generated", d::LogicalType::BIGINT, true);
        const auto nil = node<c::Literal>(d::Value(d::LogicalType::BIGINT));
        const auto expanded = node<c::Expand>(c::Expand::Projections{
            {node<c::Literal>(d::Value::BIGINT(7))}, {nil}}, c::LogicalPlan::Attributes{key}, seed);
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(expanded->output()));
        const auto order = compiler.bind_order(node<c::SortOrder>(key, c::SortDirection::descending()));
        for (const LP &consumer : std::vector<LP>{expanded,
                node<c::Project>(c::Project::ProjectList{key}, expanded),
                node<c::LocalLimit>(node<c::Literal>(d::Value::INTEGER(1)), expanded),
                node<c::GlobalLimit>(node<c::Literal>(d::Value::INTEGER(1)), expanded),
                node<c::Sort>(c::SortOrder::Ordering{order}, false, expanded),
                node<c::Repartition>(1, true, expanded),
                node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{key}, expanded, 2)}) {
            validate_native_optimizer_read_plan(*f.connection, consumer, c::OptimizerReadPhase::Before);
            validate_native_optimizer_read_plan(*f.connection, optimizer->execute(consumer), c::OptimizerReadPhase::After);
        }
        const auto zero = node<c::Expand>(c::Expand::Projections(2), c::LogicalPlan::Attributes{}, seed);
        const auto public_column = node<c::Project>(c::Project::ProjectList{
            node<c::Alias>(node<c::Literal>(d::Value::BIGINT(7)), "value")},
            node<c::LocalLimit>(node<c::Literal>(d::Value::INTEGER(1)), zero));
        validate_native_optimizer_read_plan(*f.connection, public_column, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection, optimizer->execute(public_column), c::OptimizerReadPhase::After);
        rejects<std::invalid_argument>([&] { validate_native_optimizer_read_plan(*f.connection,
            node<c::Expand>(c::Expand::Projections{{nil}}, c::LogicalPlan::Attributes{key->with_nullability(false)}, seed),
            c::OptimizerReadPhase::Before); });
        const auto limited = node<c::LocalLimit>(node<c::Literal>(d::Value::INTEGER(1)), expanded);
        for (const LP &input : std::vector<LP>{expanded, limited,
                node<c::Sort>(c::SortOrder::Ordering{order}, false, limited)}) {
            const auto sum = bind_native_sum(*f.connection, key)->to_aggregate_expression();
            const auto aggregate = node<c::Aggregate>(c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{
                node<c::Alias>(sum, "sum")}, input);
            validate_native_optimizer_read_plan(*f.connection, aggregate, c::OptimizerReadPhase::Before);
            const auto optimized = optimizer->execute(aggregate);
            validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
            check(same_output(aggregate, optimized), "Aggregate over Expand preserves its output contract");
        }
    }
    check(f.splits->value() == 0, "Expand qualification must not read or split its seed");
}
void union_profile(Fixture &f) {
    const auto first=f.scan(),second=f.scan();
    const auto input=node<c::Union>(c::LogicalPlan::Children{first,second,first});
    validate_native_optimizer_read_plan(*f.connection,input,c::OptimizerReadPhase::Before);
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    const auto result=optimizer->execute(input);
    const auto actual=cast_node<const c::Union>(result);
    check(actual && actual->children().size()==3,"default Union ALL optimization removed a repeated branch occurrence");
    const std::vector<LP> expected_branches{first,second,first};
    for(size_t branch=0;branch<expected_branches.size();++branch) {
        const auto expected=expected_branches[branch]->output();
        const auto observed=actual->children()[branch]->output();
        check(observed.size()==expected.size(),"Union optimization changed a branch output width");
        for(size_t column=0;column<expected.size();++column)
            check(observed[column]->with_qualifier({})->fast_equals(*expected[column]->with_qualifier({})),
                "Union optimization must retain each branch occurrence in its original position");
    }
    validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
    check(actual->output()[0]->expr_id()==input->output()[0]->expr_id() && f.splits->value()==0,
        "Union optimization changed first output identity or discovered partitions");
    for(const auto &outside:std::vector<LP>{
            node<c::Union>(c::LogicalPlan::Children{first,second},true,false),
            node<c::Union>(c::LogicalPlan::Children{first,second},true,true),
            node<c::Union>(c::LogicalPlan::Children{first})})
        for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After})
            rejects<c::UnsupportedOptimizerPath>([&]{validate_native_optimizer_read_plan(*f.connection,outside,phase);});
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After})
        rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
            node<c::Union>(c::LogicalPlan::Children{first,node<c::OneRowRelation>()}),phase);});
    const auto random=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(c::Rand::from_seed(0),"random")},first);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        try { validate_native_optimizer_read_plan(*f.connection,node<c::Union>(c::LogicalPlan::Children{random,random}),phase);
            throw std::runtime_error("nondeterministic Union branch was admitted"); }
        catch(const c::UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find("deterministic")!=std::string::npos,
                "Union must refuse Task-context-dependent P/F before expression lowering");
        }
    }
    const auto aliases=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(input->output()[1],"duplicate"),
        node<c::Alias>(input->output()[0],"duplicate")},input);
    const auto filtered=node<c::Filter>(node<c::IsNotNull>(input->output()[1]),input);
    const auto chain=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(node<c::IsNull>(filtered->output()[1]),"computed"),
        node<c::Alias>(filtered->output()[0],"key")},filtered);
    for(const LP &consumer:std::vector<LP>{aliases,filtered,chain}) {
        validate_native_optimizer_read_plan(*f.connection,consumer,c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection,optimizer->execute(consumer),c::OptimizerReadPhase::After);
    }
    // Before already accepts qualifier-only SubqueryAlias. The real
    // FinishAnalysis must remove it before the After proof is evaluated.
    const auto raw_alias=node<c::SubqueryAlias>("union_input",input);
    const auto alias_filter=node<c::Filter>(
        node<c::IsNotNull>(raw_alias->output()[1]),raw_alias);
    const auto alias_consumer=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(node<c::IsNull>(alias_filter->output()[1]),"computed"),
        node<c::Alias>(alias_filter->output()[0],"key")},alias_filter);
    for(const LP &raw:std::vector<LP>{raw_alias,alias_consumer}) {
        validate_native_optimizer_read_plan(*f.connection,raw,c::OptimizerReadPhase::Before);
        const auto prepared=optimizer->execute(raw);
        check(!prepared->exists([](const LP &node){return bool(cast_node<const c::SubqueryAlias>(node));}),
            "real FinishAnalysis did not remove the raw Union alias wrapper");
        validate_native_optimizer_read_plan(*f.connection,prepared,c::OptimizerReadPhase::After);
    }
    const auto upper_random=node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(c::Rand::from_seed(1),"random")},input);
    for(auto phase:{c::OptimizerReadPhase::Before,c::OptimizerReadPhase::After}) {
        try { validate_native_optimizer_read_plan(*f.connection,upper_random,phase);
            throw std::runtime_error("nondeterministic Union consumer was admitted"); }
        catch(const c::UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find("deterministic Project/Filter consumers")!=std::string::npos,
                "Union must refuse its actual nondeterministic root chain before expression lowering");
        }
    }
    for(const LP &consumer:std::vector<LP>{
            c::Limit::apply(node<c::Literal>(d::Value::INTEGER(1)),input),
            node<c::Repartition>(1,false,input),node<c::Union>(c::LogicalPlan::Children{input,first})}) {
        validate_native_optimizer_read_plan(*f.connection,consumer,c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(*f.connection,optimizer->execute(consumer),c::OptimizerReadPhase::After);
    }
    check(f.splits->value()==0,"Union consumer qualification or optimization discovered source partitions");
    const auto narrow=node<c::Project>(c::Project::ProjectList{second->output()[0]},second);
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
        node<c::Union>(c::LogicalPlan::Children{first,narrow}),c::OptimizerReadPhase::Before);});
}
void json_pruning_profile(Fixture &f) {
    const auto input = f.scan({LogicalTypeId::Varchar});
    const auto schema = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", d::LogicalType::VARCHAR}});
    const auto project_field = [&](const c::Expression::Ptr &parser) {
        const auto field = node<c::GetStructField>(parser, 0, "a");
        // Publish the fixture's output metadata explicitly while leaving the
        // parser in the native pruning domain with no schema annotations.
        const auto alias = node<c::Alias>(field, "result", c::ExprId::new_expr_id(),
            std::vector<std::string>{}, std::optional<c::Metadata>(c::Metadata{}));
        return node<c::Project>(c::Project::ProjectList{alias}, input);
    };
    const auto parser = cast_node<const c::JsonToStructs>(bind_native_format_expression(*f.connection,
        node<c::JsonToStructs>(c::AnnotatedType(schema), c::FormatOptions{}, input->output()[0])));
    const auto plan = project_field(parser);
    validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
    const auto disabled = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
    const auto parser_width = [&](const LP &candidate) {
        const auto projection = cast_node<const c::Project>(candidate);
        check(bool(projection), "JSON default optimizer must retain its actual projection");
        const auto alias = cast_node<const c::Alias>(projection->project_list()[0]);
        const auto field = alias ? cast_node<const c::GetStructField>(alias->child()) : PlanningBorrow<const c::GetStructField>{};
        const auto parsed = field ? cast_node<const c::JsonToStructs>(field->child()) : PlanningBorrow<const c::JsonToStructs>{};
        check(bool(parsed), "JSON default optimizer lost the bound parser/extractor");
        return d::StructType::GetChildCount(parsed->schema().native_type);
    };
    check(parser_width(disabled) == 2 && same_output(plan, disabled), "excluded JSON rule must retain its complete parser schema");
    const auto prior = f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
    auto enabled = *prior;
    const std::string token = "org.apache.spark.sql.catalyst.optimizer.OptimizeCsvJsonExprs,";
    const auto position = enabled.find(token);
    check(position != std::string::npos, "fixture must explicitly remove only its JSON exclusion");
    enabled.erase(position, token.size());
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", enabled);
    const auto optimized = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *prior);
    validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
    check(parser_width(optimized) == 1, "default native optimizer must prune the JSON parser schema");
    check(same_output(plan, optimized), "JSON pruning must preserve the output contract");
    const auto forged = project_field(node<c::JsonToStructs>(c::AnnotatedType(schema),
        c::FormatOptions{}, input->output()[0]));
    rejects<std::invalid_argument>([&] { validate_native_optimizer_read_plan(*f.connection, forged, c::OptimizerReadPhase::Before); });
}
void decimal_sum_profile(Fixture &f) {
    for (bool filtered : {false, true}) {
        const auto input = f.scan({LogicalTypeId::Decimal, 8, 2});
        const auto predicate = filtered ? std::optional<c::Expression::Ptr>(input->output()[2]) : std::nullopt;
        const auto sum = bind_native_sum(*f.connection, input->output()[0])->to_aggregate_expression(false, predicate);
        const auto plan = node<c::Aggregate>(c::LogicalPlan::Expressions{},
            c::Aggregate::AggregateList{node<c::Alias>(sum, "total")}, input);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto optimized = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
        validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
        const auto aggregate = cast_node<const c::Aggregate>(optimized);
        check(aggregate && same_output(plan, optimized), "default decimal SUM must preserve its output contract");
        const auto output = cast_node<const c::Alias>(aggregate->aggregate_expressions()[0]);
        check(output && bool(cast_node<const c::MakeDecimal>(output->child())),
            "default native read optimizer must consume its qualified decimal SUM rewrite");
        const auto decimal = cast_node<const c::MakeDecimal>(output->child());
        const auto reduced = cast_node<const c::AggregateExpression>(decimal->child());
        check(reduced && bool(reduced->filter()) == bool(sum->filter()) &&
            (!sum->filter() || (*reduced->filter())->semantic_equals(**sum->filter())) &&
            reduced->result_id() == sum->result_id(),
            "default decimal SUM must preserve its FILTER and result identity");
        const auto prior = f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *prior +
            ",org.apache.spark.sql.catalyst.optimizer.DecimalAggregates");
        const auto disabled = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *prior);
        const auto preserved = cast_node<const c::Aggregate>(disabled);
        check(preserved && same_output(plan, disabled) && bool(cast_node<const c::AggregateExpression>(
            cast_node<const c::Alias>(preserved->aggregate_expressions()[0])->child())),
            "excluding DecimalAggregates must retain the legal original native SUM");
        // An unbound permanent primitive cannot borrow the optimizer's admission.
        const auto forged = node<c::Aggregate>(c::LogicalPlan::Expressions{},
            c::Aggregate::AggregateList{node<c::Alias>(node<c::MakeDecimal>(sum, 38, 2, false), "total")}, aggregate->child());
        rejects<std::invalid_argument>([&] {
            validate_native_optimizer_read_plan(*f.connection, forged, c::OptimizerReadPhase::After);
        });
    }
}
// Fixed Spark 4.0.1 OptimizeInSuite and SQLConf: use the production
// settings and full default batches, rather than a fixture-injected rule list.
void optimize_in_default_profile(Fixture &f) {
    const auto saved = f.conf->get_all_confs();
    const char *threshold_key = "spark.sql.optimizer.inSetConversionThreshold";
    const char *legacy_key = "spark.sql.legacy.nullInEmptyListBehavior";
    const std::string rule_name = "org.apache.spark.sql.catalyst.optimizer.OptimizeIn";
    f.conf->unset_conf(threshold_key);
    f.conf->unset_conf(legacy_key);
    check(f.conf->optimizer_in_set_conversion_threshold() == 10,
        "source IN conversion threshold defaults to ten");
    check(!sql::internal::SQLConf::get_config_entry(legacy_key), "retired empty-IN mode is not registered");
    const auto result_expression = [](const LP &plan) -> c::Expression::Ptr {
        const auto projection = cast_node<const c::Project>(plan);
        check(projection && projection->project_list().size() == 1,
            "IN optimization preserves the result Project");
        const auto alias = cast_node<const c::Alias>(projection->project_list().front());
        return alias ? alias->child() : projection->project_list().front();
    };
    for (int32_t threshold : {int32_t(-1), int32_t(0), int32_t(2), int32_t(10),
            std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()}) {
        f.conf->set_conf_string(threshold_key, std::to_string(threshold));
        for (int count : {1, 2, 10, 11}) {
            const auto source = f.scan();
            CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(source->output()));
            c::Expression::Children list;
            for (int i = 0; i < count; ++i) list.push_back(node<c::Literal>(d::Value::BIGINT(i)));
            list.push_back(list.front()); // Threshold applies after deduplication.
            const auto raw = compiler.bind_in(node<c::In>(source->output()[0], list));
            auto settings = f.settings();
            const auto services = settings.services->values();
            check(services.in_set_conversion_threshold == threshold && services.optimize_in.equality &&
                services.optimize_in.in && services.optimize_in.in_set,
                "default query settings own all three IN rewrite bindings and signed threshold");
            const auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
            const auto optimized = optimizer->execute(project(raw, source));
            const auto expression = result_expression(optimized);
            if (count == 1) check(bool(cast_node<const c::EqualTo>(expression)),
                "source singleton conversion precedes every threshold branch");
            else if (threshold < count) check(bool(cast_node<const c::InSet>(expression)),
                "deduplicated set converts only when strictly above the signed threshold");
            else {
                const auto in = cast_node<const c::In>(expression);
                check(in && in->list().size() == static_cast<size_t>(count),
                    "deduplicated list at or below threshold remains a bound In");
            }
            (void)compiler.compile(expression);
            validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
        }
    }
    f.conf->set_conf_string(threshold_key, "10");
    for (bool enabled : {false, true}) for (bool negated : {false, true}) {
        f.conf->set_conf_string(legacy_key, "not-a-boolean");
        configure_exclusions(f.conf);
        if (!enabled) f.conf->set_conf_string("spark.sql.optimizer.excludedRules",
            *f.conf->optimizer_excluded_rules() + "," + rule_name);
        const auto source = f.scan();
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(source->output()));
        const auto raw = compiler.bind_in(node<c::In>(source->output()[2], c::Expression::Children{}));
        const auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
        const auto optimized = optimizer->execute(project(raw, source));
        const auto expression = result_expression(optimized);
        if (!enabled) check(bool(cast_node<const c::In>(expression)),
            "excluding OptimizeIn retains a legal original empty In");
        else check(bool(cast_node<const c::Literal>(expression)),
            "default chain consumes the source empty-list rewrite before later boolean simplification");
        auto native = compiler.compile(negated ? c::Expression::Ptr(node<c::Not>(expression)) : expression);
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(),
            {d::LogicalType::BIGINT, d::LogicalType::VARCHAR, d::LogicalType::BOOLEAN});
        input.SetChildCardinality(2);
        for (d::idx_t row = 0; row < 2; ++row) {
            input.data[0].SetValue(row, d::Value::BIGINT(1));
            input.data[1].SetValue(row, d::Value("text"));
            input.data[2].SetValue(row, row == 0 ? d::Value::BOOLEAN(true) : d::Value(d::LogicalType::BOOLEAN));
        }
        d::Vector output(d::LogicalType::BOOLEAN);
        f.connection->context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*f.connection->context, *native);
            executor.ExecuteExpression(input, output);
        });
        check(!output.GetValue(0).IsNull() && output.GetValue(0).GetValue<bool>() == negated,
            "non-NULL probe IN empty list is false with the rule enabled or disabled");
        check(!output.GetValue(1).IsNull() && output.GetValue(1).GetValue<bool>() == negated,
            "NULL probe IN/NOT IN empty is FALSE/TRUE independently of ANSI and rule exclusion");
    }
    configure_exclusions(f.conf);
    const auto source = f.scan();
    CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(source->output()));
    const auto key = source->output()[0];
    // Non-Literal list members must stay In; both consumer phases accept it.
    const auto unchanged = compiler.bind_in(node<c::In>(key, c::Expression::Children{key, key}));
    auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
    check(bool(cast_node<const c::In>(result_expression(optimizer->execute(project(unchanged, source))))),
        "default fixed point never converts attribute candidates into an InSet");
    rejects<std::invalid_argument>([&] {
        optimizer->execute(project(node<c::In>(key, c::Expression::Children{node<c::Literal>(d::Value::BIGINT(1))}), source));
    });
    const auto input_set = compiler.bind_in_set(node<c::InSet>(key,
        c::LiteralValueSet({d::Value::BIGINT(1), d::Value::BIGINT(2)})));
    const auto set_plan = optimizer->execute(project(input_set, source));
    check(bool(cast_node<const c::InSet>(result_expression(set_plan))),
        "an existing bound InSet remains legal on repeated default optimization");
    auto corrupt_set = *input_set->native_binding();
    corrupt_set.can_throw = !corrupt_set.can_throw;
    rejects<std::invalid_argument>([&] {
        optimizer->execute(project(input_set->with_native_binding(corrupt_set), source));
    });
    // Rebinding detects native property corruption; resolved alone is not proof.
    auto corrupt = *unchanged->native_binding();
    corrupt.can_throw = !corrupt.can_throw;
    rejects<std::invalid_argument>([&] { optimizer->execute(project(unchanged->with_native_binding(corrupt), source)); });
    f.conf->set_conf_string(threshold_key, "11");
    rejects<c::UnsupportedOptimizerPath>([&] { optimizer->execute(project(unchanged, source)); });
    f.conf->set_conf_string(threshold_key, "10");
    f.conf->set_conf_string(legacy_key, "false");
    (void)optimizer->execute(project(unchanged, source));
    f.conf->unset_conf(threshold_key);
    f.conf->unset_conf(legacy_key);
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    f.conf->set_conf(saved);
    check(f.splits->value() == 0, "IN default optimization never reads source partitions");
}

void original_default_chain(Fixture &f) {
    auto settings = f.settings();
    auto optimizer=node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
    const auto batches = optimizer->default_batches();
    std::vector<std::string> actual;
    for (const auto &batch : batches) { check(!batch.rules.empty(), "no executable identity/empty group"); actual.push_back(batch.name); }
    const std::vector<std::string> expected{
        "Finish Analysis", "Rewrite With expression", "Eliminate Distinct", "Inline CTE", "Union", "LocalRelation early",
        "Pullup Correlated Expressions", "Subquery", "Replace Operators", "Aggregate",
        "Operator Optimization before Inferring Filters", "Infer Filters", "Operator Optimization after Inferring Filters",
        "Push extra predicate through join", "Clean Up Temporary CTE Info", "Pre CBO Rules", "Early Filter and Projection Push-Down",
        "Update CTE Relation Stats", "Join Reorder", "Eliminate Sorts", "Decimal Optimizations", "Distinct Aggregate Rewrite",
        "Object Expressions Optimization", "LocalRelation",
        "Optimize One Row Plan", "Check Cartesian Products", "RewriteSubquery", "NormalizeFloatingNumbers",
        "ReplaceUpdateFieldsExpression", "Optimize Metadata Only Query", "PartitionPruning",
        "InjectRuntimeFilter", "MergeScalarSubqueries", "Pushdown Filters from PartitionPruning",
        "Cleanup filters that cannot be pushed down", "Extract Native Scalar UDFs", "Infer window group limit", "Replace CTE with Repartition"};
    check(actual == expected, "original nonempty default groups retain complete source order");
    const auto scan_batch = std::find(actual.begin(), actual.end(), "Early Filter and Projection Push-Down") - actual.begin();
    const std::vector<std::string> expected_scan_rules{
        "org.apache.spark.sql.execution.datasources.SchemaPruning",
        "org.apache.spark.sql.execution.datasources.v2.GroupBasedRowLevelOperationScanPlanning",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanPartitioningAndOrdering",
        "lemo.query.WritePreparation",
        "org.apache.spark.sql.execution.datasources.PruneFileSourcePartitions",
        "org.apache.spark.sql.execution.datasources.PushVariantIntoScan"};
    std::vector<std::string> scan_rules;
    for (const auto &rule : batches[scan_batch].rules) scan_rules.push_back(rule->rule_name());
    check(batches[scan_batch].strategy.kind == e::SparkOptimizer::Strategy::Kind::Once &&
        scan_rules == expected_scan_rules, "complete scan rule group retains its original Once position");
    check(batches[10].strategy.kind == e::SparkOptimizer::Strategy::Kind::FixedPoint &&
        batches[10].rules == batches[12].rules, "two original Operator fixed-point rounds share concrete rules");
    const auto operator_names = [&](const auto &groups) {
        check(groups.at(10).rules == groups.at(12).rules, "both Operator rounds share the current rule set");
        std::vector<std::string> names;
        for (const auto &rule : groups.at(10).rules) names.push_back(rule->rule_name());
        return names;
    };
    const auto original = operator_names(batches);
    const auto exclusion_key = "spark.sql.optimizer.excludedRules";
    const auto saved = f.conf->get_conf_string(exclusion_key).value();
    const std::string first = "org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughUnion";
    check(!original.empty() && original.front() == first, "first optional Operator rule starts enabled");
    f.conf->set_conf_string(exclusion_key, saved + "," + first);
    check(operator_names(optimizer->default_batches()) == std::vector<std::string>(original.begin() + 1, original.end()),
        "reassembly removes just the newly excluded rule in both rounds");
    f.conf->set_conf_string(exclusion_key, saved);
    check(operator_names(optimizer->default_batches()) == original && operator_names(batches) == original,
        "restoring exclusions rebuilds the same order without mutating prior batches");
    auto source = f.scan();
    auto key = source->output()[0];
    auto bound = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(source->output())).bind_comparison(
        node<c::GreaterThan>(key, node<c::Literal>(d::Value::BIGINT(2))));
    auto filtered = node<c::Filter>(bound, source);
    auto input = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(filtered->output()[1], "same"),
        node<c::Alias>(filtered->output()[1], "same"), filtered->output()[0]}, filtered);
    const auto optimized = optimizer->execute(input);
    check(!optimized->exists([](const LP &node) { return bool(cast_node<const c::DataSourceRelation>(node)) ||
        bool(cast_node<const c::SubqueryAlias>(node)); }), "real FinishAnalysis and V2 scan preparation consumed raw inputs");
    check(optimized->exists([](const LP &node) { return bool(cast_node<const c::DataSourceScanRelation>(node)); }),
        "default chain actually produced permanent ScanRelation");
    check(optimized->output().size() == 3 && optimized->output()[0]->expr_id() == input->output()[0]->expr_id() &&
        optimized->output()[1]->expr_id() == input->output()[1]->expr_id(), "duplicate alias names retain distinct ExprIds and original output order");
    check(f.splits->value() == 0, "optimizer performed no partition planning or source reading");
    // Re-optimization is legal on the real closure and does not create builders
    // for already prepared scans or invent a new logical stage.
    validate_native_optimizer_read_plan(*f.connection, optimizer->execute(optimized), c::OptimizerReadPhase::After);
    for (const auto &condition : {c::Literal::true_literal(), c::Literal::false_literal(),
            node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}) {
        auto value = optimizer->execute(node<c::Filter>(condition, f.scan()));
        if (condition == c::Literal::true_literal())
            check(cast_node<const c::DataSourceScanRelation>(value) != nullptr, "true Filter removed by actual optimizer");
        else check(cast_node<const c::LocalRelation>(value) != nullptr, "false/NULL Filter becomes legal empty LocalRelation");
    }
    auto literal = node<c::Literal>(d::Value::BIGINT(7));
    validate_native_optimizer_read_plan(*f.connection, optimizer->execute(project(literal, node<c::OneRowRelation>())),
        c::OptimizerReadPhase::After);
}
class ReadPlannerBackend final:public e::SparkPlannerBackend{
    struct GCArgs{std::tuple<cppgc::Member<const c::HintErrorHandler>> fields;};friend struct NodeFactory<ReadPlannerBackend>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const c::HintErrorHandler> hints){return {{access.member(hints)}};}
public:
    ReadPlannerBackend(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkPlannerBackend::Trace(v);fields_.Trace(v);}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("unconfigured aggregate planner fixture");}
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &)const override{throw std::logic_error("unconfigured key normalizer fixture");}
    PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &)const override{throw std::logic_error("unconfigured default literal fixture");}
    bool hash_key_supported(const c::Expression::Ptr &)const override{throw std::logic_error("unconfigured hash key fixture");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unconfigured orderable keys fixture");}
    PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:PlanningFields<cppgc::Member<const c::HintErrorHandler>> fields_;
};
void count_one_shuffle_profile(Fixture &f) {
    const auto source = f.scan();
    const auto projected = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(source->output()[1], "same"),
        node<c::Alias>(source->output()[1], "same"), source->output()[0]}, source);
    const auto input = node<c::Repartition>(1, true,
        node<c::Repartition>(1, true, projected));
    validate_native_optimizer_read_plan(*f.connection, input, c::OptimizerReadPhase::Before);
    auto optimizer=node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
    const auto optimized = optimizer->execute(input);
    const auto repartition = cast_node<const c::Repartition>(optimized);
    check(repartition && repartition->num_partitions() == 1 && repartition->shuffle() &&
        !cast_node<const c::Repartition>(repartition->child()),
        "original default CollapseRepartition must retain only the outer count-one Shuffle");
    check(same_output(optimized, input), "default optimization preserves original child Schema/ExprIds");
    validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
    e::SparkPlannerSettings settings;
    settings.join_selection.join_selection.num_shuffle_partitions = 2;
    const auto backend=node<ReadPlannerBackend>(f.hints);
    const auto planner = node<e::SparkPlanner>(settings, backend, f.extensions);
    const auto physical = planner->plan(optimized).next();
    const auto exchange = cast_node<const e::exchange::ShuffleExchangeExec>(physical);
    check(exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::REPARTITION_BY_NUM &&
        cast_node<const c::SinglePartition>(exchange->output_partitioning()) &&
        same_output(exchange, optimized),
        "original seven-strategy Planner must produce a genuine SinglePartition ShuffleExchange");
    for (const auto &child : std::vector<LP>{source, repartition->child()}) {
        for (const auto &outside : std::vector<LP>{node<c::Repartition>(2, true, child),
                node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{}, child, 1)}) {
            for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After})
                rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, outside, phase); });
            rejects<c::UnsupportedOptimizerPath>([&] { optimizer->execute(outside); });
        }
    }
    const auto fields = projected->output();
    const auto hash_input = node<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{fields[2], fields[0], fields[2]}, projected, 4);
    const auto hash_optimized = optimizer->execute(hash_input);
    validate_native_optimizer_read_plan(*f.connection, hash_optimized, c::OptimizerReadPhase::After);
    const auto hash_physical = cast_node<const e::exchange::ShuffleExchangeExec>(planner->plan(hash_optimized).next());
    const auto hash_partitioning = hash_physical ? cast_node<const c::HashPartitioning>(hash_physical->output_partitioning()) : nullptr;
    check(hash_partitioning && hash_partitioning->num_partitions() == 4 && hash_partitioning->expressions().size() == 3 &&
        hash_partitioning->expressions()[0]->semantic_equals(*fields[2]) &&
        hash_partitioning->expressions()[1]->semantic_equals(*fields[0]) &&
        hash_partitioning->expressions()[2]->semantic_equals(*fields[2]) && same_output(hash_physical, hash_optimized),
        "default Optimizer/Planner lost Hash key order, duplicate occurrence, count or child output");
    const auto prepared_projected = optimizer->execute(projected);
    for (const auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
        const auto child = phase == c::OptimizerReadPhase::Before ? projected : prepared_projected;
        const auto key = child->output()[0];
        const auto default_count_hash = node<c::RepartitionByExpression>(
            c::LogicalPlan::Expressions{key}, child, std::nullopt);
        validate_native_optimizer_read_plan(*f.connection, default_count_hash, phase);
        for (const auto &outside : std::vector<LP>{
                node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{key}, child, 4097),
                node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{c::Rand::from_seed(1)}, child, 4)}) {
            rejects<c::UnsupportedOptimizerPath>([&] {
                validate_native_optimizer_read_plan(*f.connection, outside, phase);
            });
        }
        const auto constant_key = node<c::RepartitionByExpression>(
            c::LogicalPlan::Expressions{c::Literal::true_literal()}, child, 4);
        validate_native_optimizer_read_plan(*f.connection, constant_key, phase);
    }
    check(f.splits->value() == 0, "profile/optimizer/Planner must not invoke partition planning or source reading");
}
void inner_join_profile(Fixture &f) {
    const auto left=f.scan(), right=f.scan();
    auto visible=left->output();const auto fields=right->output();visible.insert(visible.end(),fields.begin(),fields.end());
    const auto equality=CatalystExpressionCompiler(*f.connection,c::AttributeSeq(visible)).bind_equality(
        node<c::EqualTo>(left->output()[0],right->output()[0]));
    const auto inner=node<c::Join>(left,right,node<c::Inner>(),equality,
        c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});
    validate_native_optimizer_read_plan(*f.connection,inner,c::OptimizerReadPhase::Before);
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    const auto optimized=optimizer->execute(inner);
    validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
    const auto before=inner->output(), after=optimized->output();
    check(before.size()==after.size(),"Inner Join output width changed");
    // FinishAnalysis removes SubqueryAlias qualifiers, as in the original
    // Spark rule. Output identity/type/metadata and occurrence remain exact.
    for(size_t i=0;i<before.size();++i)
        check(before[i]->with_qualifier({})->fast_equals(*after[i]->with_qualifier({})),
            "Inner Join output identity/type/metadata changed beyond alias qualification");
    check(optimized->exists([](const LP &node) {
        const auto join=cast_node<const c::Join>(node);
        return join && bool(cast_node<const c::Inner>(join->join_type())) && !join->hint().is_empty();
    }),"default Optimizer lost ordinary Inner Join output or permanent strategy hint");
    const auto outer=node<c::Join>(left,right,node<c::LeftOuter>(),equality);
    validate_native_optimizer_read_plan(*f.connection,outer,c::OptimizerReadPhase::Before);
    const auto optimized_outer=optimizer->execute(outer);
    validate_native_optimizer_read_plan(*f.connection,optimized_outer,c::OptimizerReadPhase::After);
    const auto outer_output=outer->output(), optimized_output=optimized_outer->output();
    check(outer_output.size()==optimized_output.size(),"LeftOuter optimizer changed output width");
    for(size_t i=0;i<outer_output.size();++i)
        check(outer_output[i]->with_qualifier({})->fast_equals(*optimized_output[i]->with_qualifier({})),
            "LeftOuter optimizer changed public identity/type/nullable beyond alias qualification");
    for(const auto type:{c::JoinType::Ptr(node<c::LeftSemi>()),c::JoinType::Ptr(node<c::LeftAnti>())}) {
        const auto join=node<c::Join>(left,right,type,equality);
        validate_native_optimizer_read_plan(*f.connection,join,c::OptimizerReadPhase::Before);
        const auto optimized=optimizer->execute(join);
        validate_native_optimizer_read_plan(*f.connection,optimized,c::OptimizerReadPhase::After);
        const auto output=optimized->output();
        check(output.size()==left->output().size(),"existence optimizer leaked right output");
        for(size_t i=0;i<output.size();++i)
            check(output[i]->with_qualifier({})->fast_equals(*left->output()[i]->with_qualifier({})),
                "existence optimizer changed left identity/type/nullable");
    }
    const auto right_outer=node<c::Join>(left,right,node<c::RightOuter>(),equality);
    validate_native_optimizer_read_plan(*f.connection,right_outer,c::OptimizerReadPhase::Before);
    const auto optimized_right=optimizer->execute(right_outer);
    validate_native_optimizer_read_plan(*f.connection,optimized_right,c::OptimizerReadPhase::After);
    const auto right_output=right_outer->output(),optimized_right_output=optimized_right->output();
    check(right_output.size()==optimized_right_output.size(),"RightOuter optimizer changed output width");
    for(size_t i=0;i<right_output.size();++i)
        check(right_output[i]->with_qualifier({})->fast_equals(*optimized_right_output[i]->with_qualifier({})),
            "RightOuter optimizer changed identity/type/nullable");
    const auto full_outer=node<c::Join>(left,right,node<c::FullOuter>(),equality);
    validate_native_optimizer_read_plan(*f.connection,full_outer,c::OptimizerReadPhase::Before);
    const auto optimized_full=optimizer->execute(full_outer);
    validate_native_optimizer_read_plan(*f.connection,optimized_full,c::OptimizerReadPhase::After);
    const auto full_output=full_outer->output(),optimized_full_output=optimized_full->output();
    check(full_output.size()==optimized_full_output.size(),"FullOuter optimizer changed output width");
    for(size_t i=0;i<full_output.size();++i)
        check(full_output[i]->nullable() && full_output[i]->with_qualifier({})->fast_equals(*optimized_full_output[i]->with_qualifier({})),
            "FullOuter optimizer changed identity/type/nullable");
    rejects<std::invalid_argument>([&]{validate_native_optimizer_read_plan(*f.connection,
        node<c::Join>(left,left,node<c::Inner>(),equality),c::OptimizerReadPhase::Before);});
    check(f.splits->value()==0,"Inner Join optimizer qualification read or split source data");
}
void sort_profile(Fixture &f) {
    const auto source=f.scan();CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(source->output()));
    const auto order=compiler.bind_order(node<c::SortOrder>(source->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    for(const bool global:{false,true}) {
        const auto input=node<c::Sort>(c::SortOrder::Ordering{order},global,source);
        validate_native_optimizer_read_plan(*f.connection,input,c::OptimizerReadPhase::Before);
        const auto output=optimizer->execute(input);
        validate_native_optimizer_read_plan(*f.connection,output,c::OptimizerReadPhase::After);
        const auto sorted=cast_node<const c::Sort>(output);
        check(sorted && sorted->global()==global && sorted->order().size()==1 &&
            sorted->order()[0]->direction()==order->direction() && sorted->order()[0]->null_ordering()==order->null_ordering(),
            "default Optimizer lost actual Sort scope/direction/NULL semantics");
    }
    check(f.splits->value()==0,"Sort optimizer read or split source data");
}
class Escape final : public c::Rule<c::LogicalPlan> {
public:
private:struct GCArgs{std::string name;};friend struct NodeFactory<Escape>;static GCArgs prepare(PlanningOwnerAccess &){return {"NativeOptimizerOutsideReadProbe"};}
public:Escape(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)){}
    Ptr apply(const Ptr &plan) const override {
        if (cast_node<const c::Distinct>(plan)) return plan;
        return node<c::Distinct>(plan);
    }
};
void closure_and_guards(Fixture &f) {
    auto source = f.scan();
    auto flag = source->output()[2];
    auto equality = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(source->output())).bind_equality(
        node<c::EqualNullSafe>(flag, c::Literal::false_literal()));
    auto expression = node<c::If>(node<c::Not>(flag), equality, c::Literal::true_literal());
    auto plan = project(expression, source);
    validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
    auto settings = f.settings();
    // Capability proof must remain active with every optional rule/test check disabled.
    settings.rule_executor.testing = false;
    settings.rule_executor.full_validation = false;
    settings.rule_executor.lightweight_validation = false;
    settings.rule_executor.lightweight_validation_provider = {};
    auto optimizer=node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
    validate_native_optimizer_read_plan(*f.connection, optimizer->execute(plan), c::OptimizerReadPhase::After);
    auto wrong = std::make_shared<sql::internal::SQLConf>();
    sql::internal::SQLConf::with_existing_conf(wrong, [&] { rejects<c::UnsupportedOptimizerPath>([&] { optimizer->execute(plan); }); });
    for (const auto &change : std::vector<std::pair<std::string,std::string>>{
            {"spark.sql.caseSensitive", "true"}, {"spark.sql.ansi.enabled", f.conf->ansi_enabled() ? "false" : "true"}}) {
        const auto prior = f.conf->get_conf_string(change.first);
        f.conf->set_conf_string(change.first, change.second);
        rejects<c::UnsupportedOptimizerPath>([&] { optimizer->execute(plan); });
        if (prior) f.conf->set_conf_string(change.first, *prior); else f.conf->unset_conf(change.first);
    }
    const auto distinct = node<c::Distinct>(plan);
    const auto lowered_distinct = optimizer->execute(distinct);
    validate_native_optimizer_read_plan(*f.connection, lowered_distinct, c::OptimizerReadPhase::After);
    check(cast_node<const c::Aggregate>(lowered_distinct) && same_output(distinct, lowered_distinct),
        "Replace Operators lowers DISTINCT to a qualified Aggregate without changing output identity");
    auto escaped = project(node<c::AttributeReference>("foreign", d::LogicalType::BOOLEAN), source);
    rejects<std::invalid_argument>([&] { optimizer->execute(escaped); });
    auto stale = *equality->native_binding(); stale.can_throw = !stale.can_throw;
    rejects<std::invalid_argument>([&] { optimizer->execute(project(equality->with_native_binding(stale), source)); });
    // Actual extension executes through ExperimentalMethods in the original
    // user batch; post-proof refuses its unsupported output.
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(f.extensions, {node<Escape>()});
    rejects<c::UnsupportedOptimizerPath>([&] { optimizer->execute(plan); });
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(f.extensions, {});
    // Explicit exclusion of another optional rule retains a correct conservative
    // plan and all required preparation/proof stages.
    auto excluded = f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *excluded + ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding");
    validate_native_optimizer_read_plan(*f.connection, optimizer->execute(plan), c::OptimizerReadPhase::After);
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *excluded);
    rejects<c::UnsupportedOptimizerPath>([&] { validate_native_optimizer_read_plan(*f.connection, source, c::OptimizerReadPhase::After); });
}
class ForeignScan final : public c::Scan {
public:
private:struct GCArgs{std::tuple<QualifiedNative<c::PlanSchema>> fields;};friend struct NodeFactory<ForeignScan>;static GCArgs prepare(PlanningOwnerAccess &,c::PlanSchema schema){return {{qualify_native(std::move(schema))}};}
public:ForeignScan(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Scan(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Scan::Trace(v);fields_.Trace(v);}
    c::PlanSchema read_schema() const override { return fields_.get<0>().get(); }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override { throw std::logic_error("identity check must not request a Batch"); }
private:
    PlanningFields<QualifiedNative<c::PlanSchema>> fields_;
};
void fixed_scan_identity(Fixture &f) {
    auto source = f.scan();
    const auto raw = cast_node<const c::DataSourceRelation>(
        cast_node<const c::SubqueryAlias>(source)->child());
    const auto table = cast_node<const NativeQueryTable>(raw->table());
    auto built = table->new_scan_builder(raw->options())->build();
    validate_native_fixed_scan(*built, table->relation());
    auto other = table->relation(); other.table = "foreign";
    rejects<c::UnsupportedScanPath>([&] { validate_native_fixed_scan(*built, other); });
    auto stale = table->relation(); stale.definition.schema[0].nullable = !stale.definition.schema[0].nullable;
    rejects<std::invalid_argument>([&] { validate_native_fixed_scan(*built, stale); });
    auto stale_snapshot = table->relation(); ++stale_snapshot.definition.snapshot->snapshot_id;
    rejects<std::invalid_argument>([&] { validate_native_fixed_scan(*built, stale_snapshot); });
    auto foreign = node<ForeignScan>(built->read_schema());
    rejects<c::UnsupportedScanPath>([&] { validate_native_fixed_scan(*foreign, table->relation()); });
    auto foreign_plan = node<c::DataSourceScanRelation>(raw, foreign, raw->output());
    rejects<c::UnsupportedScanPath>([&] {
        validate_native_optimizer_read_plan(*f.connection, foreign_plan, c::OptimizerReadPhase::After);
    });
    const auto plain = node<c::DataSourceScanRelation>(raw, built, raw->output());
    for (const auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
        validate_native_optimizer_read_plan(*f.connection, plain, phase);
        const auto keyed = node<c::DataSourceScanRelation>(raw, built, raw->output(), c::LogicalPlan::Expressions{raw->output()[0]});
        const auto ordered = node<c::DataSourceScanRelation>(raw, built, raw->output(), std::nullopt,
            c::SortOrder::Ordering{node<c::SortOrder>(raw->output()[0], c::SortDirection::ascending())});
        rejects<std::invalid_argument>([&] { validate_native_optimizer_read_plan(*f.connection, keyed, phase); });
        rejects<std::invalid_argument>([&] { validate_native_optimizer_read_plan(*f.connection, ordered, phase); });
        auto wrong_output = raw->output(); wrong_output[0] = wrong_output[0]->with_data_type(d::LogicalType::INTEGER);
        const auto wrong = node<c::DataSourceScanRelation>(raw, built, wrong_output);
        rejects<std::invalid_argument>([&] { validate_native_optimizer_read_plan(*f.connection, wrong, phase); });
    }
    check(f.splits->value() == 0, "native Scan proof never invokes partition policy");
}
PlanningBorrow<const c::LocalRelationData> native_data(NativePlanningConnection lease, const std::string &sql) {
    auto connection=lease.get();auto result = connection->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    const auto types = result->GetTypes();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk : chunks) refs.push_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(lease, types, refs));
}
// Exercise the native batch with its ordinary services and SQLConf exclusion.
void unwrap_integer_comparison_default_profile(Fixture &f) {
    const auto original_exclusions = *f.conf->optimizer_excluded_rules();
    const std::string rule = "org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison";
    auto enabled_exclusions = original_exclusions;
    const auto entry = enabled_exclusions.find(rule + ",");
    check(entry != std::string::npos, "fixture explicitly excludes comparison unwrapping");
    enabled_exclusions.erase(entry, rule.size() + 1);

    const auto source = f.scan({LogicalTypeId::Integer});
    const auto key = source->output()[0];
    CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(source->output()));
    const auto widened = compiler.bind_cast(node<c::Cast>(key, d::LogicalType::BIGINT, c::CastMode::Native));
    const auto attempted = compiler.bind_cast(node<c::Cast>(key, d::LogicalType::BIGINT, c::CastMode::Try));
    const auto literal = node<c::Literal>(d::Value::BIGINT(2));

    for (bool enabled : {false, true}) {
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules",
            enabled ? enabled_exclusions : original_exclusions);
        auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
        const auto optimized_expression = [&](const c::Expression::Ptr &expression) {
            auto optimized = optimizer->execute(project(expression, source));
            validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
            const auto projection = cast_node<const c::Project>(optimized);
            check(bool(projection), "comparison remains a projected result");
            const auto alias = cast_node<const c::Alias>(projection->project_list().front());
            check(bool(alias), "comparison preserves its output alias");
            return alias->child();
        };
        for (bool reversed : {false, true}) {
            const c::Expression::Ptr left = reversed ? c::Expression::Ptr(literal) : c::Expression::Ptr(widened);
            const c::Expression::Ptr right = reversed ? c::Expression::Ptr(widened) : c::Expression::Ptr(literal);
            const std::vector<PlanningBorrow<const c::BinaryComparison>> comparisons{
                node<c::EqualTo>(left, right),
                node<c::EqualNullSafe>(left, right),
                node<c::GreaterThan>(left, right),
                node<c::GreaterThanOrEqual>(left, right),
                node<c::LessThan>(left, right),
                node<c::LessThanOrEqual>(left, right),
            };
            for (const auto &request : comparisons) {
                const auto comparison = compiler.bind_comparison(request);
                const auto result = cast_node<const c::BinaryComparison>(optimized_expression(comparison));
                check(result && typeid(*result) == typeid(*comparison),
                    "in-range integer widening preserves the comparison operator");
                const auto type = enabled ? d::LogicalType::INTEGER : d::LogicalType::BIGINT;
                check(result->left()->data_type() == type && result->right()->data_type() == type,
                    "comparison operands narrow only when unwrapping is enabled");
                const auto constant = cast_node<const c::Literal>(reversed ? result->left() : result->right());
                const auto input = reversed ? result->right() : result->left();
                check(constant && constant->value() == (enabled ? d::Value::INTEGER(2) : d::Value::BIGINT(2)) &&
                    (enabled ? input->fast_equals(*key) : bool(cast_node<const c::Cast>(input))),
                    "comparison preserves operand order and narrows the original constant");
            }
        }
        const auto try_comparison = compiler.bind_comparison(node<c::GreaterThan>(attempted, literal));
        const auto result = cast_node<const c::GreaterThan>(optimized_expression(try_comparison));
        const auto retained = result ? cast_node<const c::Cast>(result->left()) : PlanningBorrow<const c::Cast>{};
        check(retained && retained->is_try_cast(), "TRY_CAST is outside the comparison rewrite domain");
    }
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", original_exclusions);
}
// Spark 4.0.1 SimplifyCastsSuite: every source branch reaches the actual
// default services and both read proofs, including the excluded-rule path.
void simplify_casts_default_profile(Fixture &f) {
    const auto saved = f.conf->get_all_confs();
    const auto result_expression = [](const LP &plan) -> c::Expression::Ptr {
        const auto projection = cast_node<const c::Project>(plan);
        check(projection && projection->project_list().size() == 1, "Cast profile preserves its public result");
        const auto alias = cast_node<const c::Alias>(projection->project_list().front());
        return alias ? alias->child() : projection->project_list().front();
    };
    const auto optimize = [&](const LP &plan, bool enabled) {
        configure_exclusions(f.conf);
        // Materializing an entire local fixture would consume its Cast before
        // this rule. Keep that independent optimization off for both paths.
        auto excluded = *f.conf->optimizer_excluded_rules() +
            ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation";
        if (!enabled) excluded += ",org.apache.spark.sql.catalyst.optimizer.SimplifyCasts";
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
        const auto settings = f.settings();
        const auto bindings = settings.services->values().simplify_casts;
        check(bindings.is_safe_numeric_widening && bindings.bind_cast,
            "default factory supplies native direct-edge qualification and rebind");
        return node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings)->execute(plan);
    };
    for (bool enabled : {false, true}) {
        const auto source = f.scan({LogicalTypeId::Integer});
        const auto key = source->output()[0];
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(source->output()));
        const auto bind = [&](c::Expression::Ptr child, const d::LogicalType &target,
                              c::CastMode mode = c::CastMode::Native) {
            return compiler.bind_cast(node<c::Cast>(child, target, mode));
        };
        const auto identity = bind(key, d::LogicalType::INTEGER);
        auto expression = result_expression(optimize(project(identity, source), enabled));
        check(enabled ? bool(cast_node<const c::AttributeReference>(expression)) :
            bool(cast_node<const c::Cast>(expression)), "identity Cast removal respects rule exclusion");
        const auto inner = bind(key, d::LogicalType::BIGINT);
        const auto outer = bind(inner, d::LogicalType::DECIMAL(22, 1));
        outer->set_tag_value(c::Cast::user_specified_cast, std::monostate{});
        expression = result_expression(optimize(project(outer, source), enabled));
        const auto collapsed = cast_node<const c::Cast>(expression);
        check(collapsed && collapsed->binding_matches_input() && collapsed->data_type() == outer->data_type() &&
            collapsed->mode() == outer->mode() && collapsed->get_tag_value(c::Cast::user_specified_cast).has_value(),
            "collapsed numeric Cast retains the outer contract and tags");
        check(enabled ? bool(cast_node<const c::AttributeReference>(collapsed->child())) :
            bool(cast_node<const c::Cast>(collapsed->child())), "numeric chain collapses only when enabled");
        (void)compiler.compile(expression);
        expression = result_expression(optimize(project(node<c::IsNotNull>(inner), source), enabled));
        const auto not_null = cast_node<const c::IsNotNull>(expression);
        check(not_null && (enabled ? bool(cast_node<const c::AttributeReference>(not_null->child())) :
            bool(cast_node<const c::Cast>(not_null->child()))), "IS NOT NULL removes only an enabled safe widening Cast");
        for (auto mode : {c::CastMode::Native, c::CastMode::Try}) {
            const auto narrowing = bind(key, d::LogicalType::TINYINT, mode);
            const auto chain = bind(narrowing, d::LogicalType::BIGINT);
            expression = result_expression(optimize(project(chain, source), enabled));
            const auto retained = cast_node<const c::Cast>(expression);
            check(retained && cast_node<const c::Cast>(retained->child()),
                "narrowing chain retains overflow or TRY NULL semantics with either rule setting");
            (void)compiler.compile(expression);
        }
        // Defaults must reject fabricated facts before any optional rule can
        // erase a node and hide them.
        auto facts = *inner->native_binding();
        facts.safe_numeric_widening = !facts.safe_numeric_widening;
        rejects<std::invalid_argument>([&] { optimize(project(inner->with_native_binding(facts), source), enabled); });
        rejects<std::invalid_argument>([&] { optimize(project(node<c::Cast>(key, d::LogicalType::BIGINT), source), enabled); });
    }
    for (bool map : {false, true}) for (bool tighten : {false, true}) for (bool enabled : {false, true}) {
        const auto type = map ? d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER) :
            d::LogicalType::LIST(d::LogicalType::INTEGER);
        const auto from = map ? c::TypeAnnotations::map(type, tighten) : c::TypeAnnotations::collection(type, tighten);
        const auto to = map ? c::TypeAnnotations::map(type, !tighten) : c::TypeAnnotations::collection(type, !tighten);
        const auto attribute = node<c::AttributeReference>("collection", type, true, c::Metadata{},
            c::ExprId::new_expr_id(), std::vector<std::string>{}, from);
        const auto data = native_data(f.lease, map ?
            "SELECT MAP([1::INTEGER], [2::INTEGER]) AS v UNION ALL SELECT NULL" :
            "SELECT [1::INTEGER, 2::INTEGER] AS v UNION ALL SELECT NULL");
        const auto local = node<c::LocalRelation>(c::LogicalPlan::Attributes{attribute}, data);
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(local->output()));
        const auto conversion = compiler.bind_cast(node<c::Cast>(attribute, type, c::CastMode::Native,
            std::nullopt, to));
        const auto original = project(conversion, local);
        const auto optimized = optimize(original, enabled);
        const auto expression = result_expression(optimized);
        check(enabled && !tighten ? bool(cast_node<const c::AttributeReference>(expression)) :
            bool(cast_node<const c::Cast>(expression)), "collection nullability relaxes only in the source direction");
        (void)compiler.compile(expression);
        validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
        const auto evaluator = f.settings().services->values().local_relations;
        const auto before = evaluator->project(*cast_node<const c::Project>(original), *local);
        const auto after = evaluator->project(*cast_node<const c::Project>(optimized), *local);
        check(native_local_relation_data(*before)->equals(*native_local_relation_data(*after)),
            "native collection values and top-level NULL agree before and after default Cast optimization");
    }
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    f.conf->set_conf(saved);
    check(f.splits->value() == 0, "default Cast optimization never discovers source partitions");
}

// Fixed Spark SimplifyStringCaseConversionSuite, adapted to DuckDB's
// qualified Unicode composition rather than JVM/ICU conversion semantics.
void case_conversion_default_profile(Fixture &f) {
    const auto saved = f.conf->get_all_confs();
    const auto result_expression = [](const LP &plan) -> c::Expression::Ptr {
        const auto projection = cast_node<const c::Project>(plan);
        check(projection && projection->project_list().size() == 1, "case conversion preserves the public Project");
        const auto alias = cast_node<const c::Alias>(projection->project_list().front());
        return alias ? alias->child() : projection->project_list().front();
    };
    const auto bind = [&](c::CaseConversionKind kind, c::Expression::Ptr child) {
        return bind_native_case_conversion(*f.connection, kind, child);
    };
    const auto optimize = [&](const LP &plan, bool enabled) {
        configure_exclusions(f.conf);
        auto excluded = *f.conf->optimizer_excluded_rules() +
            ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.ConstantFolding";
        if (!enabled) excluded += ",org.apache.spark.sql.catalyst.optimizer.SimplifyCaseConversionExpressions";
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
        const auto settings = f.settings();
        check(bool(settings.services->values().case_conversion), "default factory supplies case composition qualification");
        return node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings)->execute(plan);
    };
    for (auto outer_kind : {c::CaseConversionKind::Upper, c::CaseConversionKind::Lower})
        for (auto inner_kind : {c::CaseConversionKind::Upper, c::CaseConversionKind::Lower})
            for (bool enabled : {false, true}) {
        const auto source = f.scan();
        const auto text = source->output()[1];
        const auto inner = bind(inner_kind, text);
        const auto outer = bind(outer_kind, inner);
        outer->set_tag_value(c::Lower::FUNC_ALIAS, std::string("case_alias"));
        const auto optimized = optimize(project(outer, source), enabled);
        const auto result = cast_node<const c::CaseConversionExpression>(result_expression(optimized));
        check(result && result->kind() == outer_kind && result->binding_matches_input() &&
            result->get_tag_value(c::Lower::FUNC_ALIAS).value_or("") == "case_alias",
            "default case rewrite retains the outer kind, signature and tags");
        check(enabled && outer_kind == inner_kind ? result->child()->fast_equals(*text) :
            bool(cast_node<const c::CaseConversionExpression>(result->child())),
            "same-kind builtin composes while unknown Unicode cross-kind retains the inner conversion");
        // All four source branches remain observable for proven ASCII/NULL.
        for (const auto &literal : c::Expression::Children{
                node<c::Literal>(d::Value("aBc")), node<c::Literal>(d::Value(d::LogicalType::VARCHAR))}) {
            const auto constant = bind(outer_kind, bind(inner_kind, literal));
            const auto constant_plan = optimize(project(constant, source), enabled);
            const auto rewritten = cast_node<const c::CaseConversionExpression>(result_expression(constant_plan));
            check(rewritten && (enabled ? rewritten->child()->fast_equals(*literal) :
                bool(cast_node<const c::CaseConversionExpression>(rewritten->child()))),
                "four ASCII/NULL branches compose only with the rule enabled");
        }
        rejects<std::invalid_argument>([&] { optimize(project(node<c::Upper>(text), source), enabled); });
    }
    for (bool collated : {false, true}) {
        const auto type = collated ? d::LogicalType::VARCHAR_COLLATION("nocase") : d::LogicalType::VARCHAR;
        const auto attribute = node<c::AttributeReference>("text", type, true);
        const auto data = native_data(f.lease, collated ?
            "SELECT v COLLATE nocase FROM (VALUES ('aBc'), (''), (NULL), ('İ'), ('ı'), ('ς'), ('aBc')) t(v)" :
            "SELECT v FROM (VALUES ('aBc'), (''), (NULL), ('İ'), ('ı'), ('ς'), ('aBc')) t(v)");
        const auto local = node<c::LocalRelation>(c::LogicalPlan::Attributes{attribute}, data);
        for (auto outer_kind : {c::CaseConversionKind::Upper, c::CaseConversionKind::Lower})
            for (auto inner_kind : {c::CaseConversionKind::Upper, c::CaseConversionKind::Lower})
                for (bool enabled : {false, true}) {
            const auto original = project(bind(outer_kind, bind(inner_kind, attribute)), local);
            const auto optimized = optimize(original, enabled);
            const auto evaluator = f.settings().services->values().local_relations;
            const auto before_project = cast_node<const c::Project>(original);
            const auto after_project = cast_node<const c::Project>(optimized);
            check(before_project && after_project,
                "case composition projection fixture must stay evaluable as a Project");
            const auto before = evaluator->project(*before_project, *local);
            const auto after = evaluator->project(*after_project, *local);
            check(native_local_relation_data(*before)->equals(*native_local_relation_data(*after)),
                "default case composition preserves native collation, Unicode, duplicate, empty-string and NULL results");
        }
    }
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    f.conf->set_conf(saved);
    check(f.splits->value() == 0, "case optimization never discovers source partitions");
}

// Fixed Spark CombineConcatsSuite: default batching, ordered flattening,
// and both direct-Concat and Cast(Concat) consumers with native value checks.
void combine_concats_default_profile(Fixture &f) {
    using Kind = c::NativeConcatKind;
    const auto saved = f.conf->get_all_confs();
    const auto result_expression = [](const LP &plan) -> c::Expression::Ptr {
        const auto projection = cast_node<const c::Project>(plan);
        check(projection && projection->project_list().size() == 1, "Concat preserves its public result Project");
        const auto alias = cast_node<const c::Alias>(projection->project_list().front());
        return alias ? alias->child() : projection->project_list().front();
    };
    const auto bind = [&](c::Expression::Children children, Kind kind = Kind::Operator) {
        return bind_native_concat(*f.connection, std::move(children), kind);
    };
    const auto optimize = [&](const LP &plan, bool enabled) {
        configure_exclusions(f.conf);
        auto excluded = *f.conf->optimizer_excluded_rules() +
            ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation";
        if (!enabled) excluded += ",org.apache.spark.sql.catalyst.optimizer.CombineConcats";
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
        const auto settings = f.settings();
        const auto bindings = settings.services->values().combine_concats;
        check(bindings.can_flatten && bindings.can_distribute_cast && bindings.bind_concat,
            "default factory owns all Concat qualification and rebind services");
        return node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings)->execute(plan);
    };
    const auto same_values = [&](const LP &original, const LP &optimized,
                                 const c::PlanningBorrow<const c::LocalRelation> &local) {
        const auto evaluator = f.settings().services->values().local_relations;
        const auto before = evaluator->project(*cast_node<const c::Project>(original), *local);
        const auto after = evaluator->project(*cast_node<const c::Project>(optimized), *local);
        check(native_local_relation_data(*before)->equals(*native_local_relation_data(*after)),
            "default Concat rewrite preserves native types, ordered values, NULL and duplicate rows");
    };
    for (bool enabled : {false, true}) for (auto kind : {Kind::Operator, Kind::Function}) {
        const auto source = f.scan();
        const auto text = source->output()[1];
        const auto a = node<c::Literal>(d::Value("a"));
        const auto b = node<c::Literal>(d::Value("b"));
        const auto c1 = node<c::Literal>(d::Value("c"));
        const std::vector<c::Expression::Children> shapes{
            {bind({text, a}, kind), b, c1}, {text, bind({a, b}, kind), c1},
            {text, a, bind({b, c1}, kind)}, {bind({text, bind({a, bind({b, c1}, kind)}, kind)}, kind)}};
        for (const auto &children : shapes) {
            const auto original = bind(children, kind);
            const auto result = cast_node<const c::Concat>(result_expression(optimize(project(original, source), enabled)));
            check(result && result->binding_matches_input() && result->function()->kind() == kind,
                "flattened Concat retains its native kind and valid binding");
            check(enabled ? result->children().to_vector() == c::Expression::Children{text, a, b, c1} :
                result->fast_equals(*original), "default flatten preserves all positions and deep left-to-right order");
        }
        const auto mixed = bind({bind({text, a}, kind == Kind::Operator ? Kind::Function : Kind::Operator), b}, kind);
        const auto mixed_result = cast_node<const c::Concat>(result_expression(optimize(project(mixed, source), enabled)));
        check(mixed_result && cast_node<const c::Concat>(mixed_result->children()[0]),
            "different concat NULL policies remain a flatten barrier");
        rejects<std::invalid_argument>([&] { optimize(project(node<c::Concat>(c::Expression::Children{text, a}), source), enabled); });
    }
    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::VARCHAR, d::LogicalType::VARCHAR_COLLATION("nocase"), d::LogicalType::BLOB,
            d::LogicalType::LIST(d::LogicalType::INTEGER)}) {
        const auto attribute = node<c::AttributeReference>("v", type, true);
        const bool collated = type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty();
        const auto data = native_data(f.lease, collated ?
            "SELECT v COLLATE nocase FROM (VALUES ('a'), ('B'), (NULL), (''), ('a')) t(v)" :
            type.id() == d::LogicalTypeId::VARCHAR ?
            "SELECT v FROM (VALUES ('a'), ('b'), (NULL), (''), ('a')) t(v)" :
            type.id() == d::LogicalTypeId::BLOB ?
            "SELECT v FROM (VALUES ('a'::BLOB), ('b'::BLOB), (NULL), (''::BLOB), ('a'::BLOB)) t(v)" :
            "SELECT v FROM (VALUES ([1::INTEGER]), ([2::INTEGER]), (NULL), ([]::INTEGER[]), ([1::INTEGER])) t(v)");
        const auto local = node<c::LocalRelation>(c::LogicalPlan::Attributes{attribute}, data);
        CatalystExpressionCompiler compiler(*f.connection, c::AttributeSeq(local->output()));
        const auto cast_text = [&](c::Expression::Ptr child) {
            return compiler.bind_cast(node<c::Cast>(child, d::LogicalType::VARCHAR));
        };
        for (bool enabled : {false, true}) {
            for (auto kind : {Kind::Operator, Kind::Function}) {
                const auto original = project(bind({attribute, bind({attribute, attribute}, kind)}, kind), local);
                const auto optimized = optimize(original, enabled);
                const auto result = cast_node<const c::Concat>(result_expression(optimized));
                check(result && result->data_type().EqualsIncludingCollation(original->output()[0]->data_type()),
                    "native Concat preserves its actual output collation and type");
                if (!collated) check(enabled ? result->children().size() == 3 : result->children().size() == 2,
                    "native string/binary/list matrix actually reaches default flattening");
                else if (!enabled) check(result->children().size() == 2,
                    "collated original composition remains legal with the rule disabled");
                same_values(original, optimized, local);
            }
            // Collated-to-plain Cast is not an identity. Its distribution is
            // outside this matrix; the value/type check above admits either
            // safe flattening or a conservative retained collated composition.
            if (collated) continue;
            const auto original = project(bind({cast_text(bind({attribute, attribute})), node<c::Literal>(d::Value("!"))}), local);
            const auto optimized = optimize(original, enabled);
            const auto result = cast_node<const c::Concat>(result_expression(optimized));
            const bool distributed = enabled && type.id() != d::LogicalTypeId::LIST;
            check(result && result->children().size() == (distributed ? 3 : 2),
                "identity string and qualified binary Cast paths flatten; LIST text conversion remains whole");
            same_values(original, optimized, local);
        }
    }
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    f.conf->set_conf(saved);
    check(f.splits->value() == 0, "Concat optimization never reads source partitions");
}

// Fixed Spark LikeSimplificationSuite: five single-Like classifications,
// four concrete MultiLike families and residual consumers in default batches.
void like_simplification_default_profile(Fixture &f) {
    const auto saved = f.conf->get_all_confs();
    const auto result_expression = [](const LP &plan) -> c::Expression::Ptr {
        const auto projection = cast_node<const c::Project>(plan);
        check(projection && projection->project_list().size() == 1, "LIKE preserves its result Project");
        const auto alias = cast_node<const c::Alias>(projection->project_list().front());
        return alias ? alias->child() : projection->project_list().front();
    };
    const auto optimize = [&](const LP &plan, bool enabled) {
        configure_exclusions(f.conf);
        auto excluded = *f.conf->optimizer_excluded_rules() +
            ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation";
        if (!enabled) excluded += ",org.apache.spark.sql.catalyst.optimizer.LikeSimplification";
        f.conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
        const auto settings = f.settings();
        const auto bindings = settings.services->values().like_simplification;
        check(bindings.validate_source && bindings.bind_string_predicate && bindings.bind_length &&
            bindings.bind_comparison && bindings.bind_multi, "default factory owns every LIKE rewrite collaborator");
        return node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings)->execute(plan);
    };
    const auto attribute = node<c::AttributeReference>("text", d::LogicalType::VARCHAR, true);
    const auto local = node<c::LocalRelation>(c::LogicalPlan::Attributes{attribute}, native_data(f.lease,
        "SELECT v FROM (VALUES ('abc'), ('az'), ('abcz'), ('ab'), ('a%'), (''), (NULL), ('😀x'), ('中文尾'), ('abc')) t(v)"));
    const auto like = [&](c::Expression::Ptr input, const std::optional<std::string> &pattern, char16_t escape = u'\\') {
        const auto literal = node<c::Literal>(pattern ? d::Value(*pattern) : d::Value(d::LogicalType::VARCHAR));
        return bind_native_like(*f.connection, node<c::Like>(input, literal, escape));
    };
    const auto many = [&](int kind, c::Expression::Ptr input, c::MultiLikeBase::Patterns patterns) {
        c::PlanningBorrow<const c::MultiLikeBase> request;
        switch (kind) {
        case 0: request = node<c::LikeAll>(input, patterns); break;
        case 1: request = node<c::NotLikeAll>(input, patterns); break;
        case 2: request = node<c::LikeAny>(input, patterns); break;
        default: request = node<c::NotLikeAny>(input, patterns); break;
        }
        return bind_native_multi_like(*f.connection, request);
    };
    const auto compare = [&](const LP &original, const LP &optimized) {
        const auto evaluator = f.settings().services->values().local_relations;
        const auto before = evaluator->project(*cast_node<const c::Project>(original), *local);
        const auto after = evaluator->project(*cast_node<const c::Project>(optimized), *local);
        check(native_local_relation_data(*before)->equals(*native_local_relation_data(*after)),
            "default LIKE rewrite preserves Boolean type and native Unicode/NULL/overlap/duplicate results");
    };
    for (bool enabled : {false, true}) {
        for (const auto &pattern : std::vector<std::optional<std::string>>{
                "a%", "%z", "a%z", "%b%", "abc", "", std::nullopt,
                "%", "%%", "a_", "a\\%", "😀%", "中%尾"}) {
            const auto original = project(like(attribute, pattern), local);
            const auto optimized = optimize(original, enabled);
            const auto result = result_expression(optimized);
            const bool matched = !pattern || (*pattern != "%" && *pattern != "%%" && *pattern != "a_" && *pattern != "a\\%");
            check(bool(cast_node<const c::Like>(result)) == !(enabled && matched),
                "only source-matching single LIKE patterns are replaced, including NULL before escape checks");
            compare(original, optimized);
        }
        const auto escaped = project(like(attribute, std::string("a#%"), u'#'), local);
        const auto preserved_escape = optimize(escaped, enabled);
        check(bool(cast_node<const c::Like>(result_expression(preserved_escape))), "custom escape patterns retain original LIKE");
        compare(escaped, preserved_escape);
        for (int kind = 0; kind < 4; ++kind) {
            const c::MultiLikeBase::Patterns patterns{"a%", "%z", "a%z", "%b%", "abc", "", "a_", "a\\%", std::nullopt, "a%"};
            const auto raw = many(kind, attribute, patterns);
            const auto original = project(raw, local);
            const auto optimized = optimize(original, enabled);
            const bool residual = result_expression(optimized)->exists([&](const c::Expression::Ptr &expression) {
                const auto node = cast_node<const c::MultiLikeBase>(expression);
                if (!node) return false;
                check(typeid(*node) == typeid(*raw) && node->binding_matches_input() && node->patterns() ==
                    (enabled ? c::MultiLikeBase::Patterns{"a_", "a\\%", std::nullopt} : patterns),
                    "residual MultiLike preserves concrete class, pattern order and current native binding");
                return true;
            });
            check(residual, "default rewrite retains and rebinds unsimplified MultiLike patterns");
            compare(original, optimized);
            for (const auto &set : std::vector<c::MultiLikeBase::Patterns>{{}, {std::nullopt}, {"a_", "a\\%"}, {"a%"}}) {
                const auto single = project(many(kind, attribute, set), local);
                const auto result = optimize(single, enabled);
                const bool replaced = enabled && set == c::MultiLikeBase::Patterns{"a%"};
                check(bool(cast_node<const c::MultiLikeBase>(result_expression(result))) == !replaced,
                    "no-match/empty/all-NULL preserves MultiLike while no-residual pattern consumes it");
                compare(single, result);
            }
        }
        rejects<std::invalid_argument>([&] {
            optimize(project(node<c::Like>(attribute, node<c::Literal>(d::Value("a%"))), local), enabled);
        });
        // Supplementary prefix/suffix thresholds cannot reuse JVM UTF-16
        // length with DuckDB character Length. The original LIKE stays legal.
        const auto supplementary = project(like(attribute, std::string("😀%x")), local);
        const auto result = optimize(supplementary, enabled);
        check(bool(cast_node<const c::Like>(result_expression(result))),
            "supplementary prefix/suffix remains a native LIKE with either optimizer setting");
        compare(supplementary, result);
    }
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    f.conf->set_conf(saved);
    check(f.splits->value() == 0, "LIKE default optimization never reads source partitions");
}

void local_materialization_profile(Fixture &f) {
    const auto key = node<c::AttributeReference>("value", d::LogicalType::BIGINT, true);
    const auto input = node<c::LocalRelation>(c::LogicalPlan::Attributes{key}, native_data(f.lease,
        "SELECT * FROM (VALUES (NULL::BIGINT),(2),(2),(1),(7))t(value)"));
    const auto settings = f.settings();
    check(settings.services->values().materialize_nonempty_zero_column_relations,
        "native optimizer settings support materialized zero-column rows");
    auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
    const auto empty_projection = node<c::Project>(c::Project::ProjectList{}, input);
    const auto materialized = cast_node<const c::LocalRelation>(optimizer->execute(empty_projection));
    check(materialized && materialized->output().empty() && materialized->data() &&
        materialized->data()->row_count() == 5, "materialized zero-column projection preserves row multiplicity");
    validate_native_optimizer_read_plan(*f.connection, materialized, c::OptimizerReadPhase::After);
    auto conservative_settings = settings;
    auto conservative_services = settings.services->values();
    conservative_services.materialize_nonempty_zero_column_relations = false;
    conservative_settings.services = node<c::OptimizerServices>(std::move(conservative_services));
    const auto conservative = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, conservative_settings);
    const auto retained = conservative->execute(empty_projection);
    const auto project = cast_node<const c::Project>(retained);
    const auto original = project ? cast_node<const c::LocalRelation>(project->child()) : PlanningBorrow<const c::LocalRelation>{};
    check(project && project->output().empty() && original && original->data() == input->data() &&
        original->data()->row_count() == 5 && original->output().size() == 1,
        "disabled zero-column conversion retains the projection and its original local source");
    validate_native_optimizer_read_plan(*f.connection, retained, c::OptimizerReadPhase::After);
    const auto normal = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(node<c::Literal>(d::Value::BIGINT(7)), "value")}, input);
    const auto folded = cast_node<const c::LocalRelation>(optimizer->execute(normal));
    check(folded && folded->output().size() == 1 && folded->data()->row_count() == 5 &&
        folded->data()->equals(*native_data(f.lease, "SELECT 7::BIGINT FROM range(5)")),
        "ordinary native local folding preserves all five independently expected BIGINT values");
}
void json_round_trip_profile(Fixture &f) {
    const auto type = d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}, {"s", d::LogicalType::VARCHAR}});
    // The native inverse proof applies to unannotated schemas.
    const auto value = node<c::AttributeReference>("v", type, true, c::Metadata{},
        c::ExprId::new_expr_id(), std::vector<std::string>{},
        std::optional<c::TypeAnnotationsPtr>(c::TypeAnnotationsPtr{}));
    const auto input = node<c::LocalRelation>(c::LogicalPlan::Attributes{value}, native_data(f.lease,
        "SELECT v FROM (VALUES (NULL::STRUCT(n INTEGER, s VARCHAR)), (struct_pack(n := 7, s := '雪'))) t(v)"));
    const auto writer = bind_native_format_expression(*f.connection, node<c::StructsToJson>(c::FormatOptions{}, value));
    const auto parser = bind_native_format_expression(*f.connection,
        node<c::JsonToStructs>(c::AnnotatedType(type), c::FormatOptions{}, writer));
    check(parser->function()->can_eliminate_round_trip(*writer->function()),
        "JSON fixture must bind a qualified native reader/writer pair");
    check(parser->nullable() == value->nullable(), "JSON fixture must preserve input nullability");
    const auto plan = project(parser, input);
    validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
    const auto prior = f.conf->get_conf_string("spark.sql.optimizer.excludedRules");
    // Preserve the permanent LP to exercise the real default optimizer/read
    // consumer instead of allowing the independent local evaluator to fold it.
    const auto excluded_local = *prior + ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation";
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded_local);
    const auto disabled = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
    const auto expression = [&](const LP &candidate) {
        const auto projection = cast_node<const c::Project>(candidate);
        check(bool(projection), "JSON round trip must retain its result projection");
        return cast_node<const c::Alias>(projection->project_list()[0])->child();
    };
    check(bool(cast_node<const c::JsonToStructs>(expression(disabled))) && same_output(plan, disabled),
        "excluding JSON optimization must retain the native reader/writer pair");
    auto enabled = excluded_local;
    const std::string token = "org.apache.spark.sql.catalyst.optimizer.OptimizeCsvJsonExprs,";
    const auto position = enabled.find(token);
    check(position != std::string::npos, "fixture must remove only its JSON exclusion");
    enabled.erase(position, token.size());
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", enabled);
    const auto optimized = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings())->execute(plan);
    f.conf->set_conf_string("spark.sql.optimizer.excludedRules", *prior);
    validate_native_optimizer_read_plan(*f.connection, optimized, c::OptimizerReadPhase::After);
    const auto attribute = cast_node<const c::AttributeReference>(expression(optimized));
    check(attribute && attribute->expr_id() == value->expr_id(),
        "default JSON round-trip elimination must retain the native input attribute");
    check(same_output(plan, optimized), "JSON round-trip elimination must preserve declared output identity");
}
void real_local_relation(Fixture &f) {
    auto attribute = node<c::AttributeReference>("k", d::LogicalType::BIGINT, false);
    auto input = node<c::LocalRelation>(c::LogicalPlan::Attributes{attribute},
        native_data(f.lease, "SELECT i::BIGINT FROM range(3) t(i)"));
    auto comparison = CatalystExpressionCompiler(*f.connection, c::AttributeSeq(input->output())).bind_comparison(
        node<c::GreaterThan>(attribute, node<c::Literal>(d::Value::BIGINT(1))));
    auto filtered = node<c::Filter>(comparison, input);
    auto plan = node<c::Project>(c::Project::ProjectList{
        node<c::Alias>(attribute, "same"), node<c::Alias>(attribute, "same")}, filtered);
    auto optimizer=node<e::SparkOptimizer>(f.manager, f.session, f.extensions, f.settings());
    auto result = cast_node<const c::LocalRelation>(optimizer->execute(plan));
    check(result && result->data() && result->data()->row_count() == 1 && result->output().size() == 2 &&
        result->data()->equals(*native_data(f.lease, "SELECT 2::BIGINT, 2::BIGINT")),
        "original LocalRelation groups consume native buffers and preserve duplicate projection values");
}
void cbo_configuration_profile(Fixture &f) {
    const auto make_scan=[&](uint64_t rows,bool known=true) {
        TableDefinition fixed({"cbo-must-not-open.parquet"},{{7,"key",{LogicalTypeId::BigInt},false}});
        TableStatistics facts; facts.rows=rows; facts.rows_known=known; fixed.statistics=facts;
        BoundRelation bound{9,"cbo_table","c",fixed};
        bound.definition.files.clear();
        auto provider=fixed_builder({{"cbo_table",fixed}},closure<NativeFixedSplitProvider>(f.splits,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &splits,physical::SourcePartitionDomain) {
            splits->increment();throw std::runtime_error("CBO must not split sources");
            return std::vector<physical::PhysicalSourcePartition>{};
        }));
        auto table=node<NativeQueryTable>(bound,provider);
        auto access=CurrentAccess::get();auto relation=c::DataSourceRelation::create(access,table);
        auto scan=table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
        return node<c::DataSourceScanRelation>(relation,scan,relation->output());
    };
    const auto make_plan=[&](bool known=true) {
        auto large=make_scan(10000),medium=make_scan(100),small=make_scan(1,known);
        auto fields=large->output();fields.push_back(medium->output()[0]);fields.push_back(small->output()[0]);
        CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(fields));
        auto ab=compiler.bind_equality(node<c::EqualTo>(fields[0],fields[1]));
        auto bc=compiler.bind_equality(node<c::EqualTo>(fields[1],fields[2]));
        LP inner=node<c::Join>(large,medium,node<c::Inner>(),ab);
        return node<c::Join>(inner,small,node<c::Inner>(),bc);
    };
    auto defaults=f.settings();
    check(!defaults.services->values().statistics.cbo_enabled && !defaults.services->values().join_reorder.join_reorder_enabled,
        "CBO factory defaults must remain disabled");
    const std::string cbo="spark.sql.cbo.enabled",reorder="spark.sql.cbo.joinReorder.enabled";
    for(const auto enabled:std::vector<std::pair<bool,bool>>{{false,false},{true,false},{false,true},{true,true}}) {
        f.conf->set_conf_string(cbo,enabled.first?"true":"false");
        f.conf->set_conf_string(reorder,enabled.second?"true":"false");
        auto settings=f.settings();
        auto searches=node<Counter>();
        auto observed=settings.services->values();
        observed.join_reorder.debug_log=closure<decltype(c::CostBasedJoinReorderOptions::debug_log)>(searches,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &count,const std::string &){count->increment();});settings.services=node<c::OptimizerServices>(std::move(observed));
        check(settings.services->values().statistics.cbo_enabled==enabled.first &&
            settings.services->values().join_reorder.star_schema.statistics.cbo_enabled==enabled.first &&
            settings.services->values().reorder_join.star_schema.statistics.cbo_enabled==enabled.first,
            "all first statistics consumers must share the query CBO snapshot");
        const auto plan = make_plan();
        if (enabled.first) {
            const auto &statistics = settings.services->values().join_reorder.star_schema.statistics;
            const auto inputs = plan->left()->children();
            check(inputs[0]->stats(statistics).row_count == c::BigInt(10000) &&
                inputs[1]->stats(statistics).row_count == c::BigInt(100) &&
                plan->right()->stats(statistics).row_count == c::BigInt(1),
                "fixed scan reports reach the LP statistics consumed by join reorder");
        }
        auto optimizer = node<e::SparkOptimizer>(f.manager, f.session, f.extensions, settings);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto result = optimizer->execute(plan);
        validate_native_optimizer_read_plan(*f.connection,result,c::OptimizerReadPhase::After);
        check(same_output(result,plan),"CBO changed ordered public output identity");
        check(searches->value()==(enabled.first && enabled.second?1U:0U),"default DP must require both independent switches");
        if(enabled.first && enabled.second) {
            const auto medium=plan->left()->children()[1]->output()[0],small=plan->right()->output()[0];
            check(result->exists([&](const LP &node) {
                const auto join=cast_node<const c::Join>(node);
                return join && join->output().size()==2 && join->output_set().contains(*medium) && join->output_set().contains(*small);
            }),"default DP must select the lower-cardinality medium/small intermediate join");
        }
    }
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","2");
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.star.filter","true");
    auto threshold=f.settings();
    auto bounded_searches=node<Counter>();
    auto bounded_services=threshold.services->values();
    bounded_services.join_reorder.debug_log=closure<decltype(c::CostBasedJoinReorderOptions::debug_log)>(bounded_searches,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &count,const std::string &){count->increment();});
    threshold.services=node<c::OptimizerServices>(std::move(bounded_services));
    check(threshold.services->values().join_reorder.dp_threshold==2 && threshold.services->values().join_reorder.dp_star_filter,
        "factory must propagate threshold and star filter without synthesizing column statistics");
    auto bounded=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,threshold);
    validate_native_optimizer_read_plan(*f.connection,bounded->execute(make_plan()),c::OptimizerReadPhase::After);
    validate_native_optimizer_read_plan(*f.connection,bounded->execute(make_plan(false)),c::OptimizerReadPhase::After);
    check(bounded_searches->value()==0,"three fixed sources must not enter DP above the configured threshold");
    f.conf->set_conf_string("spark.sql.cbo.joinReorder.dp.threshold","12");
    auto star_settings=f.settings();
    auto star_searches=node<Counter>();
    auto star_services=star_settings.services->values();
    star_services.join_reorder.debug_log=closure<decltype(c::CostBasedJoinReorderOptions::debug_log)>(star_searches,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &count,const std::string &){count->increment();});star_settings.services=node<c::OptimizerServices>(std::move(star_services));
    auto star_optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,star_settings);
    validate_native_optimizer_read_plan(*f.connection,star_optimizer->execute(make_plan()),c::OptimizerReadPhase::After);
    check(star_searches->value()==1,"star filter with unknown column statistics must keep ordinary DP enumeration");
    star_searches->reset();
    const auto unknown_plan = make_plan(false);
    const auto &statistics = star_settings.services->values().join_reorder.star_schema.statistics;
    check(!unknown_plan->right()->stats(statistics).row_count,
        "a stored row value without rows_known must remain unknown in LP statistics");
    validate_native_optimizer_read_plan(*f.connection, unknown_plan, c::OptimizerReadPhase::Before);
    const auto conservative = star_optimizer->execute(unknown_plan);
    validate_native_optimizer_read_plan(*f.connection, conservative, c::OptimizerReadPhase::After);
    check(star_searches->value() == 0, "unknown fixed source rows must retain conservative no-search behavior");
    check(same_output(conservative, unknown_plan), "unknown source rows must preserve ordered public output identity");
    const auto frozen=f.settings();
    auto optimizer=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,frozen);
    for(const auto &change:std::vector<std::pair<std::string,std::string>>{
            {cbo,"false"},{reorder,"false"},{"spark.sql.cbo.joinReorder.dp.threshold","3"},
            {"spark.sql.cbo.joinReorder.card.weight","0.4"},{"spark.sql.cbo.joinReorder.dp.star.filter","false"},
            {"spark.sql.cbo.starJoinFTRatio","-2"}}) {
        const auto prior=f.conf->get_conf_string(change.first);
        f.conf->set_conf_string(change.first,change.second);
        rejects<c::UnsupportedOptimizerPath>([&]{optimizer->execute(make_plan());});
        const auto next=f.settings();
        auto fresh=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,next);
        validate_native_optimizer_read_plan(*f.connection,fresh->execute(make_plan()),c::OptimizerReadPhase::After);
        if(prior)f.conf->set_conf_string(change.first,*prior);else f.conf->unset_conf(change.first);
    }
    f.conf->set_conf_string("spark.sql.cbo.starJoinFTRatio","NaN");
    auto nan_ratio=node<e::SparkOptimizer>(f.manager,f.session,f.extensions,f.settings());
    validate_native_optimizer_read_plan(*f.connection,nan_ratio->execute(make_plan()),c::OptimizerReadPhase::After);
    f.conf->set_conf_string("spark.sql.cbo.starJoinFTRatio","0.9");
    rejects<c::UnsupportedOptimizerPath>([&]{nan_ratio->execute(make_plan());});
    for(const auto *key:{"spark.sql.cbo.enabled","spark.sql.cbo.joinReorder.enabled",
            "spark.sql.cbo.joinReorder.dp.threshold","spark.sql.cbo.joinReorder.card.weight",
            "spark.sql.cbo.joinReorder.dp.star.filter","spark.sql.cbo.starJoinFTRatio"})f.conf->unset_conf(key);
    check(f.splits->value()==0,"CBO configuration/DP must not split or read fixed sources");
}
void semi_anti_settings_contract(Fixture &f) {
    auto access = CurrentAccess::get();
    const auto left = f.scan();
    const auto key = left->output().front();
    const auto group = node<c::Aggregate>(c::Expression::Children{key}, c::Aggregate::AggregateList{key}, left);
    const auto right_key = node<c::AttributeReference>("right_key", d::LogicalType::BIGINT);
    const auto right = node<c::LocalRelation>(c::LogicalPlan::Attributes{right_key});
    const auto condition = node<c::EqualNullSafe>(key, right_key);
    for (const bool broadcast : {false, true}) {
        const auto join = node<c::Join>(group, right, node<c::LeftSemi>(), condition, c::JoinHint::NONE);
        c::LeftSemiAntiPushDownOptions input;
        const int64_t input_threshold = broadcast ? 1024 : -1;
        input.join_selection.auto_broadcast_join_threshold = input_threshold;
        input.hash_key_support = closure<c::JoinSelectionHelper::HashKeySupport>(
            std::tuple<>{}, [](PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &key) {
                return key->data_type() == d::LogicalType::BIGINT || key->data_type() == d::LogicalType::BOOLEAN;
            });
        const auto settings = make_native_read_optimizer_settings(access, f.lease, f.manager, f.hints,
            c::NativeSQLConfLease::acquire(f.conf), std::move(input));
        const auto options = settings.services->values().semi_anti_push_down;
        check(options.default_literal(key)->value() == d::Value::BIGINT(0),
            "optimizer assembly must supply the typed NULL-safe key default");
        check(options.join_selection.auto_broadcast_join_threshold == input_threshold,
            "optimizer assembly must retain the configured broadcast threshold");
        const auto keys = c::ExtractEquiJoinKeys::unapply(*join, options.default_literal);
        check(keys && keys->left_keys.size() == 2 && keys->right_keys.size() == 2 &&
                cast_node<const c::IsNull>(keys->left_keys[1]) && cast_node<const c::IsNull>(keys->right_keys[1]),
            "NULL-safe key extraction must preserve a separate NULL indicator on each side");
        const auto result = node<c::PushDownLeftSemiAntiJoin>(options)->apply(join);
        if (broadcast) {
            const auto aggregate = cast_node<const c::Aggregate>(result);
            check(aggregate && cast_node<const c::Join>(aggregate->child()),
                "broadcast-eligible NULL-safe semi join must move below the grouped aggregate");
        } else {
            check(result == join, "disabling automatic broadcast must retain the NULL-safe semi join");
        }
    }
}

void factory_contract(Fixture &f) {
    rejects<std::logic_error>([&] { native_settings({}, f.manager, f.hints, f.conf); });
    // Construction rejects a null native owner before the producer can run;
    // keep this gate separate from the actual empty-Lease producer call above.
    rejects<std::invalid_argument>([] { NativePlanningConnection::create(nullptr); });
    // Retired keys may remain opaque SQLConf strings; the native adapter must not read them.
    for (const auto *key : {"spark.sql.legacy.duplicateBetweenInput",
            "spark.sql.legacy.scalarSubqueryCountBugBehavior",
            "spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled",
            "spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled"}) {
        f.conf->set_conf_string(key, "not-a-boolean");
    }
    const auto configured = f.conf->get_all_confs();
    auto settings = f.settings();
    check(f.conf->get_all_confs() == configured, "factory never implicitly edits SQLConf exclusions");
    f.conf->unset_conf("spark.sql.optimizer.excludedRules");
    (void)f.settings();
    check(!f.conf->contains("spark.sql.optimizer.excludedRules"), "native factory no longer requires or invents exclusions");
    configure_exclusions(f.conf);
}
// The production factory's identity callback owns no computation resource.
// Definitions are produced through native binding, then consumed after release.
void count_identity_without_connection(e::PlanningHeapHost &heap) {
    using IsCount = decltype(c::NullPropagation::Bindings::is_count);
    e::PlanningRoot<IsCount::State> predicate;
    std::vector<e::PlanningRoot<const c::AggregateFunction>> descriptions;
    std::weak_ptr<d::Connection> connection;
    d::DuckDB database(nullptr);
    heap.invoke([&](PlanningOwnerAccess &access) {
        Fixture f(database);
        connection = f.connection;
        auto settings = f.settings();
        predicate = access.export_root(settings.services->values().null_propagation.is_count.state());
        auto count = bind_native_count(*f.connection, node<c::Literal>(d::Value::INTEGER(1)));
        auto star = bind_native_count_star(*f.connection);
        auto maximum = bind_native_max(*f.connection, node<c::Literal>(d::Value::INTEGER(1)));
        auto stale = access.cast<const c::AggregateFunction>(count->with_new_children({node<c::Literal>(d::Value::BIGINT(1))}));
        check(stale && !stale->resolved(), "changed COUNT input domain invalidates its native binding");
        for (const auto &function : std::vector<PlanningBorrow<const c::AggregateFunction>>{count, star, maximum, stale})
            descriptions.push_back(access.export_root(function));
    });
    heap.collect();
    check(connection.expired(), "identity callback and owned aggregate descriptions do not retain the creation Connection");
    heap.invoke([&](PlanningOwnerAccess &access) {
        IsCount is_count(access.borrow(predicate));
        check(is_count(*access.borrow(descriptions[0])), "bound argument COUNT is recognized after Connection release");
        check(!is_count(*access.borrow(descriptions[1])), "COUNT star stays outside the argument COUNT identity");
        check(!is_count(*access.borrow(descriptions[2])), "non-COUNT native aggregate is not recognized");
        check(!is_count(*access.borrow(descriptions[3])), "stale COUNT binding is not recognized");
    });
    descriptions.clear();
    predicate.reset();
    heap.collect();
}
// The actual factory callbacks cross outer frames only through their State Roots.
// Collection happens after local facades and temporary settings have left scope.
void factory_lifetime_contract(e::PlanningHeapHost &heap,bool ansi){
    std::weak_ptr<d::Connection> weak;
    e::PlanningRoot<c::ConstantEvaluator::State> retained_root;
    d::DuckDB temporary(nullptr);
    heap.invoke([&](PlanningOwnerAccess &access){
        Fixture f(temporary);f.conf->set_conf_string("spark.sql.ansi.enabled",ansi?"true":"false");
        auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(temporary));weak=owner.get();
        auto independent=native_settings(owner,f.manager,f.hints,f.conf);
        const auto retained=independent.services->values().constant_evaluator;
        retained_root=access.export_root(retained.state());
    });
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access){
        check(!weak.expired(), "retained optimizer helper independently owns its native connection");
        c::ConstantEvaluator retained(access.borrow(retained_root));
        auto result=retained(node<c::Literal>(d::Value::BIGINT(11)));
        check(result.value() && result.value()->GetValue<int64_t>() == 11, "retained provider performs real native folding");
    });
    retained_root.reset();heap.collect();
    heap.invoke([&](PlanningOwnerAccess &){check(weak.expired(), "no hidden owner cycle remains after helper release");});
    using Proof=decltype(c::OptimizerSettings::validate_read_plan);
    e::PlanningRoot<Proof::State> proof_root;
    heap.invoke([&](PlanningOwnerAccess &access){
        Fixture f(temporary);f.conf->set_conf_string("spark.sql.ansi.enabled",ansi?"true":"false");
        auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(temporary));weak=owner.get();
        auto independent=native_settings(owner,f.manager,f.hints,f.conf);
        proof_root=access.export_root(independent.validate_read_plan.state());
    });
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access){
        check(!weak.expired(), "standalone mandatory proof owns connection without service side-slot");
        Proof retained_proof(access.borrow(proof_root));
        retained_proof(node<c::OneRowRelation>(), c::OptimizerReadPhase::Before);
    });
    proof_root.reset();heap.collect();
    heap.invoke([&](PlanningOwnerAccess &){check(weak.expired(), "proof releases connection when its last typed callback is dropped");});
}

} // namespace

namespace {
class OptimizerRead : public testing::TestWithParam<bool> {
protected:
    void run_fixture(void (*scenario)(Fixture &)) {
        d::DuckDB database(nullptr);
        e::PlanningHeapHost heap;
        heap.invoke([&](PlanningOwnerAccess &) {
            Fixture fixture(database);
            fixture.conf->set_conf_string("spark.sql.ansi.enabled", GetParam() ? "true" : "false");
            scenario(fixture);
        });
    }
};
} // namespace

TEST(OptimizerFactoryOwnership, CountIdentityWithoutConnection) {
    e::PlanningHeapHost heap;
    count_identity_without_connection(heap);
    heap.close();
}

TEST_P(OptimizerRead, DeepOptimizerValidation) {
    run_fixture(deep_optimizer_validation);
}

TEST_P(OptimizerRead, MaterializedCteBoundary) {
    run_fixture(materialized_cte_boundary);
}

TEST_P(OptimizerRead, OriginalDefaultChain) {
    run_fixture(original_default_chain);
}

TEST_P(OptimizerRead, OptimizeInDefaultProfile) {
    run_fixture(optimize_in_default_profile);
}

TEST_P(OptimizerRead, SimplifyCastsDefaultProfile) {
    run_fixture(simplify_casts_default_profile);
}

TEST_P(OptimizerRead, UnwrapIntegerComparisonDefaultProfile) {
    run_fixture(unwrap_integer_comparison_default_profile);
}

TEST_P(OptimizerRead, CaseConversionDefaultProfile) {
    run_fixture(case_conversion_default_profile);
}

TEST_P(OptimizerRead, CombineConcatsDefaultProfile) {
    run_fixture(combine_concats_default_profile);
}

TEST_P(OptimizerRead, LikeSimplificationDefaultProfile) {
    run_fixture(like_simplification_default_profile);
}

TEST_P(OptimizerRead, DecimalSumProfile) {
    run_fixture(decimal_sum_profile);
}

TEST_P(OptimizerRead, JsonPruningProfile) {
    run_fixture(json_pruning_profile);
}

TEST_P(OptimizerRead, WindowProfile) {
    run_fixture(window_profile);
}

TEST_P(OptimizerRead, UnionProfile) {
    run_fixture(union_profile);
}

TEST_P(OptimizerRead, CoalesceProfile) {
    run_fixture(coalesce_profile);
}

TEST_P(OptimizerRead, ExpandProfile) {
    run_fixture(expand_profile);
}

TEST_P(OptimizerRead, LimitProfile) {
    run_fixture(limit_profile);
}

TEST_P(OptimizerRead, MixedAggregateFilterProfile) {
    run_fixture(mixed_aggregate_filter_profile);
}

TEST_P(OptimizerRead, CountOneShuffleProfile) {
    run_fixture(count_one_shuffle_profile);
}

TEST_P(OptimizerRead, JoinedInputsKeepQualifiedOccurrences) {
    run_fixture([](Fixture &f) {
        const auto left = f.scan(), middle = f.scan(), right = f.scan();
        const auto pair = node<c::Join>(left, middle, node<c::Inner>());
        const auto chain = node<c::Join>(pair, right, node<c::Cross>());
        const auto before = pair->output();
        const auto plan = node<c::Project>(c::Project::ProjectList{
            right->output()[2], middle->output()[1], left->output()[0], middle->output()[1]}, chain);
        validate_native_analyzer_read_plan(*f.connection, plan);
        validate_native_optimizer_read_plan(*f.connection, plan, c::OptimizerReadPhase::Before);
        const auto after = pair->output();
        ASSERT_EQ(before.size(), 6u);
        ASSERT_EQ(after.size(), before.size());
        for (size_t i = 0; i < before.size(); ++i) {
            EXPECT_TRUE(before[i]->fast_equals(*after[i]));
            EXPECT_EQ(before[i]->qualifier(), after[i]->qualifier());
        }
        EXPECT_EQ(f.splits->value(), 0);
    });
}

TEST_P(OptimizerRead, JoinedInputsRejectForeignReference) {
    run_fixture([](Fixture &f) {
        const auto pair = node<c::Join>(f.scan(), f.scan(), node<c::Inner>());
        const auto foreign = project(f.scan()->output()[0], pair);
        EXPECT_THROW(validate_native_analyzer_read_plan(*f.connection, foreign), std::invalid_argument);
        EXPECT_THROW(validate_native_optimizer_read_plan(*f.connection, foreign, c::OptimizerReadPhase::Before),
            std::invalid_argument);
        EXPECT_EQ(f.splits->value(), 0);
    });
}

TEST_P(OptimizerRead, OuterJoinInputsStillRequireNullExtension) {
    run_fixture([](Fixture &f) {
        const auto right = f.scan();
        const auto outer = node<c::Join>(f.scan(), right, node<c::LeftOuter>());
        const auto invalid = project(right->output()[0], outer);
        ASSERT_FALSE(right->output()[0]->nullable());
        ASSERT_TRUE(outer->output()[3]->nullable());
        EXPECT_THROW(validate_native_analyzer_read_plan(*f.connection, invalid), std::invalid_argument);
        EXPECT_THROW(validate_native_optimizer_read_plan(*f.connection, invalid, c::OptimizerReadPhase::Before),
            std::invalid_argument);
    });
}

TEST_P(OptimizerRead, InnerJoinProfile) {
    run_fixture(inner_join_profile);
}

TEST_P(OptimizerRead, SortProfile) {
    run_fixture(sort_profile);
}

TEST_P(OptimizerRead, ClosureAndGuards) {
    run_fixture(closure_and_guards);
}

TEST_P(OptimizerRead, FixedScanIdentity) {
    run_fixture(fixed_scan_identity);
}

TEST_P(OptimizerRead, RealLocalRelation) {
    run_fixture(real_local_relation);
}

TEST_P(OptimizerRead, LocalMaterializationProfile) {
    run_fixture(local_materialization_profile);
}

TEST_P(OptimizerRead, JsonRoundTripProfile) {
    run_fixture(json_round_trip_profile);
}

TEST_P(OptimizerRead, CboConfigurationProfile) {
    run_fixture(cbo_configuration_profile);
}

TEST_P(OptimizerRead, FactoryContract) {
    run_fixture(factory_contract);
}

TEST_P(OptimizerRead, SemiAntiSettingsContract) {
    run_fixture(semi_anti_settings_contract);
}

TEST_P(OptimizerRead, SubqueryOptimizerBoundary) {
    run_fixture(subquery_optimizer_boundary);
}

TEST_P(OptimizerRead, ScalarReuseStableBoundary) {
    run_fixture([](Fixture &f) { scalar_reuse_validation(f, 0); });
}
TEST_P(OptimizerRead, ScalarReuseEnvironmentBoundary) {
    run_fixture([](Fixture &f) { scalar_reuse_validation(f, 1); });
}
TEST_P(OptimizerRead, ScalarReuseCancellationBoundary) {
    run_fixture([](Fixture &f) { scalar_reuse_validation(f, 2); });
}
TEST_P(OptimizerRead, ScalarReuseDamagedBindingBoundary) {
    run_fixture([](Fixture &f) { scalar_reuse_validation(f, 3); });
}

TEST_P(OptimizerRead, RecursiveDomainJoinBoundary) {
    run_fixture(recursive_domain_join_boundary);
}

TEST_P(OptimizerRead, OptimizerDiagnosticContract) {
    run_fixture(optimizer_diagnostic_contract);
}

TEST_P(OptimizerRead, FactoryLifetimeAcrossCollection) {
    e::PlanningHeapHost heap;
    factory_lifetime_contract(heap, GetParam());
}

INSTANTIATE_TEST_SUITE_P(AnsiModes, OptimizerRead, testing::Bool(),
    [](const testing::TestParamInfo<bool> &info) {
        return info.param ? "AnsiEnabled" : "AnsiDisabled";
    });

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--subquery-boundary") {
            testing::GTEST_FLAG(filter) = "AnsiModes/OptimizerRead.SubqueryOptimizerBoundary/*:AnsiModes/OptimizerRead.RecursiveDomainJoinBoundary/*";
        } else if (mode == "--diagnostics") {
            testing::GTEST_FLAG(filter) = "AnsiModes/OptimizerRead.OptimizerDiagnosticContract/*:AnsiModes/OptimizerRead.DeepOptimizerValidation/*";
        } else if (mode == "--scan-description-boundary") {
            testing::GTEST_FLAG(filter) = "AnsiModes/OptimizerRead.FixedScanIdentity/*";
        } else if (mode == "--cte-boundary") {
            testing::GTEST_FLAG(filter) = "AnsiModes/OptimizerRead.MaterializedCteBoundary/*";
        } else if (mode == "--semi-anti-settings") {
            testing::GTEST_FLAG(filter) = "AnsiModes/OptimizerRead.SemiAntiSettingsContract/*";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) = "*-AnsiModes/OptimizerRead.SubqueryOptimizerBoundary/*:AnsiModes/OptimizerRead.RecursiveDomainJoinBoundary/*:AnsiModes/OptimizerRead.OptimizerDiagnosticContract/*";
    }
    return RUN_ALL_TESTS();
}
