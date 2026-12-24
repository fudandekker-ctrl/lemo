#include "../../../../tests/support/semantic_call_site.hpp"
#include <future>
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include <functional>
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <cstdlib>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/types.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <vector>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
using test::native_query::make;
using test::native_query::cast;
using test::native_query::SplitCounter;
template<class T> using Borrow = e::PlanningBorrow<const T>;
using Services = test::native_query::PlanningServices;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, int line = __builtin_LINE()) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected unsupported/invalid Aggregate boundary to reject at line " + std::to_string(line));
}
struct Directory {
    fs::path path; bool success=false; bool owned=true;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-aggregate-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Aggregate fixture directory");path=text;
    }
    ~Directory() {
        if(!owned)return;
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Aggregate fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { fail(); }
    void hint_overridden(const c::HintInfo &) const override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Aggregate fixture has no hints"); }
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
    // This fixture proves the original static RDD/task domains; AQE on has its own real-Worker suite.
    conf->set_conf_string("spark.sql.adaptive.enabled","false");
}
struct Built {
    NativeRDDExecution execution;
    bool owner_closed = false;
    std::weak_ptr<NativePlanningRuntime> runtime;
    bool grouped=false,projected=false,empty=false,star_only=false,mixed_false=false,zero_domain=false;
    unsigned expanded=0;
    bool grouping=false;
    unsigned grouping_syntax=0;
    bool count_distinct=false, all_null=false, same_distinct_key=false, local_distinct_final=false, two_distinct=false;
    uint32_t distinct_buckets=4;
    unsigned mixed_distinct=0;
    unsigned source_maps=3;
    unsigned distinct_arity=2;
    unsigned grouping_arity=1;
    std::string rewrite_oracle, rewrite_source;
    unsigned rewrite_stages=0;
    bool collated_groups=false;
};
Built compile_in_runtime(const std::shared_ptr<NativePlanningRuntime> &shared_runtime, const TableDefinition &fixed,bool grouped,bool projected,bool empty,bool huge_sum=false,bool star_only=false,bool mixed_false=false,bool owner_call=false,bool zero_domain=false,unsigned expanded=0,bool distinct_only=false,bool same_distinct_key=false,uint32_t distinct_buckets=4,unsigned mixed_distinct=0,bool two_distinct=false,unsigned distinct_arity=2,unsigned grouping_arity=1) {
    if (!owner_call) {
        e::PlanningHeapHost host; std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto binding=util::ThreadContext::bind_root();
            try {
                result.emplace(compile_in_runtime(shared_runtime,fixed,grouped,projected,empty,huge_sum,star_only,mixed_false,true,zero_domain,expanded,distinct_only,same_distinct_key,distinct_buckets,mixed_distinct,two_distinct,distinct_arity,grouping_arity));
            } catch (const std::exception &error) {
                if (huge_sum || (expanded && !distinct_only)) throw;
                throw std::runtime_error("aggregate fixture grouped=" + std::to_string(grouped) +
                    " empty=" + std::to_string(empty) + " distinct=" + std::to_string(distinct_only) +
                    " mixed_distinct=" + std::to_string(mixed_distinct) + " two_distinct=" +
                    std::to_string(two_distinct) + " grouping_arity=" + std::to_string(grouping_arity) +
                    ": " + error.what());
            }
        });
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    const bool two_column = two_distinct && mixed_distinct >= 2;
    const size_t group_width = grouped ? (two_distinct ? grouping_arity : 1U) : 0U;
    const size_t ordinary_count_size = mixed_distinct == 0 ? 0 : mixed_distinct <= 2 ? 1 : mixed_distinct - 1;
    auto access=e::CurrentAccess::get();
    auto runtime = shared_runtime ? shared_runtime : NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    if (zero_domain) {
        auto excluded = conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("") +
            ",org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation";
        // An empty LocalRelation also proves every key unique. Keep DISTINCT
        // active here to exercise the empty producer with real key certificates.
        if (distinct_only) excluded += ",org.apache.spark.sql.catalyst.optimizer.EliminateDistinct"
            ",org.apache.spark.sql.catalyst.optimizer.OptimizeOneRowPlan";
        conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
    }
    conf->set_conf_string("spark.sql.shuffle.partitions",std::to_string(distinct_buckets));
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=int32_t(distinct_buckets);
    options.preparations.requirements.num_shuffle_partitions=int32_t(distinct_buckets);
    options.preparations.requirements.default_num_shuffle_partitions=int32_t(distinct_buckets);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    if(empty) query.native_blocks[0].filter=comparison_expression("<",test::query_column(query,1,"value"),integer_expression(-1000));
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    if (two_distinct && (grouped || two_column || distinct_arity > 2)) {
        std::vector<BoundProjection> outputs{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}};
        for (size_t i = 0; i < group_width; ++i) {
            const std::string name = i ? "group_key"+std::to_string(i+1) : "group_key";
            outputs.push_back({name,test::query_column(query,1,name)});
        }
        if (two_column || distinct_arity >= 3) outputs.push_back({"regular_value",test::query_column(query,1,"regular_value")});
        if (distinct_arity >= 4) outputs.push_back({"extra_value",test::query_column(query,1,"extra_value")});
        test::query_outputs(query,outputs);
    }
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto scan_plan = logical;
    auto attributes=logical->output();check(attributes.size()==2U+(two_distinct?group_width:0U)+(two_column || (two_distinct && distinct_arity>=3)?1U:0U)+(two_distinct && distinct_arity>=4?1U:0U),"Aggregate fixture input width");
    const bool composite = expanded >= 3;
    if (expanded) {
        auto nil = make<c::Literal>(d::Value(d::LogicalType::BIGINT));
        auto output = c::LogicalPlan::Attributes{attributes[0]->with_nullability(true),attributes[1]->with_nullability(true)};
        if (expanded == 2 || expanded == 4) {
            // These occurrences can become NULL in a projection. Use their
            // own identities so a predicate on generated rows stays there.
            for (auto &attribute : output) attribute = cast<c::Attribute>(attribute->new_instance());
        }
        c::Expand::Projections projections{{attributes[0],attributes[1]}, {nil,attributes[1]},{attributes[0],nil}};
        if (composite) {
            check(grouped, "composite Expand fixture requires grouped COUNT");
            const auto plain = make<c::Aggregate>(c::LogicalPlan::Expressions{attributes[0],attributes[1]},
                c::Aggregate::AggregateList{attributes[0],attributes[1],
                    make<c::Alias>(bind_native_count_star(*connection)->to_aggregate_expression(),"rows")},logical);
            validate_native_analyzer_read_plan(*connection, plain);
            validate_native_optimizer_read_plan(*connection, plain, c::OptimizerReadPhase::Before);
            output.push_back(make<c::AttributeReference>("grouping_id",d::LogicalType::BIGINT,false));
            for(size_t i=0;i<projections.size();++i)
                projections[i].push_back(make<c::Literal>(d::Value::BIGINT(i == 1 ? 1 : 0)));
        }
        logical = make<c::Expand>(std::move(projections),output,logical);
        if (expanded == 2 || expanded == 4) {
            logical = make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
            const auto filtered_output = logical->output();
            c::Project::ProjectList projected_output(filtered_output.begin(),filtered_output.end());
            logical = make<c::Project>(std::move(projected_output),logical);
        }
        attributes = logical->output();
    }
    if(zero_domain) logical=make<c::LocalRelation>(attributes);
    auto count=bind_native_count(*connection,attributes[same_distinct_key?0:1])->to_aggregate_expression(distinct_only);
    auto star=bind_native_count_star(*connection)->to_aggregate_expression();
    c::LogicalPlan::Expressions groups;
    c::Aggregate::AggregateList results;
    for(size_t i=0;i<group_width;++i){const auto key=attributes[two_distinct?2+i:0];groups.push_back(key);results.push_back(key);}
    if(composite){groups.push_back(attributes[2]);results.push_back(attributes[2]);}
    if(mixed_false) {
        auto maximum=bind_native_max(*connection,attributes[1]);
        check(maximum->data_type()==d::LogicalType::BIGINT && !maximum->order_dependent(),
            "mixed FALSE MAX requires supported order-independent native BIGINT result");
        results.push_back(make<c::Alias>(make<c::AggregateExpression>(
            count->aggregate_function(),c::AggregateMode::Complete,false,c::Literal::false_literal()),"false_count"));
        results.push_back(make<c::Alias>(make<c::AggregateExpression>(
            maximum,c::AggregateMode::Complete,false,c::Literal::false_literal()),"false_max"));
        results.push_back(make<c::Alias>(star,"row_count"));
    } else if(huge_sum) {
        auto sum=bind_native_sum(*connection,attributes[1]);
        check(sum->data_type().id()==d::LogicalTypeId::HUGEINT,"negative case is not actual native BIGINT SUM -> HUGEINT");
        results.push_back(make<c::Alias>(sum->to_aggregate_expression(),"sum_result"));
    } else if (two_distinct) {
        check(distinct_only && !projected && !expanded && mixed_distinct <= 5 && distinct_arity >= 2 && distinct_arity <= 4,
            "multiple DISTINCT fixture scope");
        const std::vector<size_t> arguments{0,1,size_t(2+group_width),size_t(3+group_width)};
        for (size_t i = 0; i < distinct_arity; ++i)
            results.push_back(make<c::Alias>(bind_native_count(*connection,attributes[arguments[i]])->to_aggregate_expression(true),"distinct_"+std::to_string(i)));
        if (mixed_distinct == 1 || mixed_distinct >= 3) results.push_back(make<c::Alias>(star,"ordinary_rows"));
        if (two_column) results.push_back(make<c::Alias>(bind_native_count(*connection,attributes[2+group_width])->to_aggregate_expression(),"ordinary_values"));
        if (mixed_distinct >= 4) results.push_back(make<c::Alias>(bind_native_count(*connection,attributes[1])->to_aggregate_expression(),"ordinary_second"));
        if (mixed_distinct >= 5) results.push_back(make<c::Alias>(bind_native_count(*connection,attributes[0])->to_aggregate_expression(),"ordinary_first"));
    } else if (distinct_only) {
        check(!projected && !expanded, "DISTINCT fixture is single-column");
        results.push_back(make<c::Alias>(count, "distinct_count"));
        if (mixed_distinct == 1 || mixed_distinct >= 3) results.push_back(make<c::Alias>(star,"ordinary_rows"));
        if (mixed_distinct >= 2) results.push_back(make<c::Alias>(
            bind_native_count(*connection,attributes[1])->to_aggregate_expression(),"ordinary_values"));
        if (mixed_distinct >= 4) results.push_back(make<c::Alias>(
            bind_native_count(*connection,attributes[0])->to_aggregate_expression(),"ordinary_keys"));
    } else {
        if(!star_only)results.push_back(make<c::Alias>(count,"nonnull_count"));
        results.push_back(make<c::Alias>(star,"row_count"));
    }
    if (expanded == 1 && !grouped && !empty && !star_only && !huge_sum) {
        const auto admitted = [&](c::LogicalPlan::Expressions rejected_groups, c::Aggregate::AggregateList rejected_results) {
            const auto candidate = make<c::Aggregate>(std::move(rejected_groups),std::move(rejected_results),logical);
            validate_native_analyzer_read_plan(*connection,candidate);
            validate_native_optimizer_read_plan(*connection,candidate,c::OptimizerReadPhase::Before);
        };
        const auto tuple = make<c::Aggregate>(c::LogicalPlan::Expressions{attributes[0],attributes[1]},
            c::Aggregate::AggregateList{attributes[0],attributes[1],make<c::Alias>(star,"rows")},logical);
        validate_native_analyzer_read_plan(*connection,tuple);
        validate_native_optimizer_read_plan(*connection,tuple,c::OptimizerReadPhase::Before);
        admitted({}, {make<c::Alias>(make<c::AggregateExpression>(count->aggregate_function(),
            c::AggregateMode::Complete,true),"distinct_count")});
        admitted({}, {make<c::Alias>(make<c::AggregateExpression>(count->aggregate_function(),
            c::AggregateMode::Complete,false,c::Literal::true_literal()),"filtered_count")});
        admitted({}, {make<c::Alias>(bind_native_max(*connection,attributes[1])->to_aggregate_expression(),"maximum")});
    }
    if (distinct_only) {
        const auto admitted = [&](const c::LogicalPlan::Expressions &bad_groups, const c::Aggregate::AggregateList &bad_results) {
            const auto bad = make<c::Aggregate>(bad_groups,bad_results,logical);
            validate_native_analyzer_read_plan(*connection,bad);
            validate_native_optimizer_read_plan(*connection,bad,c::OptimizerReadPhase::Before);
        };
        admitted({attributes[0],attributes[1]}, {attributes[0],attributes[1],make<c::Alias>(count,"count")});
        admitted({}, {make<c::Alias>(count,"count"),make<c::Alias>(star,"rows"),
            make<c::Alias>(bind_native_max(*connection,attributes[1])->to_aggregate_expression(),"maximum")});
        admitted({}, {make<c::Alias>(bind_native_count(*connection,attributes[1])->to_aggregate_expression(
            true,c::Literal::false_literal()),"filtered")});
    }
    logical=make<c::Aggregate>(groups,results,logical);
    if (distinct_only && !zero_domain) {
        // Exercise the real owned-query ingress, not just a hand-built LP.
        auto descriptor = query;
        auto &block = descriptor.native_blocks[0]; block.aggregation = true;
        if (grouped) block.groups = {test::query_column(descriptor,1,"key")};
        block.aggregates = {{"count", {LogicalTypeId::BigInt}, {test::query_column(descriptor,1,same_distinct_key?"key":"value")}, true}};
        if (mixed_distinct == 1 || mixed_distinct >= 3) block.aggregates.push_back({"count_star",{LogicalTypeId::BigInt},{}});
        if (mixed_distinct >= 2) block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"value")}});
        if (mixed_distinct >= 4) block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"key")}});
        if (grouped) test::query_outputs(descriptor, {{"key",test::query_column(descriptor,1,"key")},
            {"distinct_count",test::aggregate_reference({LogicalTypeId::BigInt},1)}});
        else test::query_outputs(descriptor, {{"distinct_count", test::aggregate_reference({LogicalTypeId::BigInt},1)}});
        if (mixed_distinct) {
            std::vector<BoundProjection> outputs;
            if (grouped) {
                outputs.push_back({"key",test::query_column(descriptor,1,"key")});
                outputs.push_back({"distinct_count",test::aggregate_reference({LogicalTypeId::BigInt},1)});
            }
            for (size_t i = 0; i < ordinary_count_size; ++i)
                outputs.push_back({"ordinary_"+std::to_string(i),test::aggregate_reference({LogicalTypeId::BigInt},uint32_t(i+2))});
            if (!grouped) outputs.push_back({"distinct_count",test::aggregate_reference({LogicalTypeId::BigInt},1)});
            test::query_outputs(descriptor,outputs);
        }
        if (two_distinct) {
            block.groups.clear();
            for (size_t i = 0; i < group_width; ++i) {
                const std::string name = i ? "group_key"+std::to_string(i+1) : "group_key";
                block.groups.push_back(test::query_column(descriptor,1,name));
            }
            block.aggregates.clear();
            std::vector<BoundProjection> outputs;
            for (size_t i = 0; i < group_width; ++i) {
                const std::string name = i ? "group_key"+std::to_string(i+1) : "group_key";
                outputs.push_back({name,test::query_column(descriptor,1,name)});
            }
            const std::vector<std::string> distinct_columns{"key","value","regular_value","extra_value"};
            for (size_t i = 0; i < distinct_arity; ++i) {
                block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,distinct_columns[i])},true});
                outputs.push_back({"distinct_"+std::to_string(i),test::aggregate_reference({LogicalTypeId::BigInt},uint32_t(i+1))});
            }
            if (mixed_distinct == 1 || mixed_distinct >= 3) block.aggregates.push_back({"count_star",{LogicalTypeId::BigInt},{}});
            if (two_column) block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"regular_value")}});
            if (mixed_distinct >= 4) block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"value")}});
            if (mixed_distinct >= 5) block.aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"key")}});
            for (size_t i = 0; i < ordinary_count_size; ++i)
                outputs.push_back({"ordinary_"+std::to_string(i),test::aggregate_reference({LogicalTypeId::BigInt},uint32_t(i+distinct_arity+1))});
            test::query_outputs(descriptor,outputs);
        }
        logical = build_catalyst_query(*connection, descriptor, provider);
        auto grouped_descriptor = descriptor; grouped_descriptor.native_blocks[0].groups = {test::aggregate_reference({LogicalTypeId::BigInt},1)};
        rejects([&] { build_catalyst_query(*connection, grouped_descriptor, provider); });
        auto filtered_descriptor = descriptor; filtered_descriptor.native_blocks[0].aggregates[0].filter =
            std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{LogicalTypeId::Boolean},false});
        rejects([&] { build_catalyst_query(*connection, filtered_descriptor, provider); });
        auto mixed_descriptor = descriptor;
        mixed_descriptor.native_blocks[0].aggregates.push_back({"max",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"value")}});
        (void)build_catalyst_query(*connection,mixed_descriptor,provider);
        auto multiple_distinct = descriptor;
        multiple_distinct.native_blocks[0].aggregates = {
            {"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"key")},true},
            {"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"value")},true}};
        multiple_distinct.native_blocks[0].aggregates.push_back({"count",{LogicalTypeId::BigInt},{test::query_column(descriptor,1,"value")},true});
        std::vector<BoundProjection> multiple_outputs;
        for (size_t i = 0; i < group_width; ++i) {
            const std::string name = !two_distinct ? "key" : i ? "group_key" + std::to_string(i + 1) : "group_key";
            multiple_outputs.push_back({name, test::query_column(multiple_distinct, 1, name)});
        }
        for (uint32_t i = 1; i <= multiple_distinct.native_blocks[0].aggregates.size(); ++i)
            multiple_outputs.push_back({"distinct_" + std::to_string(i), test::aggregate_reference({LogicalTypeId::BigInt}, i)});
        test::query_outputs(multiple_distinct, multiple_outputs);
        (void)build_catalyst_query(*connection,multiple_distinct,provider);
    }
    if(projected) {
        const auto output=logical->output();c::Project::ProjectList projection;
        if(grouped)projection.push_back(make<c::Alias>(output[0],"duplicate"));
        if(composite)projection.push_back(make<c::Alias>(output[1],"duplicate"));
        const size_t offset=composite?2:grouped?1:0;
        projection.push_back(make<c::Alias>(output[offset],"duplicate"));
        if(!star_only)projection.push_back(make<c::Alias>(output[offset+1],"duplicate"));
        projection.push_back(make<c::Alias>(output[offset],"duplicate"));
        logical=make<c::Project>(std::move(projection),logical);
    }
    const auto original_output=logical->output();
    auto expected_output=original_output;
    if(mixed_false && grouped) {
        // Fixed RemoveRedundantAliases removes this actual ingress same-name
        // Alias(Attribute), then rewrites both parent grouping and output.
        // Capture its exact identity mapping; unrelated output IDs stay fixed.
        const auto aggregate=cast<c::Aggregate>(logical);
        const auto project=aggregate?cast<c::Project>(aggregate->child()):Borrow<c::Project>{};
        const auto alias=project?cast<c::Alias>(project->project_list()[0]):Borrow<c::Alias>{};
        const auto attribute=alias?cast<c::Attribute>(alias->child()):Borrow<c::Attribute>{};
        check(attribute && alias->expr_id()==original_output[0]->expr_id() &&
            alias->name()==attribute->name() &&
            (alias->metadata()==c::Metadata{} || alias->metadata()==attribute->metadata()) &&
            alias->data_type().EqualsIncludingCollation(attribute->data_type()) &&
            alias->nullable()==attribute->nullable() &&
            c::same_type_annotations(alias->type_annotations(),attribute->type_annotations()),
            "mixed grouping fixture must expose the exact removable ingress Alias-to-Attribute mapping");
        expected_output[0]=attribute;
    }
    auto qe=session->execute_plan(logical);
    if(mixed_false) {
        const auto optimized=qe->optimized_plan();
        const auto output=optimized->output();
        check(output.size()==original_output.size(),"mixed FALSE optimized output width changed");
        for(size_t i=0;i<output.size();++i) {
            const auto analyzed=qe->analyzed()->output();
            check(output[i]->expr_id()==expected_output[i]->expr_id() &&
                output[i]->name()==original_output[i]->name() &&
                output[i]->data_type().EqualsIncludingCollation(expected_output[i]->data_type()) &&
                output[i]->nullable()==expected_output[i]->nullable() &&
                output[i]->metadata()==expected_output[i]->metadata() &&
                c::same_type_annotations(output[i]->type_annotations(),expected_output[i]->type_annotations()),
                ("mixed FALSE output identity/type changed: grouped="+std::to_string(grouped)+
                " empty="+std::to_string(empty)+" slot="+std::to_string(i)+
                " original="+original_output[i]->simple_string(20)+":"+original_output[i]->data_type().ToString()+
                " analyzed="+analyzed[i]->simple_string(20)+":"+analyzed[i]->data_type().ToString()+
                " expected="+expected_output[i]->simple_string(20)+":"+expected_output[i]->data_type().ToString()+
                " optimized="+output[i]->simple_string(20)+":"+output[i]->data_type().ToString()+
                " same_expr_id="+std::to_string(output[i]->expr_id()==original_output[i]->expr_id())+
                " same_type="+std::to_string(output[i]->data_type()==original_output[i]->data_type())).c_str());
        }
        if(grouped) {
            const auto aggregate=cast<c::Aggregate>(optimized);
            const auto key=aggregate && aggregate->grouping_expressions().size()==1?
                cast<c::Attribute>(aggregate->grouping_expressions()[0]):Borrow<c::Attribute>{};
            check(key && key->expr_id()==expected_output[0]->expr_id() &&
                key->expr_id()==output[0]->expr_id(),"optimized grouping/result must share the exact rewritten ingress key identity");
        }
        bool zero=false,null_max=false;size_t calls=0;
        optimized->foreach_up([&](const c::LogicalPlan::Ptr &node) {
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto literal=cast<c::Literal>(value)) {
                    if(literal->data_type()==d::LogicalType::BIGINT && !literal->value().IsNull() &&
                        literal->value().GetValue<int64_t>()==0)zero=true;
                    if(literal->data_type()==d::LogicalType::BIGINT && literal->value().IsNull())null_max=true;
                }
                if(cast<c::AggregateExpression>(value))++calls;
            });
        });
        check(zero && null_max && calls==1,"default optimizer must fold FALSE COUNT/MAX while retaining ordinary aggregate");
    }
    const auto view=qe->to_rdd();
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Final/Shuffle export fabricated supported direct Task compilation");
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"Aggregate did not use original QueryExecution/SQLExecutionRDD");
    auto root=native;
    check(bool(root),"Aggregate has no actual native RDD");
    auto aggregate_root=root;
    // The original CollapseProject may legally absorb aliases into Aggregate
    // results. Follow actual narrow parents rather than requiring a test shape.
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(aggregate_root))
        aggregate_root=narrow->parent();
    const auto final=cast<NativeAggregatePlanningRDD>(aggregate_root);
    check(final && final->phase_binding()->phase()==c::AggregateMode::Final,"root has no selected actual Final aggregate RDD");
    check(final->phase_binding()->request().child == final->parent()->region() &&
        final->region()->children()[0] == final->parent()->region(),
        "aggregate certificate and RDD must reference the validated parent region");
    if (two_distinct) {
        const auto gather = cast<NativeShuffledPlanningRDD>(final->parent());
        const auto partial = gather ? cast<NativeAggregatePlanningRDD>(gather->parent()) : cast<NativeAggregatePlanningRDD>(final->parent());
        const auto global = partial ? cast<NativeAggregatePlanningRDD>(partial->parent()) : Borrow<NativeAggregatePlanningRDD>{};
        const auto hash = global ? cast<NativeShuffledPlanningRDD>(global->parent()) : Borrow<NativeShuffledPlanningRDD>{};
        const auto local = hash ? cast<NativeAggregatePlanningRDD>(hash->parent()) : Borrow<NativeAggregatePlanningRDD>{};
        const auto expanded_owner = local ? native_expand_input(*local->parent()) : Borrow<NativeNarrowPlanningRDD>{};
        const auto expand_node = expanded_owner ? cast<e::ExpandExec>(expanded_owner->region()) : Borrow<e::ExpandExec>{};
        check(partial && global && hash && local && expand_node && hash->hash_binding() &&
            hash->hash_binding()->input_ordinals().size() == distinct_arity+1+group_width &&
            local->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys &&
            global->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            local->phase_binding()->states().size() == ordinary_count_size && global->phase_binding()->states().size() == ordinary_count_size &&
            (mixed_distinct ? native_mixed_multi_count_distinct_expansion(expand_node->projections(),expand_node->output(),expand_node->child()->output()) :
                native_multi_count_distinct_expansion(expand_node->projections(),expand_node->output(),expand_node->child()->output())),
            "multiple DISTINCT counts lost the certified complete multi-column Expand/Hash dedup path");
        check(partial->phase_binding()->multi_distinct_count_upper() && final->phase_binding()->multi_distinct_count_upper(),
            "multi-DISTINCT upper phases lost their actual global-key input qualification");
        check(partial->phase_binding()->states().size() == ordinary_count_size+distinct_arity && final->phase_binding()->states().size() == ordinary_count_size+distinct_arity &&
            (mixed_distinct ? native_mixed_multi_count_distinct_filters(*connection,partial->phase_binding()->request().aggregate_expressions,global->region()->output(),group_width) :
                native_multi_count_distinct_filters(partial->phase_binding()->request().aggregate_expressions,global->region()->output())),
            "multiple DISTINCT counts lost independent native COUNT states and gid filters");
        auto wrong_rows = expand_node->projections(); wrong_rows.back()[distinct_arity+group_width] = make<c::Literal>(d::Value::INTEGER(1));
        check(!(mixed_distinct ? native_mixed_multi_count_distinct_expansion(wrong_rows,expand_node->output(),expand_node->child()->output()) :
            native_multi_count_distinct_expansion(wrong_rows,expand_node->output(),expand_node->child()->output())),
            "multiple DISTINCT projection proof accepted overlapping gids");
        if (two_column) {
            auto leaking_column = expand_node->projections();
            leaking_column[1].back() = leaking_column[0].back();
            check(!native_mixed_multi_count_distinct_expansion(leaking_column,expand_node->output(),expand_node->child()->output()),
                "mixed column COUNT accepted regular values in a DISTINCT gid branch");
        }
        if (grouped) {
            auto wrong_group = expand_node->projections();
            wrong_group[1][group_width-1] = make<c::Literal>(d::Value(expand_node->output()[group_width-1]->data_type()));
            check(!(mixed_distinct ? native_mixed_multi_count_distinct_expansion(wrong_group,expand_node->output(),expand_node->child()->output()) :
                native_multi_count_distinct_expansion(wrong_group,expand_node->output(),expand_node->child()->output())),
                "grouped DISTINCT accepted a nullified group key in one gid branch");
            if (mixed_distinct) {
                auto wrong_regular = expand_node->projections();
                wrong_regular[0][group_width-1] = make<c::Literal>(d::Value(expand_node->output()[group_width-1]->data_type()));
                check(!native_mixed_multi_count_distinct_expansion(wrong_regular,expand_node->output(),expand_node->child()->output()),
                    "grouped mixed DISTINCT lost the ordinary COUNT grouping key in gid=0");
            }
            const auto final_groups = final->phase_binding()->request().grouping_expressions;
            check(final_groups.size() == group_width,"grouped DISTINCT Final dropped a grouping key");
            for (size_t i = 0; i < group_width; ++i)
                check(final_groups[i]->semantic_equals(*global->region()->output()[i]),"grouped DISTINCT Final changed grouping key identity/order");
            if (gather) {
                check(gather->hash_binding() && gather->hash_binding()->input_ordinals().size() == group_width,
                    "grouped DISTINCT Final Hash dropped part of its grouping tuple");
                for (size_t i = 0; i < group_width; ++i)
                    check(gather->hash_binding()->matches_key(i,*cast<c::AttributeReference>(final_groups[i])),
                        "grouped DISTINCT Final Hash changed a grouping identity");
            }
            if (mixed_distinct && group_width > 1) {
                auto wrong = partial->phase_binding()->request();
                wrong.grouping_expressions.back() = wrong.grouping_expressions.front();
                check(!native_mixed_multi_count_distinct_phase(*connection,wrong),
                    "mixed DISTINCT admitted a duplicate grouping key replacing the last real group field");
            }
        }
        if (mixed_distinct >= 4) {
            check(global->phase_binding()->states()[1]->equals(*global->phase_binding()->states()[2]),
                "multiple COUNT swap fixture must share native state definitions");
            auto swapped = global->phase_binding()->request();
            const auto prefix = swapped.grouping_expressions.size();
            std::swap(swapped.aggregate_expressions[1],swapped.aggregate_expressions[2]);
            std::swap(swapped.aggregate_attributes[1],swapped.aggregate_attributes[2]);
            std::swap(swapped.result_expressions[prefix+1],swapped.result_expressions[prefix+2]);
            const auto actual = cast<e::aggregate::HashAggregateExec>(global->region());
            const auto wrong = make<e::aggregate::HashAggregateExec>(swapped.required_child_distribution_expressions,
                swapped.is_streaming,swapped.num_shuffle_partitions,swapped.grouping_expressions,swapped.aggregate_expressions,
                swapped.aggregate_attributes,swapped.initial_input_buffer_offset,swapped.result_expressions,swapped.child,actual->native_support());
            rejects([&] { make<NativeAggregatePhaseBinding>(*connection,wrong,global->parent(),prepare_native_rdd_output_layout(global->parent())); });
        }
        if (mixed_distinct) {
            auto incomplete = partial->phase_binding()->request();
            incomplete.child = local->region();
            check(!native_mixed_multi_count_distinct_phase(*connection,incomplete),
                "mixed DISTINCT accepted per-source COUNTs before global key/state merge");
            auto bad = partial->phase_binding()->request();
            bool found_first = false;
            for (auto &call : bad.aggregate_expressions) {
                if (native_first_ignore_nulls(*connection,*call->aggregate_function()) == std::optional<bool>(true)) {
                    call = make<c::AggregateExpression>(call->aggregate_function(),call->mode(),false);
                    found_first = true;
                }
            }
            check(found_first && !native_mixed_multi_count_distinct_phase(*connection,bad),
                "mixed DISTINCT accepted a First without its singleton gid=0 filter");
            const auto raw_first = bind_native_first(*connection,attributes[1],true)->to_aggregate_expression();
            const auto invalid = make<c::Aggregate>(c::LogicalPlan::Expressions{},
                c::Aggregate::AggregateList{make<c::Alias>(raw_first,"first")}, scan_plan);
            validate_native_analyzer_read_plan(*connection,invalid);
            validate_native_optimizer_read_plan(*connection,invalid,c::OptimizerReadPhase::Before);
            check(native_source_combinable_aggregate(*connection,*raw_first->aggregate_function()) &&
                bool(session->execute_plan(invalid)->executed_plan()), "ordinary bound First lost its authenticated merge state");
        }
        for (size_t i = 0; i < partial->phase_binding()->states().size(); ++i) check(partial->phase_binding()->states()[i]->equals(*final->phase_binding()->states()[i]),
            "multiple DISTINCT Final state identity differs from Partial");
        auto execution = lower_native_rdd_execution(view,{p::PlanId(120),0},p::SessionId(121));
        const bool local_final = bool(final->phase_binding()->local_partial_producer());
        check(execution.query.validation && validate_plan(execution.query).size() == (local_final?2U:3U) &&
            execution.public_schema.fields.size() == distinct_arity + group_width + ordinary_count_size && splits->value == (zero_domain?0U:1U),
            "multiple DISTINCT execution fabricated source maps or lost the scalar result stage");
        Built result{std::move(execution),false,runtime,grouped,false,empty};
        result.count_distinct = true; result.two_distinct = true; result.zero_domain = zero_domain;
        result.distinct_arity = distinct_arity; result.grouping_arity = unsigned(group_width);
        result.mixed_distinct = mixed_distinct;
        result.source_maps = unsigned(expanded_owner->get_num_partitions());
        result.distinct_buckets = distinct_buckets; result.local_distinct_final = local_final; return result;
    }
    auto shuffle=cast<NativeShuffledPlanningRDD>(final->parent());
    auto partial=shuffle?cast<NativeAggregatePlanningRDD>(shuffle->parent()):cast<NativeAggregatePlanningRDD>(final->parent());
    check(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial && splits->value==(zero_domain?0:1),
        "permanent AggUtils did not retain one Partial/Shuffle/Final chain");
    if (!distinct_only && grouped && !expanded &&
            (attributes[0]->data_type() == d::LogicalType::VARCHAR || attributes[1]->data_type() == d::LogicalType::DOUBLE)) {
        auto request = partial->phase_binding()->request();
        const size_t selected = attributes[0]->data_type() == d::LogicalType::VARCHAR ? 1 : 0;
        const auto function = request.aggregate_expressions.at(selected);
        const auto buffer = request.aggregate_attributes.at(selected);
        const auto result = request.result_expressions.at(1 + selected);
        request.aggregate_expressions = {function}; request.aggregate_attributes = {buffer};
        request.result_expressions = {request.grouping_expressions[0],result};
        const auto support = qualify_native_hash_aggregate(*connection,request);
        const auto ordinary = make<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,
            request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child,support);
        const auto prepared_input = prepare_native_rdd_output_layout(partial->parent());
        const auto ordinary_binding = make<NativeAggregatePhaseBinding>(*connection,ordinary,partial->parent(),prepared_input);
        check(ordinary_binding->input_layout() == prepared_input && ordinary_binding->input_layout()->is_default_storage(),
            "aggregate binding reconstructed or changed its prepared default input contract");
        check(ordinary_binding->phase() == c::AggregateMode::Partial && !ordinary_binding->prepared_distinct_input(),
            "ordinary VARCHAR grouping or COUNT(DOUBLE) was rejected or misclassified by the optional DISTINCT gate");
    }
    if (distinct_only) {
        if (final->phase_binding()->distinct_role() != NativeCountDistinctRole::FinalCount ||
                partial->phase_binding()->distinct_role() != NativeCountDistinctRole::PartialCount) {
            throw std::runtime_error("DISTINCT COUNT certificate mismatch: final=" +
                std::to_string(int(final->phase_binding()->distinct_role())) + " partial=" +
                std::to_string(int(partial->phase_binding()->distinct_role())) + " grouped=" +
                std::to_string(grouped) + " mixed=" + std::to_string(mixed_distinct) +
                " same_key=" + std::to_string(same_distinct_key) + " zero_domain=" + std::to_string(zero_domain) +
                "\nOptimized plan:\n" + qe->optimized_plan()->tree_string());
        }
        const auto global_keys = cast<NativeAggregatePlanningRDD>(partial->parent());
        const auto key_shuffle = global_keys ? cast<NativeShuffledPlanningRDD>(global_keys->parent()) : Borrow<NativeShuffledPlanningRDD>{};
        const auto local_keys = key_shuffle ? cast<NativeAggregatePlanningRDD>(key_shuffle->parent()) : Borrow<NativeAggregatePlanningRDD>{};
        check(global_keys && local_keys && key_shuffle->hash_binding() &&
            global_keys->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            local_keys->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys &&
            local_keys->phase_binding()->states().size() == ordinary_count_size &&
            global_keys->phase_binding()->states().size() == ordinary_count_size &&
            key_shuffle->get_num_partitions() == int32_t(distinct_buckets) && partial->get_num_partitions() == int32_t(distinct_buckets),
            "DISTINCT key phases must retain complete dedup and exact ordinary-state layout");
        // Local dedup alone is insufficient: the same value can occur in
        // different source partitions. Only the actual global-key parent qualifies.
        const auto partial_node = cast<e::aggregate::HashAggregateExec>(partial->region());
        const auto unprepared = cast<e::aggregate::HashAggregateExec>(
            partial_node->with_new_children({local_keys->region()}));
        rejects([&] {
            make<NativeAggregatePhaseBinding>(*connection, unprepared, local_keys,
                prepare_native_rdd_output_layout(local_keys));
        });
        check(partial->phase_binding()->states().size() == (ordinary_count_size+1) &&
            final->phase_binding()->states().size() == partial->phase_binding()->states().size(),
            "DISTINCT Final lost aggregate states");
        for (size_t i = 0; i < partial->phase_binding()->states().size(); ++i)
            check(partial->phase_binding()->states()[i]->equals(*final->phase_binding()->states()[i]),
                "DISTINCT Final must consume exact prepared state identities");
        if (mixed_distinct) {
            check(global_keys->phase_binding()->buffer_input_ordinals().size() == ordinary_count_size &&
                global_keys->phase_binding()->buffer_output_ordinals().size() == ordinary_count_size &&
                partial->phase_binding()->buffer_input_ordinals().size() == ordinary_count_size &&
                partial->phase_binding()->buffer_output_ordinals().size() == ordinary_count_size+1,
                "mixed COUNT must merge every prior state and emit a separate DISTINCT state");
            for (size_t i = 0; i < ordinary_count_size; ++i)
                check(local_keys->phase_binding()->states()[i]->equals(*global_keys->phase_binding()->states()[i]) &&
                    global_keys->phase_binding()->states()[i]->equals(*partial->phase_binding()->states()[i]),
                    "ordinary COUNT state identity changed across key dedup and mixed PartialMerge");
            if (ordinary_count_size >= 2) {
                auto wrong = global_keys->phase_binding()->request();
                const auto offset = wrong.grouping_expressions.size();
                std::swap(wrong.result_expressions[offset+ordinary_count_size-2],wrong.result_expressions[offset+ordinary_count_size-1]);
                const auto actual = cast<e::aggregate::HashAggregateExec>(global_keys->region());
                const auto reordered = make<e::aggregate::HashAggregateExec>(wrong.required_child_distribution_expressions,
                    wrong.is_streaming,wrong.num_shuffle_partitions,wrong.grouping_expressions,wrong.aggregate_expressions,
                    wrong.aggregate_attributes,wrong.initial_input_buffer_offset,wrong.result_expressions,wrong.child,actual->native_support());
                rejects([&] { make<NativeAggregatePhaseBinding>(*connection,reordered,global_keys->parent(),
                    prepare_native_rdd_output_layout(global_keys->parent())); });
                if (ordinary_count_size >= 3) {
                    const size_t left = ordinary_count_size-2, right = ordinary_count_size-1;
                    check(global_keys->phase_binding()->states()[left]->equals(*global_keys->phase_binding()->states()[right]),
                        "joint reordering fixture must use indistinguishable native COUNT state definitions");
                    for (const auto &owner : std::vector<Borrow<NativeAggregatePlanningRDD>>{global_keys,partial,final}) {
                        auto joint = owner->phase_binding()->request();
                        std::swap(joint.aggregate_expressions[left],joint.aggregate_expressions[right]);
                        std::swap(joint.aggregate_attributes[left],joint.aggregate_attributes[right]);
                        if (owner->phase_binding()->phase() != c::AggregateMode::Final) {
                            const auto prefix = joint.grouping_expressions.size();
                            std::swap(joint.result_expressions[prefix+left],joint.result_expressions[prefix+right]);
                        }
                        const auto current = cast<e::aggregate::HashAggregateExec>(owner->region());
                        const auto swapped = make<e::aggregate::HashAggregateExec>(joint.required_child_distribution_expressions,
                            joint.is_streaming,joint.num_shuffle_partitions,joint.grouping_expressions,joint.aggregate_expressions,
                            joint.aggregate_attributes,joint.initial_input_buffer_offset,joint.result_expressions,joint.child,current->native_support());
                        rejects([&] { make<NativeAggregatePhaseBinding>(*connection,swapped,owner->parent(),
                            prepare_native_rdd_output_layout(owner->parent())); });
                    }
                }
            }
        }
        if (same_distinct_key) check(final->phase_binding()->local_partial_producer() == partial && !shuffle,
            "same-key DISTINCT must retain its actual local Hash Partial producer");
        auto execution = lower_native_rdd_execution(view, {p::PlanId(120),0}, p::SessionId(121));
        const bool local_final = bool(final->phase_binding()->local_partial_producer());
        const size_t expected_stages = local_final ? 2 : 3;
        check(execution.query.validation && validate_plan(execution.query).size() == expected_stages && execution.query.stages.size() == expected_stages,
            "DISTINCT must retain source maps, key dedup reducers and final reducers");
        bool hash = false, gather = false; unsigned hash_exchanges = 0;
        for (const auto &stage : execution.query.stages) for (const auto &exchange : stage.exchanges) {
            hash |= exchange.kind == ExchangeKind::Hash && exchange.buckets == distinct_buckets;
            if (exchange.kind == ExchangeKind::Hash && exchange.buckets == distinct_buckets) ++hash_exchanges;
            gather |= exchange.kind == ExchangeKind::Gather && exchange.buckets == 1;
        }
        check(hash && (grouped ? hash_exchanges == (same_distinct_key?1U:2U) : (local_final ? hash_exchanges == 1 : gather)) && execution.public_schema.fields.size() == (grouped ? ordinary_count_size+2 : ordinary_count_size+1),
            "DISTINCT must retain both actual exchanges and its public result layout");
        Built result{std::move(execution),false,runtime,grouped,false,empty};
        result.zero_domain = zero_domain; result.count_distinct = true; result.same_distinct_key = same_distinct_key; result.distinct_buckets = distinct_buckets; result.mixed_distinct = mixed_distinct; result.local_distinct_final = local_final; return result;
    }
    if (star_only && expanded) {
        const auto input = partial->parent();
        const auto keys = partial->phase_binding()->group_input_ordinals();
        check(native_expand_in_local_lineage(*input) && input->region()->output().size() == groups.size() &&
            keys.size() == groups.size(),
            "Expand COUNTSTAR must retain its row domain and only the grouping inputs");
    }
    if(star_only && !expanded) {
        check(!grouped && partial->parent()->region()->output().empty() &&
            (bool(cast<e::ProjectExec>(partial->parent()->region())) ||
             (zero_domain && partial->parent()->get_num_partitions()==0 && bool(cast<e::LocalTableScanExec>(partial->parent()->region())))),
            "COUNTSTAR did not retain the original ColumnPruning zero-column Project");
        const auto &states=partial->phase_binding()->states();
        check(states.size()==1 && final->phase_binding()->states().size()==1 &&
            states[0]->equals(*final->phase_binding()->states()[0]),"COUNTSTAR changed its native state definition");
    } else if(mixed_false || star_only) {
        const auto &states=partial->phase_binding()->states();
        check(states.size()==1 && final->phase_binding()->states().size()==1 &&
            states[0]->equals(*final->phase_binding()->states()[0]),
            "folded FALSE aggregates must not allocate extra native states");
    } else if(!huge_sum) {
        const auto &states=partial->phase_binding()->states();
        check(states.size()==2 && states[0]->carrier_type().EqualsIncludingCollation(states[1]->carrier_type()) &&
            !states[0]->equals(*states[1]) && states[0]->function_identity()!=states[1]->function_identity(),
            "Count(v) and CountStar were collapsed by their common state carrier");
        check(final->phase_binding()->states()[0]->equals(*states[0]) && final->phase_binding()->states()[1]->equals(*states[1]),
            "Final changed the exact Partial state definitions");
    }
    if (composite) {
        check(partial->phase_binding()->group_input_ordinals().size() == 2 &&
            final->phase_binding()->group_input_ordinals() == std::vector<uint32_t>{0,1} &&
            shuffle->hash_binding() && shuffle->hash_binding()->input_ordinals() == std::vector<uint32_t>{0,1} &&
            final->phase_binding()->request().initial_input_buffer_offset == 2,
            "composite Final lost the complete ordered grouping tuple or state offset");
        const auto compiled = compile_native_keyed_chain_lineage(NativeRDDRegionSelection{final,
            {{final->region()->children()[0],shuffle,shuffle->input_schema()}}});
        const auto &fragment = compiled.computation->fragment();
        // The native group operator combines states. Its projection applies
        // finalize, while the partition scope describes the group operator.
        check(fragment.format_version == 62 && native_task_validation_class(fragment) == 73 &&
            fragment.partitioning.scope == NativePartitionScope::PartialAggregate && fragment.state_codec &&
            fragment.sources.size() == 1 && fragment.sources[0].schema.size() >= 2,
            "composite Final requires its native state and tuple codec");
        const auto &source = fragment.sources[0];
        const std::vector<NativeHashKey> keys{{source.port, source.schema[0].id}, {source.port, source.schema[1].id}};
        check(fragment.partitioning.keys == keys, "composite Final lost its ordered key tuple");
        for (const auto &key : keys) {
            check(std::any_of(fragment.output_lineage.begin(), fragment.output_lineage.end(),
                [&](const auto &lineage) { return lineage.source == key; }),
                "composite Final lost visible lineage for a grouping key");
        }
    }
    const uint32_t reducers=grouped?4:1;
    check(root->get_num_partitions()==int32_t(reducers) && shuffle->get_num_partitions()==int32_t(reducers) &&
        partial->get_num_partitions()==(zero_domain?0:3),"Aggregate changed actual map/reducer domain");
    auto execution=lower_native_rdd_execution(view,{p::PlanId(120),0},p::SessionId(121));
    check(services->compilation_thread==std::this_thread::get_id(),"Aggregate EP compilation escaped its owner");
    if(huge_sum)return {std::move(execution),false,runtime,false,false,false};
    check(execution.query.validation && validate_plan(execution.query).size()==2 && execution.query.stages.size()==2,
        "Aggregate phases or public projection introduced an extra materialization Stage");
    const PlanStage *maps=nullptr,*reduce=nullptr;
    for(const auto &stage:execution.query.stages) {
        if(stage.id==execution.query.result_stage)reduce=&stage;else maps=&stage;
    }
    check(maps && reduce && maps->tasks.size()==size_t(zero_domain?0:3) && reduce->tasks.size()==reducers && maps->exchanges.size()==1 &&
        maps->exchanges[0].kind==(grouped?ExchangeKind::Hash:ExchangeKind::Gather) && maps->exchanges[0].buckets==reducers,
        "Aggregate did not retain three original maps and its selected reducer layout");
    if (composite) check(maps->exchanges[0].hash_fields().size() == 2 &&
        maps->exchanges[0].hash_fields()[0] != maps->exchanges[0].hash_fields()[1],
        "composite Shuffle writer dropped or duplicated a grouping slot");
    check(bool(maps->native_fragment),"actual Partial has no native fragment");
    if (expanded) {
        check(maps->native_fragment->format_version == 26 && native_task_validation_class(*maps->native_fragment) == 93,
            "Expand Partial lost its existing Region/Task contract");
        const auto region = decode_native_region(*maps->native_fragment);
        check(std::count_if(region.nodes.begin(),region.nodes.end(),[](const auto &node) {
            return node.fragment.format_version == 82;
        }) == 1, "Expand map Task lost or duplicated its native generator");
        // Seal the direct Partial path too, including P/F composition. The
        // network execution below releases every planning owner before use.
        e::seal_native_rdd_compute(partial);
        const auto direct = partial->typed_core();
        check(direct && direct->get_num_partitions() == partial->get_num_partitions(),
            "Expand Partial changed its direct execution partition domain");
    }
    check(maps->native_fragment->output_schema==shuffle->input_schema(),"map region envelope changed its sealed output schema");
    // A format26 region is an envelope, not its output computation. The Worker
    // uses this same authoritative port accessor for schema and state metadata.
    const auto partial_output=native_output_fragment(*maps->native_fragment,maps->exchanges[0].port);
    // Legacy format3 carries the state capability implicitly; later phase
    // codecs carry an explicit flag (native task decoder's original contract).
    const bool state_codec=partial_output.format_version==3 || partial_output.state_codec;
    if (!state_codec || partial_output.output_schema!=shuffle->input_schema() ||
            partial_output.partitioning.scope!=NativePartitionScope::PartialAggregate)
        throw std::runtime_error("actual Partial output proof/sealed storage schema was lost: format="+
            std::to_string(partial_output.format_version)+" state="+std::to_string(partial_output.state_codec)+
            " scope="+std::to_string(int(partial_output.partitioning.scope))+" schema_equal="+
            std::to_string(partial_output.output_schema==shuffle->input_schema())+" grouped="+std::to_string(grouped)+
            " empty="+std::to_string(empty));
    for(uint32_t bucket=0;bucket<reducers;++bucket) {
        const auto &task=reduce->tasks[bucket];
        check(task.id==bucket && task.partition_id==bucket && task.inputs.size()==1 && task.input_ports.size()==1 &&
            task.input_ports[0].kind==(grouped?PartitionReadKind::Shuffle:PartitionReadKind::Gather) &&
            task.input_ports[0].exchange==maps->exchanges[0].id,"Final Task lost actual reducer input domain");
        const auto &input=task.inputs[0];
        check(input.producer && input.shuffle && input.producer->stage_id==maps->id && input.producer->partition==bucket &&
            input.shuffle->map_begin==0 && input.shuffle->map_end==uint32_t(zero_domain?0:3) && input.shuffle->bucket_end==bucket+1,
            "Final Task omitted a map or changed original bucket ownership");
    }
    check(execution.public_schema.fields.size()==size_t((composite?2:grouped?1:0)+(mixed_false?3:(star_only?(projected?2:1):(projected?3:2)))),"public Aggregate output ordinals lost");
    if(projected)for(const auto &field:execution.public_schema.fields)check(field.name=="duplicate","public repeated labels replaced by storage names");
    check(bool(reduce->native_fragment),"Aggregate reducer has no native fragment");
    for(const auto &field:reduce->native_fragment->output_schema)
        check(field.type.kind!=StorageTypeId::Uuid,"ordinary COUNT result leaked a private UUID carrier");
    return {std::move(execution),false,runtime,grouped,projected,empty,star_only,mixed_false,zero_domain,expanded};
}
template<class... Args>
Built compile(const TableDefinition &fixed, Args... args) {
    return compile_in_runtime({}, fixed, args...);
}
Built compile_grouping_sets(const TableDefinition &fixed,bool empty,bool descriptor,bool owner_call=false,bool with_grouping=false,unsigned grouping_syntax=0) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto scope=util::ThreadContext::bind_root();result.emplace(compile_grouping_sets(fixed,empty,descriptor,true,with_grouping,grouping_syntax));
        });
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    NativeReadSessionOptions options;options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),
        c::NativeSQLConfLease::acquire(conf),make<sql::ExperimentalMethods>(),
        make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
        make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    if(empty) query.native_blocks[0].filter=comparison_expression("<",test::query_column(query,1,"value"),integer_expression(-1000));
    const auto key=test::query_column(query,1,"key"),value=test::query_column(query,1,"value");
    test::query_outputs(query,{{"key",key},{"value",value}});
    if(descriptor) {
        auto &block=query.native_blocks[0];block.aggregation=true;block.groups={key};block.grouping_sets={{0},{}};
        block.aggregates={{"count",{LogicalTypeId::BigInt},{value}},{"count_star",{LogicalTypeId::BigInt},{}}};
        test::query_outputs(query,{{"key",key},{"nonnull_count",test::aggregate_reference({LogicalTypeId::BigInt},1,false)},
            {"row_count",test::aggregate_reference({LogicalTypeId::BigInt},2,false)}});
        if(with_grouping) {
            BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::Integer},false};
            marker.name="__lemo_native_grouping";marker.children={key};
            test::query_outputs(query,{{"key",key},{"g",std::make_shared<const BoundExpression>(marker)},
                {"nonnull_count",test::aggregate_reference({LogicalTypeId::BigInt},1,false)},
                {"row_count",test::aggregate_reference({LogicalTypeId::BigInt},2,false)}});
        }
    }
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
            ++std::get<0>(capture)->value;return p::fixed_source_domain_partitions(domain);
        }));
    if(descriptor && with_grouping) {
        auto wrong=query;
        auto marker=*wrong.native_blocks[0].projections[1].expression;marker.children={value};
        wrong.native_blocks[0].projections[1].expression=std::make_shared<const BoundExpression>(marker);
        rejects([&] { build_catalyst_query(*connection,wrong,provider); });
        marker.children.assign(32, key);
        wrong.native_blocks[0].projections[1].expression=std::make_shared<const BoundExpression>(marker);
        rejects([&] { build_catalyst_query(*connection,wrong,provider); });
    }
    auto logical=build_catalyst_query(*connection,query,provider);
    if(!descriptor) {
        const auto input=logical->output();
        c::Expression::Ptr sets;
        if(grouping_syntax==1)sets=make<c::Rollup>(c::BaseGroupingSets::Groups{{input[0]}});
        else if(grouping_syntax==2)sets=make<c::Cube>(c::BaseGroupingSets::Groups{{input[0]}});
        else sets=make<c::GroupingSets>(c::BaseGroupingSets::Groups{{input[0]}, {}});
        logical=make<c::Aggregate>(c::LogicalPlan::Expressions{sets},c::Aggregate::AggregateList{input[0],
            make<c::Alias>(make<c::GroupingID>(c::Expression::Children{input[0]}),"gid"),
            make<c::Alias>(bind_native_count(*connection,input[1])->to_aggregate_expression(),"nonnull_count"),
            make<c::Alias>(bind_native_count_star(*connection)->to_aggregate_expression(),"row_count")},logical);
        if(with_grouping) {
            auto results=cast<c::Aggregate>(logical)->aggregate_expressions();
            results.insert(results.begin()+2,make<c::Alias>(make<c::Grouping>(input[0]),"g"));
            logical=make<c::Aggregate>(c::LogicalPlan::Expressions{sets},results,cast<c::Aggregate>(logical)->child());
            const auto wrong=make<c::Aggregate>(c::LogicalPlan::Expressions{sets},c::Aggregate::AggregateList{
                input[0],make<c::Alias>(make<c::Grouping>(input[1]),"wrong"),
                make<c::Alias>(bind_native_count_star(*connection)->to_aggregate_expression(),"rows")},cast<c::Aggregate>(logical)->child());
            rejects([&] { session->execute_plan(wrong); });
        }
        const auto duplicate_totals=make<c::Aggregate>(c::LogicalPlan::Expressions{make<c::GroupingSets>(c::BaseGroupingSets::Groups{{input[0]}, {}, {}})},
            cast<c::Aggregate>(logical)->aggregate_expressions(),cast<c::Aggregate>(logical)->child());
        const auto duplicate_plan=session->execute_plan(duplicate_totals)->analyzed();
        check(duplicate_plan->exists([](const c::LogicalPlan::Ptr &node) {
            if (!cast<c::Union>(node) || node->children().size()!=2) return false;
            const auto live=cast<c::Expand>(node->children()[0]), seed=cast<c::Expand>(node->children()[1]);
            if (!live || !seed || live->projections().size()!=3 || seed->projections().size()!=2) return false;
            const auto rows=seed->projections();
            const auto position=rows[0].size()-2;
            return rows[0].size()==rows[1].size() &&
                !rows[0][position]->fast_equals(*rows[1][position]) &&
                cast<c::Literal>(rows[0].back())->value()==d::Value::BOOLEAN(false) &&
                cast<c::Literal>(rows[1].back())->value()==d::Value::BOOLEAN(false);
        }), "duplicate empty grouping sets lost their independent markers");
        if(input[0]->nullable()) {
            const auto unsafe=input[0]->with_nullability(false);
            const auto malformed=make<c::Aggregate>(c::LogicalPlan::Expressions{
                make<c::GroupingSets>(c::BaseGroupingSets::Groups{{unsafe},{}})},
                c::Aggregate::AggregateList{unsafe,make<c::Alias>(bind_native_count_star(*connection)->to_aggregate_expression(),"rows")},
                cast<c::Aggregate>(logical)->child());
            check(session->execute_plan(malformed)->analyzed()->output()[0]->nullable(),
                "GroupingSets accepted stale non-nullability for its output key");
        }
    }
    const auto original=logical->output();auto qe=session->execute_plan(logical);
    const auto analyzed=qe->analyzed();check(analyzed->output().size()==original.size() && analyzed->output()[0]->nullable(),
        "GroupingSets lost nullable total key or output positions");
    const auto prepared_output = qe->logical()->output();
    for (size_t i = 0; i < original.size(); ++i) {
        check(prepared_output[i]->expr_id() == original[i]->expr_id(),
            "GroupingSets lowering changed a public output ExprId");
        check(analyzed->output()[i]->name() == original[i]->name() &&
            analyzed->output()[i]->metadata() == original[i]->metadata(),
            "GroupingSets changed a public output name or metadata");
    }
    const auto view=qe->to_rdd();auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(native))native=narrow->parent();
    const auto final=cast<NativeAggregatePlanningRDD>(native);
    check(final && final->phase_binding()->phase()==c::AggregateMode::Final && final->get_num_partitions()==4,
        "GroupingSets needs one grouped Final over the full grouping key");
    auto execution=lower_native_rdd_execution(view,{p::PlanId(122),0},p::SessionId(123));
    validate_plan(execution.query);
    if(with_grouping) {
        const auto flag=descriptor?1U:2U;
        check(execution.public_schema.fields.at(flag).data_type == (descriptor?d::LogicalType::INTEGER:d::LogicalType::BIGINT),
            "GROUPING lost its DuckDB result type or explicit PG INTEGER conversion");
    }
    Built result{std::move(execution),false,runtime,true,false,empty};result.expanded=descriptor?6:5;result.grouping=with_grouping;result.grouping_syntax=grouping_syntax;return result;
}
// The production chain is compiled here; SQL is only the independent oracle.
void check_global_grouping_preparation() {
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto runtime = NativePlanningRuntime::create_native_safe();
        d::Connection connection(runtime->database());
        const auto first = make<c::AttributeReference>("first", d::LogicalType::BIGINT);
        const auto second = make<c::AttributeReference>("second", d::LogicalType::BIGINT);
        const auto third = make<c::AttributeReference>("third", d::LogicalType::BIGINT);
        const auto input = make<c::LocalRelation>(c::LogicalPlan::Attributes{first, second, third});
        for (const auto &outputs : {c::Aggregate::AggregateList{}, c::Aggregate::AggregateList{first, second, third}}) {
            const auto original = make<c::Aggregate>(c::Expression::Children{}, outputs, input);
            const auto prepared = prepare_native_aggregate_grouping(connection, original);
            const auto actual = prepared->aggregate_expressions();
            check(prepared->child() == input && prepared->grouping_expressions().empty() &&
                actual.size() == outputs.size() + 1, "pruned global Aggregate must retain its domain and add one native count");
            for (size_t i = 0; i < outputs.size(); ++i)
                check(actual[i] == outputs[i], "global Aggregate preparation changed an existing output identity");
            const auto alias = cast<c::Alias>(actual.back());
            const auto count = alias ? cast<c::AggregateExpression>(alias->child()) : Borrow<c::AggregateExpression>{};
            check(count && native_count_role(*count->aggregate_function()) == NativeCountRole::Star,
                "pruned global Aggregate requires the qualified native COUNT(*) fallback");
        }
        const auto count = make<c::Alias>(bind_native_count_star(connection)->to_aggregate_expression(), "count");
        const auto ordinary = make<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{count}, input);
        check(prepare_native_aggregate_grouping(connection, ordinary) == ordinary,
            "an existing global aggregate function must not receive a second fallback");
        const auto grouped = make<c::Aggregate>(c::Expression::Children{first}, c::Aggregate::AggregateList{first}, input);
        check(prepare_native_aggregate_grouping(connection, grouped) == grouped,
            "a direct BIGINT grouping key must not acquire the global fallback");
    });
    host.collect();
    host.close();
}
void check_grouping_representative_proofs(d::Connection &con) {
    const auto k = make<c::AttributeReference>("k", d::LogicalType::VARCHAR);
    const auto k_input=make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    const auto original=make<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k},k_input);
    const auto prepared=prepare_native_aggregate_grouping(con,original);
    const auto group_alias=make<c::Alias>(prepared->grouping_expressions()[0],"canonical");
    const auto input=make<e::PlanLater>(k_input);
    const auto project=make<e::ProjectExec>(e::ProjectExec::NamedList{k,group_alias},input);
    e::aggregate::AggregateExecRequest request;
    request.child=project;request.grouping_expressions={group_alias->to_attribute()};
    const auto first=lemo::bind_native_first(con,k,false);
    request.aggregate_expressions={make<c::AggregateExpression>(first,c::AggregateMode::Partial,false)};
    check(lemo::native_prepared_group_key(con,group_alias->to_attribute(),project),
        "collated grouping key requires its actual prepared projection");
    check(lemo::native_grouping_representative_first(con,request,0),
        "representative First has its own actual prepared grouping source");
    request.grouping_expressions={k};
    check(!lemo::native_grouping_representative_first(con,request,0),"raw equal-type grouping cannot certify First");
    request.grouping_expressions={group_alias->to_attribute()};
    request.aggregate_expressions={make<c::AggregateExpression>(first,c::AggregateMode::Partial,false,c::Literal::false_literal())};
    check(!lemo::native_grouping_representative_first(con,request,0),"FILTER cannot change the representative domain");
    request.aggregate_expressions={make<c::AggregateExpression>(lemo::bind_native_first(con,k,true),c::AggregateMode::Partial,false)};
    check(!lemo::native_grouping_representative_first(con,request,0),"gid singleton First and grouping representative qualifications are separate");
    const auto impostor=make<c::Alias>(k,"canonical",group_alias->expr_id());
    const auto wrong_project=make<e::ProjectExec>(e::ProjectExec::NamedList{k,impostor},input);
    check(!lemo::native_prepared_group_key(con,impostor->to_attribute(),wrong_project),"reused key identity without the native callable is not preparation");
}
Built compile_distinct_rewrite(const TableDefinition &fixed,unsigned variant,bool grouped,bool empty,bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host; std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto scope=util::ThreadContext::bind_root();
            try {
                result.emplace(compile_distinct_rewrite(fixed,variant,grouped,empty,true));
            } catch (const std::exception &error) {
                throw std::runtime_error("DISTINCT rewrite variant=" + std::to_string(variant) +
                    " grouped=" + std::to_string(grouped) + " empty=" + std::to_string(empty) +
                    ": " + error.what());
            }
        });
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    // This matrix verifies DISTINCT rewrite semantics, not stack symbolization.
    context->set_call_site(util::CallSite{"compile_distinct_rewrite fixture", __FILE__});
    auto services=Services::create(runtime,context);
    auto binding_connection = std::make_unique<d::Connection>(runtime->database());
    if (variant >= 7) {
        // The attachment freezes binding settings on this connection. Set the
        // fixture's database default first so fresh compile connections agree.
        auto result = binding_connection->Query("SET GLOBAL default_collation='nocase'");
        result->Complete();
        if (result->HasError()) result->ThrowError();
    }
    auto connection_owner = NativeReadConnectionAttachment::create(std::move(binding_connection));
    auto connection = connection_owner.get();
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    if (variant >= 7) check_grouping_representative_proofs(*connection);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    NativeReadSessionOptions options;options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),
        c::NativeSQLConfLease::acquire(conf),make<sql::ExperimentalMethods>(),
        make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
        make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    const auto key=test::query_column(query,1,"key"),value=test::query_column(query,1,"value");
    auto &block=query.native_blocks[0];block.aggregation=true;
    if(empty)block.filter=comparison_expression("<",variant>=7?value:key,integer_expression(-1000));
    if(grouped)block.groups={key};
    const auto filter=variant<7 ? comparison_expression(">",key,integer_expression(0)) : Expression{};
    std::vector<BoundProjection> outputs;if(grouped)outputs.push_back({"key",key});std::string oracle;
    const auto add=[&](const char *name,LogicalType type,std::vector<Expression> arguments,bool distinct,Expression predicate,const char *sql) {
        block.aggregates.push_back({name,type,std::move(arguments),distinct,std::move(predicate)});
        auto slot=uint32_t(block.aggregates.size());
        outputs.push_back({"result_"+std::to_string(slot),test::aggregate_reference(type,slot,std::string(name)!="count" && std::string(name)!="count_star")});
        if(!oracle.empty())oracle+=",";oracle+=sql;
    };
    if(variant>=7) {
        if (variant==8) add("count",{LogicalTypeId::BigInt},{value},true,{},"count(DISTINCT value)");
        else add("count_star",{LogicalTypeId::BigInt},{},false,{},"count(*)");
    } else if(variant==0) {
        add("count",{LogicalTypeId::BigInt},{value},true,filter,"count(DISTINCT value) FILTER (WHERE key>0)");
    } else if(variant==1) {
        add("count",{LogicalTypeId::BigInt},{key,value},true,filter,
            "count(DISTINCT (key,value)) FILTER (WHERE key>0 AND key IS NOT NULL AND value IS NOT NULL)");
        add("count",{LogicalTypeId::BigInt},{value},true,filter,"count(DISTINCT value) FILTER (WHERE key>0)");
        add("sum",{LogicalTypeId::Decimal,38,0},{value},false,filter,"sum(value) FILTER (WHERE key>0)");
    } else if(variant==2) {
        const auto decimal=value;
        add("count",{LogicalTypeId::BigInt},{decimal},true,{},"count(DISTINCT value)");
        add("sum",{LogicalTypeId::Decimal,38,0},{decimal},true,{},"sum(DISTINCT value)");
    } else if(variant==3) {
        add("count",{LogicalTypeId::BigInt},{integer_expression(1)},true,{},"count(DISTINCT 1)");
    } else if(variant==4) {
        auto nil=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Null,{LogicalTypeId::Boolean},true});
        add("count",{LogicalTypeId::BigInt},{value},true,nil,"count(DISTINCT value) FILTER (WHERE NULL::BOOLEAN)");
    } else {
        if(variant==6) {
            add("count",{LogicalTypeId::BigInt},{value},true,{},"count(DISTINCT value)");
            add("count",{LogicalTypeId::BigInt},{key},true,{},"count(DISTINCT key)");
        }
        auto never=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false});
        add("count_star",{LogicalTypeId::BigInt},{},false,never,"count(*) FILTER (WHERE false)");
    }
    if(variant<4) add("max",{LogicalTypeId::BigInt},{key},false,{},"max(key)");
    if(variant<4) add("count_star",{LogicalTypeId::BigInt},{},false,filter,"count(*) FILTER (WHERE key>0)");
    test::query_outputs(query,outputs);
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {return p::fixed_source_domain_partitions(domain);}));
    if(variant==0 && !empty && !grouped) {
        const auto raw=build_catalyst_query(*connection,test::scan_query_fixture("orders",fixed),provider);
        const auto arbitrary=make<c::Aggregate>(c::LogicalPlan::Expressions{},c::Aggregate::AggregateList{
            make<c::Alias>(bind_native_first(*connection,raw->output()[1],true)->to_aggregate_expression(),"arbitrary")},raw);
        validate_native_analyzer_read_plan(*connection,arbitrary);
        validate_native_optimizer_read_plan(*connection,arbitrary,c::OptimizerReadPhase::Before);
        check(bool(session->execute_plan(arbitrary)->to_rdd()), "ordinary bound First failed physical admission");
        const auto with_text=make<c::Project>(c::Project::ProjectList{raw->output()[0],raw->output()[1],
            make<c::Alias>(make<c::Literal>(d::Value("not_an_integer")),"text")},raw);
        const auto fields=with_text->output();
        CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(fields));
        const auto throwing=compiler.bind_cast(make<c::Cast>(fields[2],d::LogicalType::INTEGER));
        check(compiler.compile(throwing)->CanThrow(),"intrinsic mask rejection fixture must contain an observable native cast");
        const auto mask_plan=[&](c::Expression::Children args,std::optional<c::Expression::Ptr> predicate) {
            return make<c::Aggregate>(c::LogicalPlan::Expressions{},c::Aggregate::AggregateList{
                make<c::Alias>(bind_native_catalyst_aggregate(*connection,"count",std::move(args))->to_aggregate_expression(false,std::move(predicate)),"masked")},with_text);
        };
        const auto accepted=mask_plan({fields[0],fields[1]},{});
        validate_native_analyzer_read_plan(*connection,accepted);
        validate_native_optimizer_read_plan(*connection,accepted,c::OptimizerReadPhase::Before);
        const auto unsafe_argument=mask_plan({fields[0],throwing},{});
        rejects([&] {validate_native_analyzer_read_plan(*connection,unsafe_argument);});
        rejects([&] {validate_native_optimizer_read_plan(*connection,unsafe_argument,c::OptimizerReadPhase::Before);});
        const auto condition=compiler.bind_equality(make<c::EqualTo>(throwing,make<c::Literal>(d::Value::INTEGER(0))));
        const auto unsafe_filter=mask_plan({fields[0],fields[1]},condition);
        rejects([&] {validate_native_analyzer_read_plan(*connection,unsafe_filter);});
        rejects([&] {validate_native_optimizer_read_plan(*connection,unsafe_filter,c::OptimizerReadPhase::Before);});
    }
    auto logical=build_catalyst_query(*connection,query,provider);auto qe=session->execute_plan(logical);size_t expansions=0;
    qe->optimized_plan()->foreach_up([&](const c::LogicalPlan::Ptr &node){if(cast<c::Expand>(node))++expansions;});
    if(!empty && (variant!=3 || !grouped))check((expansions!=0)==(variant!=2 && variant!=5 && variant<7),"default DISTINCT rewrite changed its source trigger/no-op condition");
    const auto view = [&] {
        if (variant < 7) return qe->to_rdd();
        const auto prepared = qe->executed_plan();
        try { return qe->to_rdd(); }
        catch (const std::exception &error) {
            throw std::runtime_error(std::string(error.what()) + "\nexecuted plan:\n" + prepared->tree_string());
        }
    }();
    if(variant==0 && !empty) {
        auto root=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
        while(const auto narrow=cast<NativeNarrowPlanningRDD>(root))root=narrow->parent();
        const auto final=cast<NativeAggregatePlanningRDD>(root);
        const auto shuffle=final?cast<NativeShuffledPlanningRDD>(final->parent()):Borrow<NativeShuffledPlanningRDD>{};
        const auto partial=shuffle?cast<NativeAggregatePlanningRDD>(shuffle->parent()):Borrow<NativeAggregatePlanningRDD>{};
        check(partial && partial->phase_binding()->multi_distinct_count_upper(),"regular First lacks its actual singleton certificate");
        const auto verify_loses_singleton = [&](e::aggregate::AggregateExecRequest request) {
            const auto support=qualify_native_hash_aggregate(*connection,request);
            const auto node=make<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,
                request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,
                request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child,support);
            Borrow<NativeAggregatePhaseBinding> candidate;
            try {
                candidate=make<NativeAggregatePhaseBinding>(*connection,node,partial->parent(),
                    prepare_native_rdd_output_layout(partial->parent()));
            } catch (const std::invalid_argument &) { return; }
            check(candidate && !candidate->multi_distinct_count_upper(),
                "mutated gid filter or grouping cannot retain the original singleton certificate");
        };
        auto wrong_filter=partial->phase_binding()->request();
        for(auto &call:wrong_filter.aggregate_expressions) {
            const auto function=cast<c::NativeAggregateFunction>(call->aggregate_function());
            check(bool(function),"regular aggregate fixture requires its actual native definition");
            if(!function->order_dependent())continue;
            const auto equal=cast<c::EqualTo>(*call->filter());
            check(bool(equal),"regular First FILTER must retain its native gid equality");
            const auto gid=cast<c::AttributeReference>(equal->left())?equal->left():equal->right();
            auto changed=CatalystExpressionCompiler(*connection,c::AttributeSeq(partial->parent()->region()->output())).bind_equality(
                make<c::EqualTo>(gid,make<c::Literal>(d::Value::INTEGER(1))));
            call=make<c::AggregateExpression>(call->aggregate_function(),call->mode(),false,changed,call->result_id());
        }
        verify_loses_singleton(std::move(wrong_filter));
        if(grouped) {
            auto dropped=partial->phase_binding()->request();const auto width=dropped.grouping_expressions.size();
            dropped.grouping_expressions.clear();dropped.result_expressions.erase(dropped.result_expressions.begin(),dropped.result_expressions.begin()+width);
            verify_loses_singleton(std::move(dropped));
        }
    }
    if (variant==8 && !empty) {
        auto root=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
        while (const auto narrow=cast<NativeNarrowPlanningRDD>(root)) root=narrow->parent();
        const auto final=cast<NativeAggregatePlanningRDD>(root);
        const auto shuffle=final?cast<NativeShuffledPlanningRDD>(final->parent()):Borrow<NativeShuffledPlanningRDD>{};
        const auto partial=shuffle?cast<NativeAggregatePlanningRDD>(shuffle->parent()):Borrow<NativeAggregatePlanningRDD>{};
        check(partial && partial->phase_binding()->distinct_role()==NativeCountDistinctRole::PartialCount,
            "collated grouping plus integer DISTINCT lost its actual mixed phase");
        const auto request=partial->phase_binding()->request();bool found=false;
        for (size_t i=0;i<request.aggregate_expressions.size();++i)
            if (native_first_ignore_nulls(*connection,*request.aggregate_expressions[i]->aggregate_function())==std::optional<bool>(false)) {
                found=true;
                check(request.aggregate_expressions[i]->mode()==c::AggregateMode::PartialMerge &&
                    partial->phase_binding()->grouping_representatives()[i]<request.grouping_expressions.size() &&
                    final->phase_binding()->grouping_representatives()[i]<final->phase_binding()->request().grouping_expressions.size(),
                    "representative proof was not inherited through complete DISTINCT state producers");
            }
        check(found,"four-phase grouping did not retain its original-value representative");
    }
    if (variant==7 && !empty) {
        auto root=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
        while (const auto narrow=cast<NativeNarrowPlanningRDD>(root)) root=narrow->parent();
        const auto final=cast<NativeAggregatePlanningRDD>(root);
        const auto shuffle=final?cast<NativeShuffledPlanningRDD>(final->parent()):Borrow<NativeShuffledPlanningRDD>{};
        const auto partial=shuffle?cast<NativeAggregatePlanningRDD>(shuffle->parent()):Borrow<NativeAggregatePlanningRDD>{};
        check(partial && !partial->phase_binding()->multi_distinct_count_upper(),
            "group representative must not acquire a gid singleton certificate");
        const auto original=partial->phase_binding()->request();
        size_t representative=original.aggregate_expressions.size();
        for (size_t i=0;i<original.aggregate_expressions.size();++i)
            if (native_grouping_representative_first(*connection,original,i)) representative=i;
        check(representative<original.aggregate_expressions.size(),"actual Partial lost its grouping representative proof");
        auto changed=original;
        const auto call=changed.aggregate_expressions[representative];
        changed.aggregate_expressions[representative]=make<c::AggregateExpression>(call->aggregate_function(),
            call->mode(),false,c::Literal::false_literal(),call->result_id());
        const auto support=qualify_native_hash_aggregate(*connection,changed);
        const auto node=make<e::aggregate::HashAggregateExec>(changed.required_child_distribution_expressions,
            changed.is_streaming,changed.num_shuffle_partitions,changed.grouping_expressions,changed.aggregate_expressions,
            changed.aggregate_attributes,changed.initial_input_buffer_offset,changed.result_expressions,changed.child,support);
        const auto filtered=make<NativeAggregatePhaseBinding>(*connection,node,partial->parent(),
            prepare_native_rdd_output_layout(partial->parent()));
        check(filtered->grouping_representatives().at(representative)>=changed.grouping_expressions.size(),
            "filtered First must not receive the actual Partial grouping representative certificate");
    }
    auto execution=lower_native_rdd_execution(view,{p::PlanId(212),0},p::SessionId(213));validate_plan(execution.query);
    const auto stages=variant==7 || variant==5 || (variant==3 && grouped) ? 2U : 3U;
    check(execution.query.stages.size()==stages,"DISTINCT state/deduplication path changed its required Exchange stages");
    Built result{std::move(execution),false,runtime,grouped,false,empty};result.rewrite_oracle=std::move(oracle);result.rewrite_stages=stages;result.collated_groups=variant>=7;return result;
}
std::string oracle_sql(const std::string &source,bool grouped,bool projected,bool empty,bool star_only,bool mixed_false=false,bool composite=false) {
    std::string sql="SELECT ";if(grouped)sql+=composite?"key,grouping_id,":"key,";
    sql+=mixed_false?"count(value) FILTER (WHERE FALSE),max(value) FILTER (WHERE FALSE),count(*)":(star_only?"count(*)":"count(value),count(*)");if(projected)sql+=star_only?",count(*)":",count(value)";
    sql+=" FROM "+source;if(empty)sql+=" WHERE value < -1000";
    if(grouped)sql+=composite?" GROUP BY key,grouping_id":" GROUP BY key";return sql;
}
void run(const Directory &directory, const std::string &group,test::SharedWorkerFixture *shared=nullptr,
        bool prepare_only=false,DuckDBExecutor *input_oracle=nullptr) {
    std::string case_group = "basic";
    if (group == case_group) check_global_grouping_preparation();
    std::unique_ptr<DuckDBExecutor> owned_oracle;
    if(!shared && !input_oracle)owned_oracle=std::make_unique<DuckDBExecutor>((directory.path/"oracle").string());
    auto &oracle=shared?shared->oracle():input_oracle?*input_oracle:*owned_oracle;
    const auto data=shared?shared->inputs:directory.path;
    const auto a=data/"a.parquet",b=data/"b.parquet";
    if(!shared)oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(1,NULL),(2,NULL),(2,NULL))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,20::BIGINT),(1,10),(1,20),(NULL,NULL),(2,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    // Three grouping values (including NULL) and four actual reducers force at
    // least one empty reducer; their row counts below are checked independently.
    check(oracle.query("SELECT key FROM "+source+" GROUP BY key").rows==3,"fixture grouping bag changed");
    // Keep original case indices stable for the oracle and replay list.
    // Only the selected group owns a compiled artifact at its indices.
    std::vector<std::optional<Built>> plans;
    const auto add_case = [&](auto build) {
        plans.emplace_back();
        if (group == case_group) plans.back().emplace(build());
    };
    for(bool grouped:{false,true})for(bool projected:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile(fixed,grouped,projected,empty); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(),
            "EP retained compilation Session/runtime/source callback owners");
    }
    for(bool projected:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile(fixed,false,projected,empty,false,true); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(),
            "COUNTSTAR EP retained its planning owners");
    }
    for(bool grouped:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile(fixed,grouped,false,empty,false,false,true); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(),
            "mixed FALSE EP retained planning owners");
    }
    const size_t mixed_begin=plans.size()-4;
    for (unsigned expanded : {1U,2U}) for (bool grouped : {false,true}) for (bool empty : {false,true}) {
        add_case([&] { return compile(fixed,grouped,true,empty,false,false,false,false,false,expanded); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "Expand COUNT retained planning owners");
    }
    add_case([&] { return compile(fixed,false,false,false,false,true,false,false,false,1); });
    add_case([&] { return compile(fixed,false,false,true,false,true,false,false,false,1); });
    if (group == case_group) rejects([&] { (void)compile(fixed,true,false,false,true,false,false,false,false,1); });
    const size_t composite_begin = plans.size();
    for(unsigned expanded : {3U,4U}) for(bool projected : {false,true}) for(bool empty : {false,true}) {
        add_case([&] { return compile(fixed,true,projected,empty,false,false,false,false,false,expanded); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "composite Expand COUNT retained planning owners");
    }
    add_case([&] { return compile(fixed,true,false,false,false,true,false,false,false,3); });


    for(bool grouped:{false,true})add_case([&] { return compile(fixed,grouped,false,true,false,false,false,false,true); });
    add_case([&] { return compile(fixed,false,false,true,false,true,false,false,true); });
    if (group == case_group) {
        bool sum_rejected=false;
        try {(void)compile(fixed,false,false,false,true);}
        catch(const std::exception &error) {
            const std::string text=error.what();
            sum_rejected=text.find("native aggregate public result needs")!=std::string::npos;
            if(!sum_rejected)throw;
        }
        check(sum_rejected,"unsupported native HUGEINT SUM was not explicitly rejected before Worker publication");
    }
    case_group = "grouping_sets";
    const size_t grouping_sets_begin=plans.size();
    for(bool descriptor:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile_grouping_sets(fixed,empty,descriptor); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "GroupingSets retained planning owners");
    }
    const size_t grouping_flag_begin=plans.size();
    for(bool descriptor:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile_grouping_sets(fixed,empty,descriptor,false,true); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "GROUPING flag retained planning owners");
    }
    const size_t rollup_cube_begin=plans.size();
    for(unsigned syntax:{1U,2U})for(bool flag:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile_grouping_sets(fixed,empty,false,false,flag,syntax); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "ROLLUP/CUBE retained planning owners");
    }
    case_group = "distinct";
    const size_t distinct_begin = plans.size();
    for (bool empty : {false,true}) {
        add_case([&] { return compile(fixed,false,false,empty,false,false,false,false,false,0,true); });
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(), "DISTINCT retained planning/runtime owners");
    }
    const auto a32 = data/"a32.parquet", b32 = data/"b32.parquet";
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value FROM read_parquet("+sql_string(a.string())+")) TO "+sql_string(a32.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value FROM read_parquet("+sql_string(b.string())+")) TO "+sql_string(b32.string())+" (FORMAT PARQUET)");
    const auto fixed32 = discover_parquet_table({a32,b32,a32});
    add_case([&] { return compile(fixed32,false,false,false,false,false,false,false,false,0,true); });
    add_case([&] { return compile(fixed,false,false,true,false,false,false,false,true,0,true); });
    const auto nulls = data/"nulls.parquet";
    if(!shared)oracle.query("COPY (SELECT key,NULL::BIGINT AS value FROM read_parquet("+sql_string(a.string())+")) TO "+sql_string(nulls.string())+" (FORMAT PARQUET)");
    const auto fixed_nulls = discover_parquet_table({nulls,nulls,nulls});
    add_case([&] { return compile(fixed_nulls,false,false,false,false,false,false,false,false,0,true); });
    if (auto &plan = plans.back()) plan->all_null = true;
    for (bool empty : {false,true})
        add_case([&] { return compile(fixed,true,false,empty,false,false,false,false,false,0,true); });
    add_case([&] { return compile(fixed32,true,false,false,false,false,false,false,false,0,true); });
    add_case([&] { return compile(fixed_nulls,true,false,false,false,false,false,false,false,0,true); });
    if (auto &plan = plans.back()) plan->all_null = true;
    for (bool empty : {false,true})
        add_case([&] { return compile(fixed,true,false,empty,false,false,false,false,false,0,true,true); });
    add_case([&] { return compile(fixed32,true,false,false,false,false,false,false,false,0,true,true); });
    add_case([&] { return compile(fixed,true,false,false,false,false,false,false,false,0,true,true,1); });
    struct PendingCase {
        std::function<Built(const std::shared_ptr<NativePlanningRuntime> &)> build;
        bool selected = false;
        bool all_null = false;
    };
    std::vector<PendingCase> pending_cases;
    const auto queue_case = [&](auto... args) {
        pending_cases.push_back({[arguments = std::make_tuple(std::move(args)...)](const auto &runtime) {
            return std::apply([&](const auto &...values) { return compile_in_runtime(runtime, values...); }, arguments);
        }, group == case_group});
    };
    const size_t mixed_distinct_begin = plans.size() + pending_cases.size();
    for (unsigned ordinary : {1U,2U}) for (bool empty : {false,true})
        queue_case(fixed,true,false,empty,false,false,false,false,false,0,true,false,4,ordinary);
    queue_case(fixed32,true,false,false,false,false,false,false,false,0,true,false,4,1);
    queue_case(fixed,true,false,false,false,false,false,false,false,0,true,true,4,1);
    queue_case(fixed,true,false,false,false,false,false,false,false,0,true,true,1,2);
    queue_case(fixed_nulls,true,false,false,false,false,false,false,false,0,true,false,4,2);
    pending_cases.back().all_null = true;
    const size_t global_mixed_begin = plans.size() + pending_cases.size();
    for (unsigned ordinary : {1U,2U}) for (bool empty : {false,true})
        queue_case(fixed,false,false,empty,false,false,false,false,false,0,true,false,4,ordinary);
    queue_case(fixed32,false,false,false,false,false,false,false,false,0,true,false,4,2);
    queue_case(fixed,false,false,true,false,false,false,false,true,0,true,false,4,1);
    queue_case(fixed,false,false,true,false,false,false,false,true,0,true,false,4,2);
    queue_case(fixed_nulls,false,false,false,false,false,false,false,false,0,true,false,4,2);
    pending_cases.back().all_null = true;
    queue_case(fixed,false,false,false,false,false,false,false,false,0,true,false,1,1);
    for (bool string_key : {false,true}) {
        const auto left = data/(string_key?"varchar-a.parquet":"double-a.parquet");
        const auto right = data/(string_key?"varchar-b.parquet":"double-b.parquet");
        const std::string projection = string_key ? "key::VARCHAR AS key,value" : "key,value::DOUBLE AS value";
        if(!shared)oracle.query("COPY (SELECT "+projection+" FROM read_parquet("+sql_string(a.string())+")) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
        if(!shared)oracle.query("COPY (SELECT "+projection+" FROM read_parquet("+sql_string(b.string())+")) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
        queue_case(discover_parquet_table({left,right,left}),true,false,false);
    }
    const size_t multi_count_begin = plans.size() + pending_cases.size();
    for (unsigned ordinary : {3U,4U}) for (bool grouped : {false,true}) for (bool empty : {false,true})
        queue_case(fixed,grouped,false,empty,false,false,false,false,false,0,true,false,4,ordinary);
    queue_case(fixed32,true,false,false,false,false,false,false,false,0,true,false,4,3);
    queue_case(fixed,true,false,false,false,false,false,false,false,0,true,true,4,4);
    queue_case(fixed,false,false,true,false,false,false,false,true,0,true,false,4,3);
    queue_case(fixed,false,false,false,false,false,false,false,false,0,true,false,1,4);
    queue_case(fixed_nulls,false,false,false,false,false,false,false,false,0,true,false,4,3);
    pending_cases.back().all_null = true;
    queue_case(fixed_nulls,true,false,false,false,false,false,false,false,0,true,false,4,4);
    pending_cases.back().all_null = true;
    const auto two_a = data/"two-a.parquet", two_b = data/"two-b.parquet";
    if(!shared)oracle.query("COPY (SELECT key,value,1::BIGINT AS group_key FROM read_parquet("+sql_string(a.string())+") UNION ALL SELECT 1::BIGINT,1::BIGINT,NULL::BIGINT) TO "+sql_string(two_a.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT key,value,1::BIGINT AS group_key FROM read_parquet("+sql_string(b.string())+") UNION ALL SELECT * FROM (VALUES (2::BIGINT,30::BIGINT,2::BIGINT),(NULL,1,NULL),(1,2,NULL)) t(key,value,group_key)) TO "+sql_string(two_b.string())+" (FORMAT PARQUET)");
    const auto fixed_two = discover_parquet_table({two_a,two_b,two_a});
    const auto two_source = "read_parquet(["+sql_string(two_a.string())+","+sql_string(two_b.string())+","+sql_string(two_a.string())+"])";
    case_group = "distinct_pairs";
    const size_t two_begin = plans.size() + pending_cases.size();
    for (bool empty : {false,true})
        queue_case(fixed_two,false,false,empty,false,false,false,false,false,0,true,false,4,0,true);
    queue_case(fixed_two,false,false,true,false,false,false,false,true,0,true,false,4,0,true);
    queue_case(fixed_two,false,false,false,false,false,false,false,false,0,true,false,1,0,true);
    queue_case(fixed32,false,false,false,false,false,false,false,false,0,true,false,4,0,true);
    queue_case(fixed_nulls,false,false,false,false,false,false,false,false,0,true,false,4,0,true);
    pending_cases.back().all_null = true;
    const size_t grouped_two_begin = plans.size() + pending_cases.size();
    for (bool empty : {false,true})
        queue_case(fixed_two,true,false,empty,false,false,false,false,false,0,true,false,4,0,true);
    queue_case(fixed_two,true,false,true,false,false,false,false,true,0,true,false,4,0,true);
    queue_case(fixed_two,true,false,false,false,false,false,false,false,0,true,false,1,0,true);
    const auto grouped_two32 = data/"grouped-two32.parquet";
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value,group_key::INTEGER AS group_key FROM " +
        two_source + ") TO "+sql_string(grouped_two32.string())+" (FORMAT PARQUET)");
    const auto fixed_grouped_two32 = discover_parquet_table({grouped_two32});
    queue_case(fixed_grouped_two32,true,false,false,false,false,false,false,false,0,true,false,4,0,true);
    const auto grouped_two_nulls = data/"grouped-two-nulls.parquet";
    if(!shared)oracle.query("COPY (SELECT key,NULL::BIGINT AS value,group_key FROM " + two_source +
        ") TO "+sql_string(grouped_two_nulls.string())+" (FORMAT PARQUET)");
    const auto fixed_grouped_two_nulls = discover_parquet_table({grouped_two_nulls});
    queue_case(fixed_grouped_two_nulls,true,false,false,false,false,false,false,false,0,true,false,4,0,true);
    const size_t mixed_two_begin = plans.size() + pending_cases.size();
    for (bool empty : {false,true})
        queue_case(fixed_two,false,false,empty,false,false,false,false,false,0,true,false,4,1,true);
    queue_case(fixed_two,false,false,true,false,false,false,false,true,0,true,false,4,1,true);
    queue_case(fixed_two,false,false,false,false,false,false,false,false,0,true,false,1,1,true);
    queue_case(fixed32,false,false,false,false,false,false,false,false,0,true,false,4,1,true);
    queue_case(fixed_nulls,false,false,false,false,false,false,false,false,0,true,false,4,1,true);
    pending_cases.back().all_null = true;
    const size_t grouped_mixed_two_begin = plans.size() + pending_cases.size();
    for (bool empty : {false,true})
        queue_case(fixed_two,true,false,empty,false,false,false,false,false,0,true,false,4,1,true);
    queue_case(fixed_two,true,false,true,false,false,false,false,true,0,true,false,4,1,true);
    queue_case(fixed_two,true,false,false,false,false,false,false,false,0,true,false,1,1,true);
    queue_case(fixed_grouped_two32,true,false,false,false,false,false,false,false,0,true,false,4,1,true);
    queue_case(fixed_grouped_two_nulls,true,false,false,false,false,false,false,false,0,true,false,4,1,true);
    const auto column_a = data/"column-a.parquet", column_b = data/"column-b.parquet";
    for (const auto &files : std::vector<std::pair<fs::path,fs::path>>{{two_a,column_a},{two_b,column_b}})
        if(!shared)oracle.query("COPY (SELECT *, CASE WHEN group_key=2 OR key IS NULL OR value IS NULL THEN NULL::BIGINT ELSE value END AS regular_value FROM read_parquet("+
            sql_string(files.first.string())+")) TO "+sql_string(files.second.string())+" (FORMAT PARQUET)");
    const auto fixed_column = discover_parquet_table({column_a,column_b,column_a});
    const auto column_source = "read_parquet(["+sql_string(column_a.string())+","+sql_string(column_b.string())+","+sql_string(column_a.string())+"])";
    const auto column32 = data/"column32.parquet", column_nulls = data/"column-nulls.parquet";
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value,group_key::INTEGER AS group_key,regular_value::INTEGER AS regular_value FROM "+
        column_source+") TO "+sql_string(column32.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT key,value,group_key,NULL::BIGINT AS regular_value FROM "+column_source+
        ") TO "+sql_string(column_nulls.string())+" (FORMAT PARQUET)");
    const auto fixed_column32 = discover_parquet_table({column32}), fixed_column_nulls = discover_parquet_table({column_nulls});
    case_group = "distinct_mixed_counts";
    const size_t column_two_begin = plans.size() + pending_cases.size();
    for (bool grouped : {false,true}) {
        for (bool empty : {false,true})
            queue_case(fixed_column,grouped,false,empty,false,false,false,false,false,0,true,false,4,2,true);
        queue_case(fixed_column,grouped,false,true,false,false,false,false,true,0,true,false,4,2,true);
        queue_case(fixed_column,grouped,false,false,false,false,false,false,false,0,true,false,1,2,true);
        queue_case(fixed_column32,grouped,false,false,false,false,false,false,false,0,true,false,4,2,true);
        queue_case(fixed_column_nulls,grouped,false,false,false,false,false,false,false,0,true,false,4,2,true);
    }
    const size_t multi_two_begin = plans.size() + pending_cases.size();
    for (bool grouped : {false,true}) for (unsigned ordinary : {3U,4U,5U}) {
        for (bool empty : {false,true})
            queue_case(fixed_column,grouped,false,empty,false,false,false,false,false,0,true,false,4,ordinary,true);
        queue_case(fixed_column,grouped,false,true,false,false,false,false,true,0,true,false,4,ordinary,true);
        queue_case(fixed_column,grouped,false,false,false,false,false,false,false,0,true,false,1,ordinary,true);
        queue_case(fixed_column32,grouped,false,false,false,false,false,false,false,0,true,false,4,ordinary,true);
        queue_case(fixed_column_nulls,grouped,false,false,false,false,false,false,false,0,true,false,4,ordinary,true);
    }
    const auto arity_a = data/"arity-a.parquet", arity_b = data/"arity-b.parquet";
    for (const auto &files : std::vector<std::pair<fs::path,fs::path>>{{column_a,arity_a},{column_b,arity_b}})
        if(!shared)oracle.query("COPY (SELECT *, CASE WHEN key IS NULL OR value IS NULL THEN NULL::BIGINT ELSE value%3 END AS extra_value FROM read_parquet("+
            sql_string(files.first.string())+")) TO "+sql_string(files.second.string())+" (FORMAT PARQUET)");
    const auto fixed_arity = discover_parquet_table({arity_a,arity_b,arity_a});
    const auto arity_source = "read_parquet(["+sql_string(arity_a.string())+","+sql_string(arity_b.string())+","+sql_string(arity_a.string())+"])";
    const auto arity32 = data/"arity32.parquet", arity_nulls = data/"arity-nulls.parquet";
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value,group_key::INTEGER AS group_key,regular_value::INTEGER AS regular_value,extra_value::INTEGER AS extra_value FROM "+
        arity_source+") TO "+sql_string(arity32.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT key,value,group_key,NULL::BIGINT AS regular_value,extra_value FROM "+arity_source+
        ") TO "+sql_string(arity_nulls.string())+" (FORMAT PARQUET)");
    const auto fixed_arity32 = discover_parquet_table({arity32}), fixed_arity_nulls = discover_parquet_table({arity_nulls});
    case_group = "distinct_arity";
    const size_t multiple_distinct_begin = plans.size() + pending_cases.size();
    for (unsigned arity : {3U,4U}) for (bool grouped : {false,true}) for (unsigned ordinary : {0U,5U}) {
        for (bool empty : {false,true})
            queue_case(fixed_arity,grouped,false,empty,false,false,false,false,false,0,true,false,4,ordinary,true,arity);
        queue_case(fixed_arity,grouped,false,true,false,false,false,false,true,0,true,false,4,ordinary,true,arity);
        queue_case(fixed_arity,grouped,false,false,false,false,false,false,false,0,true,false,1,ordinary,true,arity);
        queue_case(fixed_arity32,grouped,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,arity);
        queue_case(fixed_arity_nulls,grouped,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,arity);
    }
    const size_t multiple_distinct_supplement = plans.size() + pending_cases.size();
    for (unsigned arity : {3U,4U}) for (bool grouped : {false,true}) for (unsigned ordinary : {1U,2U})
        queue_case(fixed_arity,grouped,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,arity);
    const auto groups_a = data/"groups-a.parquet", groups_b = data/"groups-b.parquet";
    for (const auto &files : std::vector<std::pair<fs::path,fs::path>>{{arity_a,groups_a},{arity_b,groups_b}})
        if(!shared)oracle.query("COPY (SELECT *, CASE WHEN value IS NULL THEN NULL::BIGINT ELSE key%2 END AS group_key2, "
            "CASE WHEN value=1 THEN NULL::BIGINT ELSE value%2 END AS group_key3 FROM read_parquet("+
            sql_string(files.first.string())+")) TO "+sql_string(files.second.string())+" (FORMAT PARQUET)");
    const auto fixed_groups = discover_parquet_table({groups_a,groups_b,groups_a});
    const auto groups_source = "read_parquet(["+sql_string(groups_a.string())+","+sql_string(groups_b.string())+","+sql_string(groups_a.string())+"])";
    const auto groups32 = data/"groups32.parquet", groups_nulls = data/"groups-nulls.parquet";
    if(!shared)oracle.query("COPY (SELECT key::INTEGER AS key,value::INTEGER AS value,group_key::INTEGER AS group_key,group_key2::INTEGER AS group_key2,group_key3::INTEGER AS group_key3,"
        "regular_value::INTEGER AS regular_value,extra_value::INTEGER AS extra_value FROM "+groups_source+") TO "+sql_string(groups32.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT key,value,group_key,group_key2,group_key3,NULL::BIGINT AS regular_value,extra_value FROM "+groups_source+
        ") TO "+sql_string(groups_nulls.string())+" (FORMAT PARQUET)");
    const auto fixed_groups32 = discover_parquet_table({groups32}), fixed_groups_nulls = discover_parquet_table({groups_nulls});
    const size_t multiple_groups_begin = plans.size() + pending_cases.size();
    for (unsigned group_count : {2U,3U}) for (unsigned arity : {2U,3U,4U}) for (unsigned ordinary : {0U,5U}) {
        case_group = group_count == 2 ? "distinct_two_group_keys" : "distinct_three_group_keys";
        for (bool empty : {false,true})
            queue_case(fixed_groups,true,false,empty,false,false,false,false,false,0,true,false,4,ordinary,true,arity,group_count);
        queue_case(fixed_groups,true,false,true,false,false,false,false,true,0,true,false,4,ordinary,true,arity,group_count);
        queue_case(fixed_groups,true,false,false,false,false,false,false,false,0,true,false,1,ordinary,true,arity,group_count);
        queue_case(fixed_groups32,true,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,arity,group_count);
        queue_case(fixed_groups_nulls,true,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,arity,group_count);
    }
    const size_t multiple_groups_supplement = plans.size() + pending_cases.size();
    for (unsigned group_count : {2U,3U}) for (unsigned ordinary : {1U,2U}) {
        case_group = group_count == 2 ? "distinct_two_group_keys" : "distinct_three_group_keys";
        queue_case(fixed_groups,true,false,false,false,false,false,false,false,0,true,false,4,ordinary,true,3,group_count);
    }
    // Wide cases are isolated planning queries. Use the fixture's four
    // reserved slots and preserve original case order for Worker replays.
    const auto queued_begin = plans.size();
    std::vector<std::optional<Built>> compiled_cases(pending_cases.size());
    const auto build_lane = [&](size_t lane) {
        auto runtime = NativePlanningRuntime::create_native_safe();
        for (size_t index = lane; index < pending_cases.size(); index += 4) {
            const auto &item = pending_cases[index];
            if (!item.selected) continue;
            auto &compiled = compiled_cases[index].emplace(item.build(runtime));
            compiled.all_null |= item.all_null;
        }
    };
    if (std::any_of(pending_cases.begin(), pending_cases.end(), [](const auto &item) { return item.selected; })) {
        auto second_lane = std::async(std::launch::async, build_lane, 1);
        auto third_lane = std::async(std::launch::async, build_lane, 2);
        auto fourth_lane = std::async(std::launch::async, build_lane, 3);
        build_lane(0);
        second_lane.get();
        third_lane.get();
        fourth_lane.get();
    }
    for (const auto &result : compiled_cases)
        if (result)
            check(result->owner_closed && result->runtime.expired(), "queued Aggregate retained its planning owner");
    const auto queued_end = queued_begin + compiled_cases.size();
    const auto decimal_a=data/"rewrite-decimal-a.parquet",decimal_b=data/"rewrite-decimal-b.parquet";
    for(const auto &files:std::vector<std::pair<fs::path,fs::path>>{{a,decimal_a},{b,decimal_b}})
        if(!shared)oracle.query("COPY (SELECT key,value::DECIMAL(18,0) AS value FROM read_parquet("+sql_string(files.first.string())+
            ")) TO "+sql_string(files.second.string())+" (FORMAT PARQUET)");
    const auto fixed_decimal=discover_parquet_table({decimal_a,decimal_b,decimal_a});
    const auto decimal_source="read_parquet(["+sql_string(decimal_a.string())+","+sql_string(decimal_b.string())+","+sql_string(decimal_a.string())+"])";
    case_group = "distinct_rewrite";
    const auto representative_begin=plans.size() + compiled_cases.size();
    const auto text_a=data/"text-a.parquet",text_b=data/"text-b.parquet";
    if(!shared)oracle.query("COPY (SELECT * FROM (VALUES ('Ab'::VARCHAR,1::BIGINT),(NULL,2),('ab',3)) t(key,value)) TO "+sql_string(text_a.string())+" (FORMAT PARQUET)");
    if(!shared)oracle.query("COPY (SELECT * FROM (VALUES ('AB'::VARCHAR,4::BIGINT),('Z',5),('z',6)) t(key,value)) TO "+sql_string(text_b.string())+" (FORMAT PARQUET)");
    const auto fixed_text=discover_parquet_table({text_a,text_b,text_a});
    const auto text_source="read_parquet(["+sql_string(text_a.string())+","+sql_string(text_b.string())+","+sql_string(text_a.string())+"])";
    for (unsigned variant:{7U,8U}) for (bool empty:{false,true}) {
        add_case([&] { return compile_distinct_rewrite(fixed_text,variant,true,empty); });
        if (auto &plan = plans.back()) plan->rewrite_source=text_source;
    }
    const auto rewrite_begin=plans.size() + compiled_cases.size();
    for(unsigned variant:{0U,1U,2U,3U,4U,5U,6U})for(bool grouped:{false,true})for(bool empty:{false,true}) {
        add_case([&] { return compile_distinct_rewrite(variant==1 || variant==2?fixed_decimal:fixed,variant,grouped,empty); });
        if (auto &plan = plans.back(); plan && (variant == 1 || variant == 2)) plan->rewrite_source=decimal_source;
        if (const auto &plan = plans.back()) check(plan->owner_closed && plan->runtime.expired(),"DISTINCT rewrite EP retained planning owners");
    }
    if(prepare_only)return;
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    // Reuse exactly the compiled artifact for replay; there is no live planner
    // or compile Connection when any Worker begins to execute it.
    const std::vector<size_t> replay{representative_begin,representative_begin+1,representative_begin+2,representative_begin+3,rewrite_begin,rewrite_begin+4,rewrite_begin+8,rewrite_begin+12,rewrite_begin+16,rewrite_begin+20,rewrite_begin+24,0,mixed_begin,mixed_begin+1,mixed_begin+2,mixed_begin+3,
        mixed_begin+4,mixed_begin+8,composite_begin,composite_begin+4,grouping_sets_begin,grouping_sets_begin+3,grouping_flag_begin,grouping_flag_begin+3,rollup_cube_begin+2,rollup_cube_begin+7,distinct_begin,distinct_begin+3,mixed_distinct_begin-8,mixed_distinct_begin-4,mixed_distinct_begin-1,mixed_distinct_begin,mixed_distinct_begin+5,mixed_distinct_begin+6,global_mixed_begin,global_mixed_begin+5,global_mixed_begin+6,global_mixed_begin+8,multi_count_begin,multi_count_begin+9,multi_count_begin+10,multi_count_begin+11,two_begin,two_begin+2,two_begin+3,grouped_two_begin,grouped_two_begin+2,grouped_two_begin+3,mixed_two_begin,mixed_two_begin+2,mixed_two_begin+3,grouped_mixed_two_begin,grouped_mixed_two_begin+2,grouped_mixed_two_begin+3,column_two_begin,column_two_begin+2,column_two_begin+3,column_two_begin+6,column_two_begin+8,column_two_begin+9,multi_two_begin,multi_two_begin+2,multi_two_begin+3,multi_two_begin+12,multi_two_begin+18,multi_two_begin+20,multi_two_begin+21,multi_two_begin+30,multiple_distinct_begin,multiple_distinct_begin+2,multiple_distinct_begin+3,multiple_distinct_begin+6,multiple_distinct_begin+12,multiple_distinct_begin+18,multiple_distinct_begin+24,multiple_distinct_begin+30,multiple_distinct_begin+36,multiple_distinct_begin+42,multiple_distinct_begin+44,multiple_distinct_begin+45,multiple_groups_begin,multiple_groups_begin+2,multiple_groups_begin+3,multiple_groups_begin+6,multiple_groups_begin+18,multiple_groups_begin+30,multiple_groups_begin+36,multiple_groups_begin+42,multiple_groups_begin+54,multiple_groups_begin+66,multiple_groups_begin+68,multiple_groups_begin+69};
    std::cerr << "NATIVE_AGGREGATE phase=worker-execution group=" << group << '\n';
    const auto plan_count = plans.size() + compiled_cases.size();
    const auto plan_at = [&](size_t index) -> const std::optional<Built> & {
        if (index < queued_begin) return plans.at(index);
        if (index < queued_end) return compiled_cases.at(index - queued_begin);
        return plans.at(index - compiled_cases.size());
    };
    const auto selected_count = std::count_if(plans.begin(), plans.end(), [](const auto &plan) { return plan.has_value(); }) +
        std::count_if(compiled_cases.begin(), compiled_cases.end(), [](const auto &plan) { return plan.has_value(); });
    check(selected_count > 0, "aggregate group has no compiled cases");
    const auto replay_count = std::count_if(replay.begin(), replay.end(), [&](size_t index) { return plan_at(index).has_value(); });
    std::cerr << "NATIVE_AGGREGATE cases=" << selected_count << " replays=" << replay_count << '\n';
    const auto execute_case = [&](size_t iteration, DuckDBExecutor &oracle) {
        const auto plan_index = iteration < plan_count ? iteration : replay.at(iteration - plan_count);
        const auto &plan = plan_at(plan_index);
        if (!plan) return;
        const auto &built = *plan;
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{workers[0],workers[1]});
        const auto result=coordinator.execute(built.execution.query);
        const auto expected_source = built.all_null ? "read_parquet(["+sql_string(nulls.string())+","+
            sql_string(nulls.string())+","+sql_string(nulls.string())+"])" : built.two_distinct && plan_index >= multiple_groups_begin ?
            (plan_index < multiple_groups_supplement && (plan_index-multiple_groups_begin)%6 == 5 ? "read_parquet("+sql_string(groups_nulls.string())+")" : groups_source) :
            built.two_distinct && plan_index >= multiple_distinct_begin ?
            (plan_index < multiple_distinct_supplement && (plan_index-multiple_distinct_begin)%6 == 5 ? "read_parquet("+sql_string(arity_nulls.string())+")" : arity_source) :
            built.two_distinct && plan_index >= multi_two_begin ?
            ((plan_index-multi_two_begin)%6 == 5 ? "read_parquet("+sql_string(column_nulls.string())+")" : column_source) :
            built.two_distinct && plan_index >= column_two_begin ?
            ((plan_index-column_two_begin)%6 == 5 ? "read_parquet("+sql_string(column_nulls.string())+")" : column_source) :
            built.two_distinct && plan_index >= grouped_mixed_two_begin ?
            (plan_index == grouped_mixed_two_begin+5 ? "read_parquet("+sql_string(grouped_two_nulls.string())+")" : two_source) :
            built.two_distinct && plan_index >= mixed_two_begin ? (plan_index < mixed_two_begin+4 ? two_source : source) :
            built.two_distinct && plan_index >= grouped_two_begin ?
            (plan_index == grouped_two_begin+5 ? "read_parquet("+sql_string(grouped_two_nulls.string())+")" : two_source) :
            built.two_distinct && plan_index < two_begin+4 ? two_source : source;
        auto expected=oracle_sql(expected_source,built.grouped,built.projected,built.empty,built.star_only,built.mixed_false);
        if (built.count_distinct) expected = std::string(built.grouped ? "SELECT key,count(DISTINCT " : "SELECT count(DISTINCT ") +
            (built.all_null ? "NULL::BIGINT" : built.same_distinct_key ? "key" : "value") + ") FROM " + expected_source +
            (built.empty ? " WHERE value < -1000" : "") + (built.grouped ? " GROUP BY key" : "");
        if (built.mixed_distinct) {
            const auto distinct = "count(DISTINCT " + std::string(built.all_null?"NULL::BIGINT":built.same_distinct_key?"key":"value") + ")";
            std::string ordinary;
            if (built.mixed_distinct == 1 || built.mixed_distinct >= 3) ordinary = "count(*)";
            if (built.mixed_distinct >= 2) {
                if (!ordinary.empty()) ordinary += ",";
                ordinary += built.all_null ? "count(NULL::BIGINT)" : "count(value)";
            }
            if (built.mixed_distinct >= 4) ordinary += ",count(key)";
            expected = "SELECT " + (built.grouped ? "key," + distinct + "," + ordinary : ordinary + "," + distinct) +
                " FROM " + expected_source + (built.empty ? " WHERE value < -1000" : "") + (built.grouped ? " GROUP BY key" : "");
        }
        if (built.two_distinct) {
            std::string ordinary;
            if (built.mixed_distinct == 1 || built.mixed_distinct >= 3) ordinary += ",count(*)";
            if (built.mixed_distinct >= 2) ordinary += ",count(regular_value)";
            if (built.mixed_distinct >= 4) ordinary += ",count(value)";
            if (built.mixed_distinct >= 5) ordinary += ",count(key)";
            std::string distinct;
            const std::vector<std::string> columns{"key","value","regular_value","extra_value"};
            for (size_t i = 0; i < built.distinct_arity; ++i) {
                if (i) distinct += ",";
                distinct += "count(DISTINCT " + columns[i] + ")";
            }
            std::string group_columns;
            if (built.grouped) for (size_t i = 0; i < built.grouping_arity; ++i) {
                if (i) group_columns += ",";
                group_columns += i ? "group_key"+std::to_string(i+1) : "group_key";
            }
            expected = "SELECT " + (group_columns.empty() ? "" : group_columns+",") +
                distinct + ordinary + " FROM " + expected_source +
                (built.empty ? " WHERE value < -1000" : "") + (group_columns.empty() ? "" : " GROUP BY "+group_columns);
        }
        if (built.expanded && built.expanded < 5) {
            auto seed = "SELECT key,value FROM " + source;
            if (built.empty) seed += " WHERE value < -1000";
            auto expanded = built.expanded >= 3 ?
                "WITH seed AS MATERIALIZED (" + seed + ") SELECT key,value,0::BIGINT AS grouping_id FROM seed UNION ALL "
                "SELECT NULL::BIGINT,value,1::BIGINT FROM seed UNION ALL SELECT key,NULL::BIGINT,0::BIGINT FROM seed" :
                "WITH seed AS MATERIALIZED (" + seed + ") SELECT key,value FROM seed UNION ALL "
                "SELECT NULL::BIGINT,value FROM seed UNION ALL SELECT key,NULL::BIGINT FROM seed";
            auto input = "(" + expanded + ")";
            if (built.expanded == 2 || built.expanded == 4) input = "(SELECT * FROM " + input + " WHERE key IS NOT NULL)";
            expected = oracle_sql(input,built.grouped,built.projected,false,built.star_only,false,built.expanded >= 3);
        }
        if(built.expanded>=5) {
            auto seed="SELECT key,value FROM "+source;if(built.empty)seed+=" WHERE value < -1000";
            expected="SELECT key,"+std::string(built.expanded==5?"grouping_id(key),":"")+
                std::string(built.grouping?(built.expanded==5?"grouping(key),":"CAST(grouping(key) AS INTEGER),"):"")+
                "count(value),count(*) FROM ("+seed+") GROUP BY "+
                std::string(built.grouping_syntax==1?"ROLLUP(key)":built.grouping_syntax==2?"CUBE(key)":"GROUPING SETS ((key), ())");
        }
        if(!built.rewrite_oracle.empty())expected="SELECT "+std::string(built.grouped?"key,":"")+built.rewrite_oracle+
            " FROM "+(built.rewrite_source.empty()?source:built.rewrite_source)+(built.empty?" WHERE key < -1000":"")+(built.grouped?" GROUP BY key":"");
        auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        if (built.collated_groups) {
            // Any member spelling is legal; compare canonical classes/counts,
            // then independently require the public representative to be real.
            const auto &fields=built.execution.public_schema.fields;
            check(fields.size()==2 && fields[0].name=="key" && fields[1].name=="result_1",
                "collated grouping changed the public result names or width");
            const auto original="SELECT * FROM ("+actual+") AS stored(key,result_1)";
            actual="SELECT lower(key),result_1 FROM ("+original+")";
            expected="SELECT lower(group_key),n FROM (SELECT key COLLATE nocase AS group_key," +
                built.rewrite_oracle + " AS n FROM " + built.rewrite_source +
                (built.empty ? " WHERE value < -1000" : "") + " GROUP BY key COLLATE nocase)";
            check(oracle.query("SELECT * FROM ("+original+") a WHERE key IS NOT NULL AND key NOT IN (SELECT key FROM "+built.rewrite_source+")").rows==0,
                "grouping representative is not an original input value");
        }
        if (oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows!=0)
            throw std::runtime_error("network Partial/state Shuffle/Final changed independent DuckDB COUNT row bag\nexpected: " +
                expected + "\nactual: " + actual);
        if(built.mixed_false) {
            const auto output=discover_parquet_table({result}).schema;
            check(output.size()==built.execution.public_schema.fields.size(),"mixed FALSE result schema width changed");
            for(size_t i=0;i<output.size();++i)
                check(decode_duckdb_type(output[i].type).EqualsIncludingCollation(
                    built.execution.public_schema.fields[i].data_type),"mixed FALSE result schema type changed");
            check(oracle.query("SELECT * FROM ("+actual+") a("+(built.grouped?"group_key,":"")+"false_count,false_max,row_count) WHERE false_count IS NULL OR false_count <> 0 OR false_max IS NOT NULL").rows==0,
                "mixed FALSE COUNT zero or MAX typed NULL was lost");
        }
        if (built.expanded == 3 && !built.empty && !built.projected) {
            const auto names = built.star_only ? "group_key,gid,row_count" : "group_key,gid,nonnull_count,row_count";
            check(oracle.query("SELECT * FROM (" + actual + ") a(" + names + ") WHERE group_key IS NULL").rows == 2,
                "real NULL key and generated subtotal NULL collapsed across grouping_id");
        }
        if(built.grouping) {
            const std::string names=built.expanded==5?"key,gid,g,nonnull_count,row_count":"key,g,nonnull_count,row_count";
            const auto flagged="SELECT * FROM ("+actual+") a("+names+")";
            check(oracle.query(flagged+" WHERE g=1 AND key IS NULL").rows==1,
                "GROUPING total flag was lost, including empty input");
            check(oracle.query(flagged+" WHERE g IS NULL OR g NOT IN (0,1)").rows==0,
                "GROUPING emitted NULL or an invalid single-key flag");
            if(!built.empty)check(oracle.query(flagged+" WHERE g=0 AND key IS NULL").rows==1,
                "GROUPING confused real NULL key with total NULL");
        }
        if(built.empty)check(oracle.query(actual).rows==(built.expanded>=5?1:built.grouped?0:1),"empty global aggregate row was lost or grouped empty result synthesized");
        std::map<uint32_t,std::set<uint32_t>> selected;unsigned selected_attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected_attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        check(built.rewrite_stages ? selected.size()==built.rewrite_stages : built.expanded>=5 || selected.size()==size_t(built.count_distinct?(built.local_distinct_final?(built.zero_domain?1:2):(built.zero_domain?2:3)):(built.zero_domain?1:2)),"Aggregate selected a fabricated zero-map Attempt or lost a real Stage");
        unsigned total=0;
        for(const auto &stage:built.execution.query.stages) {
            if(stage.tasks.empty()) { check(!selected.count(stage.id),"zero-map Stage acquired an Attempt");continue; }
            const auto found=selected.find(stage.id);check(found!=selected.end() && found->second.size()==stage.tasks.size(),
                "zero rows pruned a map/reducer Task or selected domain was duplicated");
            for(const auto &task:stage.tasks)check(found->second.count(task.id)==1,"selected Task IDs differ from actual plan domain");
            total+=unsigned(found->second.size());
        }
        check((built.rewrite_stages ? total==3U+4U*(built.rewrite_stages-2U)+(built.grouped?4U:1U) : built.expanded>=5 || total==(built.count_distinct?((built.zero_domain?0U:built.source_maps)+built.distinct_buckets+(built.local_distinct_final?0U:(built.grouped?built.distinct_buckets:1U))):((built.zero_domain?0U:3U)+(built.grouped?4U:1U)))) && selected_attempts==total,"Aggregate did not dispatch the complete source domain and all selected reducers");
    };
    const auto execute_interval = [&](size_t begin, size_t end) {
        const auto execute_lane = [&](size_t lane) -> std::string {
            DuckDBExecutor reference((directory.path/("reference-"+std::to_string(begin)+"-"+std::to_string(lane))).string());
            for (size_t iteration = begin + lane; iteration < end; iteration += 2) {
                try { execute_case(iteration, reference); }
                catch (const std::exception &error) {
                    return "aggregate execution case " + std::to_string(iteration) + ": " + error.what() + "\n";
                }
            }
            return {};
        };
        auto second_lane = std::async(std::launch::async, execute_lane, 1);
        const auto first_error = execute_lane(0);
        const auto second_error = second_lane.get();
        if (!first_error.empty() || !second_error.empty()) throw std::runtime_error(first_error + second_error);
    };
    execute_interval(0, plan_count);
    execute_interval(plan_count, plan_count + replay.size());
}
}
namespace {
void run_shared_aggregate_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="aggregate")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root);run(work,selector,&fixture); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {
        Directory inputs(fixture.inputs);run(inputs,"__prepare_inputs",nullptr,true,&fixture.oracle());
    },cases);
}
} // namespace

int main(int argc, char **argv) {
    try {
        if (argc != 2) throw std::invalid_argument("native Aggregate fixture requires a case group");
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();
        if(std::string(argv[1])=="--shared-aggregate-cases") {run_shared_aggregate_cases();return 0;}
        Directory directory;run(directory,argv[1]);directory.success=true;
        std::cout<<"Native Aggregate LP/default Session/two-Worker EP row bags and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
