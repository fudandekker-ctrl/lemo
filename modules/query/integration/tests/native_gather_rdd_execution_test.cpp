#include "../../../../tests/experimental_methods_access.hpp"
#include "../../../../tests/support/semantic_call_site.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "../src/rdd_graph/region_analysis.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <cstdlib>
#include <limits>
#include <cctype>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/selected_output_fixture.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/common/cancelled.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include <algorithm>
#include <chrono>
#include <set>
#include <atomic>
#include <iostream>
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
template<class F> void rejects(F action, const std::string &boundary = {}) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected unsupported/invalid Gather boundary to reject: " + boundary);
}
struct Directory {
    fs::path path; bool success=false; bool owned=true;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-gather-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Gather fixture directory");path=text;
    }
    ~Directory() {
        if(!owned)return;
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Gather fixture retained: "<<path<<'\n';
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Gather fixture has no hints"); }
};
class CacheFillScan final : public e::columnar::InMemoryTableScanLike {
    friend struct c::NodeFactory<CacheFillScan>;
    struct GCArgs { GCBase base; cppgc::Member<const e::PlanningRDD> rdd; };
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningRDD::Ptr rdd) {
        return {prepare_base(access),access.member(rdd)};
    }
public:
    CacheFillScan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InMemoryTableScanLike(access,std::move(args.base)),rdd_(args.rdd) {}
    e::PlanningRDD::Ptr base_cache_rdd() const override { return e::CurrentAccess::get().local(rdd_); }
    Attributes output() const override { return base_cache_rdd()->region()->output(); }
    bool is_materialized() const override { return false; }
    c::Statistics runtime_statistics() const override { throw std::logic_error("cold cache has no runtime statistics"); }
    std::string node_name() const override { return "CacheFillScan"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        InMemoryTableScanLike::Trace(visitor);
        visitor->Trace(rdd_);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { throw std::logic_error("cache fill fixture cannot be rewritten"); }
    Ptr copy_with_expressions(Expressions) const override { throw std::logic_error("cache fill fixture cannot be rewritten"); }
    bool same_parameters(const e::SparkPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("cache fill must not execute the scan"); }
private:
    cppgc::Member<const e::PlanningRDD> rdd_;
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
struct Built {
    NativeRDDExecution execution;
    bool owner_closed = false;
    std::weak_ptr<NativePlanningRuntime> runtime;
    size_t cbo_scans = 0;
};
Built compile(const TableDefinition &fixed,bool outer_project,bool hash=false,bool owner_call=false,bool round_robin=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {auto binding=util::ThreadContext::bind_root();result.emplace(compile(fixed,outer_project,hash,true,round_robin));});
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    const uint32_t buckets=hash?16:round_robin?4:1;
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    if (round_robin) {
        conf->set_conf_string("spark.sql.adaptive.enabled", "false");
        conf->set_conf_string("spark.sql.shuffle.partitions", "4");
    }
    auto catalog=make_bound_native_read_catalog(access);
    NativeReadSessionOptions options;
    auto session=NativeReadSession::create(access,connection_owner,catalog,make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(0));
    test::query_outputs(query,{{"value",test::query_column(query,1,"value")},
        {"key",test::query_column(query,1,"key")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto input_attributes=logical->output();
    c::LogicalPlan::Ptr wide;
    if(hash) wide=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{
        input_attributes[1],input_attributes[0],input_attributes[1]},logical,int32_t(buckets));
    else if (round_robin) wide=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{}, logical,
        std::optional<int32_t>{}, std::optional<int64_t>{}, c::PartitionExpressionOptions{int32_t(buckets)});
    else wide=make<c::Repartition>(1,true,logical);
    if(outer_project) {
        auto attrs=wide->output();
        wide=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(attrs[0],"duplicate"),make<c::Alias>(attrs[1],"duplicate"),
            make<c::Alias>(attrs[1],"duplicate")},wide);
    }
    auto qe=session->execute_plan(wide);
    const auto view=qe->to_rdd();
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Shuffle/Join export fabricated supported direct Task compilation");
    const auto managed=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"original QueryExecution did not return SQLExecutionRDD");
    auto native=managed;
    check(bool(native),"QueryExecution has no real native RDD root");
    auto shuffle=cast<NativeShuffledPlanningRDD>(native->boundary_rdd());
    check(shuffle && shuffle->parent() && shuffle->get_num_partitions()==int32_t(buckets) &&
        shuffle->partition_specs().size()==buckets,"native root did not retain its true wide reducer domain");
    for(uint32_t bucket=0;bucket<buckets;++bucket) {
        const auto spec=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(shuffle->partition_specs()[bucket]);
        check(spec && spec->start_reducer_index==int32_t(bucket) && spec->end_reducer_index==int32_t(bucket+1),
            "native Shuffle did not retain ordinary per-bucket CoalescedPartitionSpec");
        const auto partition=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(shuffle->partitions()->at(bucket));
        check(partition && partition->index()==int32_t(bucket) && partition->spec()==shuffle->partition_specs()[bucket],
            "native Shuffle partition index/spec identity changed");
    }
    if(!hash && !round_robin)e::require_single_coalesced_spec(*shuffle->partition_specs()[0]);
    shuffle->handle()->validate(shuffle->dependency());
    check(shuffle->dependency()->rdd()==shuffle->parent()->native_core() && shuffle->dependencies()->size()==1 &&
        shuffle->dependencies()->at(0).get()==shuffle->dependency().get() &&
        shuffle->dependency()->partitioner()->num_partitions()==int32_t(buckets),
        "Shuffle lost actual typed wide dependency/partitioner identity");
    std::vector<uint32_t> expected_keys;
    if(hash) {
        check(bool(std::dynamic_pointer_cast<const rdd::PartitionIdPassthrough>(shuffle->dependency()->partitioner())),
            "native Hash must use the actual dependency partition-ID passthrough");
        // RemoveRedundantAliases legitimately rewrites intermediate Alias
        // ExprIds and all parent references. Qualify the selected post-Optimizer
        // keys against their actual parent, not the pre-Optimizer Project slots.
        Borrow<c::RepartitionByExpression> optimized_repartition;
        qe->optimized_plan()->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto repartition=cast<c::RepartitionByExpression>(node)) {
                check(!optimized_repartition,"fixture acquired a second logical Hash boundary");
                optimized_repartition=repartition;
            }
        });
        const auto exchange=cast<e::exchange::ShuffleExchangeExec>(shuffle->region());
        const auto partitioning=exchange?cast<c::HashPartitioning>(exchange->output_partitioning()):Borrow<c::HashPartitioning>{};
        check(optimized_repartition && partitioning && optimized_repartition->partition_expressions().size()==3 &&
            partitioning->expressions().size()==3,"selected Hash lost its three original key occurrences");
        const auto parent_output=shuffle->parent()->region()->output();
        check(parent_output.size()==shuffle->input_schema().size(),"Hash parent differs from sealed input width");
        const auto collated_type=d::LogicalType::VARCHAR_COLLATION("nocase");
        const auto collated_key=make<c::AttributeReference>("collated_key",collated_type,false);
        const auto collated_partitioning=make<c::HashPartitioning>(
            c::LogicalPlan::Expressions{collated_key},int32_t(buckets));
        const StorageSchema collated_schema{{1,"collated_key",{StorageTypeId::Varchar},false}};
        bool rejected_collation=false;
        try {
            (void)make<NativeHashShuffleBinding>(
                collated_partitioning,e::SparkPlan::Attributes{collated_key},collated_schema);
        } catch (const std::invalid_argument &error) {
            rejected_collation=std::string(error.what()).find("collation are not qualified")!=std::string::npos;
        }
        check(rejected_collation,"native Hash must reject collated keys before binary routing");
        const auto plain = make<c::AttributeReference>("collated_key", d::LogicalType::VARCHAR, false);
        const auto direct = make<NativeHashShuffleBinding>(
            make<c::HashPartitioning>(c::LogicalPlan::Expressions{plain}, int32_t(buckets)),
            e::SparkPlan::Attributes{plain}, collated_schema);
        direct->validate_comparison_domain(*connection, {});
        for (auto dialect : {SqlDialect::Default, SqlDialect::Spark, SqlDialect::Postgres}) {
            d::Connection session(runtime->database());
            if (dialect != SqlDialect::Default) configure_binding_dialect(session, dialect);
            direct->validate_comparison_domain(session, {});
            check(!session.Query("SET SESSION default_collation='nocase'")->HasError(), "default collation fixture");
            rejected_collation = false;
            try {
                direct->validate_comparison_domain(session, {});
            } catch (const std::invalid_argument &error) {
                rejected_collation = std::string(error.what()).find("prepared binary key") != std::string::npos;
            }
            check(rejected_collation, "default collation must not route raw case-sensitive keys");
        }
        direct->validate_comparison_domain(*connection, {});
        std::vector<uint32_t> expected_ordinals;
        std::vector<c::ExprId> expected_expr_ids;
        const std::vector<std::string> key_names{"key","value","key"};
        for(size_t i=0;i<key_names.size();++i) {
            const auto logical_key=cast<c::AttributeReference>(
                optimized_repartition->partition_expressions()[i]);
            const auto physical_key=cast<c::AttributeReference>(partitioning->expressions()[i]);
            check(logical_key && physical_key && logical_key->name()==key_names[i] &&
                physical_key->fast_equals(*logical_key),"logical/physical Hash changed key semantic name/order/metadata");
            const auto found=std::find_if(parent_output.begin(),parent_output.end(),[&](const auto &attribute) {
                return attribute->expr_id()==physical_key->expr_id();
            });
            check(found!=parent_output.end() && (*found)->fast_equals(*physical_key),
                "selected Hash key does not match its actual parent ExprId/type/metadata");
            const auto ordinal=uint32_t(found-parent_output.begin());
            const auto &field=shuffle->input_schema()[ordinal];
            check(decode_duckdb_type(field.type).EqualsIncludingCollation((*found)->data_type()) &&
                (field.nullable || !(*found)->nullable()),"sealed Hash key schema differs from actual parent type/nullability");
            if(i==1)check((*found)->nullable() && logical_key->nullable(),"Hash value key must retain its actual NULL domain");
            expected_ordinals.push_back(ordinal);expected_expr_ids.push_back(physical_key->expr_id());
            expected_keys.push_back(field.id);
        }
        check(expected_ordinals[0]==expected_ordinals[2] && expected_ordinals[0]!=expected_ordinals[1] &&
            expected_expr_ids[0]==expected_expr_ids[2],"Hash lost its repeated key occurrence");
        const auto binding=shuffle->hash_binding();
        check(binding && binding->input_ordinals()==expected_ordinals && binding->key_expr_ids()==expected_expr_ids,
            "Hash binding differs from selected keys/actual parent ordinals or ExprIds");
    } else if (round_robin) check(!shuffle->hash_binding() &&
        bool(std::dynamic_pointer_cast<const rdd::PartitionIdPassthrough>(shuffle->dependency()->partitioner())),
        "RoundRobin must preserve its reducer domain without hash keys");
    else check(!shuffle->hash_binding() &&
        bool(std::dynamic_pointer_cast<const rdd::ConstantPartitioner>(shuffle->dependency()->partitioner())),
        "Gather lost ConstantPartitioner or acquired a Hash binding");
    const auto coalesced=std::dynamic_pointer_cast<const rdd::CoalescedPartitioner>(shuffle->partitioner());
    std::vector<int32_t> starts;
    for(uint32_t bucket=0;bucket<buckets;++bucket)starts.push_back(int32_t(bucket));
    check(coalesced && coalesced->parent()==shuffle->dependency()->partitioner() &&
        coalesced->partition_start_indices()==starts,"Shuffle RDD lost its actual CoalescedPartitioner metadata");
    rejects([&]{native->scan_boundary();}, "Shuffle scan boundary");
    rejects([&]{native->source_rdd();}, "Shuffle fixed source");
    const auto &source=shuffle->parent()->source_rdd();
    check(source->get_num_partitions()==3 && splits->value==1,"toRDD did not consume exactly three original source occurrences once");
    check(shuffle->input_schema()==prepare_native_rdd_output_schema(*shuffle->parent()),"Gather input schema drifted from producer output");
    const StorageSchema storage=outer_project?StorageSchema{{101,"pg_value",{},true},{109,"pg_key_a",{},true},{111,"pg_key_b",{},true}}:
        StorageSchema{{101,"pg_value",{},true},{109,"pg_key",{},true}};
    auto compiled=lower_native_rdd_execution(view,{p::PlanId(80),0},p::SessionId(81),storage);
    check(services->compilations==2 && splits->value==1,"two native regions were recompiled or source was resplit");
    check(compiled.query.validation && validate_plan(compiled.query).size()==2 && compiled.query.stages.size()==2,
        "Gather adapter did not return original formally validated two-stage EP");
    check(compiled.public_schema.fields.size()==storage.size() && compiled.output_expr_ids.size()==storage.size(),
        "Gather result metadata lost output ordinals");
    if(outer_project)check(compiled.public_schema.fields[0].name=="duplicate" &&
        compiled.public_schema.fields[1].name=="duplicate" && compiled.public_schema.fields[2].name=="duplicate",
        "public repeated labels were replaced by Task storage labels");
    const PlanStage *producer=nullptr,*reducer=nullptr;
    for(const auto &stage:compiled.query.stages) {
        if(stage.id==compiled.query.result_stage)reducer=&stage;else producer=&stage;
    }
    check(producer && reducer && producer->tasks.size()==3 && reducer->tasks.size()==buckets &&
        producer->exchanges.size()==1 && producer->exchanges[0].kind==(hash?ExchangeKind::Hash:round_robin?ExchangeKind::RoundRobin:ExchangeKind::Gather) &&
        producer->exchanges[0].buckets==buckets,"real Shuffle changed source/map/reducer topology");
    check(reducer->native_fragment && reducer->native_fragment->output_schema==storage &&
        producer->native_fragment && producer->native_fragment->output_schema==shuffle->input_schema(),
        "producer/reducer compilation used different sealed input/output schemas");
    check(producer->exchanges[0].key_fields==expected_keys,"Shuffle exchange lost sealed key fields/order/duplicates");
    for(uint32_t bucket=0;bucket<buckets;++bucket) {
        const auto &task=reducer->tasks[bucket];
        check(task.id==bucket && task.partition_id==bucket && task.input_ports.size()==1 &&
            task.input_ports[0].kind==(hash || round_robin?PartitionReadKind::Shuffle:PartitionReadKind::Gather) &&
            task.input_ports[0].exchange==producer->exchanges[0].id && task.inputs.size()==1,
            "Shuffle lost its reducer coordinates or expanded compact map inputs");
        const auto &input=task.inputs[0];
        check(input.producer && input.shuffle && input.uri.empty() && !input.empty &&
            input.producer->stage_id==producer->id && input.producer->port==producer->exchanges[0].port &&
            input.producer->task_id==producer->tasks.front().id && input.producer->partition==bucket &&
            *input.shuffle==SharedShuffleRead{0,3,bucket+1},"Shuffle does not cover all three maps for its actual bucket");
        check(task.output_ports.size()==1 && task.output_ports[0].layout==OutputLayout::Single &&
            task.output_ports[0].buckets==1,"reducer acquired an unselected output layout");
    }
    for(const auto &map:producer->tasks) {
        check(!map.inputs.empty() && map.input_ports.size()==1,"map source port was lost");
        check(map.output_ports.size()==1 && map.output_ports[0].layout==(hash?OutputLayout::Hash:round_robin?OutputLayout::RoundRobin:OutputLayout::Single) &&
            map.output_ports[0].buckets==buckets && map.output_ports[0].key_fields==expected_keys,
            "map output layout differs from the sealed Shuffle contract");
        for(const auto &file:map.inputs)check(!file.producer && !file.shuffle,"ordinary Filter/Project was materialized");
    }
    auto bad=static_cast<const ExecutionPlan &>(compiled.query);
    for(auto &stage:bad.stages)if(stage.id==bad.result_stage)stage.tasks[0].inputs[0].shuffle->map_end=2;
    rejects([&]{validate_plan(bad);}, "incomplete map domain");
    // The current Coalesce contract accepts actual Shuffle parents. Preserve
    // its real one-partition output instead of the superseded rejection.
    const auto coalesced_view = session->execute_plan(make<c::Repartition>(1,false,wide))->to_rdd();
    const auto coalesced_rdd = cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(coalesced_view)->sql_rdd());
    check(coalesced_rdd && coalesced_rdd->get_num_partitions() == 1, "Coalesce over Shuffle lost its actual output domain");
    auto literal_key=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{
        make<c::Literal>(d::Value::BIGINT(1))},logical,2);
    // Explicit partition counts also remain legal for constant keys (Spark
    // OptimizeRepartition only substitutes 1 when the count is unspecified).
    const auto literal_view = session->execute_plan(literal_key)->to_rdd();
    const auto literal_rdd = cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(literal_view)->sql_rdd());
    check(literal_rdd && literal_rdd->get_num_partitions() == 2,
        "constant Hash key must preserve the explicitly requested partition domain");
    rejects([&]{session->execute_plan(make<c::Repartition>(2,true,logical))->to_rdd();}, "RoundRobin Shuffle");
    if (hash && outer_project) {
        const auto scan = make<CacheFillScan>(native);
        const auto cache_stage = make<e::adaptive::TableCacheQueryStageExec>(101,scan);
        check(native_adaptive_task_plan(access,cache_stage)==scan,
            "cache stage Task validation must retain the actual underlying cache scan");
        std::vector<int32_t> ids;
        for (const auto &partition : *native->partitions()) ids.push_back(partition->index());
        const auto lower_cache = [&](e::PlanningRDD::Ptr rdd, const std::vector<int32_t> &domain) {
            return lower_native_cache_fill(scan,rdd,domain,*conf,{p::PlanId(82),0},p::SessionId(83));
        };
        rejects([&] { (void)lower_cache(shuffle,ids); },"foreign cache RDD");
        std::reverse(ids.begin(),ids.end());
        rejects([&] { (void)lower_cache(native,ids); },"reordered cache partitions");
        std::reverse(ids.begin(),ids.end());
        const auto cache = lower_cache(native,ids);
        check(cache.cache_preparation && cache.cache_preparation->matches(cache.validation,cache.result_stage) &&
            !cache.cache_preparation->matches(compiled.query.validation,cache.result_stage) &&
            !cache.adaptive && !cache.result_action_factory,
            "cache lowering must bind just the original fixed Result computation");
    }
    if(hash && !outer_project) {
        // Consumption scopes belong to reader occurrences; one real Shuffle
        // dependency still owns exactly one map producer (DAGScheduler).
        const auto second=make<NativeShuffledPlanningRDD>(shuffle->region(),shuffle->parent(),shuffle->dependency(),
            NativePlanningServicesAttachment::from(c::qualify_native(services)),shuffle->hash_binding());
        NativeBatchShuffleDependency::Options roles;
        roles.serializer=std::shared_ptr<::lemo::serializer::Serializer>{};
        roles.shuffle_writer_processor=std::shared_ptr<::lemo::shuffle::ShuffleWriteProcessor>{};
        const auto other_dependency=NativeBatchShuffleDependency::create(shuffle->parent()->native_core(),
            shuffle->dependency()->partitioner(),roles);
        const auto independent=make<NativeShuffledPlanningRDD>(shuffle->region(),shuffle->parent(),other_dependency,
            NativePlanningServicesAttachment::from(c::qualify_native(services)),shuffle->hash_binding());
        check(second!=shuffle && second->dependency()==shuffle->dependency() && second->handle()==shuffle->handle() &&
            independent->dependency()!=shuffle->dependency() && independent->handle()->shuffle_id()!=shuffle->handle()->shuffle_id(),
            "reader-domain fixture requires two views of one real dependency and one independent Shuffle");
        const auto union_plan=make<e::UnionExec>(e::SparkPlan::Children{shuffle->region(),second->region(),independent->region()});
        const auto united=make<NativeUnionPlanningRDD>(union_plan,std::vector<NativeBatchPlanningRDD::Ptr>{shuffle,second,independent},
            NativePlanningServicesAttachment::from(c::qualify_native(services)));
        const auto lineage=native_rdd_execution_detail::regions(united);
        const auto producers=std::count_if(lineage.begin(),lineage.end(),
            [&](const auto &region){return region.root==shuffle->parent();});
        check(producers==2,
            "three readers of two actual Shuffle dependencies must have exactly two map producer occurrences");
    }
    return {std::move(compiled),false,runtime};
}
struct JoinCase {
    bool outer=false;
    bool composite=false;
    bool residual=false;
    bool filter_unmatched=false;
    bool build_left=false;
    unsigned existence=0; // 1: ordinary LeftSemi, 2: ordinary LeftAnti
    bool broadcast=false;
    bool merge=false;
    bool no_hint=false;
    std::optional<int64_t> broadcast_threshold;
    bool right_outer=false;
    bool full_outer=false;
    bool all_fail=false;
    bool filter_left=false;
    bool input_project=false;
    bool ordered_stream=false;
    unsigned nested=0; // 1: <, 2: >, 3: <=, 4: OR, 5: interval, 6: all ON candidates fail
    int64_t checked_offset=0;
    bool partition_pruning=false;
    bool shuffle_probe=false;
    bool limit_build=false;
    NativeQueryDialect dialect = NativeQueryDialect::Unspecified;
};
Built compile_join(const TableDefinition &left, const TableDefinition &right, bool projected,
        JoinCase options_join={},bool owner_call=false,bool named_origin=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {auto binding=util::ThreadContext::bind_root();result.emplace(compile_join(left,right,projected,options_join,true,named_origin));});
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    const bool broadcast_build_left=options_join.build_left || options_join.right_outer;
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    // Selected matrices retain their descriptive origins over the semantic default.
    if (named_origin || (options_join.full_outer && options_join.nested))
        context->set_call_site(util::CallSite{
            named_origin ? "compile_join inner sort merge" : "compile_join nested full outer", __FILE__});
    auto services=Services::create(runtime,context);
    auto query = test::scan_query_fixture("left", left);
    query.dialect = options_join.dialect;
    auto fresh = std::make_unique<d::Connection>(runtime->database());
    configure_native_query_dialect(*fresh, query);
    auto connection_owner=NativeReadConnectionAttachment::create(std::move(fresh));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    NativeReadSessionOptions options;
    if (options_join.shuffle_probe) options.preparations.optimize_out_repartition = false;
    if (options_join.ordered_stream) {
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("") +
            ",org.apache.spark.sql.catalyst.optimizer.EliminateSorts");
    }
    options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    if(options_join.merge)options.planner.join_selection.join_selection.auto_broadcast_join_threshold=-1;
    if(options_join.broadcast_threshold) {
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold",std::to_string(*options_join.broadcast_threshold));
        conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold","4096");
        if(options_join.broadcast) {
            conf->set_conf_string("spark.sql.cbo.enabled","true");
            options.planner.join_selection.join_selection.statistics.cbo_enabled=true;
        }
    }
    options.preparations.requirements.num_shuffle_partitions=4;
    options.preparations.requirements.default_num_shuffle_partitions=4;
    auto attachment = NativePlanningServicesAttachment::from(c::qualify_native(services));
    if (query.dialect != NativeQueryDialect::Unspecified) attachment = attachment.with_environment(*connection);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(std::move(attachment)),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,options);
    TableDefinition bound({},right.schema);bound.snapshot=right.snapshot;
    query.relational->relations.push_back({2,"right","r",bound});
    auto &block=query.native_blocks[0];block.inputs.push_back({2,0,"r",right.schema});
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    // The owned PG query conservatively marks references from a null-extended
    // relation nullable, while the actual fixed-source schema stays NOT NULL.
    const auto left_column=[&](const std::string &name) -> Expression {
        const auto column=test::query_column(query,1,name);
        if(!options_join.right_outer && !options_join.full_outer)return column;
        auto value=*column;value.nullable=true;
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    const auto right_column=[&](const std::string &name) -> Expression {
        const auto column=test::query_column(query,2,name);
        if(!options_join.outer && !options_join.full_outer)return column;
        auto value=*column;value.nullable=true;
        return std::make_shared<const BoundExpression>(std::move(value));
    };
    auto condition=comparison_expression(options_join.nested==2?">":options_join.nested==3?"<=":options_join.nested==5?">=":options_join.nested?"<":"=",
        left_column("key"),options_join.checked_offset ? arithmetic_expression(ExpressionKind::Subtract,
            right_column("key"),integer_expression(options_join.checked_offset)) : right_column("key"));
    if(options_join.nested==4)condition=boolean_expression(ExpressionKind::Or,{condition,
        comparison_expression(">",left_column("value"),right_column("value"))});
    if(options_join.nested==5)condition=boolean_expression(ExpressionKind::And,{condition,
        comparison_expression("<=",left_column("key"),right_column("value"))});
    if(options_join.nested==6)condition=boolean_expression(ExpressionKind::And,{condition,
        comparison_expression(">",left_column("value"),right_column("value"))});
    if(options_join.composite)condition=boolean_expression(ExpressionKind::And,{condition,comparison_expression(options_join.nested?"<":"=",
        left_column("value"),right_column("value"))});
    if (options_join.composite && options_join.partition_pruning)
        for (size_t column = 2; column < left.schema.size(); ++column) {
            const auto &name = left.schema[column].name;
            condition = boolean_expression(ExpressionKind::And,
                {condition, comparison_expression("=", left_column(name), right_column(name))});
        }
    if(options_join.residual)condition=boolean_expression(ExpressionKind::And,{condition,comparison_expression("<",
        left_column(options_join.composite?"key":"value"),right_column("value"))});
    if(options_join.all_fail)condition=boolean_expression(ExpressionKind::And,{condition,
        comparison_expression("<",left_column("value"),right_column("key"))});
    if (options_join.partition_pruning)
        condition = boolean_expression(ExpressionKind::And, {condition,
            comparison_expression(">", broadcast_build_left ? left_column("value") : right_column("value"),
                integer_expression(100))});
    block.joins.push_back({0,1,2,options_join.full_outer?NativeJoinKind::Full:options_join.right_outer?NativeJoinKind::Right:options_join.outer?NativeJoinKind::Left:NativeJoinKind::Inner,condition});
    block.join_root=3;
    if(options_join.existence)test::query_outputs(query,{{"left_value",left_column("value")},
        {"left_key",left_column("key")}});
    else test::query_outputs(query,{{"left_value",left_column("value")},
        {"right_value",right_column("value")},{"left_key",left_column("key")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"left",left},{"right",right}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    // This is the original permanent hint consumed by JoinSelection. No phase
    // or strategy override and no testing.forceApply control is installed.
    logical=logical->transform_up([&](const c::LogicalPlan::Ptr &node) -> c::LogicalPlan::Ptr {
        if(const auto join=cast<c::Join>(node)) {
            auto left_input=join->left(),right_input=join->right();
            if(options_join.broadcast_threshold && options_join.broadcast) {
                left_input=make<c::Filter>(make<c::IsNotNull>(left_input->output()[0]),left_input);
                right_input=make<c::Filter>(make<c::IsNotNull>(right_input->output()[0]),right_input);
            }
            if(options_join.input_project) {
                const auto lhs=left_input->output(),rhs=right_input->output();
                left_input=make<c::Filter>(make<c::IsNotNull>(lhs[1]),left_input);
                right_input=make<c::Filter>(make<c::IsNotNull>(rhs[1]),right_input);
                left_input=make<c::Project>(c::Project::ProjectList{lhs[1],lhs[0]},left_input);
            }
            if (options_join.limit_build) {
                auto &build = broadcast_build_left ? left_input : right_input;
                build = make<c::LocalLimit>(make<c::Literal>(d::Value::INTEGER(1)), build);
            }
            if (options_join.shuffle_probe) {
                auto &stream = broadcast_build_left ? right_input : left_input;
                stream = make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{stream->output()[0]}, stream, int32_t(4));
            }
            if (options_join.ordered_stream) {
                auto &stream = broadcast_build_left ? right_input : left_input;
                CatalystExpressionCompiler compiler(*connection, c::AttributeSeq(stream->output()));
                const auto key = compiler.bind_order(make<c::SortOrder>(stream->output()[0],
                    c::SortDirection::descending(), c::NullOrdering::nulls_last()));
                stream = make<c::Sort>(c::SortOrder::Ordering{key}, false, stream);
            }
            return make<c::Join>(left_input,right_input,options_join.existence==1?c::JoinType::Ptr(make<c::LeftSemi>()):
                options_join.existence==2?c::JoinType::Ptr(make<c::LeftAnti>()):join->join_type(),join->condition(),
                options_join.no_hint?c::JoinHint{}:
                options_join.merge?c::JoinHint{{},c::HintInfo{c::SHUFFLE_MERGE}}:
                options_join.broadcast?(broadcast_build_left?c::JoinHint{c::HintInfo{c::BROADCAST},{}}:c::JoinHint{{},c::HintInfo{c::BROADCAST}}):
                options_join.build_left?c::JoinHint{c::HintInfo{c::SHUFFLE_HASH},{}}:c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});
        }
        return node;
    });
    if(!projected)logical=cast<c::Project>(logical)->child();
    else {
        const auto output=logical->output();
        c::Project::ProjectList columns{make<c::Alias>(output[0],"duplicate"),make<c::Alias>(output[1],"duplicate")};
        if(!options_join.existence)columns.push_back(make<c::Alias>(output[2],"duplicate"));
        logical=make<c::Project>(std::move(columns),logical);
    }
    if(options_join.filter_unmatched) {
        const auto output=logical->output();
        logical=make<c::Filter>(make<c::IsNull>(output[(options_join.right_outer || options_join.filter_left)?(projected?0:1):options_join.existence?(projected?0:1):(projected?1:2)]),logical);
    }
    auto qe=session->execute_plan(logical);
    if(options_join.broadcast_threshold) {
        const auto selected=session->planner()->settings().join_selection.join_selection;
        check(selected.auto_broadcast_join_threshold==*options_join.broadcast_threshold &&
            selected.adaptive_auto_broadcast_join_threshold==4096,
            "native session must capture distinct initial and adaptive broadcast thresholds");
        if(options_join.broadcast) {
            const auto &statistics=options.planner.join_selection.join_selection.statistics;
            size_t logical_joins=0;
            qe->optimized_plan()->foreach([&](const c::LogicalPlan::Ptr &node) {
                if(const auto join=cast<c::Join>(node)) {
                    ++logical_joins;
                    const auto left_size=join->left()->stats(statistics).size_in_bytes;
                    const auto right_size=join->right()->stats(statistics).size_in_bytes;
                    check(join->hint().is_empty() &&
                        (left_size<=*options_join.broadcast_threshold)==broadcast_build_left &&
                        (right_size<=*options_join.broadcast_threshold)!=broadcast_build_left,
                        "no-hint Join needs exactly one eligible Catalyst input size");
                }
            });
            check(logical_joins==1,"expected one optimized no-hint Join");
        }
        size_t joins=0;
        qe->spark_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::BroadcastHashJoinExec>(node)) {
                check(options_join.broadcast && join->build_side()==(broadcast_build_left?c::BuildLeft:c::BuildRight),
                    "initial no-hint broadcast Join chose the wrong build side");
                ++joins;
            }
            if(cast<e::joins::SortMergeJoinExec>(node)) {
                check(options_join.merge,"initial no-hint Join chose SortMergeJoin with an eligible broadcast side");
                ++joins;
            }
        });
        check(joins==1,"initial no-hint plan did not select the expected Join strategy");
    }
    const auto view=qe->to_rdd();
    if(options_join.merge) {
        size_t count=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::SortMergeJoinExec>(node)) {
                ++count;
                check((options_join.existence==1?bool(cast<c::LeftSemi>(join->join_type())):
                    options_join.existence==2?bool(cast<c::LeftAnti>(join->join_type())):
                    options_join.outer?bool(cast<c::LeftOuter>(join->join_type())):bool(cast<c::Inner>(join->join_type()))) && !join->is_skew_join() &&
                    e::exchange::ValidateRequirements::validate_node(*join),"SMJ lost prepared Inner/input ordering requirements");
                if(options_join.existence) {
                    const auto output=join->output(),left=join->left()->output();
                    check(output.size()==left.size() && *join->output_partitioning()==*join->left()->output_partitioning(),
                        "existence SMJ lost left-only output/partitioning");
                    for(size_t i=0;i<left.size();++i)check(output[i]->fast_equals(*left[i]),"existence SMJ changed left metadata");
                }
                if(options_join.outer) {
                    const auto output=join->output(),left=join->left()->output(),right=join->right()->output();
                    check(*join->output_partitioning()==*join->left()->output_partitioning(),"LeftOuter SMJ lost left partitioning");
                    for(size_t i=0;i<left.size();++i)check(output[i]->fast_equals(*left[i]),"LeftOuter SMJ changed left metadata");
                    for(size_t i=0;i<right.size();++i)check(output[left.size()+i]->fast_equals(*right[i]->with_nullability(true)),
                        "LeftOuter SMJ lost right NULL extension/identity");
                }
                check(!join->output_ordering().empty(),"SMJ lost output ordering");
            }
        });
        check(count==1,"MERGE hint did not retain one actual SMJ");
    }
    if(options_join.existence && !options_join.broadcast && !options_join.merge) {
        size_t selected_joins=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::ShuffledHashJoinExec>(node)) {
                ++selected_joins;
                check(join->build_side()==c::BuildRight &&
                    (options_join.existence==1?bool(cast<c::LeftSemi>(join->join_type())):bool(cast<c::LeftAnti>(join->join_type()))),
                    "existence Join lost selected type/BuildRight");
                check(*join->output_partitioning()==*join->left()->output_partitioning(),"existence Join lost left partitioning");
                const auto output=join->output(),left_output=join->left()->output();
                check(output.size()==left_output.size(),"existence Join leaked right columns");
                for(size_t i=0;i<output.size();++i)check(output[i]->fast_equals(*left_output[i]),"existence Join changed left identity/nullable");
            }
        });
        check(selected_joins==1,"existence Join did not select one SHJ");
    }
    if(options_join.full_outer && !options_join.nested) {
        size_t count=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::ShuffledHashJoinExec>(node)) {
                ++count;check(bool(cast<c::FullOuter>(join->join_type())) && join->build_side()==(options_join.build_left?c::BuildLeft:c::BuildRight),
                    "FullOuter lost selected type/build side");
                const auto partitioning=cast<c::UnknownPartitioning>(join->output_partitioning());
                check(partitioning && partitioning->num_partitions()==4 && join->output_ordering().empty(),
                    "FullOuter acquired false one-sided distribution/ordering");
                auto inputs=join->left()->output();const auto rhs=join->right()->output();inputs.insert(inputs.end(),rhs.begin(),rhs.end());
                const auto output=join->output();check(output.size()==inputs.size(),"FullOuter changed output width");
                for(size_t i=0;i<output.size();++i)check(output[i]->fast_equals(*inputs[i]->with_nullability(true)),
                    "FullOuter changed output identity/NULL extension");
            }
        });
        check(count==1,"FullOuter did not select one SHJ");
    }
    if(options_join.right_outer && !options_join.broadcast) {
        size_t count=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::ShuffledHashJoinExec>(node)) {
                ++count;
                check(bool(cast<c::RightOuter>(join->join_type())) &&
                    join->build_side()==(options_join.build_left?c::BuildLeft:c::BuildRight),
                    "RightOuter lost selected type/build side");
                if (!options_join.build_left) check(join->output_ordering().empty(),
                    "RightOuter BuildRight cannot advertise streamed ordering");
                check(*join->output_partitioning()==*join->right()->output_partitioning(),
                    "RightOuter lost preserved right partitioning");
                const auto output=join->output(),lhs=join->left()->output(),rhs=join->right()->output();
                for(size_t i=0;i<lhs.size();++i)check(output[i]->fast_equals(*lhs[i]->with_nullability(true)),
                    "RightOuter lost left NULL extension/identity");
                for(size_t i=0;i<rhs.size();++i)check(output[lhs.size()+i]->fast_equals(*rhs[i]),
                    "RightOuter changed preserved right metadata");
            }
        });
        check(count==1,"RightOuter did not select one actual SHJ");
    }
    if(options_join.outer && !options_join.broadcast && !options_join.merge) {
        size_t selected_joins=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::ShuffledHashJoinExec>(node)) {
                ++selected_joins;
                check(bool(cast<c::LeftOuter>(join->join_type())) &&
                    join->build_side()==(options_join.build_left?c::BuildLeft:c::BuildRight),
                    "LeftOuter did not retain the selected Spark join type/build side");
                check(*join->output_partitioning()==*join->left()->output_partitioning(),
                    "LeftOuter must retain only the preserved-side partitioning");
                const auto output=join->output(),right_output=join->right()->output();
                for(size_t i=0;i<right_output.size();++i)
                    check(output[join->left()->output().size()+i]->fast_equals(*right_output[i]->with_nullability(true)),
                        "LeftOuter lost right-side identity or NULL extension");
            }
        });
        check(selected_joins==1,"LeftOuter did not use one actual SHJ");
    }
    if(options_join.nested) {
        size_t count=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::BroadcastNestedLoopJoinExec>(node)) {
                ++count;
                const auto exchange=cast<e::exchange::BroadcastExchangeExec>(broadcast_build_left?join->left():join->right());
                check((options_join.existence==1?bool(cast<c::LeftSemi>(join->join_type())):
                    options_join.existence==2?bool(cast<c::LeftAnti>(join->join_type())):
                    options_join.full_outer?bool(cast<c::FullOuter>(join->join_type())):
                    options_join.right_outer?bool(cast<c::RightOuter>(join->join_type())):
                    options_join.outer?bool(cast<c::LeftOuter>(join->join_type())):bool(cast<c::Inner>(join->join_type()))) &&
                    join->build_side()==(broadcast_build_left?c::BuildLeft:c::BuildRight) && exchange &&
                    cast<c::IdentityBroadcastMode>(exchange->mode()),"BNLJ lost selected JoinType/BuildRight/Identity mode");
                if (options_join.ordered_stream)
                    check(!join->output_ordering().empty(), "BNLJ did not inherit the actual stream order");
            }
            if(options_join.existence)if(const auto join=cast<e::joins::BroadcastNestedLoopJoinExec>(node)) {
                const auto output=join->output(),left=join->left()->output();
                check(output.size()==left.size() && *join->output_partitioning()==*join->left()->output_partitioning(),
                    "existence BNLJ lost left-only output/partitioning");
                for(size_t i=0;i<left.size();++i)check(output[i]->fast_equals(*left[i]),"existence BNLJ changed left identity/type/nullable");
            }
            if(options_join.right_outer)if(const auto join=cast<e::joins::BroadcastNestedLoopJoinExec>(node)) {
                const auto output=join->output(),lhs=join->left()->output(),rhs=join->right()->output();
                check(*join->output_partitioning()==*join->right()->output_partitioning(),"RightOuter BNLJ changed right partitioning");
                for(size_t i=0;i<lhs.size();++i)check(output[i]->fast_equals(*lhs[i]->with_nullability(true)),
                    "RightOuter BNLJ lost left NULL extension/identity");
                for(size_t i=0;i<rhs.size();++i)check(output[lhs.size()+i]->fast_equals(*rhs[i]),"RightOuter BNLJ changed right metadata");
            }
            if(options_join.outer)if(const auto join=cast<e::joins::BroadcastNestedLoopJoinExec>(node)) {
                check(*join->output_partitioning()==*join->left()->output_partitioning(),"LeftOuter BNLJ changed preserved left partitioning");
                const auto output=join->output(),left=join->left()->output(),right=join->right()->output();
                for(size_t i=0;i<left.size();++i)check(output[i]->fast_equals(*left[i]),"LeftOuter BNLJ changed left output identity/nullable");
                for(size_t i=0;i<right.size();++i)check(output[left.size()+i]->fast_equals(*right[i]->with_nullability(true)),
                    "LeftOuter BNLJ lost right NULL extension/identity");
            }
            check(!cast<e::exchange::ShuffleExchangeExec>(node),"BNLJ introduced probe Shuffle");
        });
        check(count==1,"non-equi BROADCAST hint did not select one actual BNLJ");
    }
    if(options_join.broadcast && !options_join.nested) {
        size_t joins=0,exchanges=0,shuffles=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto join=cast<e::joins::BroadcastHashJoinExec>(node)) {
                if (options_join.checked_offset) {
                    size_t checked = 0;
                    for (const auto &keys : {join->left_keys(), join->right_keys()})
                        for (const auto &key : keys) if (!cast<c::AttributeReference>(key) && key->throwable()) ++checked;
                    check(checked == 1, "checked Broadcast key must stay inside the Join rather than an earlier Project");
                }
                ++joins;check(join->build_side()==(broadcast_build_left?c::BuildLeft:c::BuildRight) &&
                    (options_join.existence==1?bool(cast<c::LeftSemi>(join->join_type())):
                        options_join.existence==2?bool(cast<c::LeftAnti>(join->join_type())):
                        options_join.full_outer?bool(cast<c::FullOuter>(join->join_type())):
                    options_join.right_outer?bool(cast<c::RightOuter>(join->join_type())):
                        options_join.outer?bool(cast<c::LeftOuter>(join->join_type())):bool(cast<c::Inner>(join->join_type()))) &&
                    !join->is_null_aware_anti_join(),"native BHJ lost selected join type/BuildRight");
                if(options_join.existence) {
                    const auto output=join->output(),left=join->left()->output();
                    check(output.size()==left.size() && *join->output_partitioning()==*join->left()->output_partitioning(),
                        "Semi/Anti BHJ must retain only left output and partitioning");
                    for(size_t i=0;i<left.size();++i)check(output[i]->fast_equals(*left[i]),"Semi/Anti BHJ changed left attributes");
                }
                if(options_join.right_outer) {
                    const auto output=join->output(),lhs=join->left()->output(),rhs=join->right()->output();
                    check(*join->output_partitioning()==*join->right()->output_partitioning(),"RightOuter BHJ lost right partitioning");
                    for(size_t i=0;i<lhs.size();++i)check(output[i]->fast_equals(*lhs[i]->with_nullability(true)),
                        "RightOuter BHJ lost left NULL extension/identity");
                    for(size_t i=0;i<rhs.size();++i)check(output[lhs.size()+i]->fast_equals(*rhs[i]),"RightOuter BHJ changed right metadata");
                }
                if(options_join.outer) {
                    check(*join->output_partitioning()==*join->left()->output_partitioning(),
                        "LeftOuter BHJ must retain only the preserved left partitioning");
                    const auto output=join->output(),lhs=join->left()->output(),rhs=join->right()->output();
                    check(output.size()==lhs.size()+rhs.size(),"LeftOuter BHJ changed output width");
                    for(size_t i=0;i<lhs.size();++i)check(output[i]->fast_equals(*lhs[i]),"LeftOuter BHJ changed left attributes");
                    for(size_t i=0;i<rhs.size();++i)check(output[lhs.size()+i]->fast_equals(*rhs[i]->with_nullability(true)),
                        "LeftOuter BHJ lost right identity/type/NULL extension");
                }
            }
            if(cast<e::exchange::BroadcastExchangeExec>(node))++exchanges;
            if(cast<e::exchange::ShuffleExchangeExec>(node))++shuffles;
        });
        check(joins==1 && exchanges==1 && shuffles==(options_join.shuffle_probe ? 1u : 0u),
            "BHJ must preserve the requested probe domain and broadcast only the build");
    }
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Shuffle/Join export fabricated supported direct Task compilation");
    const auto managed=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"Join did not pass through original QueryExecution/SQLExecutionRDD");
    auto native=managed;
    check(native && native->get_num_partitions()==(options_join.full_outer && options_join.nested?int32_t(std::max(size_t(1),(broadcast_build_left?right:left).files.size())+1):options_join.broadcast && !options_join.shuffle_probe?int32_t(std::max(size_t(1),(broadcast_build_left?right:left).files.size())):4) && splits->value==2,"Join changed true source/reducer domains");
    rejects([&]{native->scan_boundary();});rejects([&]{native->source_rdd();});
    NativeJobCaptures captures;
    auto compiled=lower_native_rdd_execution(view,{p::PlanId(90),0},p::SessionId(91),{},access.dispatcher(),&captures);
    if (options_join.shuffle_probe) {
        check(compiled.query.validation && validate_plan(compiled.query).size()==3 &&
            compiled.query.stages.size()==3 && compiled.partition_pruning.empty(),
            "cross-stage row filtering must preserve the actual Hash and Broadcast cuts without file pruning");
        return {std::move(compiled),false,runtime};
    }
    if (options_join.ordered_stream) {
        bool fused_sort = false;
        for (const auto &stage : compiled.query.stages) {
            if (!stage.native_fragment || !is_native_region(*stage.native_fragment)) continue;
            const auto region = decode_native_region(*stage.native_fragment);
            for (const auto &node : region.nodes) {
                if (node.fragment.format_version != 39 || node.inputs.size() != 1) continue;
                const auto parent = node.inputs.front().node;
                if (parent && region.nodes.at(parent - 1).fragment.partitioning.scope ==
                    NativePartitionScope::PartitionedNestedLoopJoin) fused_sort = true;
            }
        }
        check(fused_sort, "BNLJ output Sort did not fuse with its actual Join core");
    }
    if(options_join.full_outer) {
        const auto &fields=compiled.public_schema.fields;
        check(fields.size()==(projected?3U:4U),"FullOuter public output width differs");
        for(const auto &field:fields)check(field.nullable,"FullOuter lost public NULL extension");
    }
    if(options_join.full_outer && options_join.nested) {
        unsigned numbered=0,matches=0;
        std::function<void(const NativeTaskFragment &)> count=[&](const NativeTaskFragment &fragment) {
            if(fragment.format_version==95)++numbered;
            if(fragment.format_version==96)++matches;
            if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)count(node.fragment);
        };
        const PlanStage *number_stage=nullptr,*match_stage=nullptr;
        for(const auto &stage:compiled.query.stages)if(stage.native_fragment) {
            const auto before_number=numbered,before_match=matches;count(*stage.native_fragment);
            if(numbered!=before_number)number_stage=&stage;
            if(matches!=before_match)match_stage=&stage;
        }
        check(numbered==1 && matches==1 && compiled.query.validation && number_stage && match_stage &&
            number_stage!=match_stage && number_stage->tasks.size()==1 && match_stage->tasks.size()==1 &&
            number_stage->exchanges.size()==1 && number_stage->exchanges[0].kind==ExchangeKind::Broadcast &&
            match_stage->exchanges.size()==1 && match_stage->exchanges[0].kind==ExchangeKind::Broadcast,
            "Full BNLJ requires unique complete numbering/match-set producers with their actual broadcasts");
        std::set<uint32_t> number_consumers;
        for(const auto &stage:compiled.query.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            if(input.producer && input.producer->stage_id==number_stage->id)number_consumers.insert(stage.id);
        check(number_consumers.size()>=2,"Full BNLJ numbering must be one actual fanout producer");
        if(projected)for(const auto &field:compiled.public_schema.fields)
            check(field.name=="duplicate","Full BNLJ changed final public result labels");
        (void)validate_plan(compiled.query);
        return {std::move(compiled),false,runtime};
    }
    if(options_join.right_outer) {
        const auto &fields=compiled.public_schema.fields;
        check(projected?(fields.size()==3 && fields[0].nullable && fields[2].nullable):
            (fields.size()==4 && fields[0].nullable && fields[1].nullable),"RightOuter lost public left nullable");
    }
    if(options_join.merge && options_join.outer) {
        const auto &fields=compiled.public_schema.fields;
        check(projected?(fields.size()==3 && fields[1].nullable):(fields.size()==4 && fields[2].nullable && fields[3].nullable),
            "LeftOuter SMJ lost public right NULL extension");
    }
    if(options_join.broadcast && !options_join.full_outer) {
        if(options_join.outer) {
            const auto &fields=compiled.public_schema.fields;
            if(projected)check(fields.size()==3 && fields[1].nullable,"projected LeftOuter BHJ lost public right nullable");
            else check(fields.size()==4 && fields[2].nullable && fields[3].nullable,"bare LeftOuter BHJ lost public right nullable");
        }
        check(compiled.query.validation && validate_plan(compiled.query).size()==2 && compiled.query.stages.size()==2,
            "BHJ must have one build stage and one streamed stage, with local consumers fused");
        const PlanStage *build_stage=nullptr,*probe_stage=nullptr;
        for(const auto &stage:compiled.query.stages) {
            if(stage.id==compiled.query.result_stage)probe_stage=&stage;
            else build_stage=&stage;
        }
        check(build_stage && probe_stage && build_stage->tasks.size()==std::max(size_t(1),(broadcast_build_left?left:right).files.size()) &&
            probe_stage->tasks.size()==std::max(size_t(1),(broadcast_build_left?right:left).files.size()) && build_stage->exchanges.size()==1 &&
            build_stage->exchanges[0].kind==ExchangeKind::Broadcast && build_stage->exchanges[0].buckets==1 &&
            probe_stage->exchanges.empty(),"BHJ changed the real fixed-source/build domain");
        check(captures.broadcasts.size()==1,"BHJ must capture its single actual build");
        const auto cut=compiled.result_plan.source_broadcast(captures.broadcasts.front().build,compiled.query);
        check(cut.producer==build_stage->id && cut.exchange==build_stage->exchanges[0].id &&
            cut.port==build_stage->exchanges[0].port,"lowered Broadcast witness lost the actual build cut");
        for(const auto &task:probe_stage->tasks) {
            const auto is_broadcast = [](const auto &port) { return port.kind == PartitionReadKind::Broadcast; };
            check(std::count_if(task.input_ports.begin(), task.input_ports.end(), is_broadcast) == 1,
                "BHJ task must consume exactly one broadcast input port");
            // Stage port numbers identify lowered inputs, independently of the
            // join-side position already asserted on the physical Join.
            const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(), is_broadcast);
            check(port->exchange == cut.exchange, "BHJ input points to a foreign broadcast exchange");
            check(port->inputs.size() == 1, "BHJ broadcast port does not have exactly one input");
            const auto &input=task.inputs.at(port->inputs[0]);
            check(input.producer && input.producer->stage_id==build_stage->id && input.shuffle &&
                input.shuffle->map_begin==0 && input.shuffle->map_end==build_stage->tasks.size() && input.shuffle->bucket_end==1,
                "BHJ task did not read every build map exactly once");
        }
        check(compiled.query.native_job && compiled.query.native_job->stages.size()==2,
            "BHJ lost its actual build collection Job provenance");
        unsigned builds=0;
        for(const auto &stage:compiled.query.native_job->stages)if(stage.broadcast) {
            ++builds;check(stage.exchange && !stage.shuffle_id && stage.execution_stage==build_stage->id,
                "broadcast collection Job was disguised as a ShuffleMapStage");
        }
        check(builds==1,"BHJ needs exactly one build collection ResultStage");
        auto compilation=std::make_shared<NativeJobCompilation>(*compiled.query.native_job);
        compilation->registered=[](const auto &job) {
            check(job->final_stage->parents.size()==1,"BHJ result Job lost its build parent");
            const auto build=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage->parents[0]);
            check(build && !build->active_job() && build->latest_info()->completion_time,
                "BHJ consumer started before its build ResultStage completed and unlinked");
        };
        compiled.query.native_job=std::move(compilation);
        return {std::move(compiled),false,runtime};
    }
    check(compiled.query.validation && validate_plan(compiled.query).size()==3 && compiled.query.stages.size()==3,
        "Join readers/local projection acquired extra materialization stages");
    auto expected_compilations=(projected || options_join.filter_unmatched)?4:3;
    auto compiled_sessions=services->compilations;
    if (options_join.merge) {
        // The two source computations and the ordered Join are selected
        // once. Each actual upper Project or Filter adds its own computation
        // without adding a Stage. Optimization can remove either operator.
        expected_compilations=3;
        auto input=managed;
        while (const auto narrow=cast<NativeNarrowPlanningRDD>(input)) {
            check(bool(cast<e::ProjectExec>(narrow->region())) || bool(cast<e::FilterExec>(narrow->region())),
                "SMJ fixture has an unexpected upper computation");
            ++expected_compilations;
            input=narrow->parent();
        }
        check(bool(cast<NativeJoinPlanningRDD>(input)), "SMJ fixture lost the prepared Join RDD");
        // to_rdd() opens the Sort binding sessions before lowering begins.
        compiled_sessions-=before_export;
    } else if (options_join.dialect == NativeQueryDialect::Spark401RtrimV1) {
        // RewriteCollationJoin supplies two materialized BLOBs. Neither
        // exchange can use a raw VARCHAR probe for this comparison domain.
        size_t joins = 0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if (const auto join = cast<e::joins::ShuffledHashJoinExec>(node)) {
                ++joins;
                for (const auto &keys : {join->left_keys(), join->right_keys()})
                    check(keys.size() == 1 && keys[0]->data_type() == d::LogicalType::BLOB,
                        "RTRIM Shuffle requires prepared binary keys on both sides");
            }
        });
        check(joins == 1 && before_export == 0, "RTRIM Join must shuffle prepared keys");
    } else if (left.schema.at(0).type.kind == LogicalTypeId::Varchar) {
        // One comparison probe per text Hash Exchange, before lowering.
        check(before_export == 2, "text Hash Join must qualify both Shuffle routes");
        compiled_sessions -= before_export;
    }
    check(compiled_sessions==expected_compilations,
        ("Join lowering recompiled or duplicated selected computations: expected "+
            std::to_string(expected_compilations)+", got "+std::to_string(compiled_sessions)).c_str());
    const PlanStage *join_stage=nullptr;std::map<uint32_t,const PlanStage *> maps;
    for(const auto &stage:compiled.query.stages) {
        if(stage.id==compiled.query.result_stage)join_stage=&stage;
        else maps.emplace(stage.id,&stage);
    }
    check(join_stage && maps.size()==2 && join_stage->tasks.size()==4,"Join is not two map stages and one reducer stage");
    if (options_join.dialect != NativeQueryDialect::Unspecified) {
        const auto expected = query_dialect_profile(options_join.dialect).id;
        const auto environment = capture_native_binding_environment(*connection);
        // Binary equality alone cannot distinguish PG from an unmarked Task.
        // Restore each fragment independently so no prior node can supply its settings.
        for (const auto &stage : compiled.query.stages) {
            size_t checked = 0;
            std::function<void(const NativeTaskFragment &)> inspect = [&](const NativeTaskFragment &fragment) {
                if (is_native_region(fragment)) {
                    for (const auto &node : decode_native_region(fragment).nodes) inspect(node.fragment);
                    return;
                }
                d::Connection target(runtime->database());
                (void)native_fragment_layout(target, fragment.payload);
                check(binding_dialect(target) == expected && capture_native_binding_environment(target) == environment,
                    "Join Task changed its SQL profile or frozen settings");
                ++checked;
            };
            if (stage.native_fragment) inspect(*stage.native_fragment);
            for (const auto &fragment : stage.native_variants) inspect(fragment);
            check(checked != 0, "Join stage has no inspectable native definition");
        }
    }
    std::vector<size_t> sizes;
    for(const auto &entry:maps) {
        const auto &map=*entry.second;sizes.push_back(map.tasks.size());
        check(map.exchanges.size()==1 && map.exchanges[0].kind==ExchangeKind::Hash && map.exchanges[0].buckets==4,
            "Join input lost actual Hash exchange");
    }
    std::vector<size_t> expected_maps{std::max(size_t(1),left.files.size()),std::max(size_t(1),right.files.size())};
    std::sort(expected_maps.begin(),expected_maps.end());
    std::sort(sizes.begin(),sizes.end());check(sizes==expected_maps,"Join source occurrence bag was resplit");
    for(const auto &task:join_stage->tasks) {
        check(task.inputs.size()==2 && task.input_ports.size()==2,"Join Task does not consume two real native inputs");
        for(size_t port=0;port<2;++port) {
            const auto &input=task.inputs[port];const auto &binding=task.input_ports[port];
            check(input.producer && input.shuffle && input.uri.empty() && binding.kind==PartitionReadKind::Shuffle &&
                binding.inputs==std::vector<uint32_t>{uint32_t(port)},"Join reader was replaced with ordinary materialization");
            const auto map=maps.find(input.producer->stage_id);
            check(map!=maps.end() && binding.exchange==map->second->exchanges[0].id &&
                input.shuffle->map_begin==0 && input.shuffle->map_end==map->second->tasks.size() &&
                task.partition_id && input.producer->partition==*task.partition_id && input.shuffle->bucket_end==*task.partition_id+1,
                "Join reader lost complete map domain or corresponding reducer bucket");
        }
    }
    if(projected)for(const auto &field:compiled.public_schema.fields)
        check(field.name=="duplicate","Join public result labels were replaced by private Task names");
    return {std::move(compiled),false,runtime};
}
// This extension runs in the original user batch after the default DP batch.
// It records the unhinted topology before supplying an ordinary planning hint.
class PostCBOHashHint final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<PostCBOHashHint>;
    using GCArgs=std::tuple<std::string,std::vector<std::string>>;
    static GCArgs prepare(e::PlanningOwnerAccess &,std::set<std::string> bottom) {
        return {"test.PostCBOHashHint",std::vector<std::string>(bottom.begin(),bottom.end())};
    }
public:
    PostCBOHashHint(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,std::move(std::get<0>(args))),expected_(std::make_tuple(std::move(std::get<1>(args)))) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor);expected_.Trace(visitor); }
    static std::set<std::string> sources(const c::LogicalPlan::Ptr &plan) {
        std::set<std::string> names;
        plan->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto scan=cast<c::DataSourceScanRelation>(node))
                names.insert(scan->relation()->table()->name());
        });
        return names;
    }
    Ptr apply(const Ptr &plan) const override {
        if(calls++==0) {
            size_t joins=0,bottoms=0;
            plan->foreach([&](const Ptr &node) {
                if(const auto join=cast<c::Join>(node)) {
                    ++joins;check(join->hint().is_empty(),"CBO input was hinted before the default DP batch");
                    if(sources(join).size()==2) {
                        ++bottoms;check(sources(join)==std::set<std::string>(expected_.get<0>().begin(),expected_.get<0>().end()),"default DP selected unexpected bottom Join");
                    }
                }
            });
            check(joins==2 && bottoms==1,"CBO extension did not observe actual three-source Join tree");
        }
        return plan->transform_up([](const Ptr &node)->Ptr {
            if(const auto join=cast<c::Join>(node))
                return make<c::Join>(join->left(),join->right(),join->join_type(),join->condition(),
                    c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});
            return node;
        });
    }
    mutable size_t calls=0;
private:
    c::PlanningFields<std::vector<std::string>> expected_;
};
Built compile_cbo_join(TableDefinition a,TableDefinition b,TableDefinition third,bool enabled,bool unknown,
        std::optional<int> threshold = {}, bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {auto binding=util::ThreadContext::bind_root();result.emplace(compile_cbo_join(a,b,third,enabled,unknown,threshold,true));});
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    if(unknown) { check(bool(b.statistics),"unknown CBO fixture lacks actual footer statistics");b.statistics->rows_known=false; }
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.cbo.enabled",enabled?"true":"false");
    conf->set_conf_string("spark.sql.cbo.joinReorder.enabled",enabled?"true":"false");
    if (threshold) conf->set_conf_string("spark.sql.cbo.joinReorder.dp.threshold", std::to_string(*threshold));
    conf->set_conf_string("spark.sql.adaptive.enabled","false");
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    auto extension=make<PostCBOHashHint>(enabled && !unknown && (!threshold || *threshold >= 3)?
        std::set<std::string>{"cbo_b","cbo_c"}:std::set<std::string>{"cbo_a","cbo_b"});
    auto experimental=make<sql::ExperimentalMethods>();
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {extension});
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;
    options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        experimental,make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("cbo_a",a);
    for(const auto &item:std::vector<std::pair<std::string,TableDefinition>>{{"cbo_b",b},{"cbo_c",third}}) {
        const auto id=uint32_t(query.relational->relations.size()+1);
        TableDefinition bound({},item.second.schema);bound.snapshot=item.second.snapshot;
        query.relational->relations.push_back({id,item.first,item.first,bound});
        query.native_blocks[0].inputs.push_back({id,0,item.first,item.second.schema});
    }
    auto &block=query.native_blocks[0];
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",
        test::query_column(query,1,"key"),test::query_column(query,2,"key"))});
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,3,4,NativeJoinKind::Inner,comparison_expression("=",
        test::query_column(query,2,"value"),test::query_column(query,3,"key"))});
    block.join_root=5;
    test::query_outputs(query,{{"payload_a",test::query_column(query,1,"value")},
        {"payload_b",test::query_column(query,2,"value")},{"payload_c",test::query_column(query,3,"value")}});
    auto logical=build_catalyst_query(*connection,query,make_native_fixed_read_builder(access,{{"cbo_a",a},{"cbo_b",b},{"cbo_c",third}}));
    const auto public_output=logical->output();
    auto qe=session->execute_plan(logical);
    const auto optimized=qe->optimized_plan();
    check(extension->calls>0,"post-DP hint extension did not execute in default optimizer");
    std::vector<Borrow<c::Scan>> scans;
    optimized->foreach([&](const c::LogicalPlan::Ptr &node) {
        if(const auto scan=cast<c::DataSourceScanRelation>(node))scans.push_back(scan->scan());
    });
    check(scans.size()==3,"CBO must consume three actual fixed Scan statistics producers");
    const auto output=optimized->output();
    check(output.size()==public_output.size(),"CBO lost public projection width");
    for(size_t i=0;i<output.size();++i)
        check(output[i]->expr_id()==public_output[i]->expr_id() && output[i]->data_type()==public_output[i]->data_type(),
            "CBO changed public output ExprId/type");
    const auto view=qe->to_rdd();
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Shuffle/Join export fabricated supported direct Task compilation");
    const auto managed=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"CBO did not execute actual QueryExecution SQLExecutionRDD");
    size_t actual_joins=0;
    qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
        if(cast<e::joins::ShuffledHashJoinExec>(node))++actual_joins;
    });
    check(actual_joins==2,"post-DP original hints did not select two actual shuffled hash Joins");
    const auto root=managed;
    check(root && root->get_num_partitions()==4,"CBO changed top Join reducer domain");
    auto compiled=lower_native_rdd_execution(view,{p::PlanId(190),0},p::SessionId(191));
    check(compiled.query.validation && validate_plan(compiled.query).size()==5 && compiled.query.stages.size()==5,
        "CBO chain did not retain three sources and two necessary Join Stages");
    size_t two_input_stages=0,hash_exchanges=0;
    for(const auto &stage:compiled.query.stages) {
        if(stage.tasks.front().inputs.size()==2) {
            ++two_input_stages;check(stage.tasks.size()==4,"CBO Join lost four reducer Tasks");
            for(const auto &task:stage.tasks) {
                check(task.inputs.size()==2 && task.input_ports.size()==2 && task.partition_id,
                    "CBO Join Task lost two actual input ports or reducer identity");
                for(size_t port=0;port<task.inputs.size();++port) {
                    const auto &input=task.inputs[port];
                    const auto &read=task.input_ports[port];
                    check(input.shuffle && input.producer && input.shuffle->map_begin==0,
                        "CBO Join input lost actual Hash map domain");
                    const auto producer=std::find_if(compiled.query.stages.begin(),compiled.query.stages.end(),
                        [&](const PlanStage &candidate){return candidate.id==input.producer->stage_id;});
                    check(producer!=compiled.query.stages.end() && input.shuffle->map_end==producer->tasks.size() &&
                        producer->exchanges.size()==1 && read.kind==PartitionReadKind::Shuffle &&
                        read.exchange==producer->exchanges[0].id && read.inputs==std::vector<uint32_t>{uint32_t(port)} &&
                        input.producer->partition==*task.partition_id && input.shuffle->bucket_end==*task.partition_id+1,
                        "CBO Join input omitted a producer map, read port or reducer bucket");
                }
            }
        }
        for(const auto &exchange:stage.exchanges) {
            ++hash_exchanges;
            check(exchange.kind==ExchangeKind::Hash && exchange.buckets==4,"CBO chain inserted an unnecessary non-Hash boundary");
        }
    }
    check(two_input_stages==2 && hash_exchanges==4,"CBO chain did not retain two joins and four necessary Hash exchanges");
    return {std::move(compiled),false,runtime,scans.size()};
}
void run_cbo_join(const Directory &directory,DuckDBExecutor &oracle,const TableDefinition &a,const TableDefinition &b,
        const std::string &left,const std::string &right,const Endpoint &first,const Endpoint &second) {
    const auto file=directory.path/"cbo-c.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (200::BIGINT,7::BIGINT),(200,NULL),(NULL,NULL))t(key,value)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const auto third=discover_parquet_table({file});
    check(a.statistics && b.statistics && third.statistics && a.statistics->rows_known && b.statistics->rows_known &&
        third.statistics->rows_known && a.statistics->rows>b.statistics->rows && b.statistics->rows>third.statistics->rows,
        "CBO inputs must retain actual distinct footer row counts");
    std::vector<Built> plans;
    plans.push_back(compile_cbo_join(a,b,third,false,false));
    plans.push_back(compile_cbo_join(a,b,third,true,false));
    plans.push_back(compile_cbo_join(a,b,third,true,true));
    for(const auto &built:plans) {
        check(built.owner_closed && built.runtime.expired(),"CBO EP retained planning roots");
        check(built.owner_closed && built.cbo_scans==3,"CBO EP retained a planning Scan/provider root");
    }
    const auto expected="SELECT a.value,b.value,c.value FROM "+left+" a JOIN "+right+
        " b ON a.key=b.key JOIN read_parquet("+sql_string(file.string())+") c ON b.value=c.key";
    size_t total_selected=0;
    const auto execute = [&](const Built &built, size_t iteration) {
        test::RegisteredCoordinator coordinator(directory.path/("cbo-join-"+std::to_string(iteration)),{first,second});
        const auto start = std::chrono::steady_clock::now();
        const auto result=coordinator.execute(built.execution.query);
        const auto elapsed = std::chrono::steady_clock::now() - start;
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "CBO reordered network Join/replay changed NULL/duplicate full row bag");
        const auto schema=discover_parquet_table({result}).schema;
        check(schema.size()==built.execution.public_schema.fields.size(),"CBO public schema width changed");
        for(size_t i=0;i<schema.size();++i)
            check(decode_duckdb_type(schema[i].type).EqualsIncludingCollation(built.execution.public_schema.fields[i].data_type),"CBO network schema changed output type");
        std::map<uint32_t,std::set<uint32_t>> selected;size_t attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        size_t planned=0;
        for(const auto &stage:built.execution.query.stages) {
            planned+=stage.tasks.size();
            check(selected[stage.id].size()==stage.tasks.size(),"CBO lost complete selected Stage Task domain");
            for(const auto &task:stage.tasks)check(selected[stage.id].count(task.id)==1,"CBO changed selected Task IDs");
        }
        check(planned==14 && selected.size()==built.execution.query.stages.size() && attempts==planned,"CBO duplicated selected Task attempts or changed three source bags");
        total_selected+=attempts;
        return std::make_pair(coordinator.query_id(), elapsed);
    };
    for (size_t iteration = 0; iteration < 4; ++iteration)
        execute(plans[iteration == 3 ? 1 : iteration], iteration);
    std::cout<<"CBO three-source off/on/unknown plus on replay: 4 executions, "<<total_selected<<" selected Tasks\n";
    // Fresh planning owners, same workers and fixed four-bucket Shuffle Hash
    // strategy. Round zero warms both settings. No timing is a pass criterion.
    for (int round = 0; round <= 4; ++round) {
        for (int position = 0; position < 2; ++position) {
            const int threshold = 2 + (round + position) % 2;
            const auto start = std::chrono::steady_clock::now();
            const auto built = compile_cbo_join(a, b, third, true, false, threshold);
            const auto planning = std::chrono::steady_clock::now() - start;
            check(built.owner_closed && built.runtime.expired() && built.cbo_scans == 3,
                  "budget comparison retained planning roots or lost scan statistics");
            const auto [id, execution] = execute(built, 4 + 2 * round + position);
            for (const auto &stage : built.execution.query.stages) {
                if (stage.tasks.front().inputs.size() != 2 || stage.exchanges.empty()) continue;
                std::cout << "join_budget round=" << round << " threshold=" << threshold
                          << " query=" << id << " intermediate_stage=" << stage.id
                          << " plan_ns=" << std::chrono::duration_cast<std::chrono::nanoseconds>(planning).count()
                          << " execute_ns=" << std::chrono::duration_cast<std::chrono::nanoseconds>(execution).count()
                          << std::endl;
            }
        }
    }
}

enum class BroadcastGrouping { None, Stream, Build };
struct ComputedMergeCase {
    bool aggregate = false;
    bool different_key = false;
    bool empty = false;
    bool grouped_final = false;
    bool cleanup_off = false;
    bool left_outer = false;
    BroadcastGrouping broadcast = BroadcastGrouping::None;
};
// Reuse the ordinary MERGE-hint planner and the real fixed-source/Worker path.
Built compile_computed_merge(const TableDefinition &left, const TableDefinition &right,
        const ComputedMergeCase &scenario, bool owner_call = false) {
    if (!owner_call) {
        e::PlanningHeapHost host;
        std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto binding = util::ThreadContext::bind_root();
            result.emplace(compile_computed_merge(left, right, scenario, true));
        });
        host.collect();
        host.close();
        result->owner_closed = true;
        return std::move(*result);
    }
    const auto [aggregate, different_key, empty, grouped_final, cleanup_off, left_outer, broadcast] = scenario;
    const bool with_broadcast = broadcast != BroadcastGrouping::None;
    auto access = e::CurrentAccess::get();
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    // This helper is used only by the inner SMJ composition/replay matrix.
    context->set_call_site(util::CallSite{"compile_computed_merge fixture", __FILE__});
    auto services = Services::create(runtime, context);
    auto connection_owner = NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection = connection_owner.get();
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
    conf->set_conf_string("spark.sql.adaptive.enabled", "false");
    conf->set_conf_string("spark.sql.shuffle.partitions", "4");
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions = 4;
    options.preparations.requirements.num_shuffle_partitions = 4;
    options.preparations.requirements.default_num_shuffle_partitions = 4;
    if (cleanup_off) {
        options.preparations.remove_redundant_projects = false;
        options.preparations.ordering_aware_limit_offset = false;
        options.preparations.replace_hash_with_sort_aggregate = false;
        options.preparations.remove_redundant_sorts = false;
        options.preparations.remove_redundant_window_group_limits = false;
        options.preparations.optimize_out_repartition = false;
        options.preparations.exchange_reuse = false;
    }
    auto session = NativeReadSession::create(access, connection_owner, make_bound_native_read_catalog(access),
        make<Hints>(), c::NativeSQLConfLease::acquire(conf), make<sql::ExperimentalMethods>(),
        make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
        make_native_read_log_diagnostics(access), NativeReadCachePolicy::DisabledRegistration, options);

    auto query = test::scan_query_fixture("computed_left", left);
    TableDefinition bound({}, right.schema);
    bound.snapshot = right.snapshot;
    query.relational->relations.push_back({2, "computed_right", "r", bound});
    const auto key = test::query_column(query, 1, "key");
    if (empty)
        query.native_blocks[0].filter = comparison_expression("=", key, integer_expression(-999));
    if (aggregate) {
        auto &child = query.native_blocks[0];
        child.aggregation = true;
        child.groups = {key};
        child.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
        test::query_outputs(query, {{"key", key}, {"value", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
    } else {
        auto &child = query.native_blocks[0];
        child.inputs.push_back({2, 0, "r", right.schema});
        child.joins.push_back({2, 0, 0, NativeJoinKind::Inner, {}});
        child.joins.push_back({0, 1, 2, left_outer ? NativeJoinKind::Left : NativeJoinKind::Inner,
            comparison_expression("=", key, bind_column(2, "r", right.schema, "key"))});
        child.join_root = 3;
        test::query_outputs(query, {{"key", key}, {"value", bind_column(2, "r", right.schema, "value")}});
    }
    if (with_broadcast) {
        check(!aggregate, "broadcast probe must be a Join");
        query.relational->relations.push_back({3, "computed_build", "b", bound});
        auto &child = query.native_blocks[0];
        child.inputs.push_back({3, 0, "b", right.schema});
        child.joins.push_back({3, 0, 0, NativeJoinKind::Inner, {}});
        child.joins.push_back({0, 3, 4, NativeJoinKind::Inner, comparison_expression("=",
            key, bind_column(3, "b", right.schema, "key"))});
        child.join_root = 5;
    }
    if (grouped_final) {
        check(!aggregate, "grouped Final fixture requires the actual Join as its input");
        auto &child = query.native_blocks[0];
        const auto group = broadcast == BroadcastGrouping::Build ? bind_column(3, "b", right.schema, "key") :
            different_key ? bind_column(2, "r", right.schema, "value") : key;
        child.aggregation = true;
        child.groups = {group};
        child.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
        test::query_outputs(query, {{"key", group},
            {"value", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
    } else {
        query.native_blocks[0].parent = 2;
        const auto child_schema = query.native_blocks[0].output_schema;
        NativeQueryBlock outer;
        outer.inputs = {{0, 1, "d", child_schema}, {2, 0, "r", right.schema}};
        outer.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}, {2, 0, 0, NativeJoinKind::Inner, {}},
            {0, 1, 2, NativeJoinKind::Inner, comparison_expression("=",
                bind_column(1, "d", child_schema, different_key ? "value" : "key"),
                bind_column(2, "r", right.schema, "key"))}};
        outer.join_root = 3;
        outer.projections = {{"key", bind_column(1, "d", child_schema, "key")},
            {"value", bind_column(1, "d", child_schema, "value")},
            {"right_value", bind_column(2, "r", right.schema, "value")}};
        for (const auto &projection : outer.projections)
            outer.output_schema.push_back({uint32_t(outer.output_schema.size() + 1), projection.name,
                projection.expression->type, projection.expression->nullable});
        query.native_blocks.push_back(std::move(outer));
        query.native_root = 2;
    }
    auto logical = build_catalyst_query(*connection, query,
        make_native_fixed_read_builder(access, {{"computed_left", left}, {"computed_right", right}, {"computed_build", right}}));
    const auto public_output = logical->output();
    logical = logical->transform_up([with_broadcast](const c::LogicalPlan::Ptr &node) -> c::LogicalPlan::Ptr {
        if (const auto join = cast<c::Join>(node))
            return make<c::Join>(join->left(), join->right(), join->join_type(), join->condition(),
                c::JoinHint{{}, c::HintInfo{with_broadcast && cast<c::Join>(join->left()) ?
                    c::BROADCAST : c::SHUFFLE_MERGE}});
        return node;
    });
    auto qe = session->execute_plan(logical);
    const auto prepared = qe->executed_plan();
    check(e::exchange::ValidateRequirements::validate(*prepared),
        "computed SMJ must satisfy actual distribution and ordering requirements");
    const auto view = qe->to_rdd();
    auto root = cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    while (const auto narrow = cast<NativeNarrowPlanningRDD>(root)) root = narrow->parent();
    if (grouped_final) {
        const auto final = cast<NativeAggregatePlanningRDD>(root);
        check(bool(final), "Join grouping must retain its actual aggregate consumer");
        const auto phase = final->phase_binding();
        const bool complete = phase->phase() == c::AggregateMode::Complete;
        const bool local = !different_key && !left_outer && broadcast != BroadcastGrouping::Build;
        check(complete ? local && !cleanup_off : phase->phase() == c::AggregateMode::Final,
            "only the existing optional sorted rewrite may replace local Partial/Final with Complete");
        if (!complete)
            check(bool(phase->local_partial_producer()) == local,
                "only a co-located Inner SMJ grouping may keep the actual local Partial producer");
        if (local) {
            check(phase->inherits_group_hash(),
                "local aggregation must preserve its complete grouped Hash certificate");
            auto input = complete ? final->parent() : phase->local_partial_producer()->parent();
            while (const auto narrow = cast<NativeNarrowPlanningRDD>(input)) input = narrow->parent();
            if (with_broadcast) {
                const auto bhj = cast<NativeBroadcastJoinPlanningRDD>(input);
                check(bhj && !bhj->region()->output_ordering().empty() && bhj->get_num_partitions() == 4,
                    "stream grouping must consume an ordered, four-partition broadcast Join");
                input = bhj->stream();
                while (const auto narrow = cast<NativeNarrowPlanningRDD>(input)) input = narrow->parent();
            }
            const auto producer = cast<NativeJoinPlanningRDD>(input);
            check(producer && cast<e::joins::SortMergeJoinExec>(producer->region()) &&
                input->get_num_partitions() == final->get_num_partitions(),
                "local Partial/Final must retain the actual same-domain SMJ producer");
        }
    } else {
        const auto join = cast<NativeJoinPlanningRDD>(root);
        check(join && cast<e::joins::SortMergeJoinExec>(join->region()),
            "computed consumer must be an actual SortMergeJoin RDD");
        join->validate_inputs();
        check(join->computed_input(false) == !different_key && !join->computed_input(true),
            "same-key SMJ must retain its computed parent; a changed key must receive a real Shuffle");
        if (!different_key) {
            auto parent = join->left_input();
            while (const auto narrow = cast<NativeNarrowPlanningRDD>(parent)) parent = narrow->parent();
            check(aggregate ? bool(cast<NativeAggregatePlanningRDD>(parent)) :
                with_broadcast ? bool(cast<NativeBroadcastJoinPlanningRDD>(parent)) : bool(cast<NativeJoinPlanningRDD>(parent)),
                "computed SMJ must retain the actual aggregate, broadcast or inner Join computation");
            check(parent->get_num_partitions() == join->get_num_partitions(),
                "computed SMJ changed its parent's reducer domain");
        }
    }
    auto compiled = lower_native_rdd_execution(view, {p::PlanId(192), 0}, p::SessionId(193));
    check(compiled.query.validation && !compiled.query.stages.empty(),
        "computed SMJ must produce a validated actual Stage/Task graph");
    // Alias cleanup may remap an ExprId before physical planning. Lowering
    // must carry the prepared output identities, and retain the SQL schema.
    const auto prepared_output = prepared->output();
    check(prepared_output.size() == public_output.size() && compiled.output_expr_ids.size() == public_output.size(),
        "computed SMJ changed output width");
    for (size_t index = 0; index < public_output.size(); ++index)
        check(compiled.output_expr_ids[index] == prepared_output[index]->expr_id(),
            "computed SMJ lowering changed prepared output identity or order");
    check(compiled.public_schema.fields.size() == public_output.size(),
        "computed SMJ public schema width differs from its output");
    for (size_t index = 0; index < public_output.size(); ++index)
        check(compiled.public_schema.fields[index].name == public_output[index]->name() &&
            compiled.public_schema.fields[index].data_type.EqualsIncludingCollation(public_output[index]->data_type()) &&
            compiled.public_schema.fields[index].nullable == public_output[index]->nullable(),
            "computed SMJ changed public output name, type or nullability");
    return {std::move(compiled), false, runtime};
}

void run_computed_merge(const Directory &directory, DuckDBExecutor &oracle,
        const TableDefinition &left, const std::string &left_sql,
        const std::string &source_right_sql, const Endpoint &first, const Endpoint &second) {
    // Keep changed-key results nonempty: value=4 differs from key=2 and
    // matches a real outer key. Retain the original NULL and duplicate rows.
    const auto file = directory.path / "computed-smj-right.parquet";
    oracle.query("COPY (SELECT * FROM " + source_right_sql +
        " UNION ALL SELECT 2::BIGINT,4::BIGINT) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
    const auto right = discover_parquet_table({file});
    const auto right_sql = "read_parquet(" + sql_string(file.string()) + ")";
    for (unsigned producer : {0U, 1U, 2U}) {
        const bool aggregate = producer == 1, broadcast = producer == 2;
        size_t compatible_exchanges = 0;
        for (unsigned mode : {0U, 1U, 2U}) {
            const bool different_key = mode == 1, empty = mode == 2;
            ComputedMergeCase scenario{aggregate, different_key, empty};
            if (broadcast) scenario.broadcast = BroadcastGrouping::Stream;
            const auto built = compile_computed_merge(left, right, scenario);
            check(built.owner_closed && built.runtime.expired(),
                "computed SMJ artifact retained its planning owner");
            size_t exchanges = 0, broadcasts = 0;
            for (const auto &stage : built.execution.query.stages)
                for (const auto &exchange : stage.exchanges) {
                    if (exchange.kind == ExchangeKind::Broadcast) { ++broadcasts; continue; }
                    check(exchange.kind == ExchangeKind::Hash, "computed SMJ inserted an unrelated Exchange");
                    ++exchanges;
                }
            check(broadcasts == size_t(broadcast), "computed SMJ must retain exactly its declared broadcast");
            if (mode == 0) compatible_exchanges = exchanges;
            if (different_key)
                check(exchanges > compatible_exchanges, "changed computed Join key must add a required Hash Exchange");
            const auto input = left_sql + (empty ? " WHERE key=-999" : "");
            const auto child = aggregate ?
                "SELECT key,count(*) AS value FROM " + input + " GROUP BY key" :
                "SELECT l.key,r.value FROM " + left_sql + " l JOIN " + right_sql +
                    " r ON l.key=r.key" + (broadcast ? " JOIN " + right_sql + " b ON l.key=b.key" : "") +
                    (empty ? " WHERE l.key=-999" : "");
            const auto expected = "SELECT d.key,d.value,r.value FROM (" + child + ") d JOIN " +
                right_sql + " r ON d." + (different_key ? "value" : "key") + "=r.key";
            const auto expected_rows = oracle.query("SELECT * FROM (" + expected + ") expected");
            check(empty ? expected_rows.rows == 0 : expected_rows.rows > 0,
                "computed SMJ fixture must distinguish nonempty routing from runtime-empty input");
            for (unsigned replay : {0U, 1U}) {
                test::RegisteredCoordinator coordinator(directory.path /
                    ("computed-smj-" + std::to_string(producer) + "-" + std::to_string(mode) + "-" +
                     std::to_string(replay)), {first, second});
                const auto result = coordinator.execute(built.execution.query);
                const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
                check(oracle.query("WITH e AS MATERIALIZED (" + expected + "),a AS MATERIALIZED (" + actual +
                    ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL "
                    "(SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
                    "computed SMJ/replay changed NULL, duplicate or empty input row bags");
                std::map<uint32_t, std::set<uint32_t>> selected;
                size_t attempts = 0;
                for (const auto &attempt : coordinator.attempts()) if (attempt.state == "selected") {
                    ++attempts;
                    check(selected[attempt.identity.stage_id].insert(attempt.identity.task_id).second,
                        "computed SMJ selected one Task more than once");
                }
                size_t declared = 0;
                for (const auto &stage : built.execution.query.stages) {
                    declared += stage.tasks.size();
                    check(selected[stage.id].size() == stage.tasks.size(),
                        "computed SMJ omitted part of a declared Stage");
                    for (const auto &task : stage.tasks)
                        check(selected[stage.id].count(task.id) == 1,
                            "computed SMJ selected a different Task domain");
                }
                check(attempts == declared && selected.size() == built.execution.query.stages.size(),
                    "computed SMJ dispatched an undeclared selected Task");
            }
        }
    }
    for (unsigned mode : {0U, 1U, 2U, 3U, 4U, 5U, 6U}) {
        ComputedMergeCase scenario;
        scenario.grouped_final = true;
        scenario.cleanup_off = mode != 0;
        scenario.empty = mode == 2;
        scenario.different_key = mode == 3;
        scenario.left_outer = mode == 4;
        if (mode == 5) scenario.broadcast = BroadcastGrouping::Stream;
        if (mode == 6) scenario.broadcast = BroadcastGrouping::Build;
        const auto built = compile_computed_merge(left, right, scenario);
        check(built.owner_closed && built.runtime.expired(),
            "SMJ grouped Final artifact retained its planning owner");
        size_t exchanges = 0, broadcasts = 0;
        for (const auto &stage : built.execution.query.stages)
            for (const auto &exchange : stage.exchanges) {
                if (exchange.kind == ExchangeKind::Broadcast) {
                    ++broadcasts;
                    continue;
                }
                check(exchange.kind == ExchangeKind::Hash,
                    "SMJ grouped Final inserted an unrelated Exchange");
                ++exchanges;
            }
        const bool with_broadcast = scenario.broadcast != BroadcastGrouping::None;
        const bool build_key = scenario.broadcast == BroadcastGrouping::Build;
        check(broadcasts == (with_broadcast ? 1U : 0U), "grouped Join lost its actual broadcast build");
        check(exchanges == (scenario.different_key || scenario.left_outer || build_key ? 3U : 2U),
            "only a certified stream grouping may reuse the SMJ input distribution");
        if (scenario.broadcast == BroadcastGrouping::Stream) {
            // The local Sort must not make a contradictory Hash layout valid.
            auto invalid = static_cast<const ExecutionPlan &>(built.execution.query);
            for (auto &stage : invalid.stages)
                for (auto &exchange : stage.exchanges)
                    if (exchange.kind == ExchangeKind::Hash) ++exchange.buckets;
            bool rejected = false;
            try {
                (void)validate_plan(invalid);
            } catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()).find("exchange/task layout mismatch") != std::string::npos;
            }
            check(rejected, "stream grouping accepted an Exchange inconsistent with its actual writer");
        }
        const std::string group = build_key ? "b.key" : scenario.different_key ? "r.value" : "l.key";
        const auto expected = "SELECT " + group + ",count(*) FROM " + left_sql + " l " +
            (scenario.left_outer ? "LEFT JOIN " : "JOIN ") + right_sql + " r ON l.key=r.key" +
            (with_broadcast ? " JOIN " + right_sql + " b ON l.key=b.key" : "") +
            (scenario.empty ? " WHERE l.key=-999" : "") + " GROUP BY " + group;
        const auto expected_rows = oracle.query(expected);
        check(scenario.empty ? expected_rows.rows == 0 : expected_rows.rows > 0,
            "SMJ grouping oracle must distinguish populated groups and runtime emptiness");
        for (unsigned replay : {0U, 1U}) {
            test::RegisteredCoordinator coordinator(directory.path /
                ("smj-grouped-final-" + std::to_string(mode) + "-" + std::to_string(replay)), {first, second});
            const auto result = coordinator.execute(built.execution.query);
            const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
            check(oracle.query("WITH e AS MATERIALIZED (" + expected + "),a AS MATERIALIZED (" + actual +
                ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL "
                "(SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
                "SMJ local Final/replay changed grouped counts, NULLs, duplicate multiplicity or empty input");
            std::map<uint32_t, std::set<uint32_t>> selected;
            size_t attempts = 0, declared = 0;
            for (const auto &attempt : coordinator.attempts()) if (attempt.state == "selected") {
                ++attempts;
                check(selected[attempt.identity.stage_id].insert(attempt.identity.task_id).second,
                    "SMJ local Final selected a Task twice");
            }
            for (const auto &stage : built.execution.query.stages) {
                declared += stage.tasks.size();
                check(selected[stage.id].size() == stage.tasks.size(),
                    "SMJ local Final lost a declared partition");
                for (const auto &task : stage.tasks)
                    check(selected[stage.id].count(task.id) == 1, "SMJ local Final changed selected Task IDs");
            }
            check(attempts == declared && selected.size() == built.execution.query.stages.size(),
                "SMJ local Final dispatched undeclared selected Tasks");
        }
    }
}

void run_join(const Directory &directory,bool merge=false) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"left-a.parquet",b=directory.path/"left-b.parquet";
    const auto cfile=directory.path/"right-a.parquet",dfile=directory.path/"right-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,25::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,99::BIGINT),(1,NULL),(2,200),(2,200))t(key,value)) TO "+sql_string(cfile.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,250::BIGINT),(4,400))t(key,value)) TO "+sql_string(dfile.string())+" (FORMAT PARQUET)");
    const auto left=discover_parquet_table({a,b,a}),right=discover_parquet_table({cfile,dfile});
    JoinCase options;options.merge=merge;
    const auto projected=compile_join(left,right,true,options),bare=compile_join(left,right,false,options);
    check(projected.owner_closed && projected.runtime.expired() && bare.owner_closed && bare.runtime.expired(),
        "Join EP retained compilation owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    const auto l="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const auto r="read_parquet(["+sql_string(cfile.string())+","+sql_string(dfile.string())+"])";
    for(unsigned iteration=0;iteration<3;++iteration) {
        const bool no_project=iteration==2;
        test::RegisteredCoordinator coordinator(directory.path/("join-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(no_project?bare.execution.query:projected.execution.query);
        const auto expected=std::string("SELECT ")+(no_project?"l.key,l.value,r.key,r.value":"l.value,r.value,l.key")+
            " FROM "+l+" l JOIN "+r+" r ON l.key=r.key";
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "network shuffled Join/replay changed NULL keys, duplicate multiplicities or projection ordinals");
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
        check(selected==9,"Join did not dispatch exactly five maps and four two-input reducer Tasks");
    }
    if(!merge) {
        check(left.statistics && right.statistics && left.statistics->rows_known &&
            right.statistics->rows_known && left.statistics->rows>right.statistics->rows,
            "no-hint Join fixture requires unequal known row counts");
        // The child filters estimate logical rows of two BIGINTs. Stored Parquet
        // bytes are deliberately absent from a fixed scan's Catalyst statistics.
        const auto threshold=static_cast<int64_t>(right.statistics->rows)*24;
        JoinCase broadcast;
        broadcast.no_hint=true;
        broadcast.broadcast=true;
        broadcast.broadcast_threshold=threshold;
        const auto right_build=compile_join(left,right,true,broadcast);
        broadcast.build_left=true;
        const auto left_build=compile_join(right,left,true,broadcast);
        JoinCase no_broadcast;
        no_broadcast.no_hint=true;
        no_broadcast.merge=true;
        no_broadcast.broadcast_threshold=-1;
        const auto sort_merge=compile_join(left,right,true,no_broadcast);
        const auto verify=[&](const Built &built,const std::string &name,const std::string &lhs,const std::string &rhs,
                const std::string &predicate = "l.key=r.key") {
            test::RegisteredCoordinator coordinator(directory.path/name,{first.endpoint(),second.endpoint()});
            const auto output=coordinator.execute(built.execution.query);
            const auto expected="SELECT l.value,r.value,l.key FROM "+lhs+" l JOIN "+rhs+" r ON "+predicate;
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "distributed Join changed keys, output ordinals or duplicate multiplicities");
        };
        verify(right_build,"automatic-build-right",l,r);
        verify(left_build,"automatic-build-left",r,l);
        verify(sort_merge,"automatic-broadcast-disabled",l,r);
        run_cbo_join(directory,oracle,left,right,l,r,first.endpoint(),second.endpoint());

        // Independent single-engine oracle, same two Workers. A leading or
        // trailing space is data. NULL never matches under ordinary equality.
        const auto text_a = directory.path / "keys-a.parquet", text_b = directory.path / "keys-b.parquet";
        oracle.query("COPY (SELECT * FROM (VALUES ('a',1::BIGINT),('a',2),('A',3),(' a',4),('a ',5),(NULL,6)) "
            "t(key,value)) TO " + sql_string(text_a.string()) + " (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM (VALUES ('a',11::BIGINT),('a ',12),(NULL,13)) "
            "t(key,value)) TO " + sql_string(text_b.string()) + " (FORMAT PARQUET)");
        const auto text_left = discover_parquet_table({text_a}), text_right = discover_parquet_table({text_b});
        const auto text_l = "read_parquet(" + sql_string(text_a.string()) + ")";
        const auto text_r = "read_parquet(" + sql_string(text_b.string()) + ")";
        check(oracle.query("SELECT * FROM " + text_l + " l JOIN " + text_r + " r ON l.key=r.key").rows == 3,
            "binary VARCHAR oracle must distinguish case and both space positions");
        for (auto dialect : {NativeQueryDialect::Spark401V1, NativeQueryDialect::Postgres174V1}) {
            JoinCase text;
            text.dialect = dialect;
            const auto candidate = compile_join(text_left, text_right, true, text);
            const auto label = dialect == NativeQueryDialect::Spark401V1 ? "text-spark" : "text-pg";
            verify(candidate, label, text_l, text_r);
        }
        JoinCase trimmed;
        trimmed.dialect = NativeQueryDialect::Spark401RtrimV1;
        const auto candidate = compile_join(text_left, text_right, true, trimmed);
        // Three matching left rows and two right rows, preserving both
        // original spellings, duplicates and ordinary NULL semantics.
        verify(candidate, "text-rtrim", text_l, text_r, "l.value IN (1,2,5) AND r.value IN (11,12)");
    }
}
// Expected bags come from independent SQL, following Spark OuterJoinSuite's
// NULL/duplicate/residual-ON contract. Ordinary nodes remain in one Join Task.
void check_broadcast_job_lifecycle(const NativeRDDExecution &execution,const fs::path &directory) {
    const auto snapshot=make_plan_snapshot(execution.query,"broadcast-build-lifecycle");
    const auto build=std::find_if(execution.query.native_job->stages.begin(),execution.query.native_job->stages.end(),
        [](const auto &stage){return stage.broadcast;});
    check(build!=execution.query.native_job->stages.end(),"broadcast lifecycle needs actual build provenance");
    const auto planned=std::find_if(snapshot->plan().stages.begin(),snapshot->plan().stages.end(),
        [&](const auto &stage){return stage.id==build->execution_stage;});
    check(planned != snapshot->plan().stages.end() && !planned->tasks.empty(), "missing broadcast build tasks");
    std::vector<uint32_t> missing;for(const auto &task:planned->tasks)missing.push_back(task.id);
    enum class Scenario { Complete, Cancel, Shared };
    for (auto scenario : {Scenario::Complete, Scenario::Cancel, Scenario::Shared}) {
        const bool cancel = scenario == Scenario::Cancel;
        const bool shared = scenario == Scenario::Shared;
        const auto path = directory / (cancel ? "cancel" : shared ? "shared" : "complete");
        fs::create_directories(path);
        auto compilation = execution.query.native_job;
        if (shared) {
            // Exercise the metadata consumer with two source Jobs over the same
            // physical build. The actual Join compiler emits only one here.
            auto copy = std::make_shared<NativeJobCompilation>(*compilation);
            auto second = *build;
            second.id = int32_t(copy->stages.size());
            copy->stages.push_back(second);
            compilation = std::move(copy);
        }
        auto outputs=std::make_shared<StageOutputTracker>(snapshot,snapshot->query(),snapshot->sha256(),path);
        constexpr size_t event_tail_bytes = 1U << 20;
        AsyncLogFile log(path/"events.log", event_tail_bytes);
        NativeJobExecution owner(compilation, snapshot, outputs, log);
        std::shared_ptr<const scheduler::ActiveJob> final_job;
        try {
            owner.before_begin(snapshot,planned->id,1,missing);
            rejects([&]{owner.stage_completed(planned->id,1);});
            check(!owner.job(),"build preparation must not publish/register the final Result Job");
            if(!cancel) {
                const auto select=[&](uint32_t task,uint32_t attempt) {
                    ResultManifest manifest;manifest.identity={snapshot->query(),planned->id,task,attempt};
                    manifest.outputs.push_back({0,"/metadata/build-"+std::to_string(task),0,32});
                    outputs->register_selected(test::selected_output(manifest));
                };
                for(auto task:missing)select(task,0);
                outputs->commit(planned->id,1);owner.stage_completed(planned->id,1);
                rejects([&] { owner.stage_completed(planned->id, 1); }, "duplicate build completion");
                const auto prior = outputs->materialization_snapshot(planned->id);
                const auto selected=outputs->find(planned->id,missing[0])->local.identity;
                check(outputs->invalidate(selected),"broadcast lifecycle did not invalidate the actual selected Attempt");
                owner.before_begin(snapshot,planned->id,2,{missing[0]});
                rejects([&] { owner.stage_completed(planned->id, 2); }, "invalidated build");
                select(missing[0], 1);
                rejects([&] { owner.stage_completed(planned->id, 2); }, "uncommitted replacement");
                outputs->commit(planned->id, 2);
                const auto current = outputs->materialization_snapshot(planned->id);
                check(current != prior && current->generation > prior->generation,
                    "broadcast rebuild reused the invalidated generation");
                rejects([&] { owner.stage_completed(planned->id, 1); }, "stale build round");
                owner.stage_completed(planned->id, 2);
                const auto result=std::find_if(snapshot->plan().stages.begin(),snapshot->plan().stages.end(),
                    [&](const auto &stage){return stage.id==snapshot->plan().result_stage;});
                std::vector<uint32_t> tasks;for(const auto &task:result->tasks)tasks.push_back(task.id);
                owner.before_begin(snapshot,result->id,1,tasks);
                const auto job=owner.job();final_job=job;
                check(job && job->final_stage->parents.size()==1,"broadcast lifecycle lost final Job parent");
                const auto collection=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage->parents[0]);
                check(collection && !collection->active_job() && collection->native_round()==std::optional<uint64_t>(2) &&
                    collection->latest_info()->completion_time,"broadcast rebuild did not finish/unlink its collection Job");
            }
            outputs->retire();owner.close(std::make_exception_ptr(Cancelled()));owner.close({});
            if(final_job) {
                const auto result=std::dynamic_pointer_cast<scheduler::ResultStage>(final_job->final_stage);
                const auto collection=std::dynamic_pointer_cast<scheduler::ResultStage>(result->parents[0]);
                check(result && collection && !result->active_job() && !collection->active_job() &&
                    result->job_ids.empty() && collection->job_ids.empty(),"broadcast cancellation retained Job/Stage backlinks");
            }
            drain_logging();
            const auto events = log.tail(event_tail_bytes);
            const auto occurrences = [&](const std::string &event) {
                size_t count = 0;
                for (auto pos = events.find(event); pos != std::string::npos; pos = events.find(event, pos + event.size()))
                    ++count;
                return count;
            };
            const size_t completions = cancel ? 0 : (shared ? 4 : 2);
            check(occurrences("native_broadcast_job_completed") == completions &&
                occurrences("native_broadcast_build_selected") == completions * missing.size(),
                "expected exactly one receipt per build partition, source and completed round");
            check(occurrences("native_broadcast_job_failed") == (cancel ? 1u : 0u),
                "broadcast collection failure notification was lost or repeated after close");
            outputs->release();
        } catch (...) {outputs->retire();owner.close(std::current_exception());throw;}
    }
}
void prepare_join_inputs(DuckDBExecutor &oracle,const fs::path &root) {
    const auto a=root/"left-a.parquet",b=root/"left-b.parquet";
    const auto cfile=root/"right-a.parquet",dfile=root/"right-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20),(5,500))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,25::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,99::BIGINT),(1,NULL),(2,20),(2,200),(2,200))t(key,value)) TO "+sql_string(cfile.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,250::BIGINT),(4,400),(5,400))t(key,value)) TO "+sql_string(dfile.string())+" (FORMAT PARQUET)");
    const auto nonnull_file=root/"right-not-null.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(2,200),(4,400))t(key,value)) TO "+
        sql_string(nonnull_file.string())+" (FORMAT PARQUET)");
}

void run_left_join(const Directory &directory,unsigned existence=0,bool broadcast=false,bool broadcast_outer=false,bool merge=false,bool nested=false,bool right_outer=false,bool full_outer=false,bool inner_build_left=false,bool computed_only=false,test::SharedWorkerFixture *shared=nullptr) {
    std::unique_ptr<DuckDBExecutor> owned_oracle;
    if(!shared)owned_oracle=std::make_unique<DuckDBExecutor>((directory.path/"oracle").string());
    auto &oracle=shared?shared->oracle():*owned_oracle;
    const auto data=shared?shared->inputs:directory.path;
    if(!shared)prepare_join_inputs(oracle,data);
    const auto a=data/"left-a.parquet",b=data/"left-b.parquet";
    const auto cfile=data/"right-a.parquet",dfile=data/"right-b.parquet";
    const auto left=discover_parquet_table({a,b,a}),right=discover_parquet_table({cfile,dfile});
    const auto nonnull_file=data/"right-not-null.parquet";
    auto nonnull_right=discover_parquet_table({nonnull_file});
    for(auto &field:nonnull_right.schema)field.nullable=false;
    auto empty_left=left,empty_right=right;
    for(auto *table:{&empty_left,&empty_right}) {
        table->files.clear();table->file_statistics.clear();table->file_row_groups.clear();table->empty_source=true;
    }
    const auto l="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const auto r="read_parquet(["+sql_string(cfile.string())+","+sql_string(dfile.string())+"])";
    struct Scenario {JoinCase join;bool projected;bool empty_left=false;bool empty_right=false;bool nonnull_right=false;bool nonnull_left=false;};
    std::vector<Scenario> scenarios{
        {{true},false},{{true,false,false,false,true},false},
        {{true,false,true},true},{{true,false,true,false,true},true},
        {{true,true},true},{{true,true,true},true},{{true,false,true,true},true},
        {{true},true,false,true},{{true},true,true,false},{{true},true,true,true},{{true},false,false,false,true}
    };
    if(existence || broadcast || merge) {
        scenarios={{{},false},{{false,false,true},true},{{false,true},true},{{false,true,true},true},
            {{false,false,true,true},true},{{},true,false,true},{{},true,true,false},{{},true,true,true},{{},false,false,false,true}};
        for(auto &scenario:scenarios) {
            scenario.join.build_left=inner_build_left;scenario.join.existence=existence;scenario.join.broadcast=broadcast;scenario.join.outer=broadcast_outer;scenario.join.merge=merge;scenario.join.no_hint=merge && scenario.projected;scenario.join.nested=nested?1:0;
            if (merge && broadcast_outer && scenario.projected && scenario.join.residual)
                scenario.join.broadcast_threshold=-1;
        }
        // Inner/Semi residual '<' rejects NULL, so keep their upper IS NULL
        // case meaningful. Anti keeps UNKNOWN nonmatches; exercise that branch.
        if((broadcast || merge) && !broadcast_outer && !right_outer && existence!=2)scenarios[4].join.residual=false;

    }
    if(full_outer) {
        scenarios.erase(scenarios.begin()+3);scenarios.erase(scenarios.begin()+1);
        for(auto &scenario:scenarios) {scenario.join.outer=false;scenario.join.full_outer=true;}
        auto nonnull_left_case=scenarios.back();nonnull_left_case.nonnull_right=false;nonnull_left_case.nonnull_left=true;
        scenarios.push_back(nonnull_left_case);
        auto filter_left_case=scenarios[4];filter_left_case.join.filter_unmatched=true;filter_left_case.join.filter_left=true;scenarios.push_back(filter_left_case);
        JoinCase failed;failed.full_outer=true;failed.all_fail=true;failed.broadcast=broadcast;failed.nested=nested?1:0;scenarios.push_back({failed,false});
        const auto build_right_cases=scenarios;
        for(auto scenario:build_right_cases) {scenario.join.build_left=true;scenarios.push_back(std::move(scenario));}
    }
    if(right_outer) {
        if(!broadcast) {
            scenarios.erase(scenarios.begin()+3);
            scenarios.erase(scenarios.begin()+1);
        }
        for(auto &scenario:scenarios) {
            scenario.join.outer=false;scenario.join.right_outer=true;scenario.join.build_left=true;
            if(scenario.nonnull_right) {scenario.nonnull_right=false;scenario.nonnull_left=true;}
        }
        if (!broadcast) {
            const auto build_left_cases=scenarios;
            for (auto scenario : build_left_cases) {
                if (!scenario.join.residual && !(scenario.empty_left && !scenario.empty_right)) continue;
                scenario.join.build_left=false;
                scenarios.push_back(std::move(scenario));
            }
        }
    }
    if(nested)for(unsigned variant:{2u,3u,4u,5u}) {
        JoinCase options;options.broadcast=true;options.outer=broadcast_outer;options.existence=existence;options.nested=variant;options.full_outer=full_outer;options.right_outer=right_outer;options.build_left=right_outer || inner_build_left;
        scenarios.push_back({options,true});
        if(full_outer){options.build_left=true;scenarios.push_back({options,true});}
    }
    if(nested && (broadcast_outer || right_outer || existence || inner_build_left)) {
        JoinCase options;options.broadcast=true;options.outer=broadcast_outer;options.existence=existence;options.nested=6;options.right_outer=right_outer;options.build_left=right_outer || inner_build_left;
        scenarios.push_back({options,true});
    }
    if (nested && !inner_build_left && !broadcast_outer && !right_outer && !full_outer && !existence) {
        JoinCase ordered;
        ordered.broadcast = true;
        ordered.nested = 1;
        ordered.ordered_stream = true;
        // Keep both stream columns visible through the Join so the inherited
        // order refers to a real output slot.
        scenarios.push_back({ordered, false});
        scenarios.push_back({ordered, false, false, true});
    }
    if(inner_build_left && !nested) {
        JoinCase failed;failed.broadcast=true;failed.build_left=true;failed.all_fail=true;scenarios.push_back({failed,false});
    }
    if(inner_build_left) {
        JoinCase projected_input;projected_input.broadcast=true;projected_input.build_left=true;
        projected_input.input_project=true;projected_input.composite=!nested;projected_input.residual=true;projected_input.nested=nested?1:0;
        scenarios.push_back({projected_input,true});
    }
    if (computed_only) {
        scenarios.clear();
        for (int mode = 0; mode < 4; ++mode) {
            JoinCase checked; checked.broadcast = true; checked.build_left = inner_build_left;
            checked.checked_offset = mode == 1 ? 53 : 1;
            scenarios.push_back({checked, true, mode == 2, mode == 3});
        }
    }
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    if (merge && !existence && !broadcast_outer && !right_outer && !full_outer)
        run_computed_merge(directory, oracle, left, l, r, workers[0], workers[1]);
    for(size_t index=0;index<scenarios.size();++index) {
        const auto &scenario=scenarios[index];
        auto plan=compile_join(scenario.nonnull_left?nonnull_right:scenario.empty_left?empty_left:left,scenario.nonnull_right?nonnull_right:scenario.empty_right?empty_right:right,
            scenario.projected,scenario.join,false,
            merge && !existence && !broadcast_outer && !right_outer && !full_outer);
        check(plan.owner_closed && plan.runtime.expired(),"LeftOuter EP retained the compilation graph/runtime");
        if(broadcast && !full_outer && !computed_only && index==0)check_broadcast_job_lifecycle(plan.execution,directory.path/"build-lifecycle");
        std::string condition=scenario.join.nested==6?"(l.key<r.key AND l.value>r.value)":scenario.join.nested==2?"l.key>r.key":scenario.join.nested==3?"l.key<=r.key":
            scenario.join.nested==4?"(l.key<r.key OR l.value>r.value)":
            scenario.join.nested==5?"(l.key>=r.key AND l.key<=r.value)":scenario.join.nested?"l.key<r.key":"l.key=r.key";
        if (scenario.join.checked_offset) condition = "l.key = r.key - " + std::to_string(scenario.join.checked_offset);
        if(scenario.join.composite)condition+=scenario.join.nested?" AND l.value<r.value":" AND l.value=r.value";
        if(scenario.join.residual)condition+=scenario.join.composite?" AND l.key<r.value":" AND l.value<r.value";
        if(scenario.join.all_fail)condition+=" AND l.value<r.key";
        auto left_sql=scenario.nonnull_left?"read_parquet("+sql_string(nonnull_file.string())+")":scenario.empty_left?"(SELECT * FROM "+l+" WHERE false)":l;
        auto right_sql=scenario.nonnull_right?"read_parquet("+sql_string(nonnull_file.string())+")":scenario.empty_right?"(SELECT * FROM "+r+" WHERE false)":r;
        if(scenario.join.input_project) {
            left_sql="(SELECT * FROM "+left_sql+" WHERE value IS NOT NULL)";
            right_sql="(SELECT * FROM "+right_sql+" WHERE value IS NOT NULL)";
        }
        const auto expected=std::string("SELECT ")+(existence?(scenario.projected?"l.value,l.key":"l.key,l.value"):
            (scenario.projected?"l.value,r.value,l.key":"l.key,l.value,r.key,r.value"))+
            " FROM "+left_sql+" l "+(full_outer?"FULL OUTER JOIN ":right_outer?"RIGHT JOIN ":existence==1?"SEMI JOIN ":existence==2?"ANTI JOIN ":(broadcast || merge) && !broadcast_outer?"JOIN ":"LEFT JOIN ")+right_sql+" r ON "+condition+
            (scenario.join.filter_unmatched?((right_outer || scenario.join.filter_left || existence)?" WHERE l.value IS NULL":" WHERE r.value IS NULL"):"");
        for(unsigned replay=0;replay<((index==0 || (full_outer && index==scenarios.size()/2))?2U:1U);++replay) {
            test::RegisteredCoordinator coordinator(directory.path/("left-join-"+std::to_string(index)+"-"+std::to_string(replay)),
                {workers[0],workers[1]});
            const auto output=coordinator.execute(plan.execution.query);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "LeftOuter network result differs from independent SQL bag (NULL/duplicates/ON/WHERE/empty side)");
            unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
            if(full_outer && nested) {
                // The topology above independently proves complete producers
                // and numbered fanout. Every declared Task must publish once.
                size_t declared=0;for(const auto &stage:plan.execution.query.stages)declared+=stage.tasks.size();
                check(selected==declared,"Full BNLJ did not select every declared stage partition exactly once");
            } else check(selected==((scenario.empty_left || scenario.nonnull_left)?1U:3U)+((scenario.empty_right || scenario.nonnull_right)?1U:2U)+(broadcast?0U:4U),
                "LeftOuter changed actual map/reducer coverage");
            std::cout<<(full_outer?"FullOuter":right_outer?"RightOuter":merge?"SortMergeInner":broadcast && existence==1?"BroadcastLeftSemi":broadcast && existence==2?"BroadcastLeftAnti":broadcast_outer?"BroadcastLeftOuter":broadcast?"BroadcastInner":existence==1?"LeftSemi":existence==2?"LeftAnti":"LeftOuter")<<" case="<<index<<" build="<<(scenario.join.build_left?"left":"right")<<" replay="<<replay<<" selected="<<selected<<'\n';
        }
    }
    if (broadcast && !broadcast_outer && !existence && !nested && !right_outer && !full_outer && !computed_only) {
        auto probe = left;
        probe.snapshot = SourceSnapshot{"partition-pruning-fixture", 1, "file:///fixture/metadata.json", 1};
        JoinCase options;
        options.broadcast = true;
        options.partition_pruning = true;
        JoinCase shuffled = options;
        shuffled.shuffle_probe = true;
        for (const bool enabled : {false, true}) {
            auto candidate = compile_join(left, right, true, shuffled);
            auto &execution = candidate.execution;
            check(execution.row_filters.size() == 1, "exclusive upstream Hash scan lost its broadcast membership proof");
            const auto &binding = execution.row_filters.front();
            check(binding.scan_stage != binding.build_stage && binding.scan_stage != execution.query.result_stage &&
                binding.build_column == 0 && binding.scan_column == 0, "row filter did not follow the two direct key columns");
            NativeOptimizerOptions optimizer;
            optimizer.rules[NativeOptimizerRule::RuntimeFilter] = enabled;
            bind_broadcast_scan_preparation(execution, {}, false, optimizer);
            check(bool(execution.query.preparation) == enabled, "disabled filter must not install a preparation or wait");
            if (enabled) {
                auto prep = execution.query.preparation();
                const SelectedDomainReader missing = [](uint32_t, uint32_t) -> std::optional<ScanKeyDomain> { return {}; };
                const auto deadline = prep->before_stage(binding.scan_stage, missing);
                check(deadline && deadline == prep->before_stage(binding.scan_stage, missing) &&
                    prep->scan_inputs(binding.scan_stage, missing).empty(), "unavailable keys must keep one deadline and omit the filter");
                const auto domains = prep->scan_inputs(binding.scan_stage, [&](uint32_t stage, uint32_t port) {
                    check(stage == binding.build_stage && port == binding.build_port, "filter read a foreign broadcast");
                    ScanKeyDomain domain;
                    domain.schema = scalar_storage_schema(right.schema);
                    return std::optional<ScanKeyDomain>{std::move(domain)};
                });
                check(domains.size() == 1 && domains.front().target_port == binding.scan_port &&
                    domains.front().target_column == 0 && domains.front().key_column == 0,
                    "selected keys did not reach the original scan");
            }
            test::RegisteredCoordinator coordinator(directory.path/(enabled ? "filter-on" : "filter-off"),
                {workers[0],workers[1]});
            const auto output = coordinator.execute(execution.query);
            const auto expected = "SELECT l.value,r.value,l.key FROM "+l+" l JOIN "+r+" r ON l.key=r.key AND r.value>100";
            const auto actual = "SELECT * FROM read_parquet("+sql_string(output.string())+")";
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "broadcast scan filtering changed NULL or duplicate multiplicity");
        }
        shuffled.limit_build = true;
        check(compile_join(left, right, true, shuffled).execution.row_filters.empty(),
            "unordered LIMIT may produce a different key set on retry");
        shuffled.limit_build = false;
        shuffled.outer = true;
        check(compile_join(left, right, true, shuffled).execution.row_filters.empty(),
            "preserved outer probe cannot be row filtered");
        auto eligible = compile_join(probe, right, true, options);
        check(eligible.execution.row_filters.empty(), "same-stage join must not install a redundant row filter");
        const auto &candidates = eligible.execution.partition_pruning;
        check(candidates.size() == 1 && candidates.front().field == probe.schema.front().id &&
            candidates.front().snapshot.table_id == probe.snapshot->table_id,
            "same-task broadcast must carry the probe's pinned partition-key provenance");
        check(candidates.front().scan_stage == eligible.execution.query.result_stage &&
            candidates.front().build_stage != candidates.front().scan_stage,
            "partition pruning must read the existing broadcast before dispatching the probe");
        PartitionFileSelectors selectors;
        selectors.emplace(std::make_pair(probe.snapshot->table_id, probe.snapshot->metadata_uri),
            PartitionFileSelector{probe.schema.front().id, {}, probe.snapshot});
        NativeOptimizerOptions disabled;
        disabled.rules[NativeOptimizerRule::RuntimeFilter] = false;
        bind_broadcast_scan_preparation(eligible.execution, selectors, false, disabled);
        check(!eligible.execution.query.preparation, "disabled DPP must not consume the eligible broadcast");
        bind_broadcast_scan_preparation(eligible.execution, selectors, true, disabled);
        check(bool(eligible.execution.query.preparation), "row filter switch removed independent partition pruning");
        auto dpp = eligible.execution.query.preparation();
        const SelectedDomainReader unavailable = [](uint32_t, uint32_t) -> std::optional<ScanKeyDomain> { return {}; };
        const auto scan = candidates.front().scan_stage;
        check(!dpp->before_stage(scan, unavailable) && dpp->scan_inputs(scan, unavailable).empty() &&
            dpp->partition_inputs(scan, unavailable).size() == 1, "DPP alone must not wait for row filtering");
        options.composite = true;
        const auto composite = compile_join(probe, right, true, options);
        const auto &composite_candidates = composite.execution.partition_pruning;
        check(composite_candidates.size() == 2, "each direct composite equi key must qualify independently");
        for (const auto &candidate : composite_candidates) {
            const auto expected_column = candidate.field == probe.schema.front().id ? 0U : 1U;
            check(candidate.field == probe.schema.at(expected_column).id &&
                candidate.build_column == expected_column && candidate.scan_stage == composite.execution.query.result_stage,
                "composite DPP must read the corresponding selected broadcast field");
        }
        check(composite_candidates[0].field != composite_candidates[1].field,
            "composite DPP must emit distinct source fields");
        const auto wide_file = directory.path/"wide-prune-keys.parquet";
        std::string wide_query = "SELECT i::BIGINT AS key,(i+100)::BIGINT AS value";
        for (unsigned key = 2; key < 17; ++key)
            wide_query += ",(i+" + std::to_string(key) + ")::BIGINT AS k" + std::to_string(key);
        oracle.query("COPY ("+wide_query+" FROM range(1,4) t(i)) TO "+
            sql_string(wide_file.string())+" (FORMAT PARQUET)");
        const auto wide_build = discover_parquet_table({wide_file});
        auto wide_probe = wide_build;
        wide_probe.snapshot = probe.snapshot;
        const auto wide = compile_join(wide_probe, wide_build, true, options);
        check(wide.execution.partition_pruning.size() == wide_probe.schema.size(),
            "a single scan must offer all 17 equi fields to its manifest selector");
        options.composite = false;
        options.existence = 1;
        const auto semi = compile_join(probe, right, true, options);
        check(semi.execution.partition_pruning.size() == 1 &&
            semi.execution.partition_pruning.front().field == probe.schema.front().id &&
            semi.execution.partition_pruning.front().scan_stage == semi.execution.query.result_stage,
            "LeftSemi must prune the fixed stream using its selected broadcast");
        options.existence = 2;
        check(compile_join(probe, right, true, options).execution.partition_pruning.empty(),
            "LeftAnti must retain rows without broadcast matches");
        options.existence = 0;
        const auto integer_probe_file = directory.path/"integer-prune-probe.parquet";
        const auto integer_build_file = directory.path/"integer-prune-build.parquet";
        oracle.query("COPY (SELECT key::INTEGER key,value FROM read_parquet("+sql_string(a.string())+")) TO "+
            sql_string(integer_probe_file.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT key::INTEGER key,value FROM read_parquet("+sql_string(cfile.string())+")) TO "+
            sql_string(integer_build_file.string())+" (FORMAT PARQUET)");
        auto integer_probe = discover_parquet_table({integer_probe_file});
        integer_probe.snapshot = probe.snapshot;
        const auto integer_build = discover_parquet_table({integer_build_file});
        const auto integer_pruning = compile_join(integer_probe, integer_build, true, options);
        check(integer_pruning.execution.partition_pruning.size() == 1 &&
            integer_pruning.execution.partition_pruning.front().field == integer_probe.schema.front().id,
            "same-type INTEGER broadcast keys must qualify for identity partition pruning");
        options.outer = true;
        check(compile_join(probe, right, true, options).execution.partition_pruning.empty(),
            "a preserved LeftOuter probe cannot be pruned from broadcast membership");
    }
    if (computed_only) {
        JoinCase checked;checked.broadcast=true;checked.build_left=inner_build_left;
        checked.checked_offset=std::numeric_limits<int64_t>::min();
        const auto plan=compile_join(left,right,true,checked);
        const auto overflows=[&](const auto &action) {
            try {action();return false;}
            catch(const std::exception &error) {
                auto message=std::string(error.what());
                std::transform(message.begin(),message.end(),message.begin(),[](unsigned char ch){return char(std::tolower(ch));});
                if(message.find("overflow")==std::string::npos)throw;
                return true;
            }
        };
        check(overflows([&]{oracle.query("SELECT l.value,r.value,l.key FROM "+l+" l JOIN "+r+
            " r ON l.key=r.key-CAST('-9223372036854775808' AS BIGINT)");}),"independent checked-key fixture must overflow");
        test::RegisteredCoordinator coordinator(directory.path/"checked-broadcast-overflow",{workers[0],workers[1]});
        check(overflows([&]{coordinator.execute(plan.execution.query);}),"computed broadcast key suppressed checked arithmetic overflow");
    }
}

Built compile_sort(const TableDefinition &fixed,bool global,bool projected,bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {auto binding=util::ThreadContext::bind_root();result.emplace(compile_sort(fixed,global,projected,true));});
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto query=test::scan_query_fixture("orders",fixed);
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(0));
    test::query_outputs(query,{{"value",test::query_column(query,1,"value")},{"key",test::query_column(query,1,"key")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    c::LogicalPlan::Ptr logical=build_catalyst_query(*connection,query,provider);
    if(global)logical=make<c::Repartition>(1,true,logical);
    const auto fields=logical->output();
    CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(fields));
    c::SortOrder::Ordering order{
        compiler.bind_order(make<c::SortOrder>(fields[0],c::SortDirection::ascending(),c::NullOrdering::nulls_last())),
        compiler.bind_order(make<c::SortOrder>(fields[1],c::SortDirection::descending(),c::NullOrdering::nulls_first()))};
    logical=make<c::Sort>(order,global,logical);
    if(projected)logical=make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(fields[0],"duplicate"),make<c::Alias>(fields[1],"duplicate"),
        make<c::Alias>(fields[1],"duplicate")},logical);
    auto view=session->execute_plan(logical)->to_rdd();const auto before_export=services->compilations;
    auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export+(global?0:1),"Sort direct export changed its original supported input domain");
    const auto managed=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"Sort did not use actual QueryExecution/SQLExecutionRDD");
    const auto root=managed;
    check(root && root->get_num_partitions()==(global?1:3) && splits->value==1,"Sort changed actual source or reducer domains");
    auto sorted=root;
    if(projected)sorted=cast<NativeNarrowPlanningRDD>(root)->parent();
    const auto sort_rdd=cast<NativeNarrowPlanningRDD>(sorted);
    check(sort_rdd && sort_rdd->sort_binding() && sort_rdd->sort_binding()->orders().size()==2,
        "Sort has no actual immutable native ordering certificate");
    auto result=lower_native_rdd_execution(view,{p::PlanId(100),0},p::SessionId(101));
    check(result.query.validation && validate_plan(result.query).size()==size_t(global?2:1) &&
        result.query.stages.size()==size_t(global?2:1),"Sort/local projection introduced a materialization stage");
    const auto sessions=1+1+(global?1:0)+1+(projected?1:0);
    check(services->compilations==sessions+(global?0:1) && splits->value==1,
        "Sort repeated metadata binding, selected compilation or source partition planning");
    if(projected)for(const auto &field:result.public_schema.fields)
        check(field.name=="duplicate","Sort public repeated labels were replaced by storage labels");
    return {std::move(result),false,runtime};
}
std::vector<std::string> sequence(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())result->ThrowError();std::vector<std::string> rows;
    for(d::idx_t row=0;row<result->RowCount();++row) {
        std::string text;
        for(d::idx_t col=0;col<result->ColumnCount();++col)text+=result->Collection().GetValue(col,row).ToString()+"|";
        rows.push_back(std::move(text));
    }
    return rows;
}
void prepare_sort_inputs(DuckDBExecutor &oracle,const fs::path &root) {
    const auto a=root/"sort-a.parquet",b=root/"sort-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40),(4,20),(5,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
}

void run_sort(const Directory &directory,bool global,test::SharedWorkerFixture *shared=nullptr) {
    std::unique_ptr<DuckDBExecutor> owned_oracle;
    if(!shared)owned_oracle=std::make_unique<DuckDBExecutor>((directory.path/"oracle").string());
    auto &oracle=shared?shared->oracle():*owned_oracle;
    const auto data=shared?shared->inputs:directory.path;
    if(!shared)prepare_sort_inputs(oracle,data);
    const auto a=data/"sort-a.parquet",b=data/"sort-b.parquet";
    const auto fixed=discover_parquet_table({a,b,a});
    const auto projected=compile_sort(fixed,global,true),bare=compile_sort(fixed,global,false);
    check(projected.owner_closed && projected.runtime.expired() && bare.owner_closed && bare.runtime.expired(),
        "Sort EP retained original planning owners");
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    d::DuckDB ordering_database(nullptr);d::Connection ordering( ordering_database);
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    for(unsigned iteration=0;iteration<3;++iteration) {
        const bool no_project=iteration==2;
        test::RegisteredCoordinator coordinator(directory.path/("sort-"+std::to_string(iteration)),{workers[0],workers[1]});
        const auto output=coordinator.execute(no_project?bare.execution.query:projected.execution.query);
        const auto expected="SELECT value,key"+std::string(no_project?"":",key")+" FROM "+source+" WHERE key>0";
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "Sort/network replay changed NULL values, duplicate bags or output ordinals");
        if(global)check(sequence(ordering,actual)==sequence(ordering,expected+" ORDER BY value ASC NULLS LAST,key DESC NULLS FIRST"),
            "Single global Sort did not preserve exact compound/NULL order through native output and replay");
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
        check(selected==(global?4U:3U),"Sort introduced an extra Task domain");
    }
}
Built compile_expand(const TableDefinition &fixed,bool empty=false,bool owner_call=false,unsigned consumer=0) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {auto binding=util::ThreadContext::bind_root();result.emplace(compile_expand(fixed,empty,true,consumer));});
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto query=test::scan_query_fixture("orders",fixed);
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(empty?1000:0));
    test::query_outputs(query,{{"value",test::query_column(query,1,"value")},{"key",test::query_column(query,1,"key")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    c::LogicalPlan::Ptr logical=build_catalyst_query(*connection,query,provider);
    const auto fields=logical->output();
    auto nil=make<c::Literal>(d::Value(d::LogicalType::BIGINT));
    c::LogicalPlan::Attributes expand_outputs;
    for(const auto &field:fields) {
        auto fresh=access.cast<const c::Attribute>(field->new_instance());
        check(bool(fresh),"Expand changed output must be an attribute");
        expand_outputs.push_back(fresh->with_nullability(true));
    }
    logical=make<c::Expand>(c::Expand::Projections{{fields[0],nil},{nil,fields[1]}},expand_outputs,logical);
    const auto expanded=logical->output();
    for(const auto &output:expanded)for(const auto &input:fields)
        check(output->expr_id()!=input->expr_id(),"Expand NULL replacement reused a child output identity");
    if(consumer==2 || consumer==3)logical=make<c::Filter>(make<c::IsNotNull>(expanded[1]),logical);
    if(consumer==1 || consumer==3) {
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(expanded[1],"duplicate"),make<c::Alias>(expanded[0],"duplicate"),
            make<c::Alias>(expanded[1],"duplicate")},logical);
        if(consumer==3)logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
    }
    if(consumer==4)logical=make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(make<c::IsNull>(expanded[0]),"missing"),make<c::Alias>(expanded[1],"key")},logical);
    auto view=session->execute_plan(logical)->to_rdd();
    auto wrapper=e::export_execution_rdd(view);
    check(bool(wrapper),"Expand must use actual QueryExecution/SQLExecutionRDD");
    const auto managed=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    const auto narrow=cast<NativeNarrowPlanningRDD>(managed);
    const auto actual_expand=managed?native_expand_input(*managed):Borrow<NativeNarrowPlanningRDD>{};
    check(narrow && actual_expand && cast<e::ExpandExec>(actual_expand->region()) && managed->get_num_partitions()==3 &&
        managed->region()->output_partitioning()->num_partitions()==0 && managed->region()->output_ordering().empty() &&
        splits->value==1,"Expand changed its actual source domain or advertised inherited properties");
    const auto dependency=std::dynamic_pointer_cast<rdd::NarrowDependencyNode>(managed->dependencies()->at(0));
    check(dependency && dependency->get_parents(2)==std::vector<int32_t>{2},"Expand lost its one-to-one partition dependency");
    if(consumer) {
        const auto direct=compile_native_rdd_region(*managed);
        check(is_native_region(direct.computation->fragment()),
            "Expand consumers must compose separate seed/body computations in the existing native Region");
        const auto region=decode_native_region(direct.computation->fragment());
        const auto bodies=std::count_if(region.nodes.begin(),region.nodes.end(),[&](const auto &node) {
            if(node.fragment.format_version!=82 || node.fragment.sources.size()!=1 ||
                node.fragment.range_input || node.fragment.collection_partitions)return false;
            // The Task envelope has no Expand flag. Re-prove its exact native
            // body through the same receiving-side validation used by Workers.
            d::Connection receiver(runtime->database());
            const auto restored=restore_native_task_plan(receiver,node.fragment);
            return bool(restored.root);
        });
        check(region.nodes.size()>=3 && bodies==1 &&
            region.nodes.back().fragment.partitioning.scope==NativePartitionScope::RowLocal,
            "Expand consumer changed the strict proxy body or lost its complete seed computation");
    }
    auto result=lower_native_rdd_execution(view,{p::PlanId(100),0},p::SessionId(101));
    check(result.query.validation && validate_plan(result.query).size()==1 && result.query.stages.size()==1 &&
        result.query.stages[0].tasks.size()==3 && result.query.stages[0].exchanges.empty(),
        "Expand added a materialization, Shuffle or Task domain");
    check(splits->value==1,"Expand repartitioned its fixed source during lowering");
    return {std::move(result),false,runtime};
}
void run_expand(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"expand-oracle").string());
    const auto a=directory.path/"expand-a.parquet",b=directory.path/"expand-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto built=compile_expand(fixed),empty=compile_expand(fixed,true);
    std::vector<Built> consumers;
    for(unsigned mode=1;mode<=4;++mode)consumers.push_back(compile_expand(fixed,false,false,mode));
    check(built.owner_closed && built.runtime.expired() && empty.owner_closed && empty.runtime.expired(),
        "Expand EP retained its original planning owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"expand-worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"expand-worker-b");second.start();
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    for(unsigned iteration=0;iteration<11;++iteration) {
        const bool no_rows=iteration==2;
        const unsigned mode=iteration<3?0:1+(iteration-3)%4; // Replay every consumer EP after owner release.
        if(mode)check(consumers[mode-1].owner_closed && consumers[mode-1].runtime.expired(),
            "Expand consumer EP retained its original planning owners");
        test::RegisteredCoordinator coordinator(directory.path/("expand-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto &selected=mode?consumers[mode-1]:no_rows?empty:built;
        const auto output=coordinator.execute(selected.execution.query);
        const auto predicate=std::string(" WHERE key>")+(no_rows?"1000":"0");
        const auto expanded="SELECT value,NULL::BIGINT AS key FROM "+source+predicate+
            " UNION ALL SELECT NULL::BIGINT,key FROM "+source+predicate;
        const auto expected=mode==1?"SELECT key,value,key FROM ("+expanded+")t":
            mode==2?"SELECT * FROM ("+expanded+")t WHERE key IS NOT NULL":
            mode==3?"SELECT key,value,key FROM ("+expanded+")t WHERE key IS NOT NULL":
            mode==4?"SELECT value IS NULL,key FROM ("+expanded+")t":expanded;
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "Expand network/replay changed generated rows, NULLs, duplicates or same-ExprId output values");
        unsigned selected_attempts=0;
        for(const auto &attempt:coordinator.attempts())
            if(attempt.state=="selected")++selected_attempts;
        check(selected_attempts==3,"Expand changed its actual source Task count");
    }
}
void run(const Directory &directory,bool hash,bool round_robin=false) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    auto fixed=discover_parquet_table({a,b,a});fixed.snapshot=SourceSnapshot{"gather-source",11,"hdfs://nn/gather-11.json",42};
    auto compiled=compile(fixed,true,hash,false,round_robin);
    check(compiled.owner_closed && compiled.runtime.expired(),
        "encoded EP retained Session/runtime/source owner instead of Task value bytes");
    auto bare=compile(fixed,false,hash,false,round_robin);
    check(bare.owner_closed && bare.runtime.expired(),"bare Exchange EP retained planner owners");
    // Fault injection needs file-backed producer blocks, rather than deleting
    // logical names whose bytes are still retained in the Worker output store.
    struct OutputMemoryScope {
        std::optional<std::string> previous, previous_cache;
        bool active;
        explicit OutputMemoryScope(bool enabled):active(enabled) {
            if(!active)return;
            if(const auto value=std::getenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES"))previous=value;
            if(const auto value=std::getenv("LEMO_WORKER_DISK_CACHE_BYTES"))previous_cache=value;
            if(::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1)!=0)
                throw std::runtime_error("cannot prepare file-backed prefix loss fixture");
            if(::setenv("LEMO_WORKER_DISK_CACHE_BYTES","1048576",1)!=0) {
                restore("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",previous);
                throw std::runtime_error("cannot configure cache fill fixture");
            }
        }
        ~OutputMemoryScope() {
            if(!active)return;
            restore("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",previous);
            restore("LEMO_WORKER_DISK_CACHE_BYTES",previous_cache);
        }
        static void restore(const char *name,const std::optional<std::string> &value) {
            if(value)::setenv(name,value->c_str(),1);
            else ::unsetenv(name);
        }
    } file_backed(true);
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    const std::vector<Endpoint> workers{first.endpoint(),second.endpoint()};
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    if(hash)check(oracle.query("SELECT key FROM "+source+" WHERE key>0").rows<16,
        "Hash fixture must have fewer retained rows than reducers, forcing real empty buckets");
    for(bool lose_output:{false,true}) {
        const auto prefix_name=lose_output?"exchange-prefix-loss":"exchange-prefix";
        test::RegisteredWorkers cluster(workers);
        auto domain = std::make_shared<SqlExecutionDomain>();
        NetworkOptions options; options.aqe_enabled = false;
        test::MetadataCoordinator prefix(directory.path / prefix_name, options,
            cluster.scheduling(), cluster.scheduler(), domain, true);
        struct Close { NetworkCoordinator &owner; ~Close() { owner.finish_shared_execution(); } } close{prefix};
        const auto &original = compiled.execution.query;
        CompiledQuery request(original);
        // A preparation description never submits its schema-only Result.
        // Give that unused action its own identity, as NativeJobStageIds does.
        const auto unused_result=original.result_stage+1;
        for(auto &stage:request.stages) if(stage.id==request.result_stage)stage.id=unused_result;
        request.result_stage=unused_result;
        PlanValidationReuse reuse;
        validate_plan_reusing(request,{},request.validation,reuse);
        auto native = std::make_shared<NativeJobCompilation>(*request.native_job);
        native->definition=request.validation;
        for(auto &stage:native->stages) if(stage.id==native->result_stage)stage.execution_stage=unused_result;
        native->action = NativeJobCompilation::Action::ExchangePreparation;
        native->preparation_stages = {original.stages.front().id};
        native->make_result_observer = {};
        request.native_job = std::move(native); request.adaptive.reset(); request.result_action_factory.reset();
        const auto receipt = prefix.execute_exchanges(std::move(request).bind_execution(prefix.query_id()));
        check(receipt.definition && receipt.outputs.size() == 1 && receipt.outputs[0]->generation &&
            receipt.outputs[0]->statistics.stage_id == original.stages.front().id,
            "native Exchange prefix returned no real selected producer");
        size_t maps = 0;
        for (const auto &attempt : prefix.attempts()) {
            check(attempt.identity.stage_id != original.result_stage, "Exchange prefix dispatched a Result task");
            maps += attempt.state == "selected";
        }
        check(maps == original.stages.front().tasks.size(), "Exchange prefix changed its complete map domain");
        if (lose_output) {
            bool removed=false;
            for(const auto &manifest:receipt.outputs[0]->blocks.producers) for(const auto &file:manifest->outputs) {
                if(removed || !file.rows || !file.bytes)continue;
                for(const auto &worker:std::vector<std::pair<fs::path,Endpoint>>{{directory.path/"worker-a",first.endpoint()},
                        {directory.path/"worker-b",second.endpoint()}}) {
                    const auto incarnation=NetworkClient(worker.second,500).health();
                    const auto path=worker.first/("session-"+incarnation)/"tasks"/remote_task_key(manifest->identity)/"output"/
                        output_file_name(file.port,file.partition);
                    for(const auto &payload:std::vector<fs::path>{path,path.parent_path()/("port-"+std::to_string(file.port)+".data")})
                        if(fs::is_regular_file(payload)) {check(fs::remove(payload),"failed to remove the selected prefix payload");removed=true;break;}
                    if(removed)break;
                }
            }
            check(removed,"prefix loss fixture found no selected nonempty block");
        }
        test::MetadataCoordinator main(directory.path / (std::string(prefix_name)+"-continuation"), options,
            cluster.scheduling(), cluster.scheduler(), domain, true);
        const auto output = main.execute(original);
        size_t retained = 0;
        for (const auto &attempt : main.attempts())
            if (attempt.identity.stage_id == original.stages.front().id && attempt.state == "selected") ++retained;
        check(retained == maps, "native continuation repeated an already selected Exchange prefix");
        size_t retries=0;bool fetch_failed=false;
        for(const auto &attempt:main.attempts()) {
            if(attempt.identity.stage_id==original.stages.front().id && attempt.identity.attempt_id>0 && attempt.state=="selected")++retries;
            fetch_failed|=attempt.state=="fetch_failed" && attempt.failure && attempt.failure->category==TaskFailureCategory::Fetch;
        }
        check(lose_output ? (retries==1 && fetch_failed) : retries==0,
            "prefix continuation must reuse live outputs and recover only the lost producer through FetchFailed");
        const auto actual = "SELECT * FROM read_parquet(" + sql_string(output.string()) + ")";
        const auto expected = "SELECT value,key,key FROM " + source + " WHERE key>0";
        check(oracle.query("WITH e AS MATERIALIZED (" + expected + "), a AS MATERIALIZED (" + actual + ") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
            "Exchange prefix/continuation changed the NULL and duplicate-preserving result");
    }
    if (hash && !round_robin) {
        ExecutionPlan query = compiled.execution.query;
        const auto final=std::find_if(query.stages.begin(),query.stages.end(),
            [&](const auto &stage) { return stage.id==query.result_stage; });
        check(final!=query.stages.end() && final->tasks.size()>1,"cache fixture lost its result partitions");
        std::reverse(final->tasks.begin(),final->tasks.end());
        check(final->tasks.front().partition_id.value_or(final->tasks.front().id)!=0,
            "cache fixture must distinguish the Result position from source partition identity");
        WorkerServer cache_worker({"127.0.0.1",0},"127.0.0.1",directory.path/"cache-fill-worker");
        cache_worker.start();
        ClusterRegistry cache_registry(60000,500,test::polling_worker_inventory);
        test::install_polling_worker_registration(cache_registry,cache_worker);
        test::MetadataCoordinator coordinator(directory.path/"cache-fill",{},cache_registry.scheduling(),
            std::make_shared<TaskSchedulerImpl>());
        DiskCacheGeneration cache(uint32_t(final->tasks.size()));
        const auto definition = make_plan_snapshot(query,coordinator.query_id());
        DiskCacheGeneration wrong_domain(0);
        check(!cache.statistics() && !coordinator.execute_cache_fill(definition,wrong_domain) &&
            !wrong_domain.statistics() && coordinator.attempts().empty(),
            "cache fill executed a Job for a mismatched partition domain");
        DiskCacheGeneration retired(uint32_t(final->tasks.size()));
        check(retired.release() && !coordinator.execute_cache_fill(definition,retired) &&
            !retired.statistics() && !retired.partition(0) && coordinator.attempts().empty(),
            "cache fill must not reopen a retired generation");
        check(coordinator.execute_cache_fill(definition,cache),"selected result partitions did not fill the Worker cache");
        std::set<uint32_t> expected_tasks, selected_tasks;
        for (const auto &task : final->tasks) expected_tasks.insert(task.id);
        for (const auto &attempt : coordinator.attempts())
            if (attempt.state == "selected" && attempt.identity.stage_id == final->id)
                selected_tasks.insert(attempt.identity.task_id);
        check(selected_tasks == expected_tasks,"cache fill changed the admitted Result Task domain");
        std::string inputs;
        uint64_t stored_bytes = 0;
        for (uint32_t part=0;part<final->tasks.size();++part) {
            const auto entry=cache.partition(part);
            check(entry && entry->attempt.task_id==final->tasks.at(part).id,
                "cache fill did not publish the selected Task at its Result position");
            const auto path=directory.path/("cached-"+std::to_string(part)+".parquet");
            NetworkClient(entry->file.owner,3000).download(entry->file.key,entry->fingerprint.bytes,path);
            check(fingerprint_local_file(path).sha256==entry->fingerprint.sha256,
                "cache copy no longer matches the selected receipt");
            stored_bytes += fs::file_size(path);
            if (!inputs.empty()) inputs+=",";
            inputs+=sql_string(path.string());
        }
        const auto actual="SELECT * FROM read_parquet(["+inputs+"])";
        const auto expected="SELECT value,key,key FROM "+source+" WHERE key>0";
        const auto statistics = cache.statistics();
        check(statistics && statistics->bytes==stored_bytes && statistics->rows==oracle.query(expected).rows,
            "cache statistics differ from the published files or the independent expected row count");
        check(cache.storage_schema()==stage_output_schema(*final,query.result_port),
            "cache schema differs from the output of the sealed native Result");
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "cache fill changed the selected result bag");
        check(cache.release() && !cache.partition(0) && !cache.statistics(),
            "cache release retained readable Master coordinates or statistics");
    }
    for(unsigned iteration=0;iteration<3;++iteration) {
        const bool bare_exchange=iteration==2;
        const auto &plan=bare_exchange?bare.execution.query:compiled.execution.query;
        NetworkOptions options;
        if (round_robin) options.aqe_enabled = false;
        test::RegisteredCoordinator coordinator(directory.path/("query-"+std::to_string(iteration)),workers,options);
        auto output=coordinator.execute(plan);
        auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        auto expected="SELECT value,key"+std::string(bare_exchange?"":",key")+" FROM "+source+" WHERE key>0";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "actual network Gather/replay changed NULL values, duplicate-file multiplicity or projection ordinals");
        unsigned selected=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
        check(selected==(hash?19U:round_robin?7U:4U),"original Worker dispatch did not select the exact map/reducer domain");
    }

}
}
namespace {
void run_selected(const std::string &mode,const Directory &directory,test::SharedWorkerFixture *shared=nullptr) {
        const bool expand=mode=="--expand";
        const bool hash=mode=="--hash";
        const bool join=mode=="--join";
        const bool broadcast_semi_join=mode=="--broadcast-semi-join";
        const bool broadcast_anti_join=mode=="--broadcast-anti-join";
        const bool broadcast_left_join=mode=="--broadcast-left-join";
        const bool nested_semi_join=mode=="--nested-semi-join";
        const bool nested_anti_join=mode=="--nested-anti-join";
        const bool nested_full_join=mode=="--nested-full-join";
        const bool nested_right_join=mode=="--nested-right-join";
        const bool nested_left_join=mode=="--nested-left-join";
        const bool nested_join=mode=="--nested-join";
        const bool merge_semi_join=mode=="--merge-semi-join";
        const bool merge_anti_join=mode=="--merge-anti-join";
        const bool merge_left_join=mode=="--merge-left-join";
        const bool merge_join=mode=="--merge-join";
        const bool broadcast_join=mode=="--broadcast-join";
        const bool semi_join=mode=="--semi-join";
        const bool anti_join=mode=="--anti-join";
        const bool broadcast_build_left_join=mode=="--broadcast-build-left-join";
        const bool nested_build_left_join=mode=="--nested-build-left-join";
        const bool broadcast_right_join=mode=="--broadcast-right-join";
        const bool full_join=mode=="--full-join";
        const bool right_join=mode=="--right-join";
        const bool computed_join=mode=="--computed-broadcast-join";
        const bool left_join=mode=="--left-join";
        const bool global_sort=mode=="--sort";
        const bool local_sort=mode=="--local-sort";
        if(!mode.empty() && !computed_join && !expand && !broadcast_build_left_join && !nested_build_left_join && !full_join && !nested_full_join && !nested_right_join && !broadcast_right_join && !right_join && !merge_semi_join && !merge_anti_join && !merge_left_join && !nested_semi_join && !nested_anti_join && !nested_left_join && !nested_join && !merge_join && !hash && !join && !left_join && !broadcast_join && !broadcast_left_join && !broadcast_semi_join && !broadcast_anti_join && !semi_join && !anti_join && !global_sort && !local_sort)throw std::invalid_argument("usage: native_gather_rdd_execution [--hash|--broadcast-build-left-join|--nested-build-left-join|--full-join|--nested-full-join|--nested-right-join|--broadcast-right-join|--right-join|--join|--nested-join|--nested-left-join|--nested-semi-join|--nested-anti-join|--merge-join|--merge-left-join|--merge-semi-join|--merge-anti-join|--left-join|--broadcast-join|--broadcast-left-join|--broadcast-semi-join|--broadcast-anti-join|--semi-join|--anti-join|--sort|--local-sort|--expand]");
        if(computed_join) {
            for(bool build_left:{false,true}) {
                const auto branch=directory.path/(build_left?"build-left":"build-right");
                if(shared)fs::create_directories(branch);
                Directory selected=shared?Directory(branch):Directory();
                run_left_join(selected,0,true,false,false,false,false,false,build_left,true,shared);
                selected.success=true;
            }
        } else if(nested_full_join)run_left_join(directory,0,true,false,false,true,false,true,false,false,shared);else if(broadcast_build_left_join)run_left_join(directory,0,true,false,false,false,false,false,true,false,shared);else if(nested_build_left_join)run_left_join(directory,0,true,false,false,true,false,false,true,false,shared);else if(full_join)run_left_join(directory,0,false,false,false,false,false,true,false,false,shared);else if(nested_right_join)run_left_join(directory,0,true,false,false,true,true,false,false,false,shared);else if(broadcast_right_join)run_left_join(directory,0,true,false,false,false,true,false,false,false,shared);else if(right_join)run_left_join(directory,0,false,false,false,false,true,false,false,false,shared);else if(merge_semi_join || merge_anti_join)run_left_join(directory,merge_semi_join?1:2,false,false,true,false,false,false,false,false,shared);else if(nested_semi_join || nested_anti_join)run_left_join(directory,nested_semi_join?1:2,true,false,false,true,false,false,false,false,shared);else if(nested_left_join)run_left_join(directory,0,true,true,false,true,false,false,false,false,shared);else if(nested_join)run_left_join(directory,0,true,false,false,true,false,false,false,false,shared);else if(merge_left_join)run_left_join(directory,0,false,true,true,false,false,false,false,false,shared);else if(merge_join)run_left_join(directory,0,false,false,true,false,false,false,false,false,shared);else if(broadcast_semi_join || broadcast_anti_join)run_left_join(directory,broadcast_semi_join?1:2,true,false,false,false,false,false,false,false,shared);else if(broadcast_left_join)run_left_join(directory,0,true,true,false,false,false,false,false,false,shared);else if(broadcast_join)run_left_join(directory,0,true,false,false,false,false,false,false,false,shared);else if(semi_join || anti_join)run_left_join(directory,semi_join?1:2,false,false,false,false,false,false,false,false,shared);else if(left_join)run_left_join(directory,0,false,false,false,false,false,false,false,false,shared);else if(join)run_join(directory);else if(global_sort || local_sort)run_sort(directory,global_sort,shared);else if(expand)run_expand(directory);else {
            run(directory,hash);
            if (!hash) {
                Directory cyclic;
                run(cyclic,false,true);
                cyclic.success=true;
            }
        }
        std::cout<<"Native QueryExecution selected EP and two-Worker replay complete\n";
}

void run_shared_gather_cases(const std::string &group) {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(group==#family)cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root);run_selected(selector,work,&fixture); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    if(group=="gather_join")test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {prepare_join_inputs(fixture.oracle(),fixture.inputs);},cases);
    else if(group=="gather_sort")test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {prepare_sort_inputs(fixture.oracle(),fixture.inputs);},cases);
    else throw std::invalid_argument("unknown shared Gather fixture family");
}
} // namespace

int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();
        if(argc>2)throw std::invalid_argument("expected one native Gather selector");
        const std::string mode=argc==2?argv[1]:"";
        if(mode=="--shared-gather-join-cases" || mode=="--shared-gather-sort-cases") {
            run_shared_gather_cases(mode=="--shared-gather-join-cases"?"gather_join":"gather_sort");return 0;
        }
        Directory directory;
        run_selected(mode,directory);
        directory.success=true;
        return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
