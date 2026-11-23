#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected unsupported/invalid Gather boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-gather-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Gather fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Gather fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
    d::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>(runtime_);
    }
    mutable int compilations=0;
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { fail(); }
    void hint_overridden(const c::HintInfo &) override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Gather fixture has no hints"); }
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
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<const NativeFixedInput> source;
};
Built compile(const TableDefinition &fixed,bool outer_project,bool hash=false) {
    const uint32_t buckets=hash?16:1;
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    auto catalog=make_bound_native_read_catalog();
    NativeReadSessionOptions options;
    auto session=NativeReadSession::create(connection,catalog,std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(0));
    test::query_outputs(query,{{"value",test::query_column(query,1,"value")},
        {"key",test::query_column(query,1,"key")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto provider=make_native_fixed_read_builder({{"orders",fixed}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto input_attributes=logical->output();
    c::LogicalPlan::Ptr wide;
    if(hash) wide=std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{
        input_attributes[1],input_attributes[0],input_attributes[1]},logical,int32_t(buckets));
    else wide=std::make_shared<c::Repartition>(1,true,logical);
    if(outer_project) {
        auto attrs=wide->output();
        wide=std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(attrs[0],"duplicate"),std::make_shared<c::Alias>(attrs[1],"duplicate"),
            std::make_shared<c::Alias>(attrs[1],"duplicate")},wide);
    }
    auto qe=session->execute_plan(wide);
    auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"original QueryExecution did not return SQLExecutionRDD");
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(bool(native),"QueryExecution has no real native RDD root");
    auto shuffle=dynamic_cast<const NativeShuffledRDD *>(&native->boundary_rdd());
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
    if(!hash)e::require_single_coalesced_spec(*shuffle->partition_specs()[0]);
    shuffle->handle()->validate(shuffle->dependency());
    check(shuffle->dependency()->rdd()==shuffle->parent() && shuffle->dependencies()->size()==1 &&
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
        std::shared_ptr<const c::RepartitionByExpression> optimized_repartition;
        qe->optimized_plan()->foreach([&](const c::LogicalPlan::Ptr &node) {
            if(const auto repartition=std::dynamic_pointer_cast<const c::RepartitionByExpression>(node)) {
                check(!optimized_repartition,"fixture acquired a second logical Hash boundary");
                optimized_repartition=repartition;
            }
        });
        const auto exchange=std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(shuffle->region());
        const auto partitioning=exchange?std::dynamic_pointer_cast<const c::HashPartitioning>(exchange->output_partitioning()):nullptr;
        check(optimized_repartition && partitioning && optimized_repartition->partition_expressions().size()==3 &&
            partitioning->expressions().size()==3,"selected Hash lost its three original key occurrences");
        const auto parent_output=shuffle->parent()->region()->output();
        check(parent_output.size()==shuffle->input_schema().size(),"Hash parent differs from sealed input width");
        std::vector<uint32_t> expected_ordinals;
        std::vector<c::ExprId> expected_expr_ids;
        const std::vector<std::string> key_names{"key","value","key"};
        for(size_t i=0;i<key_names.size();++i) {
            const auto logical_key=std::dynamic_pointer_cast<const c::AttributeReference>(
                optimized_repartition->partition_expressions()[i]);
            const auto physical_key=std::dynamic_pointer_cast<const c::AttributeReference>(partitioning->expressions()[i]);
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
    } else check(!shuffle->hash_binding() &&
        bool(std::dynamic_pointer_cast<const rdd::ConstantPartitioner>(shuffle->dependency()->partitioner())),
        "Gather lost ConstantPartitioner or acquired a Hash binding");
    const auto coalesced=std::dynamic_pointer_cast<const rdd::CoalescedPartitioner>(shuffle->partitioner());
    std::vector<int32_t> starts;
    for(uint32_t bucket=0;bucket<buckets;++bucket)starts.push_back(int32_t(bucket));
    check(coalesced && coalesced->parent()==shuffle->dependency()->partitioner() &&
        coalesced->partition_start_indices()==starts,"Shuffle RDD lost its actual CoalescedPartitioner metadata");
    rejects([&]{native->scan_boundary();});rejects([&]{native->source_rdd();});
    const auto &source=shuffle->parent()->source_rdd();
    check(source.get_num_partitions()==3 && *splits==1,"toRDD did not consume exactly three original source occurrences once");
    check(shuffle->input_schema()==native_rdd_task_output_schema(*shuffle->parent()),"Gather input schema drifted from producer output");
    const Schema storage=outer_project?Schema{{101,"pg_value",{},true},{109,"pg_key_a",{},true},{111,"pg_key_b",{},true}}:
        Schema{{101,"pg_value",{},true},{109,"pg_key",{},true}};
    auto compiled=lower_native_rdd_execution(wrapper,{p::PlanId(80),0},p::SessionId(81),storage);
    check(services->compilations==2 && *splits==1,"two native regions were recompiled or source was resplit");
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
        producer->exchanges.size()==1 && producer->exchanges[0].kind==(hash?ExchangeKind::Hash:ExchangeKind::Gather) &&
        producer->exchanges[0].buckets==buckets,"real Shuffle changed source/map/reducer topology");
    check(reducer->native_fragment && reducer->native_fragment->output_schema==storage &&
        producer->native_fragment && producer->native_fragment->output_schema==shuffle->input_schema(),
        "producer/reducer compilation used different sealed input/output schemas");
    check(producer->exchanges[0].key_fields==expected_keys,"Shuffle exchange lost sealed key fields/order/duplicates");
    for(uint32_t bucket=0;bucket<buckets;++bucket) {
        const auto &task=reducer->tasks[bucket];
        check(task.id==bucket && task.partition_id==bucket && task.input_ports.size()==1 &&
            task.input_ports[0].kind==(hash?PartitionReadKind::Shuffle:PartitionReadKind::Gather) &&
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
        check(map.output_ports.size()==1 && map.output_ports[0].layout==(hash?OutputLayout::Hash:OutputLayout::Single) &&
            map.output_ports[0].buckets==buckets && map.output_ports[0].key_fields==expected_keys,
            "map output layout differs from the sealed Shuffle contract");
        for(const auto &file:map.inputs)check(!file.producer && !file.shuffle,"ordinary Filter/Project was materialized");
    }
    auto bad=static_cast<const ExecutionPlan &>(compiled.query);
    for(auto &stage:bad.stages)if(stage.id==bad.result_stage)stage.tasks[0].inputs[0].shuffle->map_end=2;
    rejects([&]{validate_plan(bad);});
    // Source/PF Coalesce is now supported. A Coalesce over a Shuffle remains
    // outside that domain; retain a negative test for that actual boundary.
    rejects([&]{session->execute_plan(std::make_shared<c::Repartition>(1,false,
        std::make_shared<c::Repartition>(1,true,logical)))->to_rdd();});
    auto literal_key=std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{
        std::make_shared<c::Literal>(d::Value::BIGINT(1))},logical,2);
    rejects([&]{session->execute_plan(literal_key)->to_rdd();});
    rejects([&]{session->execute_plan(std::make_shared<c::Repartition>(2,true,logical))->to_rdd();});
    return {std::move(compiled),session,runtime,source.input()};
}
Built compile_join(const TableDefinition &left, const TableDefinition &right, bool projected) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;
    options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("left",left);
    TableDefinition bound({},right.schema);bound.snapshot=right.snapshot;
    query.relational->relations.push_back({2,"right","r",bound});
    auto &block=query.native_blocks[0];block.inputs.push_back({2,0,"r",right.schema});
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",
        test::query_column(query,1,"key"),test::query_column(query,2,"key"))});
    block.join_root=3;
    test::query_outputs(query,{{"left_value",test::query_column(query,1,"value")},
        {"right_value",test::query_column(query,2,"value")},{"left_key",test::query_column(query,1,"key")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto provider=make_native_fixed_read_builder({{"left",left},{"right",right}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    auto logical=build_catalyst_query(*connection,query,provider);
    // This is the original permanent hint consumed by JoinSelection. No phase
    // or strategy override and no testing.forceApply control is installed.
    logical=logical->transform_up([](const c::LogicalPlan::Ptr &node) -> c::LogicalPlan::Ptr {
        if(const auto join=std::dynamic_pointer_cast<const c::Join>(node))
            return std::make_shared<c::Join>(join->left(),join->right(),join->join_type(),join->condition(),
                c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});
        return node;
    });
    if(!projected)logical=std::dynamic_pointer_cast<const c::Project>(logical)->child();
    else {
        const auto output=logical->output();
        logical=std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(output[0],"duplicate"),std::make_shared<c::Alias>(output[1],"duplicate"),
            std::make_shared<c::Alias>(output[2],"duplicate")},logical);
    }
    auto qe=session->execute_plan(logical);
    auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"Join did not pass through original QueryExecution/SQLExecutionRDD");
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(native && native->get_num_partitions()==4 && *splits==2,"Join changed true source/reducer domains");
    rejects([&]{native->scan_boundary();});rejects([&]{native->source_rdd();});
    auto compiled=lower_native_rdd_execution(wrapper,{p::PlanId(90),0},p::SessionId(91));
    check(compiled.query.validation && validate_plan(compiled.query).size()==3 && compiled.query.stages.size()==3,
        "Join readers/local projection acquired extra materialization stages");
    check(services->compilations==(projected?4:3),"Join/local selected computations were recompiled or duplicated");
    const PlanStage *join_stage=nullptr;std::map<uint32_t,const PlanStage *> maps;
    for(const auto &stage:compiled.query.stages) {
        if(stage.id==compiled.query.result_stage)join_stage=&stage;
        else maps.emplace(stage.id,&stage);
    }
    check(join_stage && maps.size()==2 && join_stage->tasks.size()==4,"Join is not two map stages and one reducer stage");
    std::vector<size_t> sizes;
    for(const auto &entry:maps) {
        const auto &map=*entry.second;sizes.push_back(map.tasks.size());
        check(map.exchanges.size()==1 && map.exchanges[0].kind==ExchangeKind::Hash && map.exchanges[0].buckets==4,
            "Join input lost actual Hash exchange");
    }
    std::sort(sizes.begin(),sizes.end());check(sizes==std::vector<size_t>{2,3},"Join source occurrence bag was resplit");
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
    return {std::move(compiled),session,runtime,{}};
}
void run_join(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"left-a.parquet",b=directory.path/"left-b.parquet";
    const auto cfile=directory.path/"right-a.parquet",dfile=directory.path/"right-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,25::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,99::BIGINT),(1,NULL),(2,200),(2,200))t(key,value)) TO "+sql_string(cfile.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,250::BIGINT),(4,400))t(key,value)) TO "+sql_string(dfile.string())+" (FORMAT PARQUET)");
    const auto left=discover_parquet_table({a,b,a}),right=discover_parquet_table({cfile,dfile});
    const auto projected=compile_join(left,right,true),bare=compile_join(left,right,false);
    check(projected.session.expired() && projected.runtime.expired() && bare.session.expired() && bare.runtime.expired(),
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
}
Built compile_sort(const TableDefinition &fixed,bool global,bool projected) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    auto session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto query=test::scan_query_fixture("orders",fixed);
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(0));
    test::query_outputs(query,{{"value",test::query_column(query,1,"value")},{"key",test::query_column(query,1,"key")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto provider=make_native_fixed_read_builder({{"orders",fixed}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    c::LogicalPlan::Ptr logical=build_catalyst_query(*connection,query,provider);
    if(global)logical=std::make_shared<c::Repartition>(1,true,logical);
    const auto fields=logical->output();
    CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(fields));
    c::SortOrder::Ordering order{
        compiler.bind_order(std::make_shared<c::SortOrder>(fields[0],c::SortDirection::ascending(),c::NullOrdering::nulls_last())),
        compiler.bind_order(std::make_shared<c::SortOrder>(fields[1],c::SortDirection::descending(),c::NullOrdering::nulls_first()))};
    logical=std::make_shared<c::Sort>(order,global,logical);
    if(projected)logical=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(fields[0],"duplicate"),std::make_shared<c::Alias>(fields[1],"duplicate"),
        std::make_shared<c::Alias>(fields[1],"duplicate")},logical);
    auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(session->execute_plan(logical)->to_rdd());
    check(bool(wrapper),"Sort did not use actual QueryExecution/SQLExecutionRDD");
    const auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(root && root->get_num_partitions()==(global?1:3) && *splits==1,"Sort changed actual source or reducer domains");
    auto sorted=root;
    if(projected)sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(root)->parent();
    const auto sort_rdd=std::dynamic_pointer_cast<NativeNarrowRDD>(sorted);
    check(sort_rdd && sort_rdd->sort_binding() && sort_rdd->sort_binding()->orders().size()==2,
        "Sort has no actual immutable native ordering certificate");
    auto result=lower_native_rdd_execution(wrapper,{p::PlanId(100),0},p::SessionId(101));
    check(result.query.validation && validate_plan(result.query).size()==size_t(global?2:1) &&
        result.query.stages.size()==size_t(global?2:1),"Sort/local projection introduced a materialization stage");
    const auto sessions=1+1+(global?1:0)+1+(projected?1:0);
    check(services->compilations==sessions && *splits==1,
        "Sort repeated metadata binding, selected compilation or source partition planning");
    if(projected)for(const auto &field:result.public_schema.fields)
        check(field.name=="duplicate","Sort public repeated labels were replaced by storage labels");
    return {std::move(result),session,runtime,{}};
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
void run_sort(const Directory &directory,bool global) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"sort-a.parquet",b=directory.path/"sort-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40),(4,20),(5,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto projected=compile_sort(fixed,global,true),bare=compile_sort(fixed,global,false);
    check(projected.session.expired() && projected.runtime.expired() && bare.session.expired() && bare.runtime.expired(),
        "Sort EP retained original planning owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    d::DuckDB ordering_database(nullptr);d::Connection ordering( ordering_database);
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    for(unsigned iteration=0;iteration<3;++iteration) {
        const bool no_project=iteration==2;
        test::RegisteredCoordinator coordinator(directory.path/("sort-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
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
void run(const Directory &directory,bool hash) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    auto fixed=discover_parquet_table({a,b,a});fixed.snapshot=SourceSnapshot{"gather-source",11,"hdfs://nn/gather-11.json",42};
    auto compiled=compile(fixed,true,hash);
    check(compiled.session.expired() && compiled.runtime.expired() && compiled.source.expired(),
        "encoded EP retained Session/runtime/source owner instead of Task value bytes");
    auto bare=compile(fixed,false,hash);
    check(bare.session.expired() && bare.runtime.expired() && bare.source.expired(),"bare Exchange EP retained planner owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    const std::vector<Endpoint> workers{first.endpoint(),second.endpoint()};
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    if(hash)check(oracle.query("SELECT key FROM "+source+" WHERE key>0").rows<16,
        "Hash fixture must have fewer retained rows than reducers, forcing real empty buckets");
    for(unsigned iteration=0;iteration<3;++iteration) {
        const bool bare_exchange=iteration==2;
        const auto &plan=bare_exchange?bare.execution.query:compiled.execution.query;
        test::RegisteredCoordinator coordinator(directory.path/("query-"+std::to_string(iteration)),workers);
        auto output=coordinator.execute(plan);
        auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        auto expected="SELECT value,key"+std::string(bare_exchange?"":",key")+" FROM "+source+" WHERE key>0";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "actual network Gather/replay changed NULL values, duplicate-file multiplicity or projection ordinals");
        unsigned selected=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
        check(selected==(hash?19U:4U),"original Worker dispatch did not select the exact map/reducer domain");
    }
}
}
int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto binding=util::ThreadContext::bind_root();
        const bool hash=argc==2 && std::string(argv[1])=="--hash";
        const bool join=argc==2 && std::string(argv[1])=="--join";
        const bool global_sort=argc==2 && std::string(argv[1])=="--sort";
        const bool local_sort=argc==2 && std::string(argv[1])=="--local-sort";
        if(argc!=1 && !hash && !join && !global_sort && !local_sort)throw std::invalid_argument("usage: native_gather_rdd_execution [--hash|--join|--sort|--local-sort]");
        Directory directory;if(join)run_join(directory);else if(global_sort || local_sort)run_sort(directory,global_sort);else run(directory,hash);directory.success=true;
        std::cout<<"Native QueryExecution "<<(join?"ShuffledJoin":global_sort?"SingleSort":local_sort?"LocalSort":hash?"Hash":"Gather")<<" EP and two-Worker network replay passed\n";return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
