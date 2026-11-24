#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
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
#include "cspark/duckdb/types.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <vector>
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
    throw std::runtime_error("expected unsupported/invalid Aggregate boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-aggregate-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Aggregate fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Aggregate fixture retained: "<<path<<'\n';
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
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<const NativeFixedInput> source;
    bool grouped=false,projected=false,empty=false,star_only=false,mixed_false=false;
};
Built compile(const TableDefinition &fixed,bool grouped,bool projected,bool empty,bool huge_sum=false,bool star_only=false,bool mixed_false=false) {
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
    auto query=test::scan_query_fixture("orders",fixed);
    if(empty) query.native_blocks[0].filter=comparison_expression("<",test::query_column(query,1,"value"),integer_expression(-1000));
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto provider=make_native_fixed_read_builder({{"orders",fixed}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto attributes=logical->output();check(attributes.size()==2,"Aggregate fixture input width");
    auto count=bind_native_count(*connection,attributes[1])->to_aggregate_expression();
    auto star=bind_native_count_star(*connection)->to_aggregate_expression();
    c::LogicalPlan::Expressions groups;
    c::Aggregate::AggregateList results;
    if(grouped){groups.push_back(attributes[0]);results.push_back(attributes[0]);}
    if(mixed_false) {
        auto maximum=bind_native_max(*connection,attributes[1]);
        check(maximum->data_type()==d::LogicalType::BIGINT && !maximum->order_dependent(),
            "mixed FALSE MAX requires supported order-independent native BIGINT result");
        results.push_back(std::make_shared<c::Alias>(std::make_shared<c::AggregateExpression>(
            count->aggregate_function(),c::AggregateMode::Complete,false,c::Literal::false_literal()),"false_count"));
        results.push_back(std::make_shared<c::Alias>(std::make_shared<c::AggregateExpression>(
            maximum,c::AggregateMode::Complete,false,c::Literal::false_literal()),"false_max"));
        results.push_back(std::make_shared<c::Alias>(star,"row_count"));
    } else if(huge_sum) {
        auto sum=bind_native_sum(*connection,attributes[1]);
        check(sum->data_type().id()==d::LogicalTypeId::HUGEINT,"negative case is not actual native BIGINT SUM -> HUGEINT");
        results.push_back(std::make_shared<c::Alias>(sum->to_aggregate_expression(),"sum_result"));
    } else {
        if(!star_only)results.push_back(std::make_shared<c::Alias>(count,"nonnull_count"));
        results.push_back(std::make_shared<c::Alias>(star,"row_count"));
    }
    logical=std::make_shared<c::Aggregate>(groups,results,logical);
    if(projected) {
        const auto output=logical->output();c::Project::ProjectList projection;
        if(grouped)projection.push_back(std::make_shared<c::Alias>(output[0],"duplicate"));
        const size_t offset=grouped?1:0;
        projection.push_back(std::make_shared<c::Alias>(output[offset],"duplicate"));
        if(!star_only)projection.push_back(std::make_shared<c::Alias>(output[offset+1],"duplicate"));
        projection.push_back(std::make_shared<c::Alias>(output[offset],"duplicate"));
        logical=std::make_shared<c::Project>(std::move(projection),logical);
    }
    const auto original_output=logical->output();
    auto expected_output=original_output;
    if(mixed_false && grouped) {
        // Fixed RemoveRedundantAliases removes this actual ingress same-name
        // Alias(Attribute), then rewrites both parent grouping and output.
        // Capture its exact identity mapping; unrelated output IDs stay fixed.
        const auto aggregate=std::dynamic_pointer_cast<const c::Aggregate>(logical);
        const auto project=aggregate?std::dynamic_pointer_cast<const c::Project>(aggregate->child()):nullptr;
        const auto alias=project?std::dynamic_pointer_cast<const c::Alias>(project->project_list().at(0)):nullptr;
        const auto attribute=alias?std::dynamic_pointer_cast<const c::Attribute>(alias->child()):nullptr;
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
            const auto aggregate=std::dynamic_pointer_cast<const c::Aggregate>(optimized);
            const auto key=aggregate && aggregate->grouping_expressions().size()==1?
                std::dynamic_pointer_cast<const c::Attribute>(aggregate->grouping_expressions()[0]):nullptr;
            check(key && key->expr_id()==expected_output[0]->expr_id() &&
                key->expr_id()==output[0]->expr_id(),"optimized grouping/result must share the exact rewritten ingress key identity");
        }
        bool zero=false,null_max=false;size_t calls=0;
        optimized->foreach_up([&](const c::LogicalPlan::Ptr &node) {
            for(const auto &expression:node->expressions())expression->foreach([&](const c::Expression::Ptr &value) {
                if(const auto literal=std::dynamic_pointer_cast<const c::Literal>(value)) {
                    if(literal->data_type()==d::LogicalType::BIGINT && !literal->value().IsNull() &&
                        literal->value().GetValue<int64_t>()==0)zero=true;
                    if(literal->data_type()==d::LogicalType::BIGINT && literal->value().IsNull())null_max=true;
                }
                if(std::dynamic_pointer_cast<const c::AggregateExpression>(value))++calls;
            });
        });
        check(zero && null_max && calls==1,"default optimizer must fold FALSE COUNT/MAX while retaining ordinary aggregate");
    }
    auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"Aggregate did not use original QueryExecution/SQLExecutionRDD");
    auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(bool(root),"Aggregate has no actual native RDD");
    auto aggregate_root=root;
    // The original CollapseProject may legally absorb aliases into Aggregate
    // results. Follow actual narrow parents rather than requiring a test shape.
    while(const auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(aggregate_root))
        aggregate_root=narrow->parent();
    const auto final=std::dynamic_pointer_cast<NativeAggregateRDD>(aggregate_root);
    check(final && final->phase_binding()->phase()==c::AggregateMode::Final,"root has no selected actual Final aggregate RDD");
    auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(final->parent());
    auto partial=shuffle?std::dynamic_pointer_cast<NativeAggregateRDD>(shuffle->parent()):nullptr;
    check(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial && *splits==1,
        "permanent AggUtils did not retain one Partial/Shuffle/Final chain");
    if(star_only) {
        check(!grouped && partial->parent()->region()->output().empty() &&
            bool(std::dynamic_pointer_cast<const e::ProjectExec>(partial->parent()->region())),
            "COUNTSTAR did not retain the original ColumnPruning zero-column Project");
        const auto &states=partial->phase_binding()->states();
        check(states.size()==1 && final->phase_binding()->states().size()==1 &&
            states[0]->equals(*final->phase_binding()->states()[0]),"COUNTSTAR changed its native state definition");
    } else if(mixed_false) {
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
    const uint32_t reducers=grouped?4:1;
    check(root->get_num_partitions()==int32_t(reducers) && shuffle->get_num_partitions()==int32_t(reducers) &&
        partial->get_num_partitions()==3,"Aggregate changed actual map/reducer domain");
    auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(120),0},p::SessionId(121));
    if(huge_sum)return {std::move(execution),session,runtime,{},false,false,false};
    check(execution.query.validation && validate_plan(execution.query).size()==2 && execution.query.stages.size()==2,
        "Aggregate phases or public projection introduced an extra materialization Stage");
    const PlanStage *maps=nullptr,*reduce=nullptr;
    for(const auto &stage:execution.query.stages) {
        if(stage.id==execution.query.result_stage)reduce=&stage;else maps=&stage;
    }
    check(maps && reduce && maps->tasks.size()==3 && reduce->tasks.size()==reducers && maps->exchanges.size()==1 &&
        maps->exchanges[0].kind==(grouped?ExchangeKind::Hash:ExchangeKind::Gather) && maps->exchanges[0].buckets==reducers,
        "Aggregate did not retain three original maps and its selected reducer layout");
    check(bool(maps->native_fragment),"actual Partial has no native fragment");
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
            input.shuffle->map_begin==0 && input.shuffle->map_end==3 && input.shuffle->bucket_end==bucket+1,
            "Final Task omitted a map or changed original bucket ownership");
    }
    check(execution.public_schema.fields.size()==size_t((grouped?1:0)+(mixed_false?3:(star_only?(projected?2:1):(projected?3:2)))),"public Aggregate output ordinals lost");
    if(projected)for(const auto &field:execution.public_schema.fields)check(field.name=="duplicate","public repeated labels replaced by storage names");
    check(bool(reduce->native_fragment),"Aggregate reducer has no native fragment");
    for(const auto &field:reduce->native_fragment->output_schema)
        check(field.type.kind!=TypeKind::Uuid,"ordinary COUNT result leaked a private UUID carrier");
    return {std::move(execution),session,runtime,partial->parent()->source_rdd().input(),grouped,projected,empty,star_only,mixed_false};
}
std::string oracle_sql(const std::string &source,bool grouped,bool projected,bool empty,bool star_only,bool mixed_false=false) {
    std::string sql="SELECT ";if(grouped)sql+="key,";
    sql+=mixed_false?"count(value) FILTER (WHERE FALSE),max(value) FILTER (WHERE FALSE),count(*)":(star_only?"count(*)":"count(value),count(*)");if(projected)sql+=star_only?",count(*)":",count(value)";
    sql+=" FROM "+source;if(empty)sql+=" WHERE value < -1000";
    if(grouped)sql+=" GROUP BY key";return sql;
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(1,NULL),(2,NULL),(2,NULL))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,20::BIGINT),(1,10),(NULL,NULL),(2,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    // Three grouping values (including NULL) and four actual reducers force at
    // least one empty reducer; their row counts below are checked independently.
    check(oracle.query("SELECT key FROM "+source+" GROUP BY key").rows==3,"fixture grouping bag changed");
    std::vector<Built> plans;
    for(bool grouped:{false,true})for(bool projected:{false,true})for(bool empty:{false,true}) {
        plans.push_back(compile(fixed,grouped,projected,empty));
        check(plans.back().session.expired() && plans.back().runtime.expired() && plans.back().source.expired(),
            "EP retained compilation Session/runtime/source callback owners");
    }
    for(bool projected:{false,true})for(bool empty:{false,true}) {
        plans.push_back(compile(fixed,false,projected,empty,false,true));
        check(plans.back().session.expired() && plans.back().runtime.expired() && plans.back().source.expired(),
            "COUNTSTAR EP retained its planning owners");
    }
    for(bool grouped:{false,true})for(bool empty:{false,true}) {
        plans.push_back(compile(fixed,grouped,false,empty,false,false,true));
        check(plans.back().session.expired() && plans.back().runtime.expired() && plans.back().source.expired(),
            "mixed FALSE EP retained planning owners");
    }
    const size_t mixed_begin=plans.size()-4;
    bool sum_rejected=false;
    try {(void)compile(fixed,false,false,false,true);}
    catch(const std::exception &error) {
        const std::string text=error.what();
        sum_rejected=text.find("native aggregate public result needs")!=std::string::npos;
        if(!sum_rejected)throw;
    }
    check(sum_rejected,"unsupported native HUGEINT SUM was not explicitly rejected before Worker publication");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    // Reuse exactly the compiled artifact for replay; there is no live planner
    // or compile Connection when any Worker begins to execute it.
    for(size_t iteration=0;iteration<plans.size()+5;++iteration) {
        const auto &built=plans[iteration<plans.size()?iteration:(iteration==plans.size()?0:mixed_begin+iteration-plans.size()-1)];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto expected=oracle_sql(source,built.grouped,built.projected,built.empty,built.star_only,built.mixed_false);
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "network Partial/state Shuffle/Final changed independent DuckDB COUNT row bag");
        if(built.mixed_false) {
            const auto output=discover_parquet_table({result}).schema;
            check(output.size()==built.execution.public_schema.fields.size(),"mixed FALSE result schema width changed");
            for(size_t i=0;i<output.size();++i)
                check(decode_duckdb_type(output[i].type).EqualsIncludingCollation(
                    built.execution.public_schema.fields[i].data_type),"mixed FALSE result schema type changed");
            check(oracle.query("SELECT * FROM ("+actual+") a("+(built.grouped?"group_key,":"")+"false_count,false_max,row_count) WHERE false_count IS NULL OR false_count <> 0 OR false_max IS NOT NULL").rows==0,
                "mixed FALSE COUNT zero or MAX typed NULL was lost");
        }
        if(built.empty)check(oracle.query(actual).rows==(built.grouped?0:1),"empty global aggregate row was lost or grouped empty result synthesized");
        std::map<uint32_t,std::set<uint32_t>> selected;unsigned selected_attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected_attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        check(selected.size()==2,"Aggregate did not select exactly two real Stages");
        unsigned total=0;
        for(const auto &stage:built.execution.query.stages) {
            const auto found=selected.find(stage.id);check(found!=selected.end() && found->second.size()==stage.tasks.size(),
                "zero rows pruned a map/reducer Task or selected domain was duplicated");
            for(const auto &task:stage.tasks)check(found->second.count(task.id)==1,"selected Task IDs differ from actual plan domain");
            total+=unsigned(found->second.size());
        }
        check(total==(built.grouped?7U:4U) && selected_attempts==total,"Aggregate did not dispatch three maps and all selected reducers");
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto binding=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native Aggregate LP/default Session/two-Worker EP row bags and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
