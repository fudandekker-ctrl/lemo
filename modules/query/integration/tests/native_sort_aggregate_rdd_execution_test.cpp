#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "../../../../tests/native_sort_aggregate_fixture.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/scheduler/job_listener.hpp"
#include <set>
#include "lemo/common/fingerprint.hpp"
#include "lemo/duckdb/types.hpp"
#include <iostream>
namespace {
using namespace lemo;
namespace f=test::sort_aggregate;
struct Built {std::optional<NativeRDDExecution> execution;bool complete,empty,enabled;std::weak_ptr<NativePlanningRuntime> runtime;std::optional<double> sample_fraction;};
Built compile(const TableDefinition &fixed,bool enabled,bool complete,bool empty,bool cleanup_enabled=true,
        f::GeneratedInput generated=f::GeneratedInput::None,bool outer=false,std::optional<double> sample_fraction={},
        f::GeneratedProjection projection=f::GeneratedProjection::None) {
    try {
        lemo::execution::PlanningHeapHost heap;
        std::optional<NativeRDDExecution> execution;
        std::weak_ptr<NativePlanningRuntime> runtime;
        heap.invoke([&](lemo::execution::PlanningOwnerAccess &access) {
            auto owner_root=util::ThreadContext::bind_root();
            f::Fixture fixture(access,fixed,enabled,complete,empty,false,cleanup_enabled,generated,outer,sample_fraction,projection);
            runtime=fixture.runtime;
            auto core=lemo::execution::export_execution_rdd(fixture.wrapper);
            f::check(core==fixture.wrapper->sql_core(),"SortAggregate export changed its original SQLExecutionRDD core");
            execution.emplace(lower_native_rdd_execution(fixture.wrapper,{physical::PlanId(211),0},physical::SessionId(212)));
        });
        heap.collect();heap.close();
        f::check(execution->query.stages.size()==2 && validate_plan(execution->query).size()==2,
            "aggregate core/local Sort added a materialization Stage");
        unsigned tasks=0;
        for(const auto &stage:execution->query.stages) {
            tasks+=unsigned(stage.tasks.size());
            f::check(stage.tasks.size()==size_t(stage.id==execution->query.result_stage?(complete?1:4):3),
                "SortAggregate changed the original map/reducer partition domain");
        }
        f::check(tasks==(complete?4U:7U),"core/local Sort dispatched extra Tasks");
        if(generated!=f::GeneratedInput::None) {
            for(const auto &stage:execution->query.stages)for(const auto &task:stage.tasks) {
                size_t generators=0;
                const auto &fragment=plan_native_fragment(stage,task);
                if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)
                    if(node.fragment.format_version==41 || node.fragment.format_version==42) {
                        ++generators;
                    }
                f::check(generators==(stage.id==execution->query.result_stage?0U:1U),
                    "Generate must occur once per source Task and never in Final");
            }
        }
        if(sample_fraction) {
            size_t samplers=0;
            for(const auto &stage:execution->query.stages) for(const auto &task:stage.tasks) {
                const auto &fragment=plan_native_fragment(stage,task);
                if(!is_native_region(fragment))continue;
                for(const auto &node:decode_native_region(fragment).nodes)if(is_native_sample(node.fragment)) {
                    ++samplers;const auto controls=decode_native_sample(node.fragment).sample;
                    f::check(stage.id!=execution->query.result_stage && controls.partitions==3 && controls.seed==123 &&
                        controls.fraction==*sample_fraction && node.partition_id==std::optional<uint32_t>(task.id),
                        "SortAggregate changed the actual sampler Partition or resampled in Final");
                }
            }
            f::check(samplers==3,"SortAggregate duplicated or omitted a source sampler");
        }
        return {std::move(*execution),complete,empty,enabled,std::move(runtime),sample_fraction};
    } catch(const std::exception &error) {
        throw std::runtime_error("SortAggregate compile enabled="+std::to_string(enabled)+
            " complete="+std::to_string(complete)+" empty="+std::to_string(empty)+
            " cleanup="+std::to_string(cleanup_enabled)+": "+error.what());
    }
}
struct OrderObservations {
    std::set<uint32_t> outputs;
    std::map<uint32_t,ResultManifest> manifests;
    std::map<uint32_t,std::vector<std::string>> hashes;
    size_t empty_outputs=0;
    uint64_t ordered_pairs=0;
    std::exception_ptr failure;
};
using SelectedAttempt=std::function<RemoteAttempt(const TaskIdentity &)>;
class ReducerOrderListener final : public scheduler::JobListener {
public:
    ReducerOrderListener(std::shared_ptr<OrderObservations> observed,SelectedAttempt selected)
        : observed_(std::move(observed)),selected_(std::move(selected)) {}
    void task_succeeded(int32_t output,const std::any &value) override {
        try {
            const auto &receipt=std::any_cast<const NativeResultPartitionReceipt &>(value);
            f::check(output>=0 && receipt.output_id==uint32_t(output) && receipt.selected && receipt.definition &&
                receipt.selected->identity.stage_id==receipt.definition->plan().result_stage,
                "ordering probe requires an actual published selected receipt");
            f::check(observed_->outputs.insert(receipt.output_id).second,"duplicate reducer publication receipt");
            const auto &identity=receipt.selected->identity;
            const auto task=receipt.definition->find_task(identity.stage_id,identity.task_id);
            f::check(bool(task),"published reducer is absent from its frozen definition");
            const auto spec=receipt.definition->task_base(identity.stage_id,task->native_variant)->bind(*task,identity,"/sort-order-probe");
            validate_result_layout(spec,*receipt.selected);
            const auto attempt=selected_(identity);
            const auto hashes=NetworkClient(attempt.worker,30000).output_hashes(attempt.incarnation,*receipt.selected);
            f::check(hashes.size()==receipt.selected->outputs.size(),"selected reducer hash metadata omitted an output");
            uint64_t rows=0;bool found=false;
            for(size_t i=0;i<receipt.selected->outputs.size();++i) {
                const auto &file=receipt.selected->outputs[i];
                if(file.port!=receipt.definition->plan().result_port)continue;
                const auto port=std::find_if(spec.output_ports.begin(),spec.output_ports.end(),
                    [&](const auto &candidate){return candidate.port==file.port;});
                // This fixture's final port is Single: DuckDBShuffleWriter
                // emits ordinary Parquet, never native-COPY packed Hash files.
                f::check(port!=spec.output_ports.end() && port->layout==OutputLayout::Single &&
                    file.format==ShuffleFormat::Parquet && file.parquet_parts.empty(),
                    "final Single Parquet writer changed its non-packed output contract");
                if(!file.bytes)f::check(!file.rows && empty_shuffle_output(spec,file) &&
                    hashes[i]==fingerprint_bytes("").sha256,"invalid payload-free empty output receipt");
                else f::check(hashes[i].size()==64,"selected reducer omitted its immutable payload digest");
                rows+=file.rows;found=true;
            }
            f::check(found,"published reducer receipt omitted its result output port");
            if(!rows)++observed_->empty_outputs;
            observed_->manifests.emplace(identity.task_id,*receipt.selected);
            observed_->hashes.emplace(identity.task_id,hashes);
        } catch(...) { if(!observed_->failure)observed_->failure=std::current_exception(); }
    }
    void job_failed(std::exception_ptr failure) override {
        if(!observed_->failure)observed_->failure=failure?failure:
            std::make_exception_ptr(std::runtime_error("ordering listener received empty failure"));
    }
private:
    const std::shared_ptr<OrderObservations> observed_;
    const SelectedAttempt selected_;
};
// Reuse native_window_rdd_execution_test's retained-result download contract.
struct RetainedResults {
    std::vector<RemoteResultFile> files;
    ~RetainedResults() {
        for(const auto &file:files)try {NetworkClient(file.owner,30000).release_result(file.incarnation,file.key);}catch(...) {}
    }
};
OrderObservations execute(const Built &built,const std::string &source,DuckDBExecutor &oracle,
        const std::filesystem::path &run_directory,const std::vector<Endpoint> &endpoints,bool require_multiple=false) {
    test::RegisteredCoordinator coordinator(run_directory,endpoints);
    auto observations=std::make_shared<OrderObservations>();
    auto compiled=built.execution->query;
    auto native_job=std::make_shared<NativeJobCompilation>(*compiled.native_job);
    SelectedAttempt selected=[&](const TaskIdentity &identity) {
        std::optional<RemoteAttempt> result;
        for(const auto &attempt:coordinator.attempts())if(attempt.identity==identity && attempt.state=="selected") {
            f::check(!result,"receipt has duplicate selected Attempt owners");result=attempt;
        }
        f::check(result.has_value() && !result->incarnation.empty(),"receipt has no exact selected Worker incarnation");
        return *result;
    };
    native_job->make_listener=[observations,selected] {return std::make_shared<ReducerOrderListener>(observations,selected);};
    compiled.native_job=std::move(native_job);
    const auto result=coordinator.execute_result(compiled,QueryResultDelivery::RemotePartitions);
    RetainedResults retained{result.remote_files};
    if(observations->failure)std::rethrow_exception(observations->failure);
    f::check(observations->outputs.size()==size_t(built.complete?1:4),
        "publication did not authenticate every reducer receipt, including empty partitions");
    if(!built.complete && !built.empty && !built.sample_fraction && !require_multiple)f::check(observations->empty_outputs>0,
        "grouped fixture must retain an actual empty reducer receipt");
    size_t nonempty=0;
    for(const auto &entry:observations->manifests) {
        uint64_t rows=0;for(const auto &file:entry.second.outputs)if(file.port==compiled.result_port)rows+=file.rows;
        if(rows)++nonempty;
    }
    f::check(result.remote_files.size()==std::max(size_t(1),nonempty),
        "remote delivery lost a nonempty reducer or changed the schema-bearing all-empty contract");
    std::set<uint32_t> downloaded_tasks;std::string paths;
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    auto settings=connection.Query("SET threads=1");if(settings->HasError())settings->ThrowError();
    for(const auto &file:result.remote_files) {
        f::check(file.identity.stage_id==compiled.result_stage && downloaded_tasks.insert(file.identity.task_id).second,
            "remote delivery selected a duplicate or foreign reducer");
        const auto &manifest=observations->manifests.at(file.identity.task_id);
        const auto &output=manifest.outputs.at(file.output);
        f::check(manifest.identity==file.identity && output.port==compiled.result_port && output.bytes==file.bytes &&
            observations->hashes.at(file.identity.task_id).at(file.output)==file.sha256,
            "retained result differs from the selected reducer receipt");
        const auto path=run_directory/("ordered-reducer-"+std::to_string(file.identity.task_id)+".parquet");
        NetworkClient(file.owner,30000).download(file.key,file.bytes,path);
        const auto fingerprint=fingerprint_local_file(path);
        f::check(fingerprint.bytes==file.bytes && fingerprint.sha256==file.sha256,
            "downloaded reducer differs from its immutable result receipt");
        const auto stage=std::find_if(compiled.stages.begin(),compiled.stages.end(),[&](const auto &value){return value.id==compiled.result_stage;});
        const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &value){return value.id==file.identity.task_id;});
        const auto frozen=native_output_fragment(plan_native_fragment(*stage,*task),compiled.result_port).output_schema;
        const auto schema=discover_parquet_table({path}).schema;
        f::check(schema.size()==frozen.size(),"downloaded reducer schema width differs from frozen artifact");
        for(size_t i=0;i<schema.size();++i)f::check(schema[i].name==frozen[i].name &&
            scalar_storage_type(schema[i].type)==frozen[i].type,
            "downloaded reducer storage column/type differs from frozen artifact");
        const auto query="SELECT * FROM read_parquet("+sql_string(path.string())+")";
        auto emitted=connection.Query(query),ordered=connection.Query(query+" ORDER BY 1 ASC NULLS FIRST");
        if(emitted->HasError())emitted->ThrowError();if(ordered->HasError())ordered->ThrowError();
        f::check(emitted->RowCount()==output.rows && ordered->RowCount()==output.rows,
            "downloaded reducer row count differs from selected manifest");
        for(duckdb::idx_t row=0;row<emitted->RowCount();++row)for(duckdb::idx_t column=0;column<3;++column)
            f::check(emitted->Collection().GetValue(column,row).ToString()==ordered->Collection().GetValue(column,row).ToString(),
                "actual reducer is not grouped-key ASC NULLS FIRST after optional cleanup");
        observations->ordered_pairs+=output.rows?output.rows-1:0;
        if(!paths.empty())paths+=',';paths+=sql_string(path.string());
    }
    if(!built.complete && require_multiple)f::check(observations->ordered_pairs>0,
        "wide cleanup-off fixture must compare several emitted rows within a real reducer");
    const auto expected="SELECT key,count(value) FILTER(WHERE key IS NULL),count(*) FROM "+
        source+(built.empty?" WHERE FALSE":"")+" GROUP BY key";
    const auto actual="SELECT * FROM read_parquet(["+paths+"])";
    f::check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
        "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
        "network FILTER/NULL/duplicate grouping differs from independent SQL oracle");
    if(built.empty)f::check(oracle.query(actual).rows==0,"empty grouped partitions synthesized a row");
    if(built.complete) {
        auto emitted=connection.Query(actual),ordered=connection.Query(expected+" ORDER BY key ASC NULLS FIRST");
        if(emitted->HasError())emitted->ThrowError();if(ordered->HasError())ordered->ThrowError();
        f::check(emitted->RowCount()==ordered->RowCount(),"Complete ordering changed row count");
        for(duckdb::idx_t row=0;row<emitted->RowCount();++row)for(duckdb::idx_t column=0;column<3;++column)
            f::check(emitted->Collection().GetValue(column,row).ToString()==ordered->Collection().GetValue(column,row).ToString(),
                "removed outer Sort was not realized by the Complete Task");
    }
    unsigned selected_tasks=0;
    for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected_tasks;
    f::check(selected_tasks==(built.complete?4U:7U),"core/local Sort changed selected Task count");
    return *observations;
}
void run(f::Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto first=directory.path/"a.parquet",second=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(NULL,NULL),(1,20),(1,20),(2,NULL))t(key,value)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,30::BIGINT),(2,NULL))t(key,value)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    const auto nonempty=discover_parquet_table({first,second,first});
    const auto source="read_parquet(["+sql_string(first.string())+","+sql_string(second.string())+","+sql_string(first.string())+"])";
    std::vector<Built> plans;
    for(bool enabled:{false,true})for(bool complete:{false,true})for(bool no_rows:{false,true}) {
        plans.push_back(compile(nonempty,enabled,complete,no_rows));
        f::check(plans.back().runtime.expired(),"compiled artifact retained its planning runtime");
    }
    WorkerServer first_worker({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first_worker.start();
    WorkerServer second_worker({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second_worker.start();
    const std::vector<Endpoint> endpoints{first_worker.endpoint(),second_worker.endpoint()};
    size_t main_receipts=0,main_empty_receipts=0;uint64_t main_ordered_pairs=0;
    for(size_t i=0;i<plans.size()+2;++i) {
        const auto &built=plans.at(i<plans.size()?i:(i==plans.size()?4:6));
        const auto observed=execute(built,source,oracle,directory.path/("run-"+std::to_string(i)),endpoints);
        main_receipts+=observed.outputs.size();main_empty_receipts+=observed.empty_outputs;main_ordered_pairs+=observed.ordered_pairs;
    }
    std::cout<<"SORT_AGGREGATE_MAIN cases=8 replay=2 checked_reducer_receipts="<<main_receipts
        <<" empty_receipts="<<main_empty_receipts<<" ordered_pairs="<<main_ordered_pairs<<'\n';
    // Independent matrix: preserve the original eight cases and two replays.
    // Required preparation/validation stays active with optional cleanup off.
    const auto wide=directory.path/"cleanup-wide.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(NULL,NULL),(1,20),(1,20),(2,NULL),"
        "(3,7),(3,7),(4,NULL),(5,20),(6,20),(7,NULL),(8,7),(9,7))t(key,value)) TO "+sql_string(wide.string())+" (FORMAT PARQUET)");
    const auto cleanup_input=discover_parquet_table({wide,second,wide});
    const auto cleanup_source="read_parquet(["+sql_string(wide.string())+","+sql_string(second.string())+","+sql_string(wide.string())+"])";
    size_t cleanup_cases=0,cleanup_receipts=0,cleanup_empty_receipts=0;uint64_t cleanup_ordered_pairs=0;
    for(bool enabled:{false,true})for(bool complete:{false,true}) {
        const auto built=compile(cleanup_input,enabled,complete,false,false);
        f::check(built.runtime.expired(),"cleanup-off artifact retained its planning runtime");
        const auto observed=execute(built,cleanup_source,oracle,directory.path/("cleanup-off-"+std::to_string(cleanup_cases)),endpoints,true);
        cleanup_receipts+=observed.outputs.size();cleanup_empty_receipts+=observed.empty_outputs;cleanup_ordered_pairs+=observed.ordered_pairs;
        ++cleanup_cases;
    }
    f::check(cleanup_cases==4,"independent cleanup-off matrix changed its scope");
    // Independent generated-input matrix. The oracle expands each actual
    // source occurrence; EXCEPT ALL retains duplicate/NULL multiplicities.
    size_t generated_cases=0;
    for(bool enabled:{false,true})for(bool outer:{false,true})
        for(const auto shape:{f::GeneratedInput::Duplicates,f::GeneratedInput::Empty,f::GeneratedInput::Null}) {
            const auto built=compile(nonempty,enabled,false,false,true,shape,outer);
            f::check(built.runtime.expired(),"generated artifact retained its planning owner");
            const auto list=shape==f::GeneratedInput::Duplicates?"[s.key,s.key,NULL::BIGINT]":
                shape==f::GeneratedInput::Empty?"[]::BIGINT[]":"NULL::BIGINT[]";
            const auto expanded="(SELECT g.key,s.value FROM "+source+" s "+
                (outer?"LEFT JOIN LATERAL ":"CROSS JOIN LATERAL ")+"UNNEST("+list+") g(key)"+
                (outer?" ON TRUE":"")+")";
            execute(built,expanded,oracle,directory.path/("generated-"+std::to_string(generated_cases)),endpoints);
            // Replay the same frozen plan after planning heap/runtime release.
            if(enabled && shape==f::GeneratedInput::Duplicates)
                execute(built,expanded,oracle,directory.path/("generated-replay-"+std::to_string(generated_cases)),endpoints);
            ++generated_cases;
        }
    // A real filter and renamed slots must consume the generated output.
    // Dropping the generated key must preserve its duplicate/outer row bag.
    size_t generated_projection_cases=0;
    for(bool enabled:{false,true})for(bool outer:{false,true})
        for(const auto shape:{f::GeneratedInput::Duplicates,f::GeneratedInput::Empty,f::GeneratedInput::Null})
        for(const auto projection:{f::GeneratedProjection::Aliases,f::GeneratedProjection::ParentOnly}) {
            const auto built=compile(nonempty,enabled,false,false,true,shape,outer,{},projection);
            f::check(built.runtime.expired(),"projected Generate artifact retained its planning owner");
            const auto key=projection==f::GeneratedProjection::ParentOnly?"s.value":"g.key";
            const auto list=shape==f::GeneratedInput::Duplicates?"[s.key,s.key,NULL::BIGINT]":
                shape==f::GeneratedInput::Empty?"[]::BIGINT[]":"NULL::BIGINT[]";
            const auto expanded="(SELECT "+std::string(key)+" AS key,s.value FROM "+source+" s "+
                (outer?"LEFT JOIN LATERAL ":"CROSS JOIN LATERAL ")+"UNNEST("+list+") g(key)"+
                (outer?" ON TRUE":"")+" WHERE s.value IS NOT NULL)";
            execute(built,expanded,oracle,directory.path/("generated-projection-"+std::to_string(generated_projection_cases)),endpoints);
            ++generated_projection_cases;
        }
    // Each source occurrence is sampled independently before either input
    // Sort. The oracle keeps NULLs and duplicate files with UNION ALL.
    size_t sampled_cases=0;
    for(bool enabled:{false,true})for(bool complete:{false,true})for(bool cleanup:{false,true})for(double fraction:{0.0,0.5,1.0}) {
        const auto built=compile(cleanup_input,enabled,complete,false,cleanup,f::GeneratedInput::None,false,fraction);
        f::check(built.runtime.expired(),"sampled aggregate retained its planning runtime");
        std::string sampled_source="(";
        const std::vector<std::filesystem::path> occurrences{wide,second,wide};
        for(size_t i=0;i<occurrences.size();++i) {
            if(i)sampled_source+=" UNION ALL ";
            sampled_source+="(SELECT * FROM read_parquet("+sql_string(occurrences[i].string())+")"+
                (fraction==0?" WHERE FALSE":" USING SAMPLE bernoulli ("+std::to_string(fraction*100)+
                    " PERCENT) REPEATABLE ("+std::to_string(123+i)+")")+")";
        }
        sampled_source+=")";
        const auto observed=execute(built,sampled_source,oracle,directory.path/("sampled-"+std::to_string(sampled_cases)),endpoints,fraction==1);
        if(fraction==1)f::check(observed.ordered_pairs>0,"full-rate Sample must exercise actual adjacent reducer row ordering");
        if(enabled && fraction==0.5)
            execute(built,sampled_source,oracle,directory.path/("sampled-replay-"+std::to_string(sampled_cases)),endpoints);
        ++sampled_cases;
    }
    for(bool enabled:{false,true})for(bool complete:{false,true}) {
        const auto built=compile(nonempty,enabled,complete,true,true,f::GeneratedInput::None,false,0.5);
        execute(built,source,oracle,directory.path/(std::string("sampled-empty-")+std::to_string(enabled)+"-"+std::to_string(complete)),endpoints);
    }
    std::cout<<"SORT_AGGREGATE_SAMPLED cases="<<sampled_cases<<" empty=4 replay=4\n";
    std::cout<<"SORT_AGGREGATE_GENERATED cases="<<generated_cases<<" replay=2\n";
    std::cout<<"SORT_AGGREGATE_GENERATED_PROJECTION cases="<<generated_projection_cases<<"\n";
    std::cout<<"SORT_AGGREGATE_CLEANUP_OFF cases="<<cleanup_cases<<" replay=0 checked_reducer_receipts="<<cleanup_receipts
        <<" empty_receipts="<<cleanup_empty_receipts<<" ordered_pairs="<<cleanup_ordered_pairs<<'\n';
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();f::Directory directory;run(directory);directory.success=true;
        std::cout<<"Native SortAggregate enabled/disabled Partial/Final/Complete two-Worker bags and replay passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
