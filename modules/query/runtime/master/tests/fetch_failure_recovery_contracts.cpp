#include "control_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>

using namespace lemo;
namespace fs = std::filesystem;
namespace {
using Clock = std::chrono::steady_clock;
class FetchLossWorker final : public test::SchedulerBackendFixture {
public:
    explicit FetchLossWorker(const SchedulingWorker &worker) {
        nodes.push_back({worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,
            true,false,worker.task_status_updates,worker.task_protocol,worker.worker_id});
    }
    std::function<void(std::vector<TaskStatusUpdate>)> notices;
    void initialize() override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t,const RemoteTask &request) override {
        std::vector<TaskStatusUpdate> updates;
        {
            std::lock_guard<std::mutex> lock(mutex);
            const auto &id=request.spec.identity;
            requests[remote_task_key(id)]=request;
            if(id.stage_id==0) {
                ++maps;
                if(id.attempt_id && !repair_started)repair_started=Clock::now();
            }
            if(id.stage_id==1 && !id.attempt_id) {
                initial_consumers.push_back(id);
                if(initial_consumers.size()==2)
                    for(const auto &consumer:initial_consumers)updates.push_back({1,consumer,"fetch_failed"});
            } else updates.push_back({1,id,"succeeded"});
        }
        if(notices && !updates.empty())notices(std::move(updates));
    }
    RemoteStatus status(size_t,const TaskIdentity &id) override {
        std::lock_guard<std::mutex> lock(mutex);++reads;
        if(id.stage_id==1 && !id.attempt_id) {
            if(initial_consumers.size()<2)return {"running",1,{},{},{}};
            // Different consumers observed different unavailable map outputs.
            return {"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"fixture missing map",id.task_id,{}},{},{}};
        }
        ResultManifest manifest;manifest.identity=id;
        for(const auto &port:requests.at(remote_task_key(id)).spec.output_ports)
            for(uint32_t bucket=0;bucket<port.buckets;++bucket)
                manifest.outputs.push_back({bucket,fs::path("/objects")/(remote_task_key(id)+output_suffix(port.port,bucket)),1,100,port.port});
        return {"succeeded",1,{},std::move(manifest),{}};
    }
    void cancel(size_t,const TaskIdentity &) override {} // A terminal failure is immutable.
    bool close_query(size_t,const std::string &) override {return true;}
    unsigned map_submits() {std::lock_guard<std::mutex> lock(mutex);return maps;}
    std::optional<Clock::time_point> first_repair() {std::lock_guard<std::mutex> lock(mutex);return repair_started;}
    unsigned status_reads() {std::lock_guard<std::mutex> lock(mutex);return reads;}
private:
    std::mutex mutex;
    std::vector<SchedulingNode> nodes;
    std::map<std::string,RemoteTask> requests;
    std::vector<TaskIdentity> initial_consumers;
    std::optional<Clock::time_point> repair_started;
    unsigned maps=0,reads=0;
};
void fetch_loss_case(const fs::path &root,bool pushed,bool cancel_window) {
    fs::create_directories(root);
    auto plan=test::native_shuffle_tasks({"/fixture/a.parquet","/fixture/b.parquet"},2);
    StageOutputTracker outputs(plan,"fetch-loss",std::string(64,'a'),root);
    WorkerInventory inventory;inventory.worker_id="fetch-worker";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";inventory.resource_config.slots=4;inventory.slots=4;
    inventory.threads=inventory.resource_config.threads;inventory.memory_bytes=inventory.resource_config.memory_bytes;
    inventory.resource_revision=1;inventory.task_status_protocol=pushed?1:0;
    ClusterRegistry registry(60000,500,[&](const auto &,const auto &){return inventory;});
    registry.register_worker(inventory.worker_id,"instance",{"127.0.0.1",1});
    const auto resources=registry.scheduling();const auto worker=resources.discover().at(0);
    TaskSchedulerImpl owner;
    auto backend=std::make_unique<FetchLossWorker>(worker);auto *remote=backend.get();
    remote->notices=pushed ? std::function<void(std::vector<TaskStatusUpdate>)>([&](auto updates){owner.status_updates(worker,updates);})
        : std::function<void(std::vector<TaskStatusUpdate>)>{};
    std::atomic<bool> cancelled{false};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[&]{if(cancelled.load())throw Cancelled();};
    callbacks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
    callbacks.submit_fenced=[](const auto &action){action();};callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &result){return std::vector<std::string>(result.outputs.size(),std::string(64,'a'));};
    callbacks.confirm_result=[&](const auto &,const auto &target,const ResultManifest &result,const auto &hashes) {
        return PreparedTaskResult{[&,target,result,hashes] {
            std::vector<RemoteFile> files;
            for(size_t i=0;i<result.outputs.size();++i)
                files.push_back({target.endpoint,remote_task_key(result.identity)+output_suffix(result.outputs[i].port,result.outputs[i].partition),100,{}, {},InputOrigin::ExchangeOutput});
            outputs.selected({result,std::move(files),target,hashes});
        }};
    };
    NetworkOptions options;options.max_attempts=1;options.max_consecutive_stage_attempts=2;
    auto query=owner.create_query("fetch-loss",options,resources,test::with_dispatch(callbacks),std::move(backend));
    query->initialize();DAGScheduler dag(make_plan_snapshot(plan,"fetch-loss"),outputs);
    DAGScheduler::Callbacks hooks;
    hooks.make_task=[&](const PlanStage &stage,const PlanTask &task) {
        RemoteTask request;
        request.spec=plan_task_spec(plan,stage,task,{"fetch-loss",stage.id,task.id,0},"/output");
        request.spec.inputs.assign(task.inputs.size(),{{},0,{},true});request.files.resize(task.inputs.size());
        for(size_t i=0;i<task.inputs.size();++i)if(task.inputs[i].producer) {
            request.files[i]=outputs.input(*task.inputs[i].producer);request.spec.inputs[i]={"/network/input",100};
        }
        return request;
    };
    unsigned invalidated=0,terminal=0,facts=0,producer_rounds=0;
    hooks.invalidated=[&](const auto &,const auto &){++invalidated;};
    hooks.before_begin=[&](const PlanStage &stage,uint64_t round,const std::vector<uint32_t> &missing) {
        if(stage.id==0){++producer_rounds;if(round==2)check(missing.size()==2,"map losses were repaired separately");}
    };
    std::optional<Clock::time_point> first_failure;
    std::optional<TaskSetEvent> old_notice;
    const auto until=Clock::now()+std::chrono::seconds(5);
    while(!dag.finished()) {
        check(Clock::now()<until,"FetchFailed convergence deadline");
        dag.submit_ready(*query,hooks);
        const auto events=query->wait_events(Clock::now()+std::chrono::milliseconds(5));
        for(const auto &event:events) {
            if(event.kind==TaskSetEventKind::FetchFailed) {
                ++terminal;if(!first_failure)first_failure=Clock::now();
                dag.handle_events(*query,hooks,{event},{});
                auto foreign=event;foreign.kind=TaskSetEventKind::FetchFailureNotice;foreign.task_set+=1000;
                foreign.failed_input=1-*event.failed_input;
                dag.handle_events(*query,hooks,{foreign},{});
                check(invalidated==1,"unknown TaskSet loss notice invalidated another map");
                if(cancel_window) {
                    cancelled=true;
                    bool stopped=false;try{dag.run(*query,hooks);}catch(const Cancelled &){stopped=true;}
                    query->abandon(true);query->detach();
                    auto late=foreign;late.task_set=event.task_set;
                    dag.handle_events(*query,hooks,{late},{});
                    check(invalidated==1,"aborted DAG accepted a late loss notice");
                    check(stopped && remote->map_submits()==2,"cancelled recovery window submitted repairs");
                    for(const auto &member:registry.members())
                        resources.finish_query(member.worker,"fetch-loss",query->close_query(member.worker));
                    const auto member=registry.members().at(0);
                    check(!member.reserved && !member.occupied,"cancelled recovery retained confirmed Worker occupancy");
                    return;
                }
            } else {
                if(event.kind==TaskSetEventKind::FetchFailureNotice){++facts;old_notice=event;}
                dag.handle_events(*query,hooks,{event},{});
            }
        }
        query->acknowledge_events();
    }
    check(terminal==1 && facts==1 && invalidated==2 && producer_rounds==2 && remote->map_submits()==4,
        "FetchFailed facts duplicated terminal/budget or did not merge both missing maps");
    const auto repair=remote->first_repair();
    check(first_failure && repair && *repair>=*first_failure+std::chrono::milliseconds(200),
        "FetchFailed repair bypassed Spark's aggregation window");
    check(old_notice.has_value(),"retiring consumer did not report its lost input");
    dag.handle_events(*query,hooks,{*old_notice},{});
    check(outputs.ready(0) && outputs.ready(1) && invalidated==2,"old consumer round revoked repaired output");
    if(pushed)check(remote->status_reads()>=6,"pushed terminal label was not resolved to full Status");
    query->detach();
    const auto member=registry.members().at(0);
    check(!member.reserved && !member.occupied,"merged recovery leaked confirmed Worker occupancy");
}
} // namespace
void fetch_failure_recovery_contracts(const fs::path &root) {
    fetch_loss_case(root/"legacy",false,false);
    fetch_loss_case(root/"pushed",true,false);
    fetch_loss_case(root/"cancel",false,true);
}
