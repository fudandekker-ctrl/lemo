#include "control_fixture.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/master/dispatch_fence.hpp"
#include <iostream>
#include <thread>

namespace {
using namespace lemo;
using namespace std::chrono_literals;
template<class F> void await_event(F ready) {
    const auto until=std::chrono::steady_clock::now()+3s;
    while(!ready()) {
        check(std::chrono::steady_clock::now()<until,"event-driven scheduler deadline");
        std::this_thread::sleep_for(1ms);
    }
}
struct EventBackend : test::control::AsyncBackend {
    std::atomic<unsigned> refreshes{0}, submits{0}, reads{0};
    std::atomic<uint32_t> capacity{1};
    std::atomic<bool> fail_result{false};
    EventBackend() {nodes[0].task_status_updates=true;}
    void refresh() override {++refreshes;nodes[0].slots=capacity.load();}
    void submit(size_t,const RemoteTask &) override {++submits;}
    RemoteStatus status(size_t n,const TaskIdentity &id) override {
        ++reads;
        if(fail_result)return {"failed",1,TaskFailure{TaskFailureCategory::Execution,"event fixture terminal failure",{},
            EngineDiagnostic{"duckdb","v2.0.0",EngineErrorPhase::Fetch,2}},{},{}};
        return AsyncBackend::status(n,id);
    }
};
struct Fixture {
    std::shared_ptr<SchedulingSignal> changes=std::make_shared<SchedulingSignal>();
    std::atomic<bool> cancelled{false};
    std::atomic<unsigned> selected{0}, control_events{0};
    std::unique_ptr<TaskSchedulerImpl> owner=std::make_unique<TaskSchedulerImpl>();
    std::shared_ptr<TaskSchedulerQuery> query;
    EventBackend *remote=nullptr;
    Fixture(std::string name,NetworkOptions options={},bool no_capacity=false,
            std::function<bool(const std::function<void()> &)> select={}, StageOutputTracker *outputs=nullptr,
            std::function<void(const RemoteAttempt &)> event={},
            std::function<std::shared_ptr<void>()> acquire={}) {
        SchedulingHooks hooks;
        hooks.subscribe_changes=[source=changes](auto wake){return source->subscribe(std::move(wake));};
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
        callbacks.check_cancelled=[this]{if(cancelled)throw Cancelled();};
        callbacks.subscribe_execution=hooks.subscribe_changes;
        callbacks.acquire_dispatch=std::move(acquire);
        callbacks.submit_fenced=[](const auto &action){action();};
        callbacks.select_fenced=std::move(select);
        callbacks.event=[this,event=std::move(event)](const auto &attempt){
            if(TaskSchedulerImpl::is_current_scheduler_thread())++control_events;
            if(event)event(attempt);
        };
        callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
        callbacks.confirm_result=[this,outputs](const auto &,const auto &worker,const auto &result,const auto &hashes){
            return PreparedTaskResult{[this,outputs,worker,result,hashes]{
                ++selected;
                if(outputs) {
                    std::vector<RemoteFile> files;
                    for(const auto &output:result.outputs)files.push_back({worker.endpoint,remote_task_key(result.identity)+"-port-0-part-0",output.bytes,{}, {},InputOrigin::ExchangeOutput});
                    outputs->selected({result,std::move(files),worker,hashes});
                }
            }};
        };
        auto backend=std::make_unique<EventBackend>();remote=backend.get();
        if(no_capacity)remote->capacity=0;
        hooks.discover=[this]{return std::vector<SchedulingWorker>{remote->nodes[0].descriptor()};};
        hooks.reserve=[](const auto &,const auto &){return true;};
        hooks.release=[](const auto &,const auto &){};
        hooks.valid=[](const auto &){return true;};
        hooks.accept=[](const auto &,const auto &action){action();return true;};
        hooks.finish_query=[](const auto &,const auto &,bool){};
        query=owner->create_query(name,options,hooks,test::with_dispatch(callbacks),std::move(backend));
        query->initialize();
    }
    ~Fixture(){query->detach();}
    void submit(const std::string &name){query->submit_tasks({1,1},{simulated_task(name,1,0)});}
    void complete(const std::string &name){owner->status_updates(remote->nodes[0].descriptor(),{{1,{name,1,0,0},"succeeded"}});}
    template<class T> T result(std::future<T> &reply) {
        if(reply.wait_for(3s)!=std::future_status::ready){query->detach();throw std::runtime_error("DAG event did not wake");}
        return reply.get();
    }
};
void control_thread_observation() {
    check(!TaskSchedulerImpl::is_current_scheduler_thread(), "ordinary caller is not a scheduler control thread");
    {
        Fixture f("event-thread-observation");
        f.submit("event-thread-observation");await_event([&]{return f.remote->submits==1;});
        f.complete("event-thread-observation");
        auto reply=std::async(std::launch::async,[&]{
            check(!TaskSchedulerImpl::is_current_scheduler_thread(), "DAG waiter is not the scheduler control thread");
            return f.query->wait_events();
        });
        check(f.result(reply).size()==1 && f.control_events>0, "actual scheduler event callbacks observe the control scope");
    }
    check(!TaskSchedulerImpl::is_current_scheduler_thread(), "scheduler shutdown cannot contaminate caller TLS");
    {
        std::atomic<bool> fail{true}, observed{false};
        Fixture f("event-thread-failure",{},false,{},nullptr,[&](const RemoteAttempt &){
            if(fail.exchange(false)) {
                observed=TaskSchedulerImpl::is_current_scheduler_thread();
                throw std::runtime_error("scheduler observation callback failure");
            }
        });
        f.submit("event-thread-failure");
        auto reply=std::async(std::launch::async,[&]{
            try { f.query->wait_events(); }
            catch(const std::runtime_error &error) { return std::string(error.what())=="scheduler observation callback failure"; }
            return false;
        });
        check(f.result(reply) && observed, "query callback failure is observed inside the actual scheduler scope");
    }
    check(!TaskSchedulerImpl::is_current_scheduler_thread(), "exceptional query cleanup preserves caller thread identity");
}
void completion_and_quiet() {
    Fixture f("event-completion");f.submit("event-completion");await_event([&]{return f.remote->submits==1;});
    std::this_thread::sleep_for(40ms);const auto before=f.remote->refreshes.load();
    std::this_thread::sleep_for(80ms);
    check(f.remote->refreshes==before && f.remote->reads==0,"idle push Task still uses periodic advancement or status probes");
    f.complete("event-completion"); // Deliberately notify before entering the DAG wait.
    auto reply=std::async(std::launch::async,[&]{return f.query->wait_events();});
    const auto events=f.result(reply);check(events.size()==1 && events[0].kind==TaskSetEventKind::Completed && f.selected==1,"completion handoff changed");
    f.query->acknowledge_events();
    f.complete("event-completion");std::this_thread::sleep_for(20ms);
    check(f.selected==1,"duplicate terminal notice selected twice");
}
void cancellation_and_stop() {
    for(bool stop:{false,true}) {
        std::cout<<"events: stop="<<stop<<std::endl;
        Fixture f(stop?"event-stop":"event-cancel");
        auto reply=std::async(std::launch::async,[&]{
            try{f.query->wait_events();return false;}catch(const Cancelled &){return !stop;}
            catch(const std::runtime_error &e){return stop && std::string(e.what())=="master scheduler stopped";}
        });
        check(reply.wait_for(30ms)==std::future_status::timeout,"empty DAG wait returned periodically");
        if(stop)f.owner.reset();else {f.cancelled=true;f.changes->notify();}
        check(f.result(reply),"cancel/stop did not wake an otherwise idle DAG");
    }
}
void resource_and_lock() {
    Fixture f("event-capacity",{},true);f.submit("event-capacity");
    std::this_thread::sleep_for(40ms);check(f.remote->submits==0,"zero capacity dispatched a Task");
    {
        auto lock=f.query->lock_state();f.remote->capacity=1;f.changes->notify();
        std::this_thread::sleep_for(40ms);check(f.remote->submits==0,"scheduler entered a held Query lock");
    }
    await_event([&]{return f.remote->submits==1;});
    f.complete("event-capacity");auto reply=std::async(std::launch::async,[&]{return f.query->wait_events();});
    check(f.result(reply).size()==1,"resource/unlock wake lost completion");
}
void selection_lock() {
    auto changes=std::make_shared<SchedulingSignal>();SchedulingMutex<std::mutex> mutex;
    mutex.set_wake([changes]{changes->notify();});
    Fixture f("event-selection",{},false,[&](const auto &action){
        std::unique_lock<SchedulingMutex<std::mutex>> lock(mutex,std::try_to_lock);
        if(!lock)return false;action();return true;
    });
    auto subscription=changes->subscribe([source=f.changes]{source->notify();});
    f.submit("event-selection");await_event([&]{return f.remote->submits==1;});
    auto lock=std::unique_lock<SchedulingMutex<std::mutex>>(mutex);f.complete("event-selection");
    await_event([&]{return f.remote->reads==1;});std::this_thread::sleep_for(30ms);
    const auto before=f.remote->refreshes.load();std::this_thread::sleep_for(40ms);
    check(f.selected==0 && f.remote->refreshes==before,"busy selection fence spins or selects without its lock");
    lock.unlock();auto reply=std::async(std::launch::async,[&]{return f.query->wait_events();});
    check(f.result(reply).size()==1 && f.selected==1,"selection unlock did not resume the candidate");
}
void dispatch_permit_unlock(bool cancel) {
    SchedulingMutex<std::mutex> terminal;
    BasicDispatchFence<SchedulingMutex<std::mutex>> fence(terminal);
    std::atomic<unsigned> refused{0};
    const std::string name = cancel ? "permit-cancel" : "permit-unlock";
    NetworkOptions options;
    options.max_attempts = 1;
    Fixture f(name, options, false, {}, nullptr, {}, [&] {
        auto permit = fence.try_acquire();
        if (!permit) ++refused;
        return permit;
    });
    terminal.set_wake([changes=f.changes] { changes->notify(); });
    std::unique_lock<SchedulingMutex<std::mutex>> lock(terminal);
    f.submit(name);
    await_event([&] { return refused.load() != 0; });
    check(!f.remote->submits, "local permit refusal reached the Worker");
    if (cancel) {
        f.cancelled = true;
        fence.close_and_wait(lock);
    }
    lock.unlock();
    if (cancel) {
        auto reply = std::async(std::launch::async, [&] {
            try { f.query->wait_events(); } catch (const Cancelled &) { return true; }
            return false;
        });
        check(f.result(reply) && !f.remote->submits && !f.selected, "unlock revived cancelled admission");
        return;
    }
    await_event([&] { return f.remote->submits == 1; });
    f.complete(name);
    auto reply = std::async(std::launch::async, [&] { return f.query->wait_events(); });
    const auto events = f.result(reply);
    check(events.size() == 1 && events[0].kind == TaskSetEventKind::Completed &&
          f.selected == 1 && f.remote->submits == 1, "permit retry changed Attempt or duplicated execution");
}
void deadlines() {
    for(bool admission:{false,true}) {
        NetworkOptions options;options.max_attempts=1;options.admission_timeout_ms=80;options.task_timeout_ms=80;
        const std::string name=admission?"event-admission-timeout":"event-task-timeout";
        Fixture f(name,options,admission);f.submit(name);
        auto reply=std::async(std::launch::async,[&]{
            try{const auto events=f.query->wait_events();return !admission && events.size()==1 && events[0].kind==TaskSetEventKind::Failed;}
            catch(const std::runtime_error &e){return admission && std::string(e.what()).find("capacity wait deadline exceeded")!=std::string::npos;}
        });
        check(f.result(reply) && f.remote->reads==0 && f.selected==0,"deadline required polling or changed failure semantics");
    }
}
void lineage_retry_identity() {
    NetworkOptions options;options.max_attempts=1;
    Fixture f("event-lineage",options);f.submit("event-lineage");await_event([&]{return f.remote->submits==1;});
    f.complete("event-lineage");auto first=std::async(std::launch::async,[&]{return f.query->wait_events();});
    const auto completed=f.result(first);
    check(completed.size()==1 && completed[0].kind==TaskSetEventKind::Completed &&
        completed[0].execution.round==1 && completed[0].results.size()==1 &&
        completed[0].results[0].identity.attempt_id==0,"lineage fixture did not complete the original identity");
    f.query->acknowledge_events();
    f.query->submit_tasks({1,2},{simulated_task("event-lineage",1,0)});
    await_event([&]{return f.remote->submits==2;});
    auto second=std::async(std::launch::async,[&]{return f.query->wait_events();});
    f.owner->status_updates(f.remote->nodes[0].descriptor(),{{2,{"event-lineage",1,0,0},"succeeded"}}); // Fresh sequence, old Attempt.
    check(second.wait_for(30ms)==std::future_status::timeout && f.selected==1,
        "old Attempt notice completed or selected output in the replacement Stage round");
    f.owner->status_updates(f.remote->nodes[0].descriptor(),{{3,{"event-lineage",1,0,1},"succeeded"}});
    const auto recovered=f.result(second);
    check(recovered.size()==1 && recovered[0].kind==TaskSetEventKind::Completed &&
        recovered[0].execution.round==2 && recovered[0].task_set!=completed[0].task_set &&
        recovered[0].results.size()==1 && recovered[0].results[0].identity.attempt_id==1 &&
        f.remote->submits==2 && f.selected==2,
        "successful prior round consumed new failure budget or replacement output reused old Attempt identity");
}

void optional_dag_deadline() {
    for(bool moving:{false,true}) {
        const std::string name=moving?"event-optional-bounded":"event-optional-deadline";
        const auto request=simulated_task(name,1,0);
        ExecutionPlan plan;plan.partition_count=1;plan.result_stage=1;
        PlanStage stage;stage.id=1;stage.native_fragment=request.spec.native_fragment;
        PlanTask task;task.id=0;task.inputs={PlanInput{{},{},true}};
        task.input_ports={{stage.native_fragment->sources.front().port,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks={task};plan.stages={stage};
        const auto root=std::filesystem::temp_directory_path()/name;std::filesystem::create_directories(root);
        StageOutputTracker outputs(plan,name,std::string(64,'a'),root);
        Fixture f(name,{},false,{},&outputs);DAGScheduler dag(plan,outputs);DAGScheduler::Callbacks callbacks;
        callbacks.make_task=[&](const auto &,const auto &){return request;};
        std::atomic<unsigned> calls{0};
        callbacks.optional_preparation=[&](uint32_t)->std::optional<OptionalPreparation::Time>{
            ++calls;return OptionalPreparation::Clock::now()+(moving?10s:50ms);
        };
        const auto begin=OptionalPreparation::Clock::now();
        auto running=std::async(std::launch::async,[&]{dag.run(*f.query,callbacks);return dag.finished();});
        await_event([&]{return f.remote->submits==1;});
        const auto elapsed=OptionalPreparation::Clock::now()-begin;
        check(elapsed>=(moving?1000ms:50ms) && calls==2,"optional preparation deadline moved or busy-polled");
        f.complete(name);check(f.result(running),"DAG did not resume after optional preparation expiry");
        f.query->detach();outputs.retire();outputs.release();std::filesystem::remove_all(root);
    }
}
void registry_notifications() {
    WorkerInventory inventory;inventory.worker_id="event-member";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";inventory.resource_revision=1;
    inventory.slots=inventory.resource_config.slots;inventory.threads=inventory.resource_config.threads;inventory.memory_bytes=inventory.resource_config.memory_bytes;
    ClusterRegistry registry(5000,100,[&](const auto &,const auto &){return inventory;});
    auto hooks=registry.scheduling();std::atomic<unsigned> notices{0};
    auto subscription=hooks.subscribe_changes([&]{++notices;});
    registry.register_worker(inventory.worker_id,"instance",{"event-member",1});
    check(notices>0,"member registration did not publish a resource change");
    const auto worker=hooks.discover().front();const TaskIdentity task{"event-ledger",1,0,0};
    check(hooks.reserve(worker,task),"notification fixture cannot reserve");
    const auto before=notices.load();hooks.release(worker,task);
    check(notices==before+1,"slot release did not publish a capacity change");
    hooks.release(worker,task);check(notices==before+1,"duplicate release published phantom capacity");
    const auto stable=notices.load();registry.heartbeat_report(inventory.worker_id,"instance",worker.registration,inventory);
    check(notices==stable,"unchanged heartbeat woke scheduling");
    registry.drain(inventory.worker_id,true);check(notices==stable+1,"drain did not publish qualification change");
    subscription.reset();registry.drain(inventory.worker_id,false);check(notices==stable+1,"expired subscription was invoked");
}
}
void scheduler_event_contracts() {
    std::cerr<<"events: control thread observation\n";control_thread_observation();
    std::cerr<<"events: completion/quiet\n";completion_and_quiet();
    std::cerr<<"events: cancellation/stop\n";cancellation_and_stop();
    std::cerr<<"events: capacity/query-lock\n";resource_and_lock();
    std::cerr<<"events: selection-lock\n";selection_lock();
    std::cerr<<"events: dispatch permit unlock/cancellation\n";
    dispatch_permit_unlock(false);
    dispatch_permit_unlock(true);
    std::cerr<<"events: deadlines\n";deadlines();
    std::cerr<<"events: lineage retry identity\n";lineage_retry_identity();
    std::cerr<<"events: optional DAG deadline\n";optional_dag_deadline();
    std::cerr<<"events: registry\n";registry_notifications();
    std::cout<<"PASS scheduler events: quiet completion early-notice cancel stop capacity query-lock selection-lock deadlines registry\n";
}
