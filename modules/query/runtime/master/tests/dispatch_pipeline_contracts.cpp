#include "control_fixture.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/common/cancellation.hpp"
#include <iostream>
#include <map>
#include <mutex>
#include <thread>
#include <sstream>
#include <iomanip>

using namespace lemo;
using lemo::test::control::AsyncGate;
using lemo::test::control::AsyncBackend;
namespace fs = std::filesystem;

void dispatch_budget_contract() {
    DispatchPipelineLimits limits;
    limits.prepared_tasks=2;limits.query_prepared_tasks=1;
    limits.sends=2;limits.query_sends=1;limits.worker_sends=1;
    limits.prepared_bytes=limits.query_prepared_bytes=limits.send_bytes=limits.query_send_bytes=limits.worker_send_bytes=1024;
    DispatchBudget budget(limits);
    check(budget.fits_preparation(1024) && !budget.fits_preparation(1025) && !budget.fits_preparation(0),
        "optional preparation cannot inspect the immutable entry budget");
    auto a=budget.prepare("a",600);
    check(a && !budget.prepare("a",1) && !budget.prepare("b",600),"ready queue ignored Query/byte limits");
    auto b=budget.prepare("b",400);
    check(b && !budget.prepare("c",1),"ready queue ignored count limit");
    const auto observed=budget.snapshot("a");
    check(observed && observed->prepared_tasks==2 && observed->prepared_bytes==1000 &&
        observed->query_prepared_tasks==1 && observed->query_prepared_bytes==600 &&
        observed->limits.query_prepared_tasks==1,"budget snapshot changed scope or units");
    check(observed->blockers(true,1).global_count && observed->blockers(true,1).query_count,
        "full preparation count limits were not diagnosed");
    auto alias=a;a.reset();
    check(!budget.prepare("a",1),"shared credit released before its last owner");
    alias.reset();b.reset();check(bool(budget.prepare("a",1024)),"ready credits leaked");
    rejects([&]{budget.prepare("a",1025);});
    SchedulingWorker w1{{"worker-1",1},"instance","generation",8},w2{{"worker-2",1},"instance","generation",8};
    a=budget.send("a",600,w1);
    check(a && !budget.send("a",1,w2) && !budget.send("b",1,w1),"send credits ignored Query/Worker limits");
    b=budget.send("b",400,w2);check(b && !budget.send("c",1,w2),"send credits ignored global count/bytes");
    a.reset();b.reset();check(bool(budget.send("a",1024,w1)),"send credits leaked");
    const auto empty=budget.snapshot("a");
    check(empty && !empty->prepared_tasks && !empty->sends && !empty->query_sends,
        "budget observation retained or fabricated credits");
    rejects([&]{budget.send("a",1025,w1);});
    DispatchPipelineLimits byte_limits;
    byte_limits.prepared_bytes=byte_limits.query_prepared_bytes=1000;
    byte_limits.send_bytes=byte_limits.query_send_bytes=byte_limits.worker_send_bytes=1000;
    DispatchBudget bytes(byte_limits);
    auto prepared=bytes.prepare("bytes",600), sending=bytes.send("bytes",600,w1);
    const auto sample=bytes.snapshot("bytes");
    const auto prepare_blocked=sample->blockers(true,401), send_blocked=sample->blockers(false,401);
    check(prepare_blocked.global_bytes && prepare_blocked.query_bytes && !prepare_blocked.global_count &&
        !prepare_blocked.query_count && send_blocked.global_bytes && send_blocked.query_bytes &&
        !send_blocked.global_count && !send_blocked.query_count,"byte headroom was mistaken for available admission");
    check(!sample->blockers(true,400).global_bytes && !sample->blockers(false,400).query_bytes &&
        !sample->blockers(false,UINT64_MAX).global_count && sample->blockers(false,UINT64_MAX).global_bytes,
        "quota observation lost exact-fit or overflow boundary");
    prepared.reset();sending.reset();
    check(!bytes.snapshot("bytes")->blockers(true,401).query_bytes &&
        !bytes.snapshot("bytes")->blockers(false,401).global_bytes,"released credits left stale quota blockers");
}
struct PipelineReplies {
    struct Reply { std::promise<int> promise;std::function<void()> done;std::shared_ptr<void> lease; };
    std::mutex mutex;
    bool hold=true;
    std::vector<std::shared_ptr<Reply>> waiting;
    std::atomic<unsigned> sends{0}, peak{0}, outstanding{0};
    void finish(const std::shared_ptr<Reply> &reply) {
        reply->lease.reset();--outstanding;reply->promise.set_value(0);if(reply->done)reply->done();
    }
    void resume() {
        std::vector<std::shared_ptr<Reply>> replies;
        {std::lock_guard<std::mutex> lock(mutex);hold=false;replies.swap(waiting);}
        for(auto &reply:replies)finish(reply);
    }
};
class PipelineBackend final : public AsyncBackend {
public:
    explicit PipelineBackend(std::shared_ptr<PipelineReplies> replies) : replies_(std::move(replies)) {
        nodes.clear();
        for(unsigned i=0;i<10000;++i)
            nodes.push_back({{"logical-worker-"+std::to_string(i),1},"instance",true,1,"generation",true,false,false,37});
    }
    AsyncSubmitter submission(size_t index) override {
        const auto worker=nodes.at(index).descriptor();
        return [state=replies_,worker](const RemoteTask &task,auto acquire,auto done) {
            auto reply=std::make_shared<PipelineReplies::Reply>();auto future=reply->promise.get_future();
            reply->lease=acquire();reply->done=std::move(done);
            check(bool(reply->lease) && task.registration==worker.registration,"pipeline changed target/fence");
            ++state->sends;const auto active=++state->outstanding;
            auto old=state->peak.load();while(old<active && !state->peak.compare_exchange_weak(old,active)){}
            {std::lock_guard<std::mutex> lock(state->mutex);
                if(state->hold && task.spec.identity.query_id=="pipeline-main"){state->waiting.push_back(reply);return future;}}
            state->finish(reply);return future;
        };
    }
    std::future<RemoteStatus> status_async(size_t worker,const TaskIdentity &id,std::function<void()> done) override {
        std::promise<RemoteStatus> promise;auto reply=promise.get_future();promise.set_value(AsyncBackend::status(worker,id));
        if(done)done();return reply;
    }
private:
    std::shared_ptr<PipelineReplies> replies_;
};
void placement_wait_diagnostics() {
    for (unsigned mode=0;mode<3;++mode) {
        TaskSchedulerImpl owner;
        auto backend=std::make_unique<AsyncBackend>();auto *remote=backend.get();
        remote->nodes.resize(1);remote->nodes.front().slots=1;
        const auto worker=remote->nodes.front().descriptor();
        std::atomic<unsigned> reservations{0};
        SchedulingHooks resources;
        resources.discover=[worker] { return std::vector<SchedulingWorker>{worker}; };
        resources.offers=[worker,mode] { return std::vector<SchedulingCandidate>{{worker,true,mode==0?1U:0U}}; };
        resources.reserve=[&](const auto &,const auto &) { ++reservations;return false; };
        resources.release=[](const auto &,const auto &) {};
        resources.valid=[](const auto &) { return true; };
        resources.accept=[](const auto &,const auto &action) {action();return true;};
        resources.finish_query=[](const auto &,const auto &,bool) {};
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action) {action();};
        callbacks.prepare_task=[](RemoteTask task) {return make_remote_task_snapshot(std::move(task));};
        callbacks.read_result=[](const auto &,const auto &,const auto &) {return std::vector<std::string>{};};
        callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &) {return PreparedTaskResult{[]{}};};
        callbacks.event=[](const auto &) {};
        auto query=owner.create_query("wait-gate",{},resources,lemo::test::with_dispatch(callbacks),std::move(backend));
        query->initialize();
        if(mode==1) {auto lock=query->lock_state();remote->nodes.front().task_protocol=lemo::current_task_protocol + 1;}
        for(uint32_t stage=7;stage<(mode==0?27U:8U);++stage)
            query->submit_tasks({stage,3},{simulated_task("wait-gate",stage,0)});
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        bool observed=false;
        while(!observed) {
            check(std::chrono::steady_clock::now()<deadline,"placement wait diagnostic deadline");
            std::istringstream lines(owner.diagnostics());std::string line;
            while(std::getline(lines,line)) {
                if(mode==0)observed=observed || (line.rfind("offers \"wait-gate\" ",0)==0 &&
                    line.find("workers=1 available=1 free=0")!=line.npos);
                else observed=observed || (line.rfind("wait \"wait-gate\" stage=7 round=3 task=0 phase=send",0)==0 &&
                    line.find("placement=last_attempt")!=line.npos &&
                    line.find(mode==1?"capability_rejections=1":"reservation_rejections=1")!=line.npos);
            }
            if(!observed)std::this_thread::yield();
        }
        if(mode==0) {
            bool truncated=false;
            while(!truncated) {
                check(std::chrono::steady_clock::now()<deadline,"wait sample truncation deadline");
                const auto text=owner.diagnostics();
                truncated=text.find("wait_samples=16 waits_truncated=1")!=text.npos;
                if(!truncated)std::this_thread::yield();
            }
        }
        {auto lock=query->lock_state();const auto before=reservations.load();
            for(unsigned i=0;i<4;++i)(void)owner.diagnostics();
            check(reservations==before,"diagnostic request performed a resource reservation");}
        check(mode==2 || !reservations,"capacity or capability failure reached reservation");
        query->abandon(true);query->detach();
    }
}
void dispatch_pipeline_contract(const fs::path &) {
    placement_wait_diagnostics();
    DispatchPipelineLimits limits;
    limits.prepared_tasks=64;limits.query_prepared_tasks=48;
    limits.sends=64;limits.query_sends=32;limits.worker_sends=1;
    TaskSchedulerImpl owner(limits);AsyncGate slow;
    auto replies=std::make_shared<PipelineReplies>();
    std::mutex ledger;std::map<std::string,std::string> reservations;
    SchedulingHooks resources;
    resources.reserve=[&](const SchedulingWorker &worker,const TaskIdentity &task) {
        std::lock_guard<std::mutex> lock(ledger);
        if(std::any_of(reservations.begin(),reservations.end(),[&](const auto &r){return r.second==worker.endpoint.str();}))return false;
        return reservations.emplace(remote_task_key(task),worker.endpoint.str()).second;
    };
    resources.release=[&](const auto &,const TaskIdentity &task) {std::lock_guard<std::mutex> lock(ledger);reservations.erase(remote_task_key(task));};
    const auto callbacks=[&] {
        NetworkSchedulingCallbacks hooks;
        hooks.check_cancelled=[]{};hooks.submit_fenced=[](const auto &send){send();};
        hooks.acquire_dispatch=[] {return std::make_shared<int>(1);};hooks.event=[](const auto &){};
        hooks.prepare_task=[&](RemoteTask task) {
            if(task.spec.identity.query_id=="pipeline-main" && !task.spec.identity.task_id)slow.wait();
            return make_remote_task_snapshot(std::move(task));
        };
        hooks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
        hooks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
        return hooks;
    };
    auto backend = std::make_unique<PipelineBackend>(replies);
    auto *capacity_backend = backend.get();
    auto main=owner.create_query("pipeline-main",{},resources,callbacks(),std::move(backend));
    {
        auto lock = main->lock_state();
        check(main->default_parallelism_locked()==10000,"AQE capacity lost live slots");
        auto &workers = capacity_backend->workers();
        workers[0].slots=8;workers[1].alive=false;workers[2].schedulable=false;
        check(main->default_parallelism_locked()==10005,"AQE capacity included dead or draining workers");
        workers[0].slots=UINT32_MAX;
        check(main->default_parallelism_locked()==UINT32_MAX,"AQE capacity overflowed");
        workers[0].slots=1;workers[1].alive=true;workers[2].schedulable=true;
    }
    main->initialize();std::vector<RemoteTask> tasks;
    const auto seed=simulated_task("pipeline-main",1,0);
    const auto base=make_task_computation_base(*seed.spec.native_fragment);
    for(unsigned i=0;i<256;++i) {auto task=seed;task.spec.identity.task_id=i;task.spec.computation_base=base;task.spec.native_fragment.reset();tasks.push_back(std::move(task));}
    main->submit_tasks({1,1},std::move(tasks));
    struct Release {AsyncGate &gate;std::shared_ptr<PipelineReplies> replies;~Release(){gate.open();replies->resume();}} release{slow,replies};
    const auto wait=[](const auto &predicate) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        while(!predicate()){check(std::chrono::steady_clock::now()<deadline,"dispatch pipeline deadline");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    };
    wait([&]{return slow.entered && replies->outstanding==32;});
    wait([&] {
        const auto text=owner.diagnostics();std::istringstream lines(text);std::string line;
        while(std::getline(lines,line)) if(line.rfind("wait \"pipeline-main\" ",0)==0 &&
            line.find("phase=send")!=line.npos && line.find("query_count_blocked=1")!=line.npos &&
            line.find("charge_bytes=0")==line.npos) return true;
        return false;
    });
    wait([&] {
        std::istringstream lines(owner.diagnostics());std::string line;
        while(std::getline(lines,line)) {
            if(line.rfind("query \"pipeline-main\" ",0)!=0 || line.find("unavailable=")!=line.npos)continue;
            std::istringstream fields(line);std::string kind,id,field;fields>>kind>>std::quoted(id);
            std::map<std::string,uint64_t> values;
            while(fields>>field) {auto equal=field.find('=');values[field.substr(0,equal)]=std::stoull(field.substr(equal+1));}
            return values["preparing"]>=1 && values["unprepared"]>0 && values["ready"]>0 &&
                values["sends"]==32 && values["sends_limit"]==32 && values["prepared"]<=48;
        }
        return false;
    });
    std::future<std::string> busy_snapshot;bool nonblocking=false;
    {
        auto lock=main->lock_state();
        busy_snapshot=std::async(std::launch::async,[&] {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(1);
            std::string text;
            do {text=owner.diagnostics();if(text.find("query \"pipeline-main\" unavailable=query_busy")!=text.npos)return text;
                std::this_thread::yield();} while(std::chrono::steady_clock::now()<deadline);
            return text;
        });
        nonblocking=busy_snapshot.wait_for(std::chrono::seconds(2))==std::future_status::ready;
    }
    check(nonblocking && busy_snapshot.get().find("unavailable=query_busy")!=std::string::npos,
        "diagnostics waited for the Query state lock or fabricated an empty snapshot");
    {
        auto lock = main->lock_state();
        check(main->default_parallelism_locked()==10000,"busy slots reduced AQE planning capacity");
    }
    check(replies->peak==32,"Query send share did not bound the pipeline");
    {std::lock_guard<std::mutex> lock(ledger);
        check(!reservations.count(remote_task_key({"pipeline-main",1,0,0})),"slow unprepared Task occupied a Worker slot");
        check(reservations.size()==32,"ready backlog reserved slots without send credits");}
    auto peer=owner.create_query("pipeline-peer",{},resources,callbacks(),std::make_unique<PipelineBackend>(replies));
    peer->initialize();auto task=simulated_task("pipeline-peer",1,0);peer->submit_tasks({1,1},{task});
    bool peer_done=false;
    wait([&]{for(const auto &event:lemo::test::observe_scheduler(*peer)){check(event.kind==TaskSetEventKind::Completed,"peer failed");peer_done=true;}return peer_done;});
    peer->detach();check(replies->outstanding==32,"slow send consumed unrelated Query share");
    slow.open();replies->resume();bool done=false;
    wait([&]{for(const auto &event:lemo::test::observe_scheduler(*main)) {check(event.kind==TaskSetEventKind::Completed && event.results.size()==256,"pipeline lost Tasks");done=true;}return done;});
    main->detach();
    wait([&] {
        const auto text=owner.diagnostics();
        return text.find("wait \"pipeline-main\"")==text.npos;
    });
    {std::lock_guard<std::mutex> lock(ledger);check(reservations.empty(),"pipeline leaked reservations");}
    check(replies->sends==257 && !replies->outstanding,"pipeline duplicated sends or leaked in-flight work");
    std::vector<std::shared_ptr<TaskSchedulerQuery>> diagnostic_queries;
    for(unsigned i=0;i<260;++i)diagnostic_queries.push_back(owner.create_query("diagnostic-"+std::to_string(i),{},
        resources,callbacks(),std::make_unique<AsyncBackend>()));
    wait([&]{const auto text=owner.diagnostics();const auto header=text.substr(0,text.find('\n'));
        return header.find("sampled_entries=256 truncated=1")!=header.npos;});
    std::cout << "PASS pipeline: 10000 logical Workers, 256 Tasks, 32 concurrent sends, slow preparation unreserved, peer progressed\n";
}
void cancelled_pipeline_preparation() {
    DispatchPipelineLimits limits;
    limits.prepared_tasks=limits.query_prepared_tasks=1;
    TaskSchedulerImpl owner(limits);AsyncGate slow;
    auto replies=std::make_shared<PipelineReplies>();
    std::atomic<unsigned> reserved{0};
    SchedulingHooks resources;
    resources.reserve=[&](const auto &,const auto &){++reserved;return true;};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &send){send();};
    callbacks.acquire_dispatch=[]{return std::make_shared<int>(1);};
    callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{};};
    callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
    callbacks.prepare_task=[&](RemoteTask task){slow.wait();return make_remote_task_snapshot(std::move(task));};
    auto query=owner.create_query("cancel-preparation",{},resources,callbacks,std::make_unique<PipelineBackend>(replies));
    query->initialize();query->submit_tasks({1,1},{simulated_task("cancel-preparation",1,0)});
    struct Release {AsyncGate &gate;~Release(){gate.open();}} release{slow};
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    while(!slow.entered) {check(std::chrono::steady_clock::now()<deadline,"producer did not enter");std::this_thread::yield();}
    query->abandon(true);
    auto detached=std::async(std::launch::async,[query]{query->detach();});
    const bool draining=detached.wait_for(std::chrono::milliseconds(20))!=std::future_status::ready;
    slow.open();detached.get();
    check(draining,"detach did not drain accepted producer");
    check(!reserved && !replies->sends && lemo::test::observe_scheduler(*query).empty(),"cancelled preparation reserved, sent or selected work");
    std::cout << "PASS pipeline cancellation: producer drained without reservation or late submission\n";
}

void target_binding_reservation_contract() {
    for(unsigned scenario=0;scenario<3;++scenario) {
        WorkerInventory inventory;
        inventory.worker_id="binding-worker";inventory.duckdb_version="v2.0.0";
        inventory.hash_semantics="duckdb_hash_2_0_0";inventory.slots=1;
        ClusterRegistry registry(60000,500,[&](const auto &,const auto &){return inventory;});
        registry.register_worker(inventory.worker_id,"binding-instance",{"logical-binding-worker",1});
        auto resources=registry.scheduling();
        const auto worker=resources.discover().at(0);
        TaskSchedulerImpl owner;AsyncGate validation;
        std::atomic<bool> cancelled{false};
        std::atomic<unsigned> main_sends{0},peer_sends{0};
        class BindingBackend final : public AsyncBackend {
            std::atomic<unsigned> &sends_;
        public:
            BindingBackend(const SchedulingWorker &worker,std::atomic<unsigned> &sends):sends_(sends) {
                nodes={SchedulingNode{worker.endpoint,worker.incarnation,true,1,worker.registration}};
            }
            void submit(size_t,const RemoteTask &) override {++sends_;}
        };
        const auto callbacks=[&](bool main) {
            NetworkSchedulingCallbacks hooks;
            hooks.check_cancelled=[&,main]{if(main && cancelled)throw Cancelled();};
            hooks.submit_fenced=[](const auto &send){send();};
            hooks.acquire_dispatch=[]{return std::make_shared<int>(1);};
            hooks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
            hooks.validate_worker=[&,main](const auto &,const auto &) {
                if(!main)return;
                validation.wait();
                if(cancelled)throw Cancelled();
                if(scenario==1)throw WorkerCapabilityError("binding capability rejected");
            };
            hooks.event=[](const auto &){};
            hooks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
            hooks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
            return hooks;
        };
        auto main=owner.create_query("binding-main",{},resources,callbacks(true),std::make_unique<BindingBackend>(worker,main_sends));
        struct Release {AsyncGate &gate;~Release(){gate.open();}} release{validation};
        const auto wait=[](const auto &predicate) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!predicate()) {
                check(std::chrono::steady_clock::now()<deadline,"target binding observation deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
        main->initialize();main->submit_tasks({1,1},{simulated_task("binding-main",1,0)});
        wait([&]{return validation.entered.load();});
        auto peer=owner.create_query("binding-peer",{},resources,callbacks(false),std::make_unique<BindingBackend>(worker,peer_sends));
        peer->initialize();peer->submit_tasks({1,1},{simulated_task("binding-peer",1,0)});
        wait([&]{return owner.diagnostics().find("query \"binding-peer\" unprepared=0 preparing=0 ready=1")!=std::string::npos;});
        const auto member=registry.members().at(0);
        check(member.reserved==1 && member.occupied==1 && member.inventory.active_attempts.empty() && !main_sends && !peer_sends,
            "slow target validation did not retain the sole slot before Submit");
        check(owner.diagnostics().find(" sends=1 sends_limit=")!=std::string::npos,
            "slow target validation did not retain its send credit");
        uint32_t before_close_reserved=0;
        const auto close_main=[&] {
            main->detach();
            before_close_reserved=registry.members().at(0).reserved;
            check(main->close_query(worker),"binding query close was not confirmed");
            resources.finish_query(worker,"binding-main",true);
        };
        if(scenario==2) {
            cancelled=true;main->abandon(true);
            auto detached=std::async(std::launch::async,[&]{main->detach();});
            const bool draining=detached.wait_for(std::chrono::milliseconds(20))!=std::future_status::ready;
            const bool retained=registry.members().at(0).reserved==1;
            validation.open();detached.get();
            check(retained && draining && !main_sends,"cancelled target validation was not drained or sent late");
            close_main();
        } else validation.open();
        bool main_done=scenario==2,peer_done=false,rejected=false;
        wait([&] {
            if(!main_done)try {
                for(const auto &event:lemo::test::observe_scheduler(*main)) {
                    check(event.kind==TaskSetEventKind::Completed,"binding query failed unexpectedly");main_done=true;
                }
            } catch(const std::exception &error) {
                check(scenario==1 && std::string(error.what()).find("binding capability rejected")!=std::string::npos,
                    "target validation lost its capability error");
                rejected=true;main_done=true;close_main();
            }
            if(!peer_done)for(const auto &event:lemo::test::observe_scheduler(*peer)) {
                check(event.kind==TaskSetEventKind::Completed,"peer failed after binding released capacity");peer_done=true;
            }
            return main_done && peer_done;
        });
        main->detach();peer->detach();
        check(main_sends==(scenario==0?1u:0u) && peer_sends==1 && rejected==(scenario==1),
            "target binding changed send/rejection outcomes");
        const auto released=registry.members().at(0);
        check(!released.reserved && !released.occupied,"target binding leaked Registry capacity");
        std::cout<<"TARGET_BINDING scenario="<<scenario<<" held_reserved=1 held_occupied=1 held_sends=1 inventory_active=0 peer_ready=1 main_submits="
            <<main_sends<<" peer_submits="<<peer_sends<<" before_close_reserved="<<before_close_reserved<<" final_reserved="<<released.reserved<<'\n';
    }
}
