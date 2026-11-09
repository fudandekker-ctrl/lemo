#include "control_fixture.hpp"
#include "cspark/common/cancellation.hpp"
#include <array>
#include <iostream>
#include <chrono>
#include <map>
#include <mutex>
#include <thread>

namespace {
using namespace cspark;
using namespace cspark::test::control;
using namespace std::chrono_literals;
struct BusyProbe {
    std::mutex mutex;
    std::map<std::string,std::string> reservations;
    std::vector<std::pair<size_t,RemoteTask>> requests;
    std::array<unsigned,2> released{{0,0}};
    std::atomic<bool> terminal_ready{false}, cancelled_after_release{false};
    std::atomic<unsigned> first_calls{0},second_calls{0},selected{0},prepared{0};
    AsyncGate accepted, first;
    std::string mode;
    std::chrono::steady_clock::time_point epoch=std::chrono::steady_clock::now();
    std::optional<std::chrono::steady_clock::time_point> first_busy;
};
class BusyBackend final : public AsyncBackend {
public:
    explicit BusyBackend(BusyProbe &probe):probe_(probe) {
        nodes={{{"busy-a",1},"instance-a",true,1,"reg-a"},
               {{"busy-b",1},"instance-b",true,1,"reg-b"}};
        if(probe.mode=="single")nodes.resize(1);
        if(probe.mode=="late")for(auto &node:nodes)node.task_status_updates=true;
    }
    void submit(size_t worker,const RemoteTask &task) override {
        unsigned call;
        {
            std::lock_guard<std::mutex> lock(probe_.mutex);
            check(task.registration==nodes.at(worker).registration,
                "Busy submission carried another target's registration");
            const auto reservation=probe_.reservations.find(remote_task_key(task.spec.identity));
            check(reservation!=probe_.reservations.end() && reservation->second==nodes.at(worker).endpoint.str(),
                "Busy submission did not match its authoritative reservation");
            probe_.requests.emplace_back(worker,task);
            call=worker?++probe_.second_calls:++probe_.first_calls;
            if(!worker && !probe_.first_busy)probe_.first_busy=std::chrono::steady_clock::now();
        }
        if(probe_.mode=="pressure" && !worker && call==1)probe_.first.wait();
        if(probe_.mode=="unknown" && !worker && call==1)throw NetworkError("test unknown submitted reply");
        if(probe_.mode=="all" || (!worker && (probe_.mode!="single" || call<3)))throw WorkerBusy("test definite rejection");
        if(probe_.mode=="late"){probe_.accepted.wait();probe_.terminal_ready=true;}
    }
    RemoteStatus status(size_t worker,const TaskIdentity &identity) override {
        check(probe_.mode=="single" || worker==1,"selected the rejected Worker");
        return AsyncBackend::status(worker,identity);
    }
private:
    BusyProbe &probe_;
};
SchedulingHooks resources(BusyProbe &probe) {
    SchedulingHooks hooks;
    hooks.reserve=[&](const SchedulingWorker &worker,const TaskIdentity &task) {
        std::lock_guard<std::mutex> lock(probe.mutex);
        if(probe.mode=="deadline" && (std::chrono::steady_clock::now()-probe.epoch<600ms ||
            (probe.first_busy && std::chrono::steady_clock::now()-*probe.first_busy<600ms)))return false;
        for(const auto &entry:probe.reservations)if(entry.second==worker.endpoint.str())return false;
        return probe.reservations.emplace(remote_task_key(task),worker.endpoint.str()).second;
    };
    hooks.release=[&](const SchedulingWorker &worker,const TaskIdentity &task) {
        std::lock_guard<std::mutex> lock(probe.mutex);
        const auto found=probe.reservations.find(remote_task_key(task));
        check(found!=probe.reservations.end() && found->second==worker.endpoint.str(),"release changed Worker/Attempt binding");
        ++probe.released[worker.endpoint.host=="busy-a"?0:1];probe.reservations.erase(found);
        if(probe.mode=="cancel")probe.cancelled_after_release=true;
    };
    return hooks;
}
NetworkSchedulingCallbacks callbacks(BusyProbe &probe,bool pipeline,std::atomic<bool> &cancelled) {
    NetworkSchedulingCallbacks hooks;
    hooks.check_cancelled=[&]{if(cancelled || probe.cancelled_after_release)throw Cancelled();};
    hooks.submit_fenced=[](const auto &send){send();};hooks.acquire_dispatch=[] {return std::make_shared<int>(1);};
    hooks.event=[](const auto &){};
    if(pipeline)hooks.prepare_task=[&](RemoteTask task){++probe.prepared;return make_remote_task_snapshot(std::move(task));};
    else hooks.prepare_attempt=[&](RemoteTask &task){++probe.prepared;if(probe.mode!="unknown")task.spec.output_directory+=task.registration;};
    hooks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    hooks.confirm_result=[&](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[&]{++probe.selected;}};};
    return hooks;
}
void run(bool pipeline,const std::string &mode) {
    BusyProbe probe;probe.mode=mode;
    std::atomic<bool> cancelled{false};DispatchPipelineLimits limits;
    if(mode=="credit")limits.sends=limits.query_sends=1;
    TaskSchedulerImpl owner(limits);
    const auto query_id="busy-"+mode+(pipeline?"-pipeline":"-legacy");
    NetworkOptions options;options.max_attempts=mode=="unknown"?2:1;options.admission_timeout_ms=mode=="all"?400:mode=="deadline"?1000:2000;
    auto hooks=resources(probe);
    if(mode=="deadline") {
        const std::vector<SchedulingWorker> workers{{{"busy-a",1},"instance-a","reg-a",1,false,WorkerInventory{}.task_protocol},
            {{"busy-b",1},"instance-b","reg-b",1,false,WorkerInventory{}.task_protocol}};
        hooks.discover=[workers]{return workers;};hooks.valid=[](const auto &){return true;};
        hooks.accept=[](const auto &,const auto &apply){apply();return true;};hooks.finish_query=[](const auto &,const auto &,bool){};
        hooks.resource_domain=&probe;
        hooks.offers=[&,workers] {
            std::lock_guard<std::mutex> lock(probe.mutex);std::vector<SchedulingCandidate> offers;
            // Stale offers remain optimistic while authoritative reservation
            // rejects capacity; force the pending no-grant deadline branch.
            const bool available=true;
            for(const auto &worker:workers) {
                uint32_t occupied=0;for(const auto &entry:probe.reservations)if(entry.second==worker.endpoint.str())++occupied;
                offers.push_back({worker,available,occupied});
            }
            return offers;
        };
    }
    auto query=owner.create_query(query_id,options,hooks,callbacks(probe,pipeline,cancelled),std::make_unique<BusyBackend>(probe));
    struct Open {AsyncGate &gate;~Open(){gate.open();}} open{probe.accepted};
    query->initialize();const auto task=simulated_task(query_id,1,0);
    const auto started=std::chrono::steady_clock::now();query->submit_tasks({1,1},{task});
    bool completed=false,failed=false,posted=false,terminal_posted=false;
    while(std::chrono::steady_clock::now()-started<3s) {
        if(mode=="late" && probe.accepted.entered && !posted) {
            posted=true;
            SchedulingWorker old{{"busy-a",1},"instance-a","reg-a",1,false,WorkerInventory{}.task_protocol};
            owner.status_updates(old,{{1,task.spec.identity,"failed"}});
            probe.accepted.open();
        }
        if(mode=="late" && probe.terminal_ready && !terminal_posted) {
            terminal_posted=true;
            SchedulingWorker current{{"busy-b",1},"instance-b","reg-b",1,true,WorkerInventory{}.task_protocol};
            owner.status_updates(current,{{2,task.spec.identity,"succeeded"}});
        }
        if(mode=="cancel") {
            bool released;
            {std::lock_guard<std::mutex> lock(probe.mutex);released=probe.released[0]>0;}
            if(released) {cancelled=true;query->abandon(true);query->detach();break;}
        }
        try {
            for(const auto &event:cspark::test::observe_scheduler(*query)) {
                check(event.kind==TaskSetEventKind::Completed,"Busy consumed the execution retry budget");completed=true;
            }
        }catch(const std::exception &error) {
            if(mode=="cancel" && probe.cancelled_after_release) {
                cancelled=true;query->abandon(true);query->detach();break;
            }
            check(mode=="all" && std::string(error.what()).find("capacity wait deadline exceeded")!=std::string::npos,
                "unexpected Busy admission failure");failed=true;break;
        }
        if(completed)break;
    }
    const auto elapsed=std::chrono::steady_clock::now()-started;
    if(mode=="all")check(failed && elapsed>=350ms && elapsed<2s && probe.first_calls && probe.second_calls,
        "Busy re-selection extended admission deadline or failed before it");
    else if(mode=="cancel")check(cancelled && !completed && !probe.selected && !probe.second_calls,"cancelled re-selection dispatched more work");
    else check(completed && probe.selected==1 && probe.first_calls && (mode=="single" || probe.second_calls),
        "definite Busy did not move to the available Worker");
    {
        std::lock_guard<std::mutex> lock(probe.mutex);
        if(mode=="unknown")check(probe.released[0]==0 && probe.reservations.size()==1,"unknown submission released its old reservation");
        else if(mode!="all")check(probe.reservations.empty(),"definite rejection/completion leaked a reservation");
        if(pipeline)check(probe.prepared==(mode=="unknown"?2u:1u),
            "pipeline preparation count confused definite rejection with a new Attempt");
        for(const auto &entry:probe.requests) {
            check(entry.second.spec.identity.attempt_id==(mode=="unknown" && entry.first==1?1u:0u),
                "unadmitted re-selection consumed an Attempt identity or reused an unknown Attempt");
            if(pipeline) {
                auto expected=task;expected.spec.identity.attempt_id=mode=="unknown" && entry.first==1?1u:0u;
                check(encode_task_spec(entry.second.spec)==encode_task_spec(expected.spec),
                    "pipeline target rebind changed immutable Task contents");
            }
            if(!pipeline && mode!="unknown")check(entry.second.spec.output_directory.string()==task.spec.output_directory.string()+
                (entry.first==0?"reg-a":"reg-b"),"legacy preparation accumulated the old target mutation");
        }
    }
    if(mode=="late")check(posted && terminal_posted,"late old Worker status was not injected");
    if(mode!="cancel")query->detach();
    std::cout<<"PASS busy admission "<<mode<<" pipeline="<<pipeline<<'\n';
}
void ready_budget_pressure() {
    BusyProbe probe,peer;probe.mode="pressure";peer.mode="peer";
    std::atomic<bool> cancelled{false},allow_peer{false};
    DispatchPipelineLimits limits;limits.prepared_tasks=limits.query_prepared_tasks=1;
    TaskSchedulerImpl owner(limits);NetworkOptions options;options.max_attempts=1;options.admission_timeout_ms=2000;
    auto query=owner.create_query("busy-pressure",options,resources(probe),callbacks(probe,true,cancelled),std::make_unique<BusyBackend>(probe));
    struct Open {AsyncGate &gate;~Open(){gate.open();}} open{probe.first};
    query->initialize();query->submit_tasks({1,1},{simulated_task("busy-pressure",1,0)});
    const auto until=std::chrono::steady_clock::now()+3s;
    const auto wait=[&](const auto &condition) {
        while(!condition()){check(std::chrono::steady_clock::now()<until,"prepared budget pressure deadline");std::this_thread::sleep_for(1ms);}
    };
    wait([&]{return probe.first.entered.load();});
    SchedulingHooks peer_resources;peer_resources.reserve=[&](const auto &,const auto &){return allow_peer.load();};
    auto other=owner.create_query("busy-peer",options,peer_resources,callbacks(peer,true,cancelled),std::make_unique<AsyncBackend>());
    other->initialize();other->submit_tasks({1,1},{simulated_task("busy-peer",1,0)});
    wait([&]{return peer.prepared.load()==1 && owner.diagnostics().find("ready=1")!=std::string::npos;});
    probe.first.open();wait([&]{return probe.first_calls.load()>=2;});
    {
        std::lock_guard<std::mutex> lock(probe.mutex);
        check(probe.released[0]==0 && probe.reservations.size()==1 && !probe.second_calls,
            "full ready budget parked an uncharged request or released its old reservation");
    }
    allow_peer=true;
    bool one=false,two=false;
    wait([&]{
        for(const auto &event:cspark::test::observe_scheduler(*query)){check(event.kind==TaskSetEventKind::Completed,"pressure query failed");one=true;}
        for(const auto &event:cspark::test::observe_scheduler(*other)){check(event.kind==TaskSetEventKind::Completed,"ready peer failed");two=true;}
        return one && two;
    });
    check(probe.selected==1 && peer.selected==1 && probe.second_calls==1,"ready budget release did not resume re-selection");
    query->detach();other->detach();
}

}
void busy_admission_contracts() {
    std::vector<std::string> failures;
    for(const auto &scenario:std::vector<std::pair<bool,std::string>>{{true,"credit"},{false,"deadline"},{true,"deadline"}}) {
        try {run(scenario.first,scenario.second);}
        catch(const std::exception &error) {failures.push_back(scenario.second+" pipeline="+std::to_string(scenario.first)+": "+error.what());}
    }
    if(!failures.empty()) {
        std::string message="Busy regression failures:";
        for(const auto &failure:failures)message+="\n"+failure;
        throw std::runtime_error(message);
    }
    for(bool pipeline:{false,true})for(const auto &mode:{"move","single","all","unknown","late","cancel"})run(pipeline,mode);
    ready_budget_pressure();
}
