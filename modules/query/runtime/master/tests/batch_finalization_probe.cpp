#include "lemo/common/environment.hpp"
#include "control_fixture.hpp"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <numeric>

namespace lemo::test {
// A white-box fixture only: no control thread, worker thread, RPC or SQL.
// All transitions under observation call the actual TaskSetManager functions.
struct BatchFinalizationProbe {
    using Clock = std::chrono::steady_clock;
    struct Backend final : SchedulerBackend {
        std::vector<SchedulingNode> nodes;
        explicit Backend(size_t count) {
            for (size_t i = 0; i < count; ++i)
                nodes.push_back({{"mock-" + std::to_string(i), 1}, "instance", true, 1, "registration",
                    true, false, false, WorkerInventory{}.task_protocol});
        }
        void initialize() override {}
        void refresh() override {}
        std::vector<SchedulingNode> &workers() override { return nodes; }
        bool close_query(size_t, const std::string &) override { return true; }
        std::future<int> submit_async(size_t, const RemoteTask &, std::function<std::shared_ptr<void>()>, std::function<void()>) override {
            throw std::runtime_error("probe unexpectedly submitted a Task");
        }
        std::future<RemoteStatus> status_async(size_t, const TaskIdentity &, std::function<void()>) override {
            throw std::runtime_error("probe unexpectedly requested status");
        }
        std::future<RemoteStatus> retire_async(size_t, const TaskIdentity &, bool, std::function<void()>) override {
            throw std::runtime_error("probe unexpectedly retired a Task");
        }
    };
    struct Fixture {
        DispatchBudget credits{DispatchPipelineLimits{}};
        std::unique_ptr<TaskSchedulerQuery> query;
        std::unique_ptr<TaskSetManager> manager;
        size_t grants = 0, placements = 0, reservations = 0;
        Fixture(size_t workers, size_t allowed, Clock::time_point anchor, size_t tasks = 1024, uint32_t stage = 1) {
            NetworkSchedulingCallbacks callbacks;
            callbacks.check_cancelled = [] {};
            callbacks.acquire_dispatch = [] { return std::make_shared<int>(1); };
            callbacks.submit_fenced = [](const auto &action) { action(); };
            callbacks.event = [](const auto &) {};
            callbacks.prepare_task = [](RemoteTask task) { return task; }; // Already prepared below.
            callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
            callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) { return PreparedTaskResult{[] {}}; };
            SchedulingHooks hooks;
            hooks.reserve = [this, allowed](const auto &, const auto &) { ++reservations; if (grants == allowed) return false; ++grants; return true; };
            const auto reserve = hooks.reserve;
            hooks.place_offers = [this, reserve](auto &offers, size_t start, const auto &task) {
                ++placements; return offers.reserve(start, task, reserve);
            };
            query.reset(new TaskSchedulerQuery("batch-probe", {}, hooks, callbacks, std::make_unique<Backend>(workers), std::make_shared<SchedulingMutex<std::recursive_mutex>>()));
            query->dispatch_budget_ = &credits; query->admitting_ = true; query->latest_round_[stage] = 1;
            const auto prototype = simulated_task("batch-probe", stage, 0);
            const auto base = make_task_computation_base(*prototype.spec.native_fragment);
            std::vector<RemoteTask> requests;
            for (size_t i = 0; i < tasks; ++i) {
                auto task = prototype; task.spec.identity.task_id = i;
                task.spec.computation_base = base; task.spec.native_fragment.reset(); requests.push_back(std::move(task));
            }
            manager = std::make_unique<TaskSetManager>(StageExecutionIdentity{stage,1}, std::move(requests));

            for (size_t i = 0; i < tasks; ++i) {
                auto &task = manager->tasks_[i]; task.waiting_since = anchor;
                if (i >= 256) continue; // Production per-Query preparation count limit.
                task.prepared_task = std::make_shared<const RemoteTask>(manager->requests_[i]);
                task.dispatch_bytes = 128 * 1024;
                task.prepared_credit = credits.prepare("batch-probe",task.dispatch_bytes);
                check(bool(task.prepared_credit),"probe exceeded production preparation budget");
                manager->unprepared_.erase(i); manager->pending_.insert(i);
            }
            manager->enable_events(query->options_);
        }
    };
    static void admission(size_t workers, size_t batch, size_t allowed, std::ostream *csv) {
        Fixture fixture(workers, allowed, Clock::now()); auto &manager = *fixture.manager; auto &query = *fixture.query;
        std::vector<uint32_t> occupied(workers,0);
        SchedulingOfferBatch offers(query.resource_candidates(occupied));
        size_t preview_budget = batch;
        // Admission take_work only reads pending; this preview does not dequeue
        // or change Task state. Its list is the one advance takes next.
        const auto work = manager.take_work(query, offers, preview_budget);
        // An existing earlier retry is legal. Re-finalizing an unvisited Task
        // would overwrite it, making an accidental full-batch finish observable.
        for (auto i : work) manager.arm(i, Clock::now() + std::chrono::seconds(1));
        const auto deadline_before = manager.deadlines_;
        size_t budget = batch;
        const auto begin = Clock::now(); manager.advance(query, occupied, offers, budget);
        const double us = std::chrono::duration<double,std::micro>(Clock::now()-begin).count();
        const auto visited = query.work_stats_.task_steps;
        check(work.size() == batch && budget == batch-visited && visited == allowed + 1 && fixture.placements == visited,
            "probe did not hit the actual early-exit admission path");
        check(fixture.grants == allowed && query.history_.size() == allowed && manager.active_.size() == allowed,
            "rejected placement allocated an Attempt or lost admitted accounting");
        check(manager.tasks_[allowed].balance_wait_until && manager.tasks_[allowed].wake_at &&
            *manager.tasks_[allowed].wake_at<=*manager.tasks_[allowed].balance_wait_until,
            "rejected Task lost its balance wait or retry deadline");
        for (size_t i = visited; i < std::min<size_t>(256,manager.tasks_.size()); ++i) {
            const auto &task = manager.tasks_[i];
            check(!task.active && !task.tries && task.wake_at &&
                deadline_before.count({*task.wake_at,i}) && manager.pending_.count(i),
                "unvisited pending Task lost its original deadline or eligibility");
        }
        for(size_t i=256;i<manager.tasks_.size();++i)
            check(manager.unprepared_.count(i) && !manager.tasks_[i].active && !manager.tasks_[i].tries,
                "admission touched an unprepared Task outside its credit budget");
        // The finalization prefix follows actual visits; deadline preservation
        // above independently detects accidental finalization of the tail.
        std::cout << "BATCH_ADMISSION workers=" << workers << " batch=" << batch << " grants=" << allowed
            << " visited=" << visited << " finalized=" << visited << " untouched_finalized=" << 0
            << " budget_charged=" << batch-budget << " reserve_callbacks=" << fixture.reservations << " advance_us=" << us << '\n';
        if (csv) *csv << workers << ',' << batch << ',' << allowed << ',' << visited << ',' << visited
            << ',' << 0 << ',' << batch-budget << ',' << fixture.reservations << ',' << us << '\n';
    }
    static void equivalent_pending(const Fixture &a, const Fixture &b) {
        const auto &left=*a.manager, &right=*b.manager;
        check(left.pending_==right.pending_ && left.unprepared_==right.unprepared_ && left.active_==right.active_ && left.active_by_node_==right.active_by_node_ &&
            left.deadlines_==right.deadlines_ && left.runnable_==right.runnable_, "candidate prefix changed pending indexes or deadlines");
        for (size_t i=0;i<left.tasks_.size();++i) {
            const auto &x=left.tasks_[i], &y=right.tasks_[i];
            check(x.active==y.active && x.tries==y.tries && x.work_queued==y.work_queued && x.wake_at==y.wake_at &&
                x.waiting_since==y.waiting_since && x.balance_wait_until==y.balance_wait_until,
                "candidate prefix changed untouched pending state");
        }
    }
    static void benchmark(size_t batch, unsigned round, std::ostream *csv) {
        const auto anchor=Clock::now(); Fixture full(1,0,anchor), prefix(1,0,anchor);
        std::vector<size_t> all(batch); std::iota(all.begin(),all.end(),0); const std::vector<size_t> first{0};
        constexpr unsigned repeats=500;
        const auto run=[&](Fixture &fixture,const auto &work) {
            const auto begin=Clock::now();
            for(unsigned i=0;i<repeats;++i)fixture.manager->finish_work(work,*fixture.query);
            return std::chrono::duration<double,std::micro>(Clock::now()-begin).count();
        };
        double full_us, prefix_us;
        if(round%2){prefix_us=run(prefix,first);full_us=run(full,all);}
        else {full_us=run(full,all);prefix_us=run(prefix,first);}
        equivalent_pending(full,prefix);
        // No patched scheduler here: only invoke the same helper with a shorter
        // proposed work range, in an already-armed all-pending state.
        std::cout << "BATCH_FINALIZE batch=" << batch << " round=" << round << " repeats=" << repeats
            << " full_us=" << full_us << " prefix_us=" << prefix_us << '\n';
        if(csv)*csv<<batch<<','<<round<<','<<repeats<<','<<full_us<<','<<prefix_us<<'\n';
    }
    static void normal_queue_counterexample() {
        Fixture fixture(2,0,Clock::now(),2); auto &manager=*fixture.manager; auto &query=*fixture.query;
        query.admitting_=false;
        for(size_t i=0;i<2;++i) {
            auto &task=manager.tasks_[i];task.active=true;task.node=i;
            task.prepared_credit.reset();
            task.send_credit=fixture.credits.send("batch-probe",task.dispatch_bytes,query.backend_->workers()[i].descriptor());
            check(bool(task.send_credit),"normal queue fixture lost send credit");
            task.deadline=Clock::now()+std::chrono::seconds(60);
            manager.refresh_task(i);manager.queue_task(i);
        }
        SchedulingOfferBatch offers(std::vector<SchedulingCandidate>{});size_t budget=64;
        const auto work=manager.take_work(query,offers,budget);
        check(work.size()==2 && manager.runnable_.empty() && !manager.tasks_[1].work_queued && !manager.tasks_[1].wake_at,
            "normal queue fixture did not dequeue both Task events");
        manager.finish_work({work.front()},query);
        check(!manager.tasks_[1].wake_at && !manager.tasks_[1].work_queued,
            "normal skipped event unexpectedly regained a wakeup");
        manager.finish_work({work.back()},query);
        check(manager.tasks_[1].wake_at.has_value(),"normal state progression failed to restore required retry wakeup");
        for(size_t i=0;i<2;++i) {
            manager.tasks_[i].next_submit=Clock::now()+std::chrono::seconds(30);
            manager.queue_task(i);
        }
        budget=64;
        std::vector<uint32_t> occupied(2,0);
        manager.advance(query,occupied,offers,budget);
        check(budget==62 && manager.tasks_[0].wake_at && manager.tasks_[1].wake_at && manager.runnable_.empty(),
            "normal advance lost full dequeued-event accounting or retry wakeups");
        for(size_t i=0;i<2;++i)manager.queue_task(i);
        query.callbacks_.check_cancelled=[&] { manager.fail(TaskFailureKind::Cancelled,"mock cancellation",0); };
        budget=64;const auto steps=query.work_stats_.task_steps;
        manager.advance(query,occupied,offers,budget);
        check(manager.zombie_ && budget==62 && query.work_stats_.task_steps==steps+1 &&
            manager.tasks_[0].wake_at && manager.tasks_[1].wake_at,
            "ordinary early exit lost full dequeued-event finalization");
        std::cout << "PASS BATCH_NORMAL_COUNTEREXAMPLE: ordinary early exit preserves full finalization and retry wakeups\n";
    }
    static void no_progress_wakeup(size_t workers, size_t tasks, size_t turn_budget = 256) {
        size_t wakes=0;
        Fixture fixture(workers,tasks,Clock::now(),tasks); auto &query=*fixture.query;
        auto manager=std::shared_ptr<TaskSetManager>(std::move(fixture.manager));
        query.task_sets_[1]=manager;
        query.wake_scheduler_=[&] {++wakes;};
        // A reachable admission state: one compatible Worker has execution
        // capacity but all four sender credits are held by a different query;
        // the remaining live Workers advertise an different incompatible format generation.
        // Global/query send budgets still allow placement, so can_place is true.
        auto &nodes=query.backend_->workers();
        check(!task_protocol_compatible(manager->requests_.front().spec, lemo::current_task_protocol + 1),"probe requires a newer Task than protocol5");
        for(size_t i=0;i<nodes.size();++i) {nodes[i].slots=64;if(i)nodes[i].task_protocol=lemo::current_task_protocol + 1;}
        std::vector<std::shared_ptr<void>> sending;
        for(unsigned i=0;i<4;++i) {
            auto credit=fixture.credits.send("other-query",1024,nodes.front().descriptor());
            check(bool(credit),"probe could not hold existing sender credits");sending.push_back(std::move(credit));
        }
        query.scheduling_.offers=[&] {
            std::vector<SchedulingCandidate> snapshot;
            for(size_t i=0;i<nodes.size();++i)snapshot.push_back({nodes[i].descriptor(),true,i?0u:4u});
            return snapshot;
        };
        check(query.can_place(),"probe accidentally exhausted global/query admission budget");
        constexpr size_t turns=8;
        for(size_t i=0;i<turns;++i) {
            query.turn_budget_=turn_budget;
            query.resource_offers(nullptr); // Actual caller and wake policy.
        }
        check(!fixture.grants && !fixture.reservations && query.work_stats_.task_steps==turns &&
            !wakes && query.turn_budget_==turn_budget-1,"no-progress admission consumed untouched budget or self-woke");
        std::cout<<"BATCH_WAKE workers="<<workers<<" tasks="<<tasks<<" turns="<<turns
            <<" ready="<<manager->pending_.size()
            <<" visited="<<query.work_stats_.task_steps<<" grants="<<fixture.grants
            <<" self_wakes="<<wakes<<" remaining_budget="<<query.turn_budget_<<'\n';
        // Credit release remains an independent wake source. Once capacity
        // returns, the previously rejected Task can reserve the next Attempt.
        size_t credit_wakes=0;
        fixture.credits.set_wake([&] {++credit_wakes;});
        sending.clear();
        check(credit_wakes==4,"sender credit release lost its wakeup");
        query.turn_budget_=1;
        query.resource_offers(nullptr);
        check(fixture.grants==1 && query.history_.size()==1 && manager->tasks_[0].active &&
            manager->tasks_[0].tries==1 && !manager->tasks_[0].balance_wait_until && !query.turn_budget_ && wakes==1,
            "rejected Task failed to retry, or productive exhausted admission lost its wakeup");
        // A turn already spent by ordinary progression retains its existing wake.
        query.resource_offers(nullptr);
        check(wakes==2,"ordinary exhausted-turn wakeup changed");
        fixture.credits.set_wake({});
        query.detach();
    }
    static void admission_failure() {
        Fixture fixture(100,0,Clock::now());auto &query=*fixture.query;auto &manager=*fixture.manager;
        manager.tasks_[0].tries=query.options_.max_attempts;
        std::vector<uint32_t> occupied(100,0);SchedulingOfferBatch offers(query.resource_candidates(occupied));
        size_t budget=256;bool rejected=false;
        try{manager.advance(query,occupied,offers,budget);}
        catch(const std::runtime_error &error){rejected=std::string(error.what())=="network coordinator: attempt limit reached";}
        check(rejected && budget==255 && query.work_stats_.task_steps==1 &&
            !fixture.grants && query.history_.empty(),"failed admission charged or launched its unvisited tail");
        std::cout<<"PASS BATCH_FAILURE: terminal Attempt limit stops admission after one charged visit\n";
    }
    static void next_task_set_budget() {
        Fixture first(1000,0,Clock::now(),64), second(1000,0,Clock::now(),64,2);
        auto &query=*first.query;
        for(auto &task:second.manager->tasks_) {
            task.prepared_credit.reset();
            task.prepared_credit=first.credits.prepare("batch-probe",task.dispatch_bytes);
            check(bool(task.prepared_credit),"two TaskSets exceeded shared preparation credits");
        }
        auto blocked=std::shared_ptr<TaskSetManager>(std::move(first.manager));
        query.task_sets_[1]=blocked;
        query.task_sets_[2]=std::shared_ptr<TaskSetManager>(std::move(second.manager));
        query.latest_round_[2]=1;
        query.scheduling_.place_offers=[](auto &offers,size_t start,const TaskIdentity &task)->std::optional<size_t> {
            if(task.stage_id==1)return {};
            return offers.reserve(start,task,[](const auto &,const auto &) {return true;});
        };
        size_t wakes=0;query.wake_scheduler_=[&] {++wakes;};query.turn_budget_=16;
        query.resource_offers(nullptr);
        check(query.work_stats_.task_steps==16 && query.history_.size()==15 && query.turn_budget_==0 && wakes==1 &&
            blocked->tasks_[0].balance_wait_until && blocked->active_.empty() && query.task_sets_[2]->active_.size()==15,
            "blocked first TaskSet consumed the remaining TaskSet's fair turn budget");
        for(const auto &attempt:query.history_)check(attempt.identity.stage_id==2,"blocked TaskSet created an Attempt");
        query.detach();
        std::cout<<"PASS BATCH_NEXT_TASK_SET: one rejection leaves fifteen of sixteen steps for the next TaskSet\n";
    }
    static void run() {
        std::ofstream admissions, timings;
        if(const auto *root=lemo::get_environment("LEMO_BATCH_PROBE_OUTPUT")) {
            admissions.open(std::string(root)+"/admission.csv");timings.open(std::string(root)+"/finalization.csv");
            check(bool(admissions)&&bool(timings),"cannot open batch probe evidence");
            admissions<<"workers,batch,grants,visited,finalized,untouched_finalized,budget_charged,reserve_callbacks,advance_us\n";
            timings<<"batch,round,repeats,full_us,prefix_us\n";
        }
        for(size_t workers:{size_t(100),size_t(1000)})for(size_t batch:{size_t(1),size_t(16),size_t(64),size_t(256)}) {
            admission(workers,batch,0,admissions.is_open()?&admissions:nullptr);
            if(batch>1)admission(workers,batch,std::min<size_t>(batch-1,8),admissions.is_open()?&admissions:nullptr);
        }
        admission(1000,256,64,admissions.is_open()?&admissions:nullptr);
        admission(1000,256,255,admissions.is_open()?&admissions:nullptr);
        for(unsigned round=0;round<5;++round)for(size_t batch:{size_t(1),size_t(16),size_t(64),size_t(256)})
            benchmark(batch,round,timings.is_open()?&timings:nullptr);
        normal_queue_counterexample();
        admission_failure();
        next_task_set_budget();
        for(size_t workers:{size_t(100),size_t(1000)})for(size_t tasks:{size_t(64),size_t(1024)})
            for(size_t budget:{size_t(1),size_t(256)})no_progress_wakeup(workers,tasks,budget);
    }
};
}
void batch_finalization_probe() { lemo::test::BatchFinalizationProbe::run(); }
