#include "lemo/common/environment.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "control_fixture.hpp"
#include "gtest_runner.hpp"
#include <algorithm>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <thread>

namespace lemo::test {
// Test-only synchronous owner. Production TaskSet transitions, event inboxes,
// deadlines and four result-pool threads are used without network/SQL/dispatch.
struct ResultProgressProbe {
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    struct Signal {
        std::mutex mutex;
        std::condition_variable changed;
        bool pending = false;
        void notify() { {std::lock_guard<std::mutex> lock(mutex);pending=true;}changed.notify_one(); }
        void wait() { std::unique_lock<std::mutex> lock(mutex);changed.wait_for(lock,std::chrono::milliseconds(5),[&]{return pending;});pending=false; }
    };
    struct Backend final : SchedulerBackend {
        std::vector<SchedulingNode> nodes;
        bool allow_status=false;std::atomic<unsigned> status_reads{0};
        std::optional<Time> definition_deadline;
        std::shared_ptr<std::promise<int>> definition_reply;
        unsigned definition_expired=0;
        std::optional<Time> submission_wait_deadline(const TaskIdentity &) override {return definition_deadline;}
        void expire_submission_waiter(const TaskIdentity &) override {
            if(definition_deadline && Clock::now()>=*definition_deadline){definition_deadline.reset();++definition_expired;definition_reply->set_value(1);}
        }
        explicit Backend(size_t workers) {
            for(size_t i=0;i<workers;++i)
                nodes.push_back({{"result-mock-"+std::to_string(i),1},"instance",true,16,"generation"});
        }
        void initialize() override {for(auto &node:nodes)node.task_protocol=WorkerInventory{}.task_protocol;}
        void refresh() override {}
        std::vector<SchedulingNode> &workers() override {return nodes;}
        bool close_query(size_t,const std::string &) override {return true;}
        std::future<int> submit_async(size_t,const RemoteTask &,std::function<std::shared_ptr<void>()>,std::function<void()>) override {
            throw std::runtime_error("result probe unexpectedly submitted Task");
        }
        std::future<RemoteStatus> status_async(size_t,const TaskIdentity &identity,std::function<void()> done) override {
            check(allow_status,"result probe unexpectedly requested status");++status_reads;
            RemoteStatus status;status.state="succeeded";status.observation_sequence=12;
            status.result=ResultManifest{identity,{{0,std::filesystem::path("/objects")/(remote_task_key(identity)+"-port-0-part-0"),1,100}}};
            std::promise<RemoteStatus> reply;auto future=reply.get_future();reply.set_value(status);done();return future;
        }
        std::future<RemoteStatus> retire_async(size_t,const TaskIdentity &,bool,std::function<void()>) override {
            throw std::runtime_error("result probe unexpectedly retired Task");
        }
    };
    struct Stamp { Time read_begin, read_end, confirm_begin, confirm_end, selected; };
    struct Fixture {
        std::shared_ptr<Signal> signal=std::make_shared<Signal>();
        std::vector<Stamp> stamps;
        std::atomic<size_t> reads{0}, confirms{0}, combined_reads{0};
        bool combined_legacy=false,corrupt_combined=false;
        control::AsyncGate read_gate, confirm_gate;
        bool hold_read=false, hold_confirm=false, fail_read=false, fail_confirm=false;
        AsyncWorkPool pool{4};
        DispatchBudget credits{DispatchPipelineLimits{}};
        std::unique_ptr<TaskSchedulerQuery> query;
        std::shared_ptr<TaskSetManager> manager;
        Fixture(size_t workers,size_t count,const std::string &phase,uint32_t stage=1):stamps(count) {
            NetworkSchedulingCallbacks callbacks;
            callbacks.check_cancelled=[]{};
            callbacks.submit_fenced=[](const auto &action){action();};
            callbacks.acquire_dispatch=[]{return std::make_shared<int>(1);};
            callbacks.prepare_task=[](RemoteTask task){return task;};
            callbacks.read_result=[this](const RemoteTask &task,const auto &,const auto &) {
                auto &stamp=stamps[task.spec.identity.task_id];stamp.read_begin=Clock::now();++reads;
                if(hold_read)read_gate.wait();
                if(fail_read)throw std::runtime_error("mock result read failure");
                stamp.read_end=Clock::now();return std::vector<std::string>{std::string(64,'a')};
            };
            callbacks.read_task_result=[this](const RemoteTask &task,const auto &,const CancellationContext &cancelled) {
                ++combined_reads;auto subscription=cancelled.subscribe([this]{read_gate.open();});
                if(hold_read)read_gate.wait();cancelled();
                TaskResultMetadata value;
                if(combined_legacy){value.use_legacy=true;return value;}
                value.result=ResultManifest{task.spec.identity,{{0,std::filesystem::path("/objects")/(remote_task_key(task.spec.identity)+"-port-0-part-0"),1,100}}};
                value.observation_sequence=12;if(!corrupt_combined)value.sha256={std::string(64,'a')};return value;
            };
            callbacks.confirm_result=[this](const RemoteTask &task,const auto &,const auto &,const auto &) {
                auto &stamp=stamps[task.spec.identity.task_id];stamp.confirm_begin=Clock::now();++confirms;
                if(hold_confirm)confirm_gate.wait();
                if(fail_confirm)throw std::runtime_error("mock result confirm failure");
                stamp.confirm_end=Clock::now();return PreparedTaskResult{[]{}};
            };
            callbacks.event=[this](const RemoteAttempt &attempt) {
                if(attempt.state=="selected")stamps[attempt.identity.task_id].selected=Clock::now();
            };
            auto backend=std::make_unique<Backend>(workers);
            if(phase=="combined")for(auto &node:backend->nodes){node.task_status_updates=true;node.task_result_protocol=1;}
            query.reset(new TaskSchedulerQuery("result-probe",{}, {},callbacks,std::move(backend), std::make_shared<SchedulingMutex<std::recursive_mutex>>()));
            query->transport_pool_=&pool;query->result_pool_=&pool;query->dispatch_budget_=&credits;
            query->wake_scheduler_=[wake=signal]{wake->notify();};query->initialize();query->latest_round_[stage]=1;
            const auto prototype=simulated_task("result-probe",stage,0);
            const auto base=make_task_computation_base(*prototype.spec.native_fragment);
            std::vector<RemoteTask> requests;
            for(size_t i=0;i<count;++i) {
                auto task=prototype;task.spec.identity.task_id=i;task.registration="generation";
                task.spec.computation_base=base;task.spec.native_fragment.reset();requests.push_back(std::move(task));
            }
            manager=std::make_shared<TaskSetManager>(StageExecutionIdentity{stage,1},std::move(requests));
            manager->enable_events(query->options_);
            for(size_t i=0;i<count;++i) {
                auto &task=manager->tasks_[i];task.active=true;task.submitted=true;task.tries=1;task.node=i%workers;
                task.deadline=Clock::now()+std::chrono::seconds(30);task.history_index=i;
                const auto &request=manager->requests_[i];
                task.request_snapshot=std::make_shared<const RemoteTask>(make_remote_task_snapshot(request));
                query->history_.push_back({request.spec.identity,query->backend_->workers()[task.node].endpoint,"running",{},1});
                const RemoteStatus status{"succeeded",1,{},ResultManifest{request.spec.identity,
                    {{0,std::filesystem::path("/objects")/(remote_task_key(request.spec.identity)+"-port-0-part-0"),1,100}}},{}};
                if(phase=="combined") {
                    const auto worker=query->backend_->workers()[task.node].descriptor();
                    query->pushed_status_[remote_task_key(request.spec.identity)]={worker,{1,request.spec.identity,"succeeded"}};
                } else if(phase=="status-ready") {
                    std::promise<RemoteStatus> reply;task.reading=reply.get_future();reply.set_value(status);
                } else {
                    task.candidate = std::make_shared<TaskSetManager::CandidateOutput>(
                        TaskSetManager::CandidateOutput{*status.result, 0});
                    task.candidate->output_hashes=std::vector<std::string>{std::string(64,'a')};
                    if(phase=="confirmed")task.prepared_result=std::make_shared<PreparedTaskResult>(PreparedTaskResult{[]{}});
                }
                manager->refresh_task(i);manager->queue_task(i);
            }
            query->task_sets_[stage]=manager;
            for(const auto &active:manager->active_by_node_)
                check(active.second<=16,"result burst exceeds seeded Worker slots");
        }
        ~Fixture() { read_gate.open();confirm_gate.open();query->detach(); }
        void step() { query->advance(); }
    };
    template<class F> static void await(F ready) {
        const auto deadline=Clock::now()+std::chrono::seconds(3);
        while(!ready()){check(Clock::now()<deadline,"result gate deadline");std::this_thread::yield();}
    }
    static void limits() {
        Fixture f(100,4,"status-ready");f.hold_read=true;
        f.step();
        await([&]{return f.reads==2;});
        check(f.query->result_reads_==2 && f.manager->tasks_[0].reading_result.valid() &&
            f.manager->tasks_[1].reading_result.valid() && !f.manager->tasks_[2].reading_result.valid(),
            "per-Query read admission did not stop at two");
        for(size_t i=2;i<4;++i) {
            const auto wake=f.manager->tasks_[i].wake_at;
            check(!wake && f.manager->tasks_[i].read_waiter.has_value(),
                "read-credit waiter retained a polling deadline or lost its event registration");
        }
        auto extra=f.pool.submit([]{return 42;});
        check(extra && extra->get()==42,"two read permits were confused with four pool threads");
        f.read_gate.open();
        await([&]{return reply_ready(f.manager->tasks_[0].reading_result)&&reply_ready(f.manager->tasks_[1].reading_result);});
        check(f.query->result_reads_==2,"read callback returned its permit before control consumption");
        f.manager->release_result_read(f.manager->tasks_[0],*f.query);
        check(f.manager->tasks_[2].work_queued && !f.manager->tasks_[2].wake_at && !f.manager->tasks_[3].work_queued,
            "one released read permit did not notify exactly one dependent");
        for(unsigned i=0;i<8;++i)f.query->wake_result_waiters();
        check(!f.manager->tasks_[3].work_queued && f.query->result_read_waiters_.size()==2,
            "repeated hints grew the queue or exceeded free read capacity");
        f.manager->release_result_read(f.manager->tasks_[1],*f.query);
        check(f.manager->tasks_[3].work_queued && !f.manager->tasks_[3].wake_at,
            "second released read permit did not notify the next dependent");
        std::cout<<"RESULT_READ_LIMIT admitted=2 pool_threads=4 completed_future_still_charged=2 notified_per_release=1 deduplicated=1\n";
    }
    static void serial_and_timer() {
        Fixture f(100,4,"hash-ready");f.hold_confirm=true;
        const auto *candidate_storage=f.manager->tasks_[0].candidate->manifest.outputs.data();
        const auto *waiting_storage=f.manager->tasks_[1].candidate->manifest.outputs.data();
        f.step();
        check(f.manager->tasks_[0].candidate->manifest.outputs.data()==candidate_storage &&
            f.manager->tasks_[1].candidate->manifest.outputs.data()==waiting_storage,
            "confirmation admission/wait rebuilt candidate output storage");
        await([&]{return f.confirms==1;});
        check(f.query->validation_busy_ && f.manager->tasks_[0].validating.valid() &&
            !f.manager->tasks_[1].validating.valid(),"confirmation was not Query-serial");
        const auto deadline=f.manager->tasks_[1].wake_at;
        check(!deadline && f.manager->tasks_[1].confirm_waiter.has_value(),
            "confirmation waiter retained a polling deadline or lost its event registration");
        f.query->wake_scheduler_();
        check(!f.manager->tasks_[1].work_queued && f.manager->tasks_[1].wake_at==deadline,
            "generic wake hint unexpectedly queued a dependent waiter");
        f.confirm_gate.open();await([&]{return reply_ready(f.manager->tasks_[0].validating);});
        check(f.query->validation_busy_,"confirmation callback cleared the Query fence before consumption");
        await([&]{return f.manager->inbox_->pending();});
        const auto events=f.manager->inbox_->take(64);
        check(events.size()==1 && events.front().first==0 && !f.manager->tasks_[1].work_queued &&
            f.manager->tasks_[1].wake_at==deadline,"completion notification queued unrelated confirmation waiters");
        f.manager->completion(0,*f.query)(); // Restore the inspected own event.
        f.step();
        check(f.manager->tasks_[1].candidate->manifest.outputs.data()==waiting_storage,
            "confirmation completion rebuilt a waiting candidate");
        check(!f.query->validation_busy_ && f.manager->tasks_[1].work_queued && !f.manager->tasks_[1].wake_at &&
            !f.manager->tasks_[2].work_queued,"confirmation release did not notify one dependent before its deadline");
        for(unsigned i=0;i<8;++i)f.query->wake_result_waiters();
        check(!f.manager->tasks_[2].work_queued && f.query->result_confirm_waiters_.size()==3,
            "one free confirmation slot woke a herd of dependents");
        std::cout<<"RESULT_CONFIRM_LIMIT admitted=1 completed_future_still_busy=1 own_completion_events=1 notify_on_consume=1 retry_fallback_ms=0\n";
    }
    static void manifest_handoff() {
        const OutputFile *read_storage = nullptr;
        const std::string *read_hashes = nullptr;
        std::vector<const OutputFile *> confirmed;
        Fixture f(1, 1, "status-ready");
        f.hold_read = true;
        auto &callbacks = f.query->callbacks_;
        callbacks.read_result = [&, read = callbacks.read_result](const auto &task, const auto &worker, const auto &result) {
            read_storage = result.outputs.data();
            auto hashes = read(task, worker, result);
            read_hashes = hashes.data();
            return hashes;
        };
        callbacks.confirm_result = [&, confirm = callbacks.confirm_result](const auto &task, const auto &worker,
                const auto &result, const auto &hashes) {
            check(hashes.data() == read_hashes && hashes.size() == 1 && hashes[0] == std::string(64, 'a'),
                "confirmation copied or changed the digest list");
            confirmed.push_back(result.outputs.data());
            auto prepared = confirm(task, worker, result, hashes);
            if (confirmed.size() == 1) prepared.before_selected = [] { return false; };
            return prepared;
        };
        f.step();
        await([&] { return f.reads == 1; });
        auto &task = f.manager->tasks_[0];
        ASSERT_TRUE(task.candidate);
        const auto *storage = task.candidate->manifest.outputs.data();
        EXPECT_EQ(read_storage, storage);
        f.read_gate.open();
        std::vector<TaskSetEvent> events;
        await([&] { events = f.query->advance(); return !events.empty(); });
        ASSERT_EQ(events.size(), 1u);
        ASSERT_EQ(events.front().kind, TaskSetEventKind::Completed);
        ASSERT_EQ(events.front().results.size(), 1u);
        const auto &receipt = events.front().results.front();
        EXPECT_EQ(confirmed, (std::vector<const OutputFile *>{storage, storage}));
        EXPECT_EQ(receipt.identity, f.manager->requests_[0].spec.identity);
        ASSERT_EQ(receipt.outputs.size(), 1u);
        EXPECT_EQ(receipt.outputs.data(), storage);
        EXPECT_EQ(receipt.outputs[0].bytes, 100u);
        EXPECT_FALSE(task.candidate);
    }
    static void compact_handoff(bool retry = false) {
        Fixture f(1, 1, "confirmed");
        auto &task = f.manager->tasks_[0];
        // Seed the already prepared, nonempty payload and the original
        // candidate with an additional empty bucket.
        auto &full = task.candidate->manifest;
        task.prepared_result->compact_receipt = full;
        const auto *storage = task.prepared_result->compact_receipt->outputs.data();
        OutputFile empty;
        empty.partition = 1;
        empty.path = std::filesystem::path("/objects") / (remote_task_key(full.identity) + "-port-0-part-1");
        full.outputs.push_back(std::move(empty));
        const auto *original = full.outputs.data();
        std::atomic<unsigned> refreshes{0};
        unsigned selections = 0;
        task.prepared_result->selected = [&] { ++selections; };
        if (retry) {
            task.prepared_result->before_selected = [] { return false; };
            task.prepared_result->prepare_metrics = [&](const RemoteTask &request, const ResultManifest &receipt) {
                check(receipt.identity == request.spec.identity && receipt.outputs.size() == 2 &&
                    receipt.outputs.data() == original, "metric retry lost the full candidate");
                const auto version = ++refreshes;
                return [version] { return version == 2; };
            };
            f.step();
            ASSERT_TRUE(task.metrics_retry_at && task.prepared_result);
            EXPECT_FALSE(f.manager->has_results());
            // A busy serial confirmation must still register the retry as a
            // waiter even though its output metadata is already prepared.
            f.query->validation_busy_ = true;
            await([&] { f.step(); return task.confirm_waiter.has_value(); });
            EXPECT_EQ(refreshes.load(), 0u);
            EXPECT_EQ(selections, 0u);
            ASSERT_TRUE(task.prepared_result);
            EXPECT_EQ(task.prepared_result->compact_receipt->outputs.data(), storage);
            f.query->validation_busy_ = false;
            f.query->wake_result_waiters();
            ASSERT_TRUE(task.work_queued);
        }
        std::vector<TaskSetEvent> events;
        await([&] { events = f.query->advance(); return !events.empty(); });
        EXPECT_EQ(refreshes.load(), retry ? 2u : 0u);
        EXPECT_EQ(f.confirms.load(), 0u);
        EXPECT_EQ(selections, 1u);
        EXPECT_TRUE(f.manager->has_results());
        ASSERT_EQ(events.size(), 1u);
        ASSERT_EQ(events.front().kind, TaskSetEventKind::Completed);
        ASSERT_EQ(events.front().results.size(), 1u);
        const auto &receipt = events.front().results.front();
        EXPECT_EQ(receipt.identity, f.manager->requests_[0].spec.identity);
        ASSERT_EQ(receipt.outputs.size(), 1u);
        EXPECT_EQ(receipt.outputs.data(), storage);
        EXPECT_EQ(receipt.outputs[0].bytes, 100u);
    }
    static void partial_failure_handoff() {
        Fixture f(1, 3, "confirmed");
        auto &tasks = f.manager->tasks_;
        const auto *first = tasks[0].candidate->manifest.outputs.data();
        const auto *second = tasks[1].candidate->manifest.outputs.data();
        tasks[2].prepared_result->selected = [] { throw std::runtime_error("refused third selection"); };
        auto events = f.query->advance();
        ASSERT_EQ(events.size(), 1u);
        const auto &event = events.front();
        ASSERT_EQ(event.kind, TaskSetEventKind::Failed);
        EXPECT_EQ(event.reason.kind, TaskFailureKind::InvalidResult);
        EXPECT_EQ(event.detail, "refused third selection");
        ASSERT_EQ(event.results.size(), 2u);
        EXPECT_EQ(event.results[0].identity.task_id, 0u);
        EXPECT_EQ(event.results[1].identity.task_id, 1u);
        EXPECT_EQ(event.results[0].outputs.data(), first);
        EXPECT_EQ(event.results[1].outputs.data(), second);
        EXPECT_TRUE(f.query->advance().empty());
    }
    static void cancelled_manifest() {
        Fixture f(1, 1, "hash-ready");
        auto &task = f.manager->tasks_[0];
        std::weak_ptr<const TaskSetManager::CandidateOutput> candidate = task.candidate;
        f.hold_confirm = true;
        f.step();
        await([&] { return f.confirms == 1; });
        f.query->abandon(true);
        TaskSetManager::discard_candidate(task);
        EXPECT_FALSE(candidate.expired());
        f.confirm_gate.open();
        f.query->detach();
        task.validating = {}; // A future may keep its packaged task alive after wait().
        await([&] { return candidate.expired(); });
        EXPECT_FALSE(task.selected);
        EXPECT_EQ(f.stamps[0].selected, Time{});
    }
    static void metrics_retry_deadline() {
        Fixture f(1,1,"confirmed");auto &task=f.manager->tasks_[0];
        task.prepared_result->before_selected=[] { return false; };
        task.prepared_result->prepare_metrics = [](const RemoteTask &, const ResultManifest &) -> std::function<bool()> {
            throw std::runtime_error("cancelled metric retry ran");
        };
        std::weak_ptr<PreparedTaskResult> retained = task.prepared_result;
        const auto *storage=task.candidate->manifest.outputs.data();
        f.step();
        check(task.metrics_retry_at && task.wake_at==task.metrics_retry_at && task.prepared_result &&
            !task.prepared_result->before_selected && !retained.expired() && task.candidate && task.candidate->output_hashes && !task.confirm_waiter,
            "metric contention did not retain its result with an explicit retry deadline");
        const auto retry=*task.metrics_retry_at;
        // Force an unrelated wake while the retry is still in the future.
        task.metrics_retry_at=Clock::now()+std::chrono::seconds(1);
        f.manager->queue_task(0);f.step();
        check(f.confirms==0 && task.wake_at==task.metrics_retry_at &&
            task.candidate->manifest.outputs.data()==storage,"unrelated wake bypassed metric retry backoff");
        task.metrics_retry_at=retry;
        // Cancellation must withdraw the same deadline without waiting for it.
        f.query->abandon(true);f.query->detach();
        check(!task.metrics_retry_at && !task.wake_at && retained.expired() && !task.selected && f.confirms==0 && f.query->task_sets_.empty(),
            "cancelled metric retry retained a deadline or restarted confirmation");
    }
    static void cleanup_boundaries() {
        for(unsigned mode=0;mode<3;++mode) {
            Fixture f(100,4,"hash-ready");f.hold_confirm=true;f.step();
            await([&]{return f.confirms==1;});
            check(f.query->result_confirm_waiters_.size()==3,"cleanup fixture has no confirmation dependents");
            if(mode==0)f.query->retire_stages({1});
            else if(mode==1)f.query->abandon(true);
            else {f.confirm_gate.open();f.query->detach();}
            check(f.query->result_confirm_waiters_.empty() && f.query->result_read_waiters_.empty(),
                "retirement/cancellation/detach retained dependency entries");
            for(auto &task:f.manager->tasks_)check(!task.read_waiter && !task.confirm_waiter,"cleanup left a dangling dependency iterator");
            f.confirm_gate.open();f.query->wake_result_waiters();
            check(f.confirms==1,"cleanup notified a cancelled dependency into confirmation");
        }
        for(bool confirm:{false,true}) {
            Fixture f(100,4,confirm?"hash-ready":"status-ready");f.fail_confirm=confirm;f.fail_read=!confirm;
            const auto deadline=Clock::now()+std::chrono::seconds(3);
            while(!f.manager->failure_) {
                check(Clock::now()<deadline,"result failure cleanup deadline");f.step();
                if(!f.manager->failure_)f.signal->wait();
            }
            check(f.query->result_read_waiters_.empty() && f.query->result_confirm_waiters_.empty(),
                "result failure left notification dependents");
            for(const auto &stamp:f.stamps)check(stamp.selected==Time{},"failed result was selected");
            if(confirm)check(f.confirms==1 && !f.query->validation_busy_,"failed confirmation reactivated a dependent");
        }
        for(bool stale_round:{false,true}) {
            Fixture f(100,4,"hash-ready");f.hold_confirm=true;f.step();await([&]{return f.confirms==1;});
            f.confirm_gate.open();await([&]{return reply_ready(f.manager->tasks_[0].validating);});
            f.manager->tasks_[0].validating.get();f.query->validation_busy_=false;
            if(stale_round)f.query->latest_round_[1]=2;
            else ++f.manager->requests_[1].spec.identity.attempt_id;
            f.query->wake_result_waiters();
            check(!f.manager->tasks_[1].work_queued && !f.manager->tasks_[1].confirm_waiter,
                "stale Attempt/round was notified");
            if(stale_round)check(f.query->result_confirm_waiters_.empty(),"stale round retained dependents");
            else check(f.manager->tasks_[2].work_queued,"stale Attempt blocked the next valid FIFO dependent");
        }
        std::cout<<"PASS RESULT_DEPENDENCY_CLEANUP: retirement cancellation detach read/confirm failure stale Attempt/round\n";
    }
    static void shared_pool_full() {
        control::AsyncGate gate;std::atomic<unsigned> entered{0};
        Fixture f(100,4,"hash-ready");
        struct Open {control::AsyncGate &gate;~Open(){gate.open();}} open{gate};
        for(unsigned i=0;i<4;++i)check(bool(f.pool.submit([&]{++entered;gate.wait();})),"cannot occupy result pool");
        await([&]{return entered==4;});
        for(unsigned i=0;i<256;++i)check(bool(f.pool.submit([]{})),"cannot fill result pool queue");
        f.manager->runnable_.clear();
        for(size_t i=0;i<4;++i) {
            f.manager->tasks_[i].work_queued=false;
            f.manager->arm(i,Clock::now()+std::chrono::hours(1));
            f.query->wait_for_result(*f.manager,i,true);
        }
        f.query->wake_result_waiters();f.step();
        check(f.confirms==0 && !f.query->validation_busy_ && f.query->result_pool_blocked_,
            "saturated pool fixture unexpectedly admitted confirmation");
        // Repeated hints while blocked must not cycle through the remaining
        // FIFO while no actual shared-pool capacity has returned.
        f.query->result_pool_blocked_=true;
        for(unsigned i=0;i<8;++i)f.query->wake_result_waiters();
        for(size_t i=1;i<4;++i)check(!f.manager->tasks_[i].work_queued,"pool-full notification spun through dependents");
        gate.open();
        std::cout<<"PASS RESULT_POOL_FULL: bounded queue rejection waits for capacity notification, suppresses dependent notification storm\n";
    }
    static void cross_taskset_retirement() {
        Fixture first(100,1,"hash-ready"), second(100,1,"hash-ready",2);
        first.hold_confirm=true;first.step();await([&]{return first.confirms==1;});
        second.query->task_sets_.clear(); // Transfer state ownership to first Query.
        second.manager->tasks_[0].history_index=first.query->history_.size();
        first.query->history_.push_back(second.query->history_[0]);
        first.query->latest_round_[2]=1;first.query->task_sets_[2]=second.manager;
        first.step();
        check(first.query->result_confirm_waiters_.size()==1 && second.manager->tasks_[0].confirm_waiter,
            "second TaskSet did not wait on Query-wide confirmation capacity");
        first.query->retire_stages({1});
        first.confirm_gate.open();await([&]{return reply_ready(first.manager->tasks_[0].validating);});
        std::promise<RemoteStatus> terminal;first.manager->tasks_[0].retiring=terminal.get_future();
        terminal.set_value({"cancelled",1,{},{},"mock confirmed retirement"});
        first.step();await([&]{return first.confirms==2;});
        check(!first.manager->tasks_[0].selected && second.manager->tasks_[0].validating.valid(),
            "retired TaskSet selected output or failed to hand confirmation capacity to the live TaskSet");
        check(!second.manager->tasks_[0].confirm_waiter,"live TaskSet retained an admitted dependency");
        std::cout<<"PASS RESULT_CROSS_TASKSET: retired confirmation drains, live sibling receives capacity without selecting retired output\n";
    }
    static double duration(Time end,Time begin) { return std::chrono::duration<double,std::milli>(end-begin).count(); }
    static double median(std::vector<double> values) {std::sort(values.begin(),values.end());return values[(values.size()-1)/2];}
    static void burst(size_t workers,size_t count,const std::string &phase,unsigned round,std::ostream *csv) {
        Fixture f(workers,count,phase);
        const auto begin=Clock::now();size_t turns=0;
        while(!f.manager->finished()) {
            check(Clock::now()-begin<std::chrono::seconds(15),"result burst deadline");
            f.step();++turns;
            if(!f.manager->finished())f.signal->wait();
        }
        const auto end=Clock::now();const auto steps=f.query->work_stats_.task_steps;f.query->detach();
        check(f.reads==(phase=="status-ready"?count:0) && f.confirms==(phase=="confirmed"?0:count),
            "result burst duplicated or omitted callbacks");
        std::vector<double> read_wait,read_callback,confirm_wait,confirm_callback;
        for(size_t i=0;i<count;++i) {
            const auto &stamp=f.stamps[i];check(stamp.selected!=Time{},"result burst lost selection");
            if(phase=="status-ready") {
                check(begin<=stamp.read_begin && stamp.read_begin<=stamp.read_end && stamp.read_end<=stamp.confirm_begin,
                    "result read ordering changed");
                read_wait.push_back(duration(stamp.read_begin,begin));read_callback.push_back(duration(stamp.read_end,stamp.read_begin));
            }
            if(phase!="confirmed") {
                check(stamp.confirm_begin<=stamp.confirm_end && stamp.confirm_end<=stamp.selected,"result confirmation ordering changed");
                confirm_wait.push_back(duration(stamp.confirm_begin,phase=="status-ready"?stamp.read_end:begin));
                confirm_callback.push_back(duration(stamp.confirm_end,stamp.confirm_begin));
            }
        }
        const auto value=[](const auto &v){return v.empty()?0.0:median(v);};
        std::cout<<"RESULT_BURST workers="<<workers<<" tasks="<<count<<" slots=16 phase="<<phase<<" round="<<round
            <<" wall_ms="<<duration(end,begin)<<" steps="<<steps<<" turns="<<turns
            <<" read_wait_p50="<<value(read_wait)<<" read_callback_p50="<<value(read_callback)
            <<" confirm_wait_p50="<<value(confirm_wait)<<" confirm_callback_p50="<<value(confirm_callback)<<std::endl;
        if(csv)*csv<<workers<<','<<count<<','<<phase<<','<<round<<','<<duration(end,begin)<<','<<steps<<','<<turns<<','
            <<value(read_wait)<<','<<value(read_callback)<<','<<value(confirm_wait)<<','<<value(confirm_callback)<<'\n';
    }
    static void combined_handoff() {
        {
            Fixture f(1,4,"combined");f.hold_read=true;f.step();await([&]{return f.combined_reads==2;});
            check(f.query->result_reads_==2 && f.manager->tasks_[0].reading_task_result.valid() &&
                f.manager->tasks_[1].reading_task_result.valid() && !f.manager->tasks_[2].reading_task_result.valid() &&
                f.query->result_read_waiters_.size()==2,"combined read bypassed the original two-slot FIFO budget");
            for(auto &task:f.manager->tasks_)task.deadline=Clock::now()-std::chrono::milliseconds(1);
            f.read_gate.open();const auto until=Clock::now()+std::chrono::seconds(3);
            while(!f.manager->finished()){check(Clock::now()<until,"combined receipt/confirmation did not finish");f.step();std::this_thread::yield();}
            check(f.combined_reads==4 && f.reads==0 && f.confirms==4 && f.query->result_reads_==0,
                "combined read repeated metadata RPC work or treated result wait as computation timeout");
        }
        {
            Fixture f(1,1,"combined");f.combined_legacy=true;
            auto &backend=static_cast<Backend &>(*f.query->backend_);backend.allow_status=true;
            const auto until=Clock::now()+std::chrono::seconds(3);
            while(!f.manager->finished()){check(Clock::now()<until,"large receipt legacy fallback did not finish");f.step();std::this_thread::yield();}
            check(f.combined_reads==1 && backend.status_reads==1 && f.reads==1 && f.confirms==1,
                "large receipt fallback skipped or repeated the legacy pipeline");
        }
        {
            Fixture f(1,2,"combined");f.hold_read=true;f.step();await([&]{return f.combined_reads==2;});
            f.query->abandon(true);f.query->detach();
            check(!f.confirms && f.query->result_reads_==0,"cancelled combined reads selected or retained a permit");
        }
        {
            Fixture f(1,1,"combined");f.corrupt_combined=true;f.step();await([&]{return reply_ready(f.manager->tasks_[0].reading_task_result);});
            try{f.step();}catch(const std::exception &){}
            check(f.manager->failure_ && f.manager->failure_->reason.kind==TaskFailureKind::InvalidResult && !f.confirms,
                "malformed combined receipt was not rejected before confirmation");
        }
        std::cout<<"PASS combined task result: two-slot FIFO, one read, size fallback, cancellation drain and invalid receipt\n";
    }
    static void attempt_snapshot_handoff(const std::string &input, bool enabled, bool fail_confirm) {
        // Force all callbacks and the final observation onto the same thread.
        AsyncWorkPool pool(1);
        Fixture f(1,1,"combined");
        f.query->result_pool_=&pool;
        f.combined_legacy=true;
        static_cast<Backend &>(*f.query->backend_).allow_status=true;
        f.fail_confirm=fail_confirm;
        pool.submit([enabled]{lemo_query_trace_exchange(enabled ? 0 : 1);})->get();
        auto request=f.manager->requests_[0];
        request.log_context.trace_parent=input;
        auto snapshot=std::make_shared<const RemoteTask>(make_remote_task_snapshot(request));
        f.manager->tasks_[0].request_snapshot=snapshot;
        auto observe=[&](auto &callback) {
            callback=[original=callback,snapshot,enabled](const RemoteTask &task,const auto &...args) {
                check(&task==snapshot.get(),"result callback copied or replaced submitted Attempt");
                check(current_rpc_trace_parent()==(enabled ? task.log_context.trace_parent : std::string{}) &&
                    bool(lemo_query_trace_enabled())==enabled,"result callback lost query trace decision");
                return original(task,args...);
            };
        };
        observe(f.query->callbacks_.read_task_result);
        observe(f.query->callbacks_.read_result);
        observe(f.query->callbacks_.confirm_result);
        await([&]{f.step();return f.manager->finished() || f.manager->failure_;});
        check(f.combined_reads==1 && f.reads==1 && f.confirms==1 &&
            bool(f.manager->failure_)==f.fail_confirm && bool(f.manager->tasks_[0].selected)!=f.fail_confirm,
            "snapshot handoff changed fallback or confirmation outcome");
        check(pool.submit([enabled]{return current_rpc_trace_parent().empty() &&
            bool(lemo_query_trace_enabled())!=enabled;})->get(),"result callback leaked trace state");
        if (fail_confirm) {
            ASSERT_EQ(f.manager->failure_->reason.kind,TaskFailureKind::InvalidResult);
            EXPECT_EQ(f.manager->failure_->detail,"mock result confirm failure");
        }
    }
    enum class SnapshotError { Missing, Attempt, Registration };
    static void reject_snapshot(SnapshotError error) {
        Fixture f(1,1,"hash-ready");
        auto &state=f.manager->tasks_[0];
        if (error==SnapshotError::Missing) {
            state.request_snapshot.reset();
        } else {
            auto request=*state.request_snapshot;
            if (error==SnapshotError::Attempt) ++request.spec.identity.attempt_id;
            else request.registration="previous-generation";
            state.request_snapshot=std::make_shared<const RemoteTask>(std::move(request));
        }
        f.step();
        ASSERT_TRUE(f.manager->failure_);
        EXPECT_EQ(f.manager->failure_->reason.kind,TaskFailureKind::InvalidResult);
        EXPECT_EQ(f.manager->failure_->detail,"missing or stale result request snapshot");
        EXPECT_FALSE(state.selected);
        EXPECT_FALSE(f.query->validation_busy_);
        EXPECT_FALSE(state.validating.valid());
        EXPECT_EQ(f.confirms.load(),0U);
    }
    static void execution_subscription() {
        Fixture f(1, 1, "combined");
        TaskSchedulerImpl owner;
        SchedulingSignal resources, unlock, rebound;
        SchedulingHooks hooks;
        hooks.subscribe_changes = [&](auto wake) { return resources.subscribe(std::move(wake)); };
        auto callbacks = f.query->callbacks_;
        callbacks.subscribe_execution = [&](auto wake) { return unlock.subscribe(std::move(wake)); };
        auto query = owner.create_query("permit-subscription", {}, hooks, callbacks, std::make_unique<Backend>(1));
        const auto first = query->execution_epoch_;
        resources.notify();
        EXPECT_EQ(first->load(), 0u);
        unlock.notify();
        EXPECT_EQ(first->load(), 1u);
        query->detach();
        callbacks.subscribe_execution = [&](auto wake) { return rebound.subscribe(std::move(wake)); };
        query->rebind_job(callbacks);
        unlock.notify();
        EXPECT_EQ(query->execution_epoch_->load(), 0u);
        rebound.notify();
        EXPECT_EQ(query->execution_epoch_->load(), 1u);
        query->detach();
    }

    enum class PermitCase { Early, Late, Timer, Repeated, RemoteBusy, Unknown, Retained, Expired };
    static void permit_retry(PermitCase scenario) {
        unsigned releases = 0;
        Fixture f(1, 1, "combined");
        auto &task = f.manager->tasks_[0];
        task.submitted = false;
        task.prepared_task = task.request_snapshot;
        task.dispatch_bytes = 4096;
        const auto deadline = task.deadline;
        auto &epoch = *f.query->execution_epoch_;
        auto &gate = *f.manager->send_admission_;
        if (scenario == PermitCase::Unknown) {
            f.query->scheduling_.discover = [] { return std::vector<SchedulingWorker>{}; };
            f.query->scheduling_.release = [&](const auto &, const auto &) { ++releases; };
            task.submission_started = true;
        }
        auto pressure = scenario == PermitCase::Retained
            ? f.credits.prepare("result-probe", DispatchPipelineLimits{}.query_prepared_bytes) : nullptr;
        task.send_credit = f.credits.send("result-probe", task.dispatch_bytes,
            f.query->backend_->workers()[0].descriptor());
        ASSERT_TRUE(task.send_credit);
        if (scenario != PermitCase::RemoteBusy) {
            ASSERT_FALSE(gate.acquire({}, 0, 0, epoch.load()));
        }
        if (scenario == PermitCase::Repeated) task.permit_retry_used = true;
        if (scenario == PermitCase::Early || scenario == PermitCase::Repeated ||
            scenario == PermitCase::RemoteBusy || scenario == PermitCase::Unknown) ++epoch;
        std::promise<int> reply;
        task.submitting = reply.get_future();
        reply.set_value(scenario == PermitCase::Unknown ? 2 : 1);
        const auto before = Clock::now();
        f.step();
        EXPECT_EQ(task.deadline, deadline);
        EXPECT_EQ(task.tries, 1u);
        if (scenario == PermitCase::Unknown) {
            EXPECT_TRUE(task.active && task.submission_unknown && !task.reselecting);
            EXPECT_FALSE(task.permit_wait || task.permit_retry_used);
            EXPECT_FALSE(gate.take_denial(0, 0));
            EXPECT_EQ(releases, 0u);
            return;
        }
        if (scenario == PermitCase::Early) {
            EXPECT_TRUE(task.reselecting && task.permit_retry_used);
            EXPECT_EQ(task.next_submit, Time{});
            return;
        }
        EXPECT_GE(task.next_submit, before + std::chrono::milliseconds(50));
        if (scenario == PermitCase::Repeated || scenario == PermitCase::RemoteBusy) {
            EXPECT_FALSE(task.permit_wait);
            EXPECT_TRUE(task.reselecting);
            return;
        }
        ASSERT_TRUE(task.permit_wait);
        if (scenario == PermitCase::Retained) {
            EXPECT_TRUE(task.active && task.send_credit && !task.reselecting);
            EXPECT_EQ(f.manager->local_waiters_.count(0), 1u);
            EXPECT_EQ(task.wake_at, task.next_submit);
            return;
        }
        ASSERT_TRUE(task.reselecting && !task.active && !task.send_credit);
        // Control the timer independently of wall time and of unrelated wakes.
        task.next_submit = deadline;
        f.manager->queue_task(0);
        f.step();
        EXPECT_EQ(task.next_submit, deadline);
        if (scenario == PermitCase::Timer) task.next_submit = Clock::now();
        else ++epoch;
        if (scenario == PermitCase::Expired) task.deadline = Clock::now();
        f.manager->queue_task(0);
        if (scenario == PermitCase::Expired) {
            try {
                f.step();
                FAIL() << "expired attempt was allowed to retry";
            } catch (const std::runtime_error &error) {
                EXPECT_STREQ(error.what(), "network coordinator: worker capacity wait deadline exceeded");
            }
            EXPECT_FALSE(task.active || task.starting.valid() || task.submitting.valid());
            return;
        }
        f.step();
        EXPECT_EQ(task.next_submit, Time{});
        EXPECT_FALSE(task.permit_wait);
        EXPECT_EQ(task.deadline, deadline);
    }
    static void definition_wait_deadline() {
        Fixture f(1,1,"combined");auto &task=f.manager->tasks_[0];
        auto &backend=static_cast<Backend &>(*f.query->backend_);
        task.submitted=false;task.candidate.reset();
        task.prepared_task=task.request_snapshot;task.dispatch_bytes=4096;
        backend.definition_reply=std::make_shared<std::promise<int>>();task.submitting=backend.definition_reply->get_future();
        backend.definition_deadline=Clock::now()+std::chrono::milliseconds(20);task.deadline=Clock::now()+std::chrono::seconds(1);
        f.step();check(task.wake_at==backend.definition_deadline,"TaskSet omitted unsent definition waiter's deadline event");
        std::this_thread::sleep_until(*backend.definition_deadline);f.step();
        check(backend.definition_expired==1 && !task.submitting.valid() && !task.active,
            "TaskSet deadline did not retire the expired unsent wait without submitting");
    }
    static void bursts() {
        std::ofstream csv;
        if(const auto *path=lemo::get_environment("LEMO_RESULT_PROGRESS_OUTPUT")) {
            csv.open(path);check(bool(csv),"cannot open result progress evidence");
            csv<<"workers,tasks,phase,round,wall_ms,steps,turns,read_wait_p50,read_callback_p50,confirm_wait_p50,confirm_callback_p50\n";
        }
        for(unsigned round=0;round<3;++round)for(size_t workers:{size_t(100),size_t(1000)})
            for(const auto &phase:{"status-ready","hash-ready","confirmed"})burst(workers,1024,phase,round,csv.is_open()?&csv:nullptr);
    }
};

TEST(ResultHandoff, Sampled) {
    ResultProgressProbe::attempt_snapshot_handoff("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",true,false);
}
TEST(ResultHandoff, Disabled) { ResultProgressProbe::attempt_snapshot_handoff("",false,false); }
TEST(ResultHandoff, InvalidParent) { ResultProgressProbe::attempt_snapshot_handoff("invalid",false,false); }
TEST(ResultHandoff, ConfirmationFailure) {
    ResultProgressProbe::attempt_snapshot_handoff("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",true,true);
}
TEST(ResultHandoff, MissingSnapshot) { ResultProgressProbe::reject_snapshot(ResultProgressProbe::SnapshotError::Missing); }
TEST(ResultHandoff, StaleAttempt) { ResultProgressProbe::reject_snapshot(ResultProgressProbe::SnapshotError::Attempt); }
TEST(ResultHandoff, StaleRegistration) { ResultProgressProbe::reject_snapshot(ResultProgressProbe::SnapshotError::Registration); }

TEST(ResultHandoff, SharesManifestThroughRetryAndCompletion) { ResultProgressProbe::manifest_handoff(); }
TEST(ResultHandoff, TransfersPreparedCompactReceipt) { ResultProgressProbe::compact_handoff(); }
TEST(ResultHandoff, ReusesCompactReceiptAcrossQueuedMetricRetries) { ResultProgressProbe::compact_handoff(true); }
TEST(ResultHandoff, FailureTransfersOnlySelectedResultsInOrder) { ResultProgressProbe::partial_failure_handoff(); }
TEST(ResultHandoff, CancelledConfirmationRetainsCandidateUntilReturn) { ResultProgressProbe::cancelled_manifest(); }

TEST(DispatchPermit, SubscriptionAcrossJobs) { ResultProgressProbe::execution_subscription(); }
TEST(DispatchPermit, UnknownSubmission) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Unknown); }
TEST(DispatchPermit, EarlyUnlock) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Early); }
TEST(DispatchPermit, LateUnlock) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Late); }
TEST(DispatchPermit, TimerFallback) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Timer); }
TEST(DispatchPermit, RepeatedContention) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Repeated); }
TEST(DispatchPermit, WorkerBusy) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::RemoteBusy); }
TEST(DispatchPermit, RetainedReservation) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Retained); }
TEST(DispatchPermit, OriginalDeadline) { ResultProgressProbe::permit_retry(ResultProgressProbe::PermitCase::Expired); }

TEST(ResultProgress, MetricsRetryDeadline) { ResultProgressProbe::metrics_retry_deadline(); }
TEST(ResultProgress, DefinitionWaitDeadline) { ResultProgressProbe::definition_wait_deadline(); }
TEST(ResultProgress, CombinedHandoff) { ResultProgressProbe::combined_handoff(); }
TEST(ResultProgress, ReadLimits) { ResultProgressProbe::limits(); }
TEST(ResultProgress, SerialConfirmation) { ResultProgressProbe::serial_and_timer(); }
TEST(ResultProgress, Cleanup) { ResultProgressProbe::cleanup_boundaries(); }
TEST(ResultProgress, SharedPoolFull) { ResultProgressProbe::shared_pool_full(); }
TEST(ResultProgress, CrossTaskSetRetirement) { ResultProgressProbe::cross_taskset_retirement(); }
TEST(ResultProgress, Bursts) { ResultProgressProbe::bursts(); }
}

int result_progress_probe(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
