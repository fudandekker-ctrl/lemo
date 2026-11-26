#include "lemo/common/environment.hpp"
#include "control_fixture.hpp"
#include "../../../../cluster/protocol/src/worker_wire.hpp"
#include "lemo/transport/grpc.hpp"
#include <algorithm>
#include <condition_variable>
#include <deque>
#include <fstream>
#include <iostream>
#include <numeric>
#include <thread>
#include <sys/resource.h>

using namespace lemo;
namespace {
using Clock = std::chrono::steady_clock;
using Time = Clock::time_point;
struct Times {
    Time prepared, reserved, binding, bound, sending, encoded, replied, running, status, read, confirm, selected;
    size_t bytes = 0;
};
struct TimingReplies {
    struct Reply {
        size_t task;
        Time due;
        std::promise<int> promise;
        std::shared_ptr<void> lease;
        std::function<void()> done;
    };
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<Times> times;
    std::deque<std::shared_ptr<Reply>> queue;
    bool held = false, stopping = false;
    size_t sent = 0, finished = 0, observed = 0, outstanding = 0, peak = 0;
    std::thread timer;
    explicit TimingReplies(size_t tasks, bool hold) : times(tasks), held(hold), timer([this] { run(); }) {}
    ~TimingReplies() {
        { std::lock_guard<std::mutex> lock(mutex); stopping = true; held = false; }
        changed.notify_all(); timer.join();
    }
    void release() {
        { std::lock_guard<std::mutex> lock(mutex); held = false; }
        changed.notify_all();
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        while (true) {
            changed.wait(lock, [&] { return stopping || (!held && !queue.empty()); });
            if (queue.empty()) { if (stopping) return; continue; }
            if (!stopping && Clock::now() < queue.front()->due) {
                changed.wait_until(lock, queue.front()->due); continue;
            }
            auto reply = queue.front(); queue.pop_front();
            times[reply->task].replied = Clock::now(); ++finished; --outstanding;
            lock.unlock();
            reply->lease.reset(); reply->promise.set_value(0); if (reply->done) reply->done();
            lock.lock();
        }
    }
};
class TimingBackend final : public lemo::test::control::AsyncBackend {
public:
    TimingBackend(size_t workers, std::shared_ptr<TimingReplies> replies, unsigned delay)
        : replies_(std::move(replies)), delay_(delay) {
        nodes.clear();
        for (size_t i = 0; i < workers; ++i)
            nodes.push_back({{"mock-" + std::to_string(i), 1}, "instance", true, 1, "generation"});
    }
    AsyncSubmitter submission(size_t index) override {
        const auto worker = nodes.at(index).descriptor();
        return [state = replies_, delay = delay_, worker](const RemoteTask &task, auto acquire, auto done) {
            const auto id = task.spec.identity.task_id;
            { std::lock_guard<std::mutex> lock(state->mutex); state->times[id].sending = Clock::now(); }
            // Real task validation and metadata encoding; only transport and
            // Worker execution are replaced. No per-task thread or SQL.
            validate_task_spec(task.spec);
            const auto encoded = protobuf::to_wire(task).SerializeAsString();
            auto reply = std::make_shared<TimingReplies::Reply>();
            reply->task = id; reply->lease = acquire(); reply->done = std::move(done);
            check(bool(reply->lease) && task.registration == worker.registration, "timing mock lost dispatch fence");
            auto future = reply->promise.get_future();
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->times[id].encoded = Clock::now(); state->times[id].bytes = encoded.size();
                reply->due = Clock::now() + std::chrono::milliseconds(delay);
                ++state->sent; state->peak = std::max(state->peak, ++state->outstanding);
                state->queue.push_back(reply);
            }
            state->changed.notify_one(); return future;
        };
    }
    std::future<RemoteStatus> status_async(size_t worker, const TaskIdentity &id, std::function<void()> done) override {
        std::promise<RemoteStatus> promise; auto future = promise.get_future();
        replies_->times[id.task_id].status=Clock::now();
        promise.set_value(AsyncBackend::status(worker, id)); if (done) done(); return future;
    }
private:
    std::shared_ptr<TimingReplies> replies_;
    unsigned delay_;
};
double process_cpu_ms() {
    rusage usage{};
    check(getrusage(RUSAGE_SELF, &usage) == 0, "cannot read mock process CPU time");
    return (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000.0 +
        (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000.0;
}
double ms(Time end, Time begin) { return std::chrono::duration<double, std::milli>(end - begin).count(); }
double percentile(std::vector<double> values, double q) {
    std::sort(values.begin(), values.end()); return values.at(static_cast<size_t>((values.size() - 1) * q));
}
void run_timing(size_t workers, const std::string &mode, unsigned round, std::ostream *csv) {
    const bool pause = mode == "control-paused";
    const size_t count = pause ? 32 : 1024;
    const unsigned binding_delay = mode == "binding-20ms" ? 20 : 0;
    const unsigned reply_delay = mode == "reply-20ms" ? 20 : 0;
    auto state = std::make_shared<TimingReplies>(count, pause);
    TaskSchedulerImpl owner;
    const std::string name = "timing-" + mode + "-" + std::to_string(workers) + "-" + std::to_string(round);
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.acquire_dispatch = [] { return std::make_shared<int>(1); };
    callbacks.prepare_task = [state](RemoteTask task) {
        task = make_remote_task_snapshot(std::move(task));
        { std::lock_guard<std::mutex> lock(state->mutex); state->times[task.spec.identity.task_id].prepared = Clock::now(); }
        return task;
    };
    callbacks.validate_worker = [state, binding_delay](const RemoteTask &task, const auto &) {
        const auto id = task.spec.identity.task_id;
        { std::lock_guard<std::mutex> lock(state->mutex); state->times[id].binding = Clock::now(); }
        if (binding_delay) std::this_thread::sleep_for(std::chrono::milliseconds(binding_delay));
        { std::lock_guard<std::mutex> lock(state->mutex); state->times[id].bound = Clock::now(); }
    };
    callbacks.event = [state](const RemoteAttempt &attempt) {
        if (attempt.state == "running") {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->times[attempt.identity.task_id].running = Clock::now(); ++state->observed;
        } else if(attempt.state == "selected") state->times[attempt.identity.task_id].selected=Clock::now();
    };
    callbacks.read_result = [state](const RemoteTask &task, const auto &, const auto &) {
        // Each result field has one writer. Read only after completion and
        // detach have synchronized/drained all callbacks; no observer lock.
        state->times[task.spec.identity.task_id].read=Clock::now();
        return std::vector<std::string>{std::string(64, 'a')};
    };
    callbacks.confirm_result = [state](const RemoteTask &task, const auto &, const auto &, const auto &) {
        state->times[task.spec.identity.task_id].confirm=Clock::now();
        return PreparedTaskResult{[] {}};
    };
    SchedulingHooks hooks;
    hooks.reserve = [](const auto &, const auto &) { return true; };
    hooks.release = [](const auto &, const auto &) {};
    hooks.dispatched = [state](const TaskIdentity &task, const auto &, auto, auto) {
        std::lock_guard<std::mutex> lock(state->mutex); state->times[task.task_id].reserved = Clock::now();
    };
    auto query = owner.create_query(name, {}, hooks, callbacks, std::make_unique<TimingBackend>(workers, state, reply_delay));
    struct Release { std::shared_ptr<TimingReplies> state; ~Release() { state->release(); } } release{state};
    query->initialize();
    std::vector<RemoteTask> tasks;
    const auto prototype = simulated_task(name, 1, 0);
    const auto base = make_task_computation_base(*prototype.spec.native_fragment);
    for (size_t i = 0; i < count; ++i) {
        auto task = prototype; task.spec.identity.task_id = i;
        task.spec.computation_base = base; task.spec.native_fragment.reset(); tasks.push_back(std::move(task));
    }
    const auto cpu_begin = process_cpu_ms();
    const auto begin = Clock::now(); query->submit_tasks({1, 1}, std::move(tasks));
    const auto deadline = begin + std::chrono::seconds(12);
    const auto wait = [&](const auto &ready) {
        while (!ready()) { check(Clock::now() < deadline, "dispatch timing mock deadline"); std::this_thread::sleep_for(std::chrono::milliseconds(1)); }
    };
    if (pause) {
        wait([&] { std::lock_guard<std::mutex> lock(state->mutex); return state->sent == count; });
        auto lock = query->lock_state(); state->release();
        wait([&] { std::lock_guard<std::mutex> guard(state->mutex); return state->finished == count; });
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        { std::lock_guard<std::mutex> guard(state->mutex); check(!state->observed, "control lock did not fence reply application"); }
    }
    bool complete = false;
    wait([&] {
        for (const auto &event : query->poll()) {
            check(event.kind == TaskSetEventKind::Completed && event.results.size() == count, "timing mock failed or lost Tasks");
            complete = true;
        }
        return complete;
    });
    const auto end = Clock::now(); const auto cpu_ms = process_cpu_ms() - cpu_begin;
    const auto stats = query->work_stats(); query->detach();
    std::lock_guard<std::mutex> lock(state->mutex);
    check(state->sent == count && state->finished == count && state->observed == count && !state->outstanding,
        "timing mock duplicated sends or missed replies");
    const char *labels[] = {"ready_to_reserve", "reserve_to_binding", "binding", "snapshot", "encode", "async_reply", "reply_to_running", "reserve_to_running", "running_to_status", "status_to_read", "read_to_confirm", "confirm_to_selected"};
    std::vector<double> phases[12];
    Time first_reserve = end, last_reserve{}, last_send{}, last_reply{}, last_running{}, last_selected{};
    for (size_t i = 0; i < count; ++i) {
        const auto &t = state->times[i];
        first_reserve=std::min(first_reserve,t.reserved);last_reserve=std::max(last_reserve,t.reserved);
        last_send=std::max(last_send,t.encoded);last_reply=std::max(last_reply,t.replied);last_running=std::max(last_running,t.running);last_selected=std::max(last_selected,t.selected);
        check(t.prepared != Time{} && t.prepared <= t.reserved && t.reserved <= t.binding && t.binding <= t.bound &&
            t.bound <= t.sending && t.sending <= t.encoded && t.encoded <= t.replied && t.replied <= t.running && t.running<=t.status && t.status<=t.read && t.read<=t.confirm && t.confirm<=t.selected,
            "timing boundaries reordered or missing");
        const double values[] = {ms(t.reserved,t.prepared),ms(t.binding,t.reserved),ms(t.bound,t.binding),
            ms(t.sending,t.bound),ms(t.encoded,t.sending),ms(t.replied,t.encoded),ms(t.running,t.replied),ms(t.running,t.reserved),ms(t.status,t.running),ms(t.read,t.status),ms(t.confirm,t.read),ms(t.selected,t.confirm)};
        if (csv) *csv << workers << ',' << mode << ',' << round << ',' << i;
        for (size_t p = 0; p < 12; ++p) { phases[p].push_back(values[p]); if (csv) *csv << ',' << values[p]; }
        if (csv) *csv << ',' << t.bytes << '\n';
    }
    std::cout << "DISPATCH_TIMING workers=" << workers << " tasks=" << count << " mode=" << mode
        << " round=" << round << " wall_ms=" << ms(end,begin) << " peak_async=" << state->peak
        << " cpu_ms=" << cpu_ms << " task_steps=" << stats.task_steps
        << " first_reserve_ms=" << ms(first_reserve,begin) << " last_reserve_ms=" << ms(last_reserve,begin)
        << " last_send_ms=" << ms(last_send,begin) << " last_reply_ms=" << ms(last_reply,begin)
        << " last_running_ms=" << ms(last_running,begin) << " last_selected_ms=" << ms(last_selected,begin);
    for (size_t p = 0; p < 12; ++p)
        std::cout << ' ' << labels[p] << "_p50=" << percentile(phases[p],.5) << ' ' << labels[p] << "_p95=" << percentile(phases[p],.95);
    std::cout << std::endl;
    if(csv)csv->flush();
}
void channel_cache_mock() {
    const auto previous = rpc_channel_cache_capacity();
    struct Restore { size_t capacity; ~Restore() { configure_rpc_channel_cache(capacity); } } restore{previous};
    for(unsigned round=0;round<3;++round)for(size_t workers:{size_t(100),size_t(1000)})for(unsigned variant=0;variant<2;++variant) {
        const bool retained=(variant+round)%2;
        // No TCP/RPC. Ownership mirrors Registry-held valid peers; both variants
        // use the same bounded transient-cache capacity, not a larger constant.
        configure_rpc_channel_cache(1);
        (void)transport_detail::channel_for({"127.0.0.1", 30001});
        (void)transport_detail::channel_for({"127.0.0.1", 30002});
        constexpr size_t capacity=128;
        configure_rpc_channel_cache(capacity);
        std::vector<std::shared_ptr<void>> owners;
        std::vector<std::weak_ptr<grpc::Channel>> channels(workers);
        for (size_t i = 0; i < workers; ++i) {
            const Endpoint peer{"127.0.0.1",static_cast<uint16_t>(10000+i)};
            if(retained)owners.push_back(retain_rpc_peer(peer));
            channels[i] = transport_detail::channel_for(peer);
        }
        size_t created = 0;
        const auto begin = Clock::now();
        for (size_t i = 0; i < 1024; ++i) {
            const auto index = i % workers;
            const auto before = channels[index].lock();
            auto channel = transport_detail::channel_for({"127.0.0.1", static_cast<uint16_t>(10000 + index)});
            if (channel != before) ++created;
            channels[index] = channel;
        }
        check(created == (!retained && workers > capacity ? 1024 : 0), "channel ownership churn differs from cyclic working set");
        std::cout << "CHANNEL_CACHE_MOCK workers=" << workers << " capacity=" << capacity << " retained=" << retained << " round=" << round
            << " requests=1024 created=" << created << " wall_ms=" << ms(Clock::now(),begin) << '\n';
    }
}
}
void dispatch_timing_contract() {
    std::ofstream csv;
    if (const auto *path = lemo::get_environment("LEMO_DISPATCH_TIMING_OUTPUT")) {
        csv.open(path); check(bool(csv), "cannot open dispatch timing evidence");
        csv << "workers,mode,round,task,ready_to_reserve,reserve_to_binding,binding,snapshot,encode,async_reply,reply_to_running,reserve_to_running,running_to_status,status_to_read,read_to_confirm,confirm_to_selected,bytes\n";
    }
    for (unsigned round = 0; round < 3; ++round)
        for (size_t workers : {size_t(100), size_t(1000)}) run_timing(workers, "baseline", round, csv.is_open() ? &csv : nullptr);
    for (const auto *mode : {"binding-20ms", "reply-20ms", "control-paused"})
        run_timing(1000, mode, 0, csv.is_open() ? &csv : nullptr);
    channel_cache_mock();
}
