#include "gtest_runner.hpp"
// Contract oracle: Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// DAGSchedulerEvent.scala (all 22 nodes); DAGScheduler.scala:343-362,
// 952-974,1118-1134,3130-3225. DAGSchedulerSuite.scala:5220-5233 supplies
// CompletionEvent payloads; this test does not port that suite's DAG processor.
#include "context_fixture.hpp"
#include "lemo/scheduler/dag_scheduler_event.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/event_loop.hpp"
#include "lemo/rdd/accumulator.hpp"
#include <chrono>
#include <iostream>
#include <type_traits>

namespace {
namespace s = lemo::scheduler;
namespace r = lemo::rdd;
using namespace std::chrono_literals;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
// An external direct extension cannot construct or copy the sealed root.
class ExternalEvent : public s::DAGSchedulerEvent {};
static_assert(!std::is_default_constructible_v<ExternalEvent>);
static_assert(!std::is_copy_constructible_v<ExternalEvent>);
static_assert(std::is_abstract_v<s::DAGSchedulerEvent>);
static_assert(!std::is_default_constructible_v<s::AllJobsCancelled>);
static_assert(!std::is_copy_constructible_v<s::AllJobsCancelled>);
static_assert(!std::is_default_constructible_v<s::ResubmitFailedStages>);
static_assert(!std::is_copy_constructible_v<s::ResubmitFailedStages>);
static_assert(std::is_same_v<s::DAGSchedulerEvent::Ptr, std::shared_ptr<const s::DAGSchedulerEvent>>);
static_assert(std::is_same_v<s::TaskFunction, std::shared_ptr<const s::ResultStage::Function>>);
static_assert(std::is_same_v<s::PartitionIds, std::shared_ptr<std::vector<int32_t>>>);
static_assert(std::is_same_v<s::MetricPeaks, std::shared_ptr<std::vector<int64_t>>>);
#define CONST_FIELD(node, field) static_assert(std::is_const_v<decltype(s::node::field)>);
CONST_FIELD(JobSubmitted, job_id)
CONST_FIELD(JobSubmitted, final_rdd)
CONST_FIELD(JobSubmitted, func)
CONST_FIELD(JobSubmitted, partitions)
CONST_FIELD(JobSubmitted, call_site)
CONST_FIELD(JobSubmitted, listener)
CONST_FIELD(JobSubmitted, artifact_set)
CONST_FIELD(JobSubmitted, properties)
CONST_FIELD(MapStageSubmitted, job_id)
CONST_FIELD(MapStageSubmitted, dependency)
CONST_FIELD(MapStageSubmitted, call_site)
CONST_FIELD(MapStageSubmitted, listener)
CONST_FIELD(MapStageSubmitted, artifact_set)
CONST_FIELD(MapStageSubmitted, properties)
CONST_FIELD(StageCancelled, stage_id)
CONST_FIELD(StageCancelled, reason)
CONST_FIELD(JobCancelled, job_id)
CONST_FIELD(JobCancelled, reason)
CONST_FIELD(JobGroupCancelled, group_id)
CONST_FIELD(JobGroupCancelled, cancel_future_jobs)
CONST_FIELD(JobGroupCancelled, reason)
CONST_FIELD(JobTagCancelled, tag_name)
CONST_FIELD(JobTagCancelled, reason)
CONST_FIELD(JobTagCancelled, cancelled_jobs)
CONST_FIELD(BeginEvent, task)
CONST_FIELD(BeginEvent, task_info)
CONST_FIELD(GettingResultEvent, task_info)
CONST_FIELD(CompletionEvent, task)
CONST_FIELD(CompletionEvent, reason)
CONST_FIELD(CompletionEvent, result)
CONST_FIELD(CompletionEvent, accum_updates)
CONST_FIELD(CompletionEvent, metric_peaks)
CONST_FIELD(CompletionEvent, task_info)
CONST_FIELD(ExecutorAdded, exec_id)
CONST_FIELD(ExecutorAdded, host)
CONST_FIELD(ExecutorLost, exec_id)
CONST_FIELD(ExecutorLost, reason)
CONST_FIELD(WorkerRemoved, worker_id)
CONST_FIELD(WorkerRemoved, host)
CONST_FIELD(WorkerRemoved, message)
CONST_FIELD(StageFailed, stage_id)
CONST_FIELD(StageFailed, reason)
CONST_FIELD(StageFailed, exception)
CONST_FIELD(TaskSetFailed, task_set)
CONST_FIELD(TaskSetFailed, reason)
CONST_FIELD(TaskSetFailed, exception)
CONST_FIELD(SpeculativeTaskSubmitted, task)
CONST_FIELD(SpeculativeTaskSubmitted, task_index)
CONST_FIELD(UnschedulableTaskSetAdded, stage_id)
CONST_FIELD(UnschedulableTaskSetAdded, stage_attempt_id)
CONST_FIELD(UnschedulableTaskSetRemoved, stage_id)
CONST_FIELD(UnschedulableTaskSetRemoved, stage_attempt_id)
CONST_FIELD(RegisterMergeStatuses, stage)
CONST_FIELD(RegisterMergeStatuses, merge_statuses)
CONST_FIELD(ShuffleMergeFinalized, stage)
CONST_FIELD(ShufflePushCompleted, shuffle_id)
CONST_FIELD(ShufflePushCompleted, shuffle_merge_id)
CONST_FIELD(ShufflePushCompleted, map_index)
#undef CONST_FIELD

class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
private:
    int32_t next_ = 0;
};
class Slice final : public r::Partition {
public:
    int32_t index() const override { return 0; }
};
class Input final : public r::RDD<int> {
public:
    explicit Input(std::shared_ptr<Context> context) : RDD(std::move(context), Dependencies{}) {}
    std::string formatted_class_name() const override { return "Input"; }
    IteratorPtr compute(const r::Partition &, lemo::TaskContext &) const override {
        throw std::logic_error("event metadata fixture must not compute");
    }
protected:
    Partitions get_partitions() const override { return {std::make_shared<Slice>()}; }
};
// Narrow role fixture, as in stage_core_test: this is not a Task/MergeStatus
// implementation or a second output tracker/state authority.
class Dependency final : public r::ShuffleDependencyNode {
public:
    explicit Dependency(std::shared_ptr<r::RDDNode> input) : input_(std::move(input)) {}
    std::shared_ptr<r::RDDNode> shuffle_rdd() const override { return input_; }
    int32_t shuffle_id() const override { return 71; }
    r::Partitioner::Ptr partitioner() const override { throw std::logic_error("unused"); }
    std::shared_ptr<lemo::shuffle::ShuffleHandle> shuffle_handle() const override { throw std::logic_error("unused"); }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("unused"); }
    bool has_key_ordering() const override { throw std::logic_error("unused"); }
    bool has_aggregator() const override { throw std::logic_error("unused"); }
    bool map_side_combine() const override { throw std::logic_error("unused"); }
    bool shuffle_merge_allowed() const override { throw std::logic_error("unused"); }
    const MergerLocations &get_merger_locs() const override { throw std::logic_error("unused"); }
    void set_merger_locs(MergerLocations) override { throw std::logic_error("unused"); }
    bool shuffle_merge_finalized() const override { throw std::logic_error("unused"); }
    std::shared_ptr<lemo::shuffle::ShuffleWriteProcessor> shuffle_writer_processor() const override { throw std::logic_error("unused"); }
private:
    std::shared_ptr<r::RDDNode> input_;
};
class Listener final : public s::JobListener {
public:
    void task_succeeded(int32_t, const std::any &) override { throw std::logic_error("unused"); }
    void job_failed(std::exception_ptr) override { throw std::logic_error("unused"); }
};
class FunctionTaskContext final : public lemo::TaskContextImpl {
public:
    using TaskContextImpl::TaskContextImpl;
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("event callable identity fixture must not query metrics sources");
    }
};
struct Fixture {
    std::shared_ptr<Context> context = std::make_shared<Context>();
    std::shared_ptr<Input> input = std::make_shared<Input>(context);
    std::shared_ptr<Dependency> dependency = std::make_shared<Dependency>(input);
    std::shared_ptr<Listener> listener = std::make_shared<Listener>();
    lemo::util::CallSite site{"event source", "event source details"};
    std::shared_ptr<s::ResultStage> result = std::make_shared<s::ResultStage>(31, input,
        s::ResultStage::Function{}, std::vector<int32_t>{0}, std::vector<s::Stage::Ptr>{}, 19, site, 0);
    std::shared_ptr<s::ShuffleMapStage> map = std::make_shared<s::ShuffleMapStage>(32, input,
        1, std::vector<s::Stage::Ptr>{}, 19, site, dependency, nullptr, 0);
    std::shared_ptr<s::ActiveJob> job = std::make_shared<s::ActiveJob>(19, result, site,
        listener, nullptr, context->get_local_properties());
};

template<class T> void check_copy(const T &event) {
    static_assert(std::is_copy_constructible_v<T>);
    static_assert(!std::is_copy_assignable_v<T>);
    T copy(event);
    check(typeid(copy) == typeid(event), "case copy preserves its concrete node type");
}
void submissions(Fixture &f) {
    // Mutable state is owned inside the callable; copying std::function would
    // incorrectly produce two counters returning 1. Source copies keep func.
    auto function = std::make_shared<const s::ResultStage::Function>(
        [count = 0](lemo::TaskContext &, std::shared_ptr<lemo::IteratorNode>) mutable -> std::any { return ++count; });
    auto partitions = std::make_shared<std::vector<int32_t>>(std::initializer_list<int32_t>{4, 1, 4});
    auto properties = f.context->get_local_properties();
    s::JobSubmitted job(19, f.input, function, partitions, f.site, f.listener, nullptr, properties);
    s::JobSubmitted copy(job);
    check(job.job_id == 19 && job.final_rdd == f.input && job.func == function &&
        job.partitions == partitions && job.call_site.short_form == "event source" &&
        job.call_site.long_form == "event source details" && job.listener == f.listener &&
        !job.artifact_set && job.properties == properties, "JobSubmitted source field order and references");
    FunctionTaskContext context(31, 0, 0, 1, 0, 1, nullptr, properties, nullptr, nullptr, 1);
    check(std::any_cast<int>((*job.func)(context, nullptr)) == 1 &&
        std::any_cast<int>((*copy.func)(context, nullptr)) == 2, "case copies share mutable callable identity");
    (*partitions)[0] = 7;
    check(copy.partitions == partitions && copy.partitions->at(0) == 7 &&
        *copy.partitions == std::vector<int32_t>({7, 1, 4}), "Array aliases preserve order, duplicates and mutation");
    properties->set_property("spark.job.description", "updated");
    check(copy.properties->get_property("spark.job.description") == "updated", "event retains supplied properties without cloning");
    s::JobSubmitted defaults(20, nullptr, nullptr, nullptr, {}, nullptr, nullptr);
    check(!defaults.properties && !defaults.func && !defaults.partitions && !defaults.final_rdd &&
        !defaults.listener && !defaults.artifact_set, "JobSubmitted source nulls and default properties");
    s::MapStageSubmitted map(23, f.dependency, f.site, f.listener, nullptr, properties);
    s::MapStageSubmitted map_defaults(24, nullptr, {}, nullptr, nullptr);
    check(map.job_id == 23 && map.dependency == f.dependency && map.call_site.short_form == "event source" &&
        map.call_site.long_form == "event source details" && map.listener == f.listener &&
        !map.artifact_set && map.properties == properties && map_defaults.job_id == 24 &&
        !map_defaults.properties && !map_defaults.dependency && !map_defaults.listener && !map_defaults.artifact_set,
        "MapStageSubmitted fields and source properties default");
    check_copy(job); check_copy(map);
}
void cancellation_and_failures() {
    s::StageCancelled stage(41, std::nullopt), stage_empty(42, std::string{});
    s::JobCancelled job(51, std::string("stop")), job_none(52, std::nullopt), job_empty(53, std::string{});
    check(stage.stage_id == 41 && !stage.reason && stage_empty.stage_id == 42 &&
        stage_empty.reason && stage_empty.reason->empty(), "StageCancelled None differs from Some(empty)");
    check(job.job_id == 51 && job.reason == "stop" && !job_none.reason &&
        job_empty.reason && job_empty.reason->empty(), "JobCancelled values and optional empty reason");
    s::JobGroupCancelled group("g", std::nullopt), future("g2", true, std::string{});
    check(group.group_id == "g" && !group.cancel_future_jobs && !group.reason &&
        future.group_id == "g2" && future.cancel_future_jobs && future.reason && future.reason->empty(),
        "JobGroupCancelled source false default and explicit future cancellation");
    s::JobTagCancelled tag("tag", "reason", std::nullopt), tag_null("null", std::string{}, s::CancelledJobsPromise{});
    check(tag.tag_name == "tag" && tag.reason == "reason" && !tag.cancelled_jobs &&
        tag_null.tag_name == "null" && tag_null.reason && tag_null.reason->empty() &&
        tag_null.cancelled_jobs && !*tag_null.cancelled_jobs, "JobTagCancelled None differs from Some(null promise)");
    const auto exception = std::make_exception_ptr(std::runtime_error("source failure"));
    s::StageFailed failed(61, "failed", exception), failed_none(62, "", std::nullopt), failed_null(63, "null", std::exception_ptr{});
    check(failed.stage_id == 61 && failed.reason == "failed" && failed.exception && *failed.exception == exception &&
        failed_none.stage_id == 62 && failed_none.reason.empty() && !failed_none.exception &&
        failed_null.stage_id == 63 && failed_null.reason == "null" && failed_null.exception && !*failed_null.exception,
        "StageFailed retains Throwable identity and None/Some(null)");
    s::TaskSetFailed tasks(nullptr, "tasks failed", exception), tasks_none(nullptr, "", std::nullopt), tasks_null(nullptr, "null", std::exception_ptr{});
    check(!tasks.task_set && tasks.reason == "tasks failed" && tasks.exception && *tasks.exception == exception &&
        tasks_none.reason.empty() && !tasks_none.exception && tasks_null.reason == "null" &&
        tasks_null.exception && !*tasks_null.exception, "TaskSetFailed nullable unresolved peer and failure option identity");
    try { std::rethrow_exception(*failed.exception); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "source failure", "original exception payload"); }
    check(s::AllJobsCancelled::instance() == s::AllJobsCancelled::instance() &&
        s::ResubmitFailedStages::instance() == s::ResubmitFailedStages::instance() &&
        static_cast<const s::DAGSchedulerEvent *>(s::AllJobsCancelled::instance().get()) !=
        static_cast<const s::DAGSchedulerEvent *>(s::ResubmitFailedStages::instance().get()), "two case objects have distinct stable identity");
    check_copy(stage); check_copy(job); check_copy(group); check_copy(tag); check_copy(failed); check_copy(tasks);
}
void task_and_shuffle_nodes(Fixture &f) {
    // Source constructors accept null references; these remain nullable cases.
    // Non-null TaskInfo/ExecutorLossReason/TaskSet are covered by their metadata
    // tests; Task identity is covered by task_core. TaskEndReason/MergeStatus/
    // JobArtifactSet remain absent.
    s::BeginEvent begin(nullptr, nullptr);
    s::GettingResultEvent getting(nullptr);
    s::SpeculativeTaskSubmitted speculative(nullptr), indexed(nullptr, 8);
    check(!begin.task && !begin.task_info && !getting.task_info && !speculative.task &&
        speculative.task_index == -1 && !indexed.task && indexed.task_index == 8,
        "task events retain source nullable fields and speculative -1 default");
    auto lease = std::make_shared<lemo::IteratorNode>();
    auto accumulator = std::make_shared<lemo::util::LongAccumulator>();
    accumulator->add(5);
    s::AccumulatorUpdates updates{accumulator, nullptr, accumulator};
    auto peaks = std::make_shared<std::vector<int64_t>>(std::initializer_list<int64_t>{0, 9223372036854775807LL, -3});
    s::CompletionEvent completion(nullptr, nullptr, lease, updates, peaks, nullptr);
    s::CompletionEvent copied(completion);
    updates.clear(); (*peaks)[2] = 42; accumulator->add(2);
    check(!completion.task && !completion.reason && !completion.task_info &&
        std::any_cast<std::shared_ptr<lemo::IteratorNode>>(completion.result) == lease &&
        copied.accum_updates == s::AccumulatorUpdates({accumulator, nullptr, accumulator}) &&
        copied.accum_updates[0]->value_any().type() == typeid(int64_t) &&
        std::any_cast<int64_t>(copied.accum_updates[2]->value_any()) == 7 &&
        copied.metric_peaks == peaks && *copied.metric_peaks == std::vector<int64_t>({0, 9223372036854775807LL, 42}),
        "CompletionEvent opaque native lease, Seq snapshot/object references and Array mutation");
    s::CompletionEvent empty(nullptr, nullptr, std::any{}, {}, nullptr, nullptr);
    check(!empty.result.has_value() && empty.accum_updates.empty() && !empty.metric_peaks, "completion empty Any/Seq and null Array remain distinct");
    s::ExecutorAdded added("exec-1", "host-a"); s::ExecutorLost lost("exec-2", nullptr);
    s::WorkerRemoved removed("worker-3", "host-b", "removed");
    check(added.exec_id == "exec-1" && added.host == "host-a" && lost.exec_id == "exec-2" && !lost.reason &&
        removed.worker_id == "worker-3" && removed.host == "host-b" && removed.message == "removed", "executor and worker exact fields");
    s::UnschedulableTaskSetAdded unschedulable(71, 3);
    s::UnschedulableTaskSetRemoved schedulable(72, 4);
    check(unschedulable.stage_id == 71 && unschedulable.stage_attempt_id == 3 &&
        schedulable.stage_id == 72 && schedulable.stage_attempt_id == 4, "unschedulable event stage and attempt domains");
    s::MergeStatuses statuses{{4, nullptr}, {1, nullptr}, {4, nullptr}};
    s::RegisterMergeStatuses merge(f.map, statuses); statuses.clear();
    s::ShuffleMergeFinalized finalized(f.map);
    s::ShufflePushCompleted push(81, 9, 6);
    check(merge.stage == f.map && merge.merge_statuses == s::MergeStatuses({{4, nullptr}, {1, nullptr}, {4, nullptr}}) &&
        finalized.stage == f.map && push.shuffle_id == 81 && push.shuffle_merge_id == 9 && push.map_index == 6,
        "shuffle events retain actual stage and ordered Seq snapshot with duplicate indices");
    check_copy(begin); check_copy(getting); check_copy(completion); check_copy(added); check_copy(lost);
    check_copy(removed); check_copy(speculative); check_copy(unschedulable); check_copy(schedulable);
    check_copy(merge); check_copy(finalized); check_copy(push);
}

// A recording consumer of the real EventLoop only. No DAGScheduler handlers,
// graph registration, task submission, SQL or DAG transition is claimed here.
struct RecordingState {
    std::mutex lock;
    std::condition_variable changed;
    std::vector<s::DAGSchedulerEvent::Ptr> received;
    std::vector<std::thread::id> threads;
    std::vector<std::exception_ptr> errors;
    std::vector<s::ActiveJob::Ptr> jobs;
};
class RecordingLoop final : public lemo::util::EventLoop<s::DAGSchedulerEvent::Ptr> {
public:
    explicit RecordingLoop(std::shared_ptr<RecordingState> state)
        : EventLoop("dag-event-recording-consumer"), state_(std::move(state)) {}
protected:
    void on_receive(s::DAGSchedulerEvent::Ptr event) override {
        if (const auto tag = std::dynamic_pointer_cast<const s::JobTagCancelled>(event)) {
            if (tag->cancelled_jobs && *tag->cancelled_jobs) (*tag->cancelled_jobs)->set_value(state_->jobs);
        }
        {
            std::lock_guard<std::mutex> guard(state_->lock);
            state_->received.push_back(std::move(event));
            state_->threads.push_back(std::this_thread::get_id());
        }
        state_->changed.notify_all();
    }
    void on_error(std::exception_ptr error) override {
        { std::lock_guard<std::mutex> guard(state_->lock); state_->errors.push_back(std::move(error)); }
        state_->changed.notify_all();
    }
private:
    const std::shared_ptr<RecordingState> state_;
};
struct LoopGuard {
    std::shared_ptr<RecordingLoop> loop;
    ~LoopGuard() { loop->stop(); loop->await_termination(); loop->discard_pending_events(); }
};
void queued_consumer(Fixture &f) {
    auto state = std::make_shared<RecordingState>(); state->jobs = {f.job, f.job};
    auto loop = std::make_shared<RecordingLoop>(state); LoopGuard guard{loop};
    auto promise = std::make_shared<std::promise<std::vector<s::ActiveJob::Ptr>>>();
    auto future = promise->get_future();
    auto lease = std::make_shared<lemo::IteratorNode>();
    std::weak_ptr<lemo::IteratorNode> weak_lease = lease;
    auto completed = std::make_shared<const s::CompletionEvent>(nullptr, nullptr, lease,
        s::AccumulatorUpdates{}, nullptr, nullptr);
    auto cancelled = std::make_shared<const s::JobTagCancelled>("queued", "cancel", promise);
    const auto *completion_identity = completed.get(); const auto *tag_identity = cancelled.get();
    loop->start(); loop->post(completed); loop->post(cancelled);
    lease.reset(); completed.reset(); cancelled.reset(); promise.reset();
    bool received = false;
    {
        std::unique_lock<std::mutex> lock(state->lock);
        received = state->changed.wait_for(lock, 3s, [&] { return state->received.size() == 2 || !state->errors.empty(); });
    }
    loop->stop(); loop->await_termination();
    check(received && state->errors.empty() && !loop->uncaught_error() && state->received.size() == 2,
        "real queue completes both events before explicit termination fence");
    check(state->received[0].get() == completion_identity && state->received[1].get() == tag_identity &&
        state->threads[0] == state->threads[1] && state->threads[0] != std::this_thread::get_id(),
        "FIFO queue transfers same node objects to one logic thread");
    check(!weak_lease.expired() && std::any_cast<std::shared_ptr<lemo::IteratorNode>>(
        std::dynamic_pointer_cast<const s::CompletionEvent>(state->received[0])->result) == weak_lease.lock(),
        "queued and consumed event retain native result lease after producer release");
    check(future.wait_for(0s) == std::future_status::ready && future.get() == std::vector<s::ActiveJob::Ptr>({f.job, f.job}),
        "Some(promise) propagates real ActiveJob references in original sequence");
    state->received.clear();
    check(weak_lease.expired(), "native result lease releases after fenced consumer drops last event");
}
}

TEST(DagSchedulerEvent, Submissions) {
    Fixture fixture;
    submissions(fixture);
}

TEST(DagSchedulerEvent, CancellationAndFailures) {
    Fixture fixture;
    cancellation_and_failures();
}

TEST(DagSchedulerEvent, TaskAndShuffleNodes) {
    Fixture fixture;
    task_and_shuffle_nodes(fixture);
}

TEST(DagSchedulerEvent, QueuedConsumer) {
    Fixture fixture;
    queued_consumer(fixture);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
