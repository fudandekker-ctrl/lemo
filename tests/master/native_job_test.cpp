#include "../native_task_plan_fixture.hpp"
#include "../selected_output_fixture.hpp"
#include "../rdd/context_fixture.hpp"
#include "cspark/master/native_job.hpp"
#include "cspark/master/stage_outputs.hpp"
#include "cspark/scheduler/active_job.hpp"
#include "cspark/scheduler/result_stage.hpp"
#include "cspark/scheduler/shuffle_map_stage.hpp"
#include "cspark/rdd/rdd.hpp"
#include "cspark/rdd/task_metrics.hpp"
#include "cspark/rdd/accumulator.hpp"
#include <iostream>
#include <unistd.h>

// Metadata/ownership contract fixture: real validated StageTaskBase and original
// OutputTracker selection, without executing payloads or a second scheduler.
namespace {
using namespace cspark;
namespace s = scheduler;
namespace r = rdd;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected native Job contract refusal");
}
struct Directory {
    std::filesystem::path path;
    Directory() {
        auto name = (std::filesystem::temp_directory_path()/"cspark-native-job-XXXXXX").string();
        if (!mkdtemp(name.data())) throw std::runtime_error("native Job fixture directory");
        path = name;
    }
    ~Directory() { std::error_code error; std::filesystem::remove_all(path, error); }
};
class Cleaner final : public ContextCleaner {
public:
    void register_shuffle_for_cleanup(const std::shared_ptr<const r::ShuffleDependencyNode> &) override { throw std::logic_error("unused"); }
    void register_accumulator_for_cleanup(const std::shared_ptr<util::AccumulatorV2Node> &value) override {
        check(util::AccumulatorContext::get(value->id()) == value, "real metrics registry precedes cleanup registration");
    }
};
class Context final : public test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<ContextCleaner> cleaner() const override { return cleaner_; }
private:
    int32_t next_ = 0;
    const std::shared_ptr<Cleaner> cleaner_ = std::make_shared<Cleaner>();
};
class Partition final : public r::Partition {
public:
    explicit Partition(int32_t index) : index_(index) {}
    int32_t index() const override { return index_; }
private:
    int32_t index_;
};
class Input final : public r::RDD<int> {
public:
    explicit Input(std::shared_ptr<Context> context) : RDD(std::move(context), {}) { set_name("source RDD metadata"); }
    IteratorPtr compute(const r::Partition &, TaskContext &) const override { throw std::logic_error("metadata fixture has no payload execution"); }
protected:
    Partitions get_partitions() const override {
        Partitions result;
        for (int32_t i = 0; i < 6; ++i) result.push_back(std::make_shared<Partition>(i));
        return result;
    }
};
struct State {
    std::weak_ptr<const s::ActiveJob> job;
    size_t registrations = 0, failures = 0;
    std::vector<NativeResultPartitionReceipt> receipts;
    std::exception_ptr throw_on_success, failure;
};
class Listener final : public s::JobListener {
public:
    explicit Listener(std::shared_ptr<State> state) : state_(std::move(state)) {}
    void task_succeeded(int32_t index, const std::any &value) override {
        const auto job = state_->job.lock();
        check(bool(job), "listener observes original registered source Job");
        const auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
        const auto &receipt = std::any_cast<const NativeResultPartitionReceipt &>(value);
        check(index >= 0 && receipt.output_id == uint32_t(index) && job->finished.at(index), "source outputId marked before callback");
        const bool last = job->num_finished == job->num_partitions;
        check(bool(result->active_job()) == !last, "source cleanup precedes final success callback only");
        if (last) {
            check(result->job_ids.empty(), "final source membership removed before last listener");
            for (const auto &parent : result->parents) check(parent->job_ids.empty(), "source parent membership removed before last listener");
        }
        state_->receipts.push_back(receipt);
        if (state_->throw_on_success && index == 0) std::rethrow_exception(state_->throw_on_success);
    }
    void job_failed(std::exception_ptr error) override {
        check(bool(error), "failure listener retains exact exception");
        if (state_->receipts.empty()) {
            const auto job = state_->job.lock();
            check(job && job->final_stage->job_ids.empty() &&
                !std::dynamic_pointer_cast<s::ResultStage>(job->final_stage)->active_job(),
                "terminal cleanup precedes failure listener");
            for (const auto &parent : job->final_stage->parents) check(parent->job_ids.empty(), "terminal parent membership removed before failure listener");
        }
        state_->failure = error;
        ++state_->failures;
    }
private:
    std::shared_ptr<State> state_;
};
struct Fixture {
    Directory directory;
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
    std::shared_ptr<StageOutputTracker> outputs;
    std::shared_ptr<NativeJobCompilation> compilation;
    std::shared_ptr<State> state = std::make_shared<State>();
    std::unique_ptr<NativeJobExecution> owner;
    Fixture() {
        plan = test::native_shuffle_tasks({"a", "b"}, 2);
        for (auto &stage : plan.stages) for (auto &task : stage.tasks) {
            task.partition_id = task.id;
            task.id = task.id ? 5 : 2;
            for (auto &input : task.inputs) if (input.producer) input.producer->task_id = input.producer->task_id ? 5 : 2;
        }
        snapshot = make_plan_snapshot(plan, "native-job");
        outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), directory.path);
        auto context = std::make_shared<Context>();
        auto actual = std::make_shared<Input>(context);
        auto provenance = std::make_shared<const s::NativeStageProvenance>(s::NativeStageProvenance{
            actual->id(), actual->creation_site(), {storage::RDDInfo::from_rdd(*actual)}, 1,
            actual->output_deterministic_level(), [context] {
                auto metrics = std::make_shared<executor::TaskMetrics>();
                metrics->register_with_context(*context); return metrics;
            }});
        compilation = std::make_shared<NativeJobCompilation>();
        PlanValidationReuse reuse;
        validate_plan_reusing(plan, {}, compilation->definition, reuse);
        compilation->result_stage = 11;
        compilation->stages = {{10, 0, 0, 1, 79, provenance, {}}, {11, 1, 0, {}, {}, provenance, {10}}};
        compilation->registered = [state = state](const auto &job) { state->job = job; ++state->registrations; };
        compilation->make_listener = [state = state] { return std::make_shared<Listener>(state); };
        owner = std::make_unique<NativeJobExecution>(compilation, snapshot, outputs, AsyncLogFile{});
    }
    ~Fixture() { owner->close({}); outputs->retire(); outputs->release(); }
    void select(uint32_t stage, uint32_t task, uint32_t attempt = 0) {
        ResultManifest manifest;
        manifest.identity = {snapshot->query(), stage, task, attempt};
        for (uint32_t bucket = 0; bucket < (stage ? 1U : 2U); ++bucket)
            manifest.outputs.push_back({bucket, "/metadata/s"+std::to_string(stage)+"t"+std::to_string(task)+"a"+std::to_string(attempt)+"b"+std::to_string(bucket), 0, 32});
        outputs->register_selected(test::selected_output(manifest));
    }
    std::shared_ptr<const s::ActiveJob> begin() {
        owner->before_begin(snapshot, 0, 1, {2, 5});
        select(0, 2); select(0, 5); outputs->commit(0, 1); owner->stage_completed(0, 1);
        owner->before_begin(snapshot, 1, 1, {2, 5});
        const auto job = owner->job();
        check(job && state->registrations == 1 && state->job.lock() == job, "one actual source Job registered");
        check(job->num_partitions == 2 && job->finished == std::vector<bool>({false, false}), "source Job owns dense output domain");
        check(job->final_stage->native_input()->domain()->partitions()[0].task_id == 2 &&
            job->final_stage->native_input()->domain()->partitions()[1].task_id == 5, "sparse Task identity retained independently of outputId");
        return job;
    }
    std::shared_ptr<const Materialization> complete(uint64_t round = 1) {
        select(1, 2); select(1, 5); outputs->commit(1, round); owner->stage_completed(1, round);
        return outputs->materialization_snapshot(1);
    }
};
void success_and_selection() {
    Fixture f;
    const auto job = f.begin();
    const auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
    rejects([&] { f.owner->before_begin(f.snapshot, 1, 1, {2, 5}); });
    rejects([&] { f.owner->before_begin(f.snapshot, 1, 0, {2, 5}); });
    const auto first = f.complete();
    rejects([&] { f.owner->prepare_result(f.snapshot, std::make_shared<Materialization>(*first)); });
    const auto foreign = make_plan_snapshot(f.plan, "foreign");
    rejects([&] { f.owner->prepare_result(foreign, first); });
    f.owner->prepare_result(f.snapshot, first);
    check(result->active_job() == job && job->num_finished == 0 && job->finished == std::vector<bool>({false, false}) && f.state->receipts.empty(),
        "current complete selection does not finish source Job before publication");
    const auto old_identity = f.outputs->find(1, 2)->local.identity;
    check(f.outputs->invalidate(old_identity), "invalidate actual selected Attempt");
    f.owner->before_begin(f.snapshot, 1, 3, {2});
    rejects([&] { f.owner->before_begin(f.snapshot, 1, 2, {2}); });
    f.select(1, 2, 1); f.outputs->commit(1, 3); f.owner->stage_completed(1, 3);
    const auto current = f.outputs->materialization_snapshot(1);
    check(current != first && current->generation > first->generation, "original tracker produces new current selection generation");
    rejects([&] { f.owner->prepare_result(f.snapshot, first); });
    f.owner->prepare_result(f.snapshot, current);
    const FileFingerprint publication{123, std::string(64, 'c')};
    f.owner->published(publication, false);
    check(job->num_finished == 2 && job->finished == std::vector<bool>({true, true}) && !result->active_job(), "publication commits all dense source outputs and cleanup");
    check(f.state->receipts.size() == 2 && f.state->receipts[0].output_id == 0 && f.state->receipts[0].selected->identity.task_id == 2 &&
        f.state->receipts[1].output_id == 1 && f.state->receipts[1].selected->identity.task_id == 5 &&
        f.state->receipts[0].selected->identity.attempt_id == 1 && f.state->receipts[0].definition == f.snapshot &&
        f.state->receipts[0].stage_round == 3 && f.state->receipts[0].publication.sha256 == publication.sha256,
        "receipts preserve exact current snapshot, master round and selected Attempts with dense outputId");
    f.owner->published(publication, false);
    check(f.state->receipts.size() == 2 && f.state->registrations == 1, "publication and registration are not duplicated during retry");
}
void listener_and_terminal_cleanup() {
    {
        Fixture f;
        const auto job = f.begin();
        const auto expected = std::make_exception_ptr(std::runtime_error("listener failed"));
        f.state->throw_on_success = expected;
        const auto materialization = f.complete(); f.owner->prepare_result(f.snapshot, materialization);
        f.owner->published({99, std::string(64, 'd')}, true);
        check(f.owner->action_failure() == expected && f.state->failure == expected && f.state->failures == 1 &&
            f.state->receipts.size() == 2 && job->num_finished == 2 && !std::dynamic_pointer_cast<s::ResultStage>(job->final_stage)->active_job(),
            "listener exception retained without stopping later cleanup or reversing publication");
        f.owner->close(expected);
        check(f.state->failures == 1 && job->finished == std::vector<bool>({true, true}), "close after publication never reports a second action failure or undoes success");
    }
    for (const char *reason : {"cancelled", "failed"}) {
        Fixture f;
        const auto job = f.begin();
        const auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
        const auto parent = std::dynamic_pointer_cast<s::ShuffleMapStage>(result->parents.at(0));
        const auto metadata = result->native_input()->provenance().rdd_infos.front();
        check(parent->is_available(), "native availability delegates original selected map outputs");
        const auto error = std::make_exception_ptr(std::runtime_error(reason));
        f.outputs->retire(); // Real original Shuffle scope fences dynamic readers.
        f.owner->close(error);
        check(!result->active_job() && result->job_ids.empty() && parent->job_ids.empty() && f.state->failure == error && f.state->failures == 1,
            "approved terminal close removes source backlinks and memberships before failure handoff");
        check(job->final_stage == result && result->parents.at(0) == parent && result->native_input()->provenance().rdd_infos.front() == metadata &&
            result->native_input()->num_partitions() == 2 && parent->shuffle_id() == 79 && job->num_finished == 0,
            "retained external source objects keep actual parents, frozen provenance and readable static domain");
        rejects([&] { parent->num_available_outputs(); });
        rejects([&] { parent->find_missing_partitions(); });
        f.owner->close(error);
        check(f.state->failures == 1, "terminal source cleanup is idempotent");
    }
}
}
int main() {
    try { success_and_selection(); listener_and_terminal_cleanup(); std::cout << "native source Job handoff contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
