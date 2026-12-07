#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/selected_output_fixture.hpp"
#include "../../../rdd/tests/context_fixture.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/cli/native_result_action.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/accumulator.hpp"
#include <iostream>
#include <unistd.h>

// Metadata/ownership contract fixture: real validated StageTaskBase and original
// OutputTracker selection, without executing payloads or a second scheduler.
namespace {
using namespace lemo;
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
        auto name = (std::filesystem::temp_directory_path()/"lemo-native-job-XXXXXX").string();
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
    explicit Input(std::shared_ptr<Context> context,int32_t count=6) : RDD(std::move(context), {}),count_(count) { set_name("source RDD metadata"); }
    IteratorPtr compute(const r::Partition &, TaskContext &) const override { throw std::logic_error("metadata fixture has no payload execution"); }
protected:
    Partitions get_partitions() const override {
        Partitions result;
        for (int32_t i = 0; i < count_; ++i) result.push_back(std::make_shared<Partition>(i));
        return result;
    }
private:
    int32_t count_;
};
struct State {
    std::weak_ptr<const s::ActiveJob> job;
    size_t registrations = 0, failures = 0;
    std::vector<NativeResultPartitionReceipt> receipts;
    std::vector<NativeTablePartitionReceipt> table_receipts;
    std::exception_ptr throw_on_success, failure;
    int32_t throw_index = 0;
    size_t observer_created = 0, observer_destroyed = 0;
    bool terminal_order_valid = true;
    std::vector<std::pair<std::optional<NativeResultActionPublication>, std::exception_ptr>> terminals;
    std::exception_ptr throw_on_terminal;
};
class ResultObserver final : public NativeResultActionObserver {
public:
    explicit ResultObserver(std::shared_ptr<State> state) : state_(std::move(state)) { ++state_->observer_created; }
    ~ResultObserver() override { ++state_->observer_destroyed; }
    void finished(std::optional<NativeResultActionPublication> receipt, std::exception_ptr error) override {
        if (const auto job = state_->job.lock()) {
            state_->terminal_order_valid = state_->terminal_order_valid && job->final_stage->job_ids.empty();
            if (receipt) state_->terminal_order_valid = state_->terminal_order_valid &&
                job->num_finished == job->num_partitions && state_->receipts.size() == size_t(job->num_partitions);
        }
        state_->terminals.emplace_back(std::move(receipt), error);
        if (state_->throw_on_terminal) std::rethrow_exception(state_->throw_on_terminal);
    }
private:
    std::shared_ptr<State> state_;
};
class Listener final : public s::JobListener {
public:
    explicit Listener(std::shared_ptr<State> state) : state_(std::move(state)) {}
    void task_succeeded(int32_t index, const std::any &value) override {
        const auto job = state_->job.lock();
        check(bool(job), "listener observes original registered source Job");
        const auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
        if (value.type() == typeid(NativeTablePartitionReceipt)) {
            const auto &receipt = std::any_cast<const NativeTablePartitionReceipt &>(value);
            check(receipt.selected && receipt.selected->table_output && receipt.output_id == uint32_t(index) &&
                job->finished.at(index),"table handoff must identify an accepted selected partition");
            if (job->num_finished == job->num_partitions)
                check(!result->active_job() && result->job_ids.empty(),"table Job cleanup precedes last callback");
            state_->table_receipts.push_back(receipt);
            if (state_->throw_on_success && index == state_->throw_index) std::rethrow_exception(state_->throw_on_success);
            return;
        }
        const auto &receipt = std::any_cast<const NativeResultPartitionReceipt &>(value);
        check(index >= 0 && receipt.output_id == uint32_t(index) && job->finished.at(index), "source outputId marked before callback");
        const bool last = job->num_finished == job->num_partitions;
        check(bool(result->active_job()) == !last, "source cleanup precedes final success callback only");
        if (last) {
            check(result->job_ids.empty(), "final source membership removed before last listener");
            for (const auto &parent : result->parents) check(parent->job_ids.empty(), "source parent membership removed before last listener");
        }
        state_->receipts.push_back(receipt);
        if (state_->throw_on_success && index == state_->throw_index) std::rethrow_exception(state_->throw_on_success);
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
    explicit Fixture(bool observe_result = true,
            std::function<std::unique_ptr<NativeResultActionObserver>(std::shared_ptr<const ExecutionPlanSnapshot>)> observer_factory = {}, bool zero_result = false,
            bool table_write = false) {
        plan = test::native_shuffle_tasks({"a", "b"}, 2);
        for (auto &stage : plan.stages) for (auto &task : stage.tasks) {
            task.partition_id = task.id;
            task.id = task.id ? 5 : 2;
            for (auto &input : task.inputs) if (input.producer) input.producer->task_id = input.producer->task_id ? 5 : 2;
        }
        if(zero_result) {plan.stages.erase(plan.stages.begin());plan.stages.front().tasks.clear();}
        if(table_write)plan.stages.back().table_output=TableOutput{plan.result_port,stage_output_schema(plan.stages.back(),plan.result_port)};
        snapshot = make_plan_snapshot(plan, "native-job");
        outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), directory.path);
        auto context = std::make_shared<Context>();
        auto actual = std::make_shared<Input>(context,zero_result?0:6);
        auto provenance = std::make_shared<const s::NativeStageProvenance>(s::NativeStageProvenance{
            actual->id(), actual->creation_site(), {storage::RDDInfo::from_rdd(*actual)}, 1,
            actual->output_deterministic_level(), [context] {
                auto metrics = std::make_shared<executor::TaskMetrics>();
                metrics->register_with_context(*context); return metrics;
            }});
        compilation = std::make_shared<NativeJobCompilation>();
        if(table_write)compilation->action=NativeJobCompilation::Action::TableWrite;
        PlanValidationReuse reuse;
        validate_plan_reusing(plan, {}, compilation->definition, reuse);
        compilation->result_stage = 11;
        compilation->stages = {{10, 0, 0, 1, 79, provenance, {}}, {11, 1, 0, {}, {}, provenance, {10}}};
        if(zero_result)compilation->stages={{11,1,0,{},{},provenance,{}}};
        compilation->registered = [state = state](const auto &job) { state->job = job; ++state->registrations; };
        compilation->make_listener = [state = state] { return std::make_shared<Listener>(state); };
        if (observer_factory) compilation->make_result_observer = std::move(observer_factory);
        else if (observe_result)
            compilation->make_result_observer = [state = state](const auto &) { return std::make_unique<ResultObserver>(state); };
        owner = std::make_unique<NativeJobExecution>(compilation, snapshot, outputs, AsyncLogFile{});
    }
    ~Fixture() { owner->close({}); outputs->retire(); outputs->release(); }
    void select(uint32_t stage, uint32_t task, uint32_t attempt = 0) {
        ResultManifest manifest;
        manifest.identity = {snapshot->query(), stage, task, attempt};
        manifest.table_output = stage == plan.result_stage && bool(plan.stages.back().table_output);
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
void zero_result_job() {
    Fixture f(true,{},true);
    f.owner->before_begin(f.snapshot,1,1,{});
    const auto job=f.owner->job();
    check(job && job->num_partitions==0 && job->finished.empty(),"zero result Job invented outputs");
    f.outputs->commit(1,1);f.owner->stage_completed(1,1);
    f.owner->prepare_result(f.snapshot,f.outputs->materialization_snapshot(1));
    f.owner->published(fingerprint_bytes("zero-result"),true);
    const auto result=std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
    check(f.state->terminals.size()==1 && f.state->terminals[0].first && !f.state->terminals[0].second &&
        f.state->terminal_order_valid && !result->active_job() && result->job_ids.empty() &&
        f.state->receipts.empty() && !f.state->failures,"zero JobEnd/cleanup did not precede action success");
}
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
void exchange_preparation_handoff() {
    const auto prepare = [](Fixture &f, std::vector<uint32_t> targets) {
        f.owner->close({});
        f.compilation->action = NativeJobCompilation::Action::ExchangePreparation;
        f.compilation->preparation_stages = std::move(targets);
        f.compilation->make_result_observer = {};
        f.owner = std::make_unique<NativeJobExecution>(f.compilation, f.snapshot, f.outputs, AsyncLogFile{});
    };
    {
        Fixture f(false);
        prepare(f, {0});
        f.owner->before_begin(f.snapshot, 0, 1, {2, 5});
        f.select(0, 2); f.select(0, 5); f.outputs->commit(0, 1);
        f.owner->stage_completed(0, 1);
        const auto selected = f.outputs->materialization_snapshot(0);
        f.owner->exchanges_prepared();
        check(selected && f.outputs->materialization_snapshot(0) == selected && !f.owner->job() &&
            !f.outputs->ready(1) && f.state->registrations == 0 && f.state->receipts.empty(),
            "Exchange preparation preserves the original selection without submitting or publishing Result");
        rejects([&] { f.owner->exchanges_prepared(); });
    }
    {
        Fixture f(false);
        prepare(f, {0});
        f.owner->before_begin(f.snapshot, 0, 1, {2, 5});
        f.select(0, 2); f.select(0, 5); f.outputs->commit(0, 1);
        f.owner->stage_completed(0, 1);
        check(f.outputs->invalidate({f.snapshot->query(), 0, 2, 0}), "fixture invalidates a selected prefix output");
        rejects([&] { f.owner->exchanges_prepared(); });
        f.owner->close(std::make_exception_ptr(std::runtime_error("cancel prefix")));
        check(!f.outputs->ready(1) && !f.owner->job(), "failed prefix cannot publish a result");
    }
    for (const auto &targets : std::vector<std::vector<uint32_t>>{{}, {1}, {0, 0}, {99}}) {
        Fixture f(false);
        rejects([&] { prepare(f, targets); });
    }
}
void table_action_handoff() {
    for(bool empty : {false,true}) {
        Fixture f(false,{},empty,true);
        std::shared_ptr<const s::ActiveJob> job;
        if(empty) {
            f.owner->before_begin(f.snapshot,1,1,{});
            f.outputs->commit(1,1);f.owner->stage_completed(1,1);job=f.owner->job();
        } else { job=f.begin();f.complete(); }
        f.owner->prepare_result(f.snapshot,f.outputs->materialization_snapshot(1));
        check(!job->num_finished && f.state->table_receipts.empty(),"table selection completed Job before handoff");
        f.owner->table_handed_off();f.owner->table_handed_off();
        check(job->num_finished==job->num_partitions && !f.owner->action_failure() &&
            f.state->receipts.empty() && f.state->table_receipts.size()==(empty?0U:2U),
            "table handoff duplicated or manufactured a query-result publication");
        if(!empty)check(f.state->table_receipts[0].selected->identity.task_id==2 &&
            f.state->table_receipts[1].selected->identity.task_id==5 &&
            f.state->table_receipts[0].definition==f.snapshot && f.state->table_receipts[0].stage_round==1,
            "table handoff lost exact selected Attempts or source round");
        f.owner->close({});
        check(f.state->failures==0 && f.state->observer_created==0,"table action acquired a result observer or failed after handoff");
    }
    {
        Fixture f(false,{},false,true);f.begin();f.complete();
        auto error=std::make_exception_ptr(Cancelled());f.owner->close(error);
        check(f.state->failures==1 && f.state->failure==error && f.state->table_receipts.empty(),
            "cancel before table handoff emitted success or lost original error");
    }
    {
        Fixture f(false,{},false,true);auto job=f.begin();f.complete();
        f.owner->prepare_result(f.snapshot,f.outputs->materialization_snapshot(1));
        auto error=std::make_exception_ptr(std::runtime_error("table listener"));
        f.state->throw_on_success=error;f.owner->table_handed_off();f.owner->close({});
        check(job->num_finished==2 && f.state->table_receipts.size()==2 && f.owner->action_failure()==error,
            "listener error interrupted complete table handoff cleanup");
    }
    {
        Fixture f(false,{},false,true);f.begin();f.complete();
        f.owner->prepare_result(f.snapshot,f.outputs->materialization_snapshot(1));
        f.owner->published(fingerprint_bytes("not-a-table-handoff"),false);
        check(f.owner->action_failure() && f.state->receipts.empty() && f.state->table_receipts.empty(),
            "query publication was accepted for a table action");
    }
}
void result_action_terminal_handoff() {
    {
        Fixture f(false);
        const auto job = f.begin();
        f.owner->prepare_result(f.snapshot, f.complete());
        f.owner->published({0, std::string(64, 'b')}, false);
        f.owner->close({});
        check(!f.owner->action_failure() && f.state->observer_created == 0 && f.state->terminals.empty() &&
            job->num_finished == 2 && f.state->receipts.size() == 2, "absent optional observer preserves original source completion");
    }
    for (bool remote : {false, true}) {
        Fixture f;
        const auto job = f.begin();
        f.owner->prepare_result(f.snapshot, f.complete());
        check(f.state->observer_created == 1 && f.state->terminals.empty(), "one execution-local observer, no early action success");
        const FileFingerprint receipt{77, std::string(64, 'e')};
        f.owner->published(receipt, remote);
        check(f.state->terminals.size() == 1 && f.state->terminal_order_valid && !f.state->terminals[0].second,
            "action success follows every original listener and source Job cleanup");
        const auto &publication = f.state->terminals[0].first;
        check(publication && publication->definition == f.snapshot && publication->stage_round == 1 &&
            publication->remote == remote && publication->publication.sha256 == receipt.sha256 &&
            publication->publication.bytes == receipt.bytes, "terminal receipt retains actual native publication identity");
        check(f.state->observer_destroyed == 0, "publication notification does not release the external observer");
        f.owner->published(receipt, remote);
        f.owner->close({}); f.owner->close({});
        check(f.state->terminals.size() == 1 && f.state->observer_destroyed == 1 && job->num_finished == 2,
            "post-detach close releases observer once without repeating success");
    }
    for (int32_t index : {0, 1}) {
        Fixture f;
        const auto job = f.begin();
        const auto expected = std::make_exception_ptr(std::runtime_error("original listener error"));
        f.state->throw_on_success = expected; f.state->throw_index = index;
        f.compilation->action_failed = [](std::exception_ptr) { throw std::runtime_error("diagnostic callback error"); };
        f.owner->prepare_result(f.snapshot, f.complete());
        f.owner->published({0, std::string(64, 'a')}, false);
        check(f.state->terminals.size() == 1 && f.state->terminal_order_valid &&
            f.state->terminals[0].first && f.state->terminals[0].second == expected &&
            f.owner->action_failure() == expected && job->num_finished == 2,
            "first or final listener error reaches action observer without revoking publication");
        f.owner->close(expected);
        check(f.state->terminals.size() == 1 && f.state->observer_destroyed == 1,
            "listener/action diagnostic errors do not repeat terminal observation");
    }
    {
        Fixture f;
        const auto job = f.begin();
        const auto expected = std::make_exception_ptr(std::runtime_error("execution cancelled before publication"));
        f.owner->close(expected);
        check(f.state->terminals.size() == 1 && !f.state->terminals[0].first &&
            f.state->terminals[0].second == expected && f.state->terminal_order_valid && job->num_finished == 0,
            "unpublished execution failure arrives after source unlink with exact error");
    }
    {
        Fixture f; // Construction may be followed by close before any source Job begins.
        f.owner->close({});
        check(f.state->terminals.size() == 1 && !f.state->terminals[0].first && f.state->terminals[0].second &&
            f.state->observer_destroyed == 1, "incomplete error-free close is a prepared failure, never success");
        try { std::rethrow_exception(f.state->terminals[0].second); }
        catch (const std::runtime_error &error) {
            check(std::string(error.what()) == "native Result action closed before publication", "prepared close failure identity");
        }
    }
    {
        Fixture f;
        const auto job = f.begin();
        f.owner->published({0, "invalid"}, false);
        const auto expected = f.owner->action_failure();
        check(expected && f.state->terminals.empty(), "invalid publication records action error without claiming a result");
        f.owner->close({});
        check(f.state->terminals.size() == 1 && !f.state->terminals[0].first &&
            f.state->terminals[0].second == expected && job->num_finished == 0,
            "publication validation failure cannot strand the terminal observer");
    }
    {
        Fixture f;
        const auto job = f.begin();
        const auto expected = std::make_exception_ptr(std::runtime_error("terminal observer error"));
        f.state->throw_on_terminal = expected;
        f.owner->prepare_result(f.snapshot, f.complete());
        f.owner->published({0, std::string(64, 'f')}, false);
        check(f.state->terminals.size() == 1 && f.state->terminals[0].first &&
            f.owner->action_failure() == expected && job->num_finished == 2,
            "observer exception is an action failure and cannot reverse publication");
        f.owner->close(expected);
        check(f.state->terminals.size() == 1 && f.state->observer_destroyed == 1,
            "throwing observer is not retried and stays owned until explicit close");
    }
}
void managed_result_action_handoff() {
    namespace e = execution;
    namespace aq = execution::adaptive;
    for (bool fail : {false, true}) {
        e::PlanningHeapHost host;
        aq::MaterializationHandle handle;
        {
            auto dispatcher = host.dispatcher();
            Fixture f(true, [dispatcher, &handle](auto snapshot) {
                std::unique_ptr<NativeResultActionObserver> observer;
                dispatcher.invoke([&](e::PlanningOwnerAccess &access) {
                    auto observation = make_native_result_action_observation(access, std::move(snapshot));
                    handle = std::move(observation.handle);
                    observer = std::move(observation.observer);
                });
                return observer;
            });
            check(handle.valid() && !handle.ready(), "real source factory exports pending managed Result action");
            const auto job = f.begin();
            if (fail) {
                const auto expected = std::make_exception_ptr(Cancelled());
                f.owner->close(expected);
                host.collect();
                std::exception_ptr actual;
                try { (void)handle.get(); } catch (...) { actual = std::current_exception(); }
                check(actual == expected && job->num_finished == 0, "managed Result action preserves exact original cancellation across GC");
            } else {
                f.owner->prepare_result(f.snapshot, f.complete());
                f.owner->published({19, std::string(64, 'c')}, true);
                check(handle.ready() && job->num_finished == 2, "actual Native Job settles managed Outcome after source completion");
                host.collect();
                const auto result = handle.get();
                const auto &receipt = result.get<NativeResultActionReceipt>();
                check(receipt.query() == f.snapshot->query() && receipt.plan_sha256() == f.snapshot->sha256() &&
                    receipt.execution_stage() == f.plan.result_stage && receipt.output_port() == f.plan.result_port &&
                    receipt.stage_round() == 1 && receipt.publication().bytes == 19 && receipt.remote(),
                    "managed result carries owned actual publication provenance, not an invented handler value");
                f.owner->close({});
                host.collect();
                check(handle.get().same_instance(result), "external Result handle retains the same native receipt after detach and GC");
            }
        }
        handle = {};
        host.collect(); host.close();
    }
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
void source_graph_installation() {
    for (const bool empty : {false,true}) {
        Fixture f;
        f.owner->before_begin(f.snapshot,0,1,{2,5});
        f.select(0,2);
        const auto *partial=f.outputs->find(0,2);
        rejects([&]{f.outputs->replace_unstarted_tasks(f.plan,{0});});
        check(partial && f.outputs->find(0,2)==partial && !f.outputs->ready(0),
            "rejected partial prefix replacement changed its selected Attempt");
        f.select(0,5);f.outputs->commit(0,1);f.owner->stage_completed(0,1);
        const auto selected=f.outputs->materialization_snapshot(0);
        const auto *selected_attempt=f.outputs->find(0,2);
        check(selected_attempt && selected,"source AQE requires its actual selected producer");
        rejects([&]{f.outputs->replace_unstarted_tasks(f.plan,{0});});
        check(f.outputs->find(0,2)==selected_attempt && f.outputs->materialization_snapshot(0)==selected,
            "rejected prefix replacement changed selected facts");
        auto plan=f.plan;
        if(!empty) {
            auto &target=plan.stages.back().tasks.front();
            const auto &other=plan.stages.back().tasks.back();
            for(const auto &input:other.inputs) {
                target.input_ports.front().inputs.push_back(uint32_t(target.inputs.size()));
                target.inputs.push_back(input);
            }
        }
        plan.stages.back().tasks.resize(empty?0:1);
        if(empty)plan.historical_stages={0};
        auto snapshot=make_plan_snapshot(plan,f.snapshot->query(),f.snapshot);
        if(empty) {
            const auto wire=encode_plan(plan,f.snapshot->query());
            check(wire.rfind("LEMO_EXECUTION_PLAN 26\n",0)==0 &&
                decode_plan(wire,f.snapshot->query()).historical_stages==std::vector<uint32_t>{0},
                "historical Stage membership must survive the current versioned codec");
            auto old_wire=wire;old_wire.replace(0,std::string("LEMO_EXECUTION_PLAN 26").size(),"LEMO_EXECUTION_PLAN 25");
            rejects([&] { (void)decode_plan(old_wire,f.snapshot->query()); });
            auto invalid=plan;invalid.historical_stages.clear();rejects([&] { (void)validate_plan(invalid); });
            invalid=plan;invalid.historical_stages={0,0};rejects([&] { (void)validate_plan(invalid); });
            invalid=plan;invalid.historical_stages={99};rejects([&] { (void)validate_plan(invalid); });
            invalid=plan;invalid.historical_stages={1};rejects([&] { (void)validate_plan(invalid); });
            invalid=f.plan;invalid.historical_stages={0};rejects([&] { (void)validate_plan(invalid); });
            rejects([&] { AdaptivePlanState initial(snapshot); });
            rejects([&] { NativeJobExecution initial(f.compilation,snapshot,f.outputs,AsyncLogFile{}); });
        }
        AdaptiveResultPlan decision;
        decision.snapshot=snapshot;decision.consumer_stage=1;decision.revised_stages={1};
        decision.query_id=f.snapshot->query();decision.original_plan_sha256=f.snapshot->sha256();
        decision.producer_stage=0;decision.producer_generation=selected->generation;
        decision.selected=selected->statistics.selected;decision.rule=AdaptiveRule::SourceReplan;
        SourceAdaptiveRevision proposal{f.snapshot,std::move(decision),{1},{selected}};
        AdaptivePlanState state(f.snapshot);
        const auto lookup=[&](uint32_t id) { return f.outputs->materialization_snapshot(id); };
        check(!state.prepare_source_revision(proposal,lookup,[](const auto &) { return false; }) &&
            state.validated_plan().snapshot()==f.snapshot && f.outputs->materialization_snapshot(0)==selected,
            "Worker rejection preserves the installed graph and selected output owner");
        auto interrupted=state.prepare_source_revision(proposal,lookup,[](const auto &) { return true; });
        rejects([&] { state.commit_revision(std::move(*interrupted),[](const auto &) {
            throw std::runtime_error("installation failure fixture");
        },lookup); });
        check(state.validated_plan().snapshot()==f.snapshot,"failed installation callback cannot publish a plan receipt");
        for (const bool after_outputs : {false,true}) for (const bool cancelled : {false,true}) {
            StageOutputTracker failed_outputs(f.snapshot,f.snapshot->query(),f.snapshot->sha256(),
                f.directory.path / (std::string("failed-install-") + (after_outputs ? "after" : "before") +
                    (cancelled ? "-cancel" : "-error")));
            for (auto output : f.outputs->completed(0)) failed_outputs.register_selected(std::move(output));
            failed_outputs.commit(0,1);
            const auto *retained = failed_outputs.find(0,2);
            const auto materialization = failed_outputs.materialization_snapshot(0);
            DAGScheduler failed_dag(f.snapshot,failed_outputs);
            AdaptivePlanState failed_state(f.snapshot);
            const auto failed_lookup = [&](uint32_t id) { return failed_outputs.materialization_snapshot(id); };
            auto failed_proposal = proposal;
            failed_proposal.sources = {materialization};
            auto candidate = failed_state.prepare_source_revision(failed_proposal,failed_lookup,[](const auto &) { return true; });
            check(bool(candidate),"failure fixture requires an admitted graph revision");
            const auto error = cancelled ? std::make_exception_ptr(Cancelled()) :
                std::make_exception_ptr(std::runtime_error("graph install failure"));
            try {
                failed_state.commit_revision(std::move(*candidate),[&](const auto &installation) {
                    failed_dag.replace_unstarted_graph(installation.proof(),{1},[&] {
                        if (after_outputs) failed_outputs.replace_unstarted_graph(installation.proof(),{1});
                        std::rethrow_exception(error);
                    });
                },failed_lookup);
                check(false,"failed graph installation returned success");
            } catch (...) { check(std::current_exception()==error,"graph installation replaced its original error"); }
            bool installed = false;
            auto retry = failed_state.prepare_source_revision(failed_proposal,failed_lookup,[](const auto &) { return true; });
            check(bool(retry),"DAG failure must not publish the adaptive revision");
            rejects([&] { failed_dag.replace_unstarted_graph(retry->proof(),{1},[&] { installed = true; }); });
            check(!installed && failed_state.validated_plan().snapshot()==f.snapshot &&
                failed_outputs.find(0,2)==retained && failed_outputs.materialization_snapshot(0)==materialization &&
                failed_outputs.missing(1).size()==(after_outputs ? (empty ? 0U : 1U) : 2U),
                "failed graph adoption resumed, rolled back output state or changed producer facts");
            failed_outputs.retire();failed_outputs.release();
        }
        auto prepared=state.prepare_source_revision(proposal,lookup,[](const auto &) { return true; });
        check(bool(prepared),"source graph fixture requires a real authenticated revision proof");
        auto compilation=std::make_shared<NativeJobCompilation>(*f.compilation);
        if(empty)compilation->stages.back().parents.clear();
        PlanValidationReuse reuse;validate_plan_reusing(plan,f.compilation->definition,compilation->definition,reuse);
        rejects([&] { (void)f.owner->prepare_plan(prepared->proof()); });
        auto foreign=std::make_shared<NativeJobCompilation>(*compilation);
        foreign->stages[0].provenance=std::make_shared<s::NativeStageProvenance>(*foreign->stages[0].provenance);
        rejects([&] { (void)f.owner->prepare_plan(prepared->proof(),foreign); });
        foreign=std::make_shared<NativeJobCompilation>(*compilation);++foreign->result_stage;
        rejects([&] { (void)f.owner->prepare_plan(prepared->proof(),foreign); });
        foreign=std::make_shared<NativeJobCompilation>(*compilation);
        foreign->stages[0].broadcast=true;
        foreign->stages[0].shuffle_id.reset();
        rejects([&] { (void)f.owner->prepare_plan(prepared->proof(),foreign); });
        auto token=f.owner->prepare_plan(prepared->proof(),compilation);
        auto stale=f.owner->prepare_plan(prepared->proof(),compilation);
        state.commit_revision(std::move(*prepared),[&](const auto &installation) {
            f.outputs->replace_unstarted_graph(installation.proof(),installation.revision().revised_stages);
            f.owner->install_plan(std::move(token));
        },lookup);
        rejects([&] { f.owner->install_plan(std::move(stale)); });
        check(f.outputs->materialization_snapshot(0)==selected && f.outputs->find(0,2)==selected_attempt &&
            f.outputs->materialization_snapshot(0)->generation==selected->generation &&
            !f.owner->job() && f.state->registrations==0,
            "graph installation retains actual selected outputs without registering another action");
        std::vector<uint32_t> missing;if(!empty)missing.push_back(2);
        f.owner->before_begin(snapshot,1,1,missing);
        const auto job=f.owner->job();
        check(job && job->num_partitions==(empty?0:1) && f.state->registrations==1 &&
            job->final_stage->id==f.compilation->result_stage,
            "same native Result identity uses only the installed partition domain and original action callbacks");
        auto after_result=proposal;after_result.base=snapshot;
        after_result.decision.snapshot=make_plan_snapshot(plan,snapshot->query(),snapshot);
        auto late=state.prepare_source_revision(after_result,lookup,[](const auto &) { return true; });
        check(bool(late),"Result boundary fixture requires an otherwise current graph proof");
        rejects([&] { (void)f.owner->prepare_plan(late->proof(),compilation); });
    }
}
}
int main(int argc,char **argv) {
    try {
        if(argc==2 && std::string(argv[1])=="--exchange-preparation") {
            exchange_preparation_handoff();std::cout<<"native Exchange preparation contracts passed\n";return 0;
        }
        if(argc!=1)throw std::invalid_argument("unknown native Job test selection");
        source_graph_installation(); zero_result_job(); success_and_selection(); exchange_preparation_handoff(); table_action_handoff(); listener_and_terminal_cleanup(); result_action_terminal_handoff(); managed_result_action_handoff(); std::cout << "native source Job handoff contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
