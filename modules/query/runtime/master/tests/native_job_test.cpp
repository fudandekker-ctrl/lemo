#include "../src/query/adaptive_installation.hpp"
#include "../src/query/task_result_port.hpp"
#include <tuple>
#include "allocation_fault.hpp"
#include "gtest_runner.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/selected_output_fixture.hpp"
#include "../../../rdd/tests/context_fixture.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/query/detail/native_metric_targets.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/cluster/registry.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include <atomic>
#include <future>
#include <optional>
#include <unordered_set>
#include <thread>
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
    std::exception_ptr throw_on_success, throw_on_failure, failure;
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
        check(index >= 0 && job->finished.at(index) && job->num_finished == index + 1,
            "source outputId and count advance before callback");
        const bool last = job->num_finished == job->num_partitions;
        check(bool(result->active_job()) == !last, "source cleanup precedes final success callback only");
        if (last) {
            check(result->job_ids.empty(), "final source membership removed before last listener");
            for (const auto &parent : result->parents) check(parent->job_ids.empty(), "source parent membership removed before last listener");
        }
        if (value.type() == typeid(NativeTablePartitionReceipt)) {
            const auto &receipt = std::any_cast<const NativeTablePartitionReceipt &>(value);
            check(receipt.selected && receipt.selected->table_output && receipt.output_id == uint32_t(index),
                "table handoff must identify an accepted selected partition");
            state_->table_receipts.push_back(receipt);
        } else {
            const auto &receipt = std::any_cast<const NativeResultPartitionReceipt &>(value);
            check(receipt.output_id == uint32_t(index), "result receipt must match source outputId");
            state_->receipts.push_back(receipt);
        }
        if (state_->throw_on_success && index == state_->throw_index) std::rethrow_exception(state_->throw_on_success);
    }
    void job_failed(std::exception_ptr error) override {
        check(bool(error), "failure listener retains exact exception");
        if (state_->receipts.empty() && state_->table_receipts.empty()) {
            const auto job = state_->job.lock();
            check(job && job->final_stage->job_ids.empty() &&
                !std::dynamic_pointer_cast<s::ResultStage>(job->final_stage)->active_job(),
                "terminal cleanup precedes failure listener");
            for (const auto &parent : job->final_stage->parents) check(parent->job_ids.empty(), "terminal parent membership removed before failure listener");
        }
        state_->failure = error;
        ++state_->failures;
        if (state_->throw_on_failure) std::rethrow_exception(state_->throw_on_failure);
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
            bool table_write = false, decltype(NativeJobCompilation::make_metrics_completion) metrics_factory = {},
            bool reverse_result_ids = false, bool sparse_maps = false) {
        plan = test::native_shuffle_tasks({"a", "b"}, 2);
        for (auto &stage : plan.stages) for (auto &task : stage.tasks) {
            task.partition_id = task.id;
            task.id = task.id ? 5 : 2;
            for (auto &input : task.inputs) if (input.producer) input.producer->task_id = input.producer->task_id ? 5 : 2;
        }
        if (sparse_maps) {
            auto &maps = plan.stages.front().tasks;
            maps.at(0).id = 19;
            maps.at(1).id = 7;
            for (auto &task : plan.stages.back().tasks) {
                for (auto &input : task.inputs)
                    input.producer->task_id = input.producer->task_id == 2 ? 19 : 7;
            }
        }
        if (reverse_result_ids) {
            auto &tasks = plan.stages.back().tasks;
            std::swap(tasks.at(0).id, tasks.at(1).id);
        }
        if(zero_result) {plan.stages.erase(plan.stages.begin());plan.stages.front().tasks.clear();}
        if (table_write) plan.stages.back().table_output = TableOutput{plan.result_port,
            logical_scalar_schema(stage_output_schema(plan.stages.back(), plan.result_port))};
        snapshot = make_plan_snapshot(plan, "native-job");
        outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), directory.path);
        auto context = std::make_shared<Context>();
        auto actual = std::make_shared<Input>(context,zero_result?0:6);
        auto provenance = std::make_shared<const s::NativeStageProvenance>(s::NativeStageProvenance{
            s::RddOrigin{actual->id(), {storage::RDDInfo::from_rdd(*actual)}}, actual->creation_site(), 1,
            actual->output_deterministic_level(), [context] {
                auto metrics = std::make_shared<executor::TaskMetrics>();
                metrics->register_with_context(*context); return metrics;
            }});
        compilation = std::make_shared<NativeJobCompilation>();
        compilation->make_metrics_completion = std::move(metrics_factory);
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
    std::function<bool()> prepare_metrics(const NativeJobExecution &execution, uint32_t stage) const {
        TaskSpec spec;
        spec.identity = {snapshot->query(), stage, 2, 0};
        ResultManifest receipt;
        receipt.identity = spec.identity;
        receipt.metrics.emplace_back();
        return execution.prepare_task_metrics(spec, receipt);
    }
    static SelectedStageOutput selection(const TaskIdentity &id, uint32_t buckets, bool table = false) {
        ResultManifest manifest;
        manifest.identity = id;
        manifest.table_output = table;
        for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
            auto &file = manifest.outputs.emplace_back();
            file.partition = bucket;
            file.path = "/metadata/s" + std::to_string(id.stage_id) + "t" + std::to_string(id.task_id) +
                "a" + std::to_string(id.attempt_id) + "b" + std::to_string(bucket);
            file.bytes = 32;
        }
        return test::selected_output(manifest);
    }
    void select(uint32_t stage, uint32_t task, uint32_t attempt = 0) {
        outputs->register_selected(selection({snapshot->query(), stage, task, attempt}, stage ? 1U : 2U,
            stage == plan.result_stage && bool(plan.stages.back().table_output)));
    }
    std::shared_ptr<const s::ActiveJob> begin() {
        owner->before_begin(snapshot, 0, 1, {2, 5});
        select(0, 2); select(0, 5); outputs->commit(0, 1); owner->stage_completed(0, 1);
        owner->before_begin(snapshot, 1, 1, {2, 5});
        const auto job = owner->job();
        check(job && state->registrations == 1 && state->job.lock() == job, "one actual source Job registered");
        check(job->num_partitions == 2 && job->finished == std::vector<bool>({false, false}), "source Job owns dense output domain");
        const auto &parts = job->final_stage->native_input()->domain()->partitions();
        const auto &tasks = plan.stages.back().tasks;
        check(parts.at(0).task_id == tasks.at(0).id && parts.at(1).task_id == tasks.at(1).id,
            "sparse Task identity retained independently of outputId");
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
        const PreparedExchangeOutputs receipt{f.snapshot, {selected}};
        rejects([&] { f.owner->exchanges_prepared({f.snapshot, {}}); });
        rejects([&] { f.owner->exchanges_prepared({f.snapshot, {nullptr}}); });
        rejects([&] { f.owner->exchanges_prepared({make_plan_snapshot(f.plan, f.snapshot->query()), {selected}}); });
        f.owner->exchanges_prepared(receipt);
        check(selected && f.outputs->materialization_snapshot(0) == selected && !f.owner->job() &&
            !f.outputs->ready(1) && f.state->registrations == 0 && f.state->receipts.empty(),
            "Exchange preparation preserves the original selection without submitting or publishing Result");
        rejects([&] { f.owner->exchanges_prepared(receipt); });
    }
    {
        Fixture f(false);
        prepare(f, {0});
        f.owner->before_begin(f.snapshot, 0, 1, {2, 5});
        f.select(0, 2); f.select(0, 5); f.outputs->commit(0, 1);
        f.owner->stage_completed(0, 1);
        const PreparedExchangeOutputs stale{f.snapshot, {f.outputs->materialization_snapshot(0)}};
        check(f.outputs->invalidate({f.snapshot->query(), 0, 2, 0}), "fixture invalidates a selected prefix output");
        rejects([&] { f.owner->exchanges_prepared(stale); });
        f.owner->before_begin(f.snapshot, 0, 2, {2});
        f.select(0, 2, 1);
        rejects([&] { f.owner->exchanges_prepared(stale); });
        f.outputs->commit(0, 2);
        f.owner->stage_completed(0, 2);
        rejects([&] { f.owner->exchanges_prepared(stale); });
        f.owner->close(std::make_exception_ptr(std::runtime_error("cancel prefix")));
        check(!f.outputs->ready(1) && !f.owner->job(), "failed prefix cannot publish a result");
    }
    for (const auto &targets : std::vector<std::vector<uint32_t>>{{}, {1}, {0, 0}, {99}}) {
        Fixture f(false);
        rejects([&] { prepare(f, targets); });
    }
}
TEST(NativeJob, ExchangePreparationChecksEveryTargetBeforeNotification) {
    Fixture f(false);
    f.owner->close({});
    const auto plan = test::native_join_tasks({"left"}, {"right"}, 2);
    const auto snapshot = make_plan_snapshot(plan, "prefix");
    std::filesystem::create_directory(f.directory.path / "prefix");
    auto outputs = std::make_shared<StageOutputTracker>(snapshot, "prefix", snapshot->sha256(), f.directory.path / "prefix");
    auto compilation = std::make_shared<NativeJobCompilation>();
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, compilation->definition, reuse);
    const auto provenance = f.compilation->stages.front().provenance;
    compilation->stages = {{10, 0, 0, 1, 79, provenance, {}}, {11, 1, 0, 2, 80, provenance, {}},
        {12, 2, 0, {}, {}, provenance, {10, 11}}};
    compilation->result_stage = 12;
    compilation->action = NativeJobCompilation::Action::ExchangePreparation;
    compilation->preparation_stages = {1, 0};
    AsyncLogFile history(f.directory.path / "prefix" / "history.log", 16384);
    NativeJobExecution job(compilation, snapshot, outputs, history);
    for (uint32_t stage : {0u, 1u}) {
        job.before_begin(snapshot, stage, 1, {0});
        outputs->register_selected(Fixture::selection({"prefix", stage, 0, 0}, 2));
        outputs->commit(stage, 1);
        job.stage_completed(stage, 1);
    }
    const auto left = outputs->materialization_snapshot(0);
    const auto right = outputs->materialization_snapshot(1);
    EXPECT_THROW(job.exchanges_prepared({snapshot, {left, left}}), std::invalid_argument);
    EXPECT_THROW(job.exchanges_prepared({snapshot, {right, left}}), std::invalid_argument);
    EXPECT_THROW(job.exchanges_prepared({snapshot, {left, std::make_shared<Materialization>(*right)}}), std::invalid_argument);
    // The preparation listener records one event per notified source Job.
    const std::string event = "native_exchange_prepared";
    EXPECT_EQ(history.tail(16384).find(event), std::string::npos);
    EXPECT_NO_THROW(job.exchanges_prepared({snapshot, {left, right}}));
    job.close({});
    drain_logging();
    const auto log = history.tail(16384);
    const auto first = log.find(event);
    ASSERT_NE(first, std::string::npos);
    const auto second = log.find(event, first + event.size());
    ASSERT_NE(second, std::string::npos);
    EXPECT_EQ(log.find(event, second + event.size()), std::string::npos);
}
void table_action_handoff() {
    NativeTablePartitionReceipt retained;
    {
        // A write needs a terminal writer even when it produces no rows.
        rejects([] { Fixture invalid(false, {}, true, true); });
        Fixture f(false, {}, false, true);
        const auto job = f.begin();
        f.complete();
        check(!f.outputs->materialization_snapshot(1), "table completion created an Exchange materialization");
        rejects([&] { f.owner->prepare_result(f.snapshot, {}); });
        f.owner->prepare_table_result(f.snapshot);
        check(!job->num_finished && f.state->table_receipts.empty(),"table selection completed Job before handoff");
        f.owner->table_handed_off();f.owner->table_handed_off();
        check(job->num_finished==job->num_partitions && !f.owner->action_failure() &&
            f.state->receipts.empty() && f.state->table_receipts.size()==2,
            "table handoff duplicated or manufactured a query-result publication");
        check(f.state->table_receipts[0].selected->identity.task_id==2 &&
            f.state->table_receipts[1].selected->identity.task_id==5 &&
            f.state->table_receipts[0].definition==f.snapshot && f.state->table_receipts[0].stage_round==1,
            "table handoff lost exact selected Attempts or source round");
        retained = f.state->table_receipts.front();
        f.owner->close({});
        check(f.state->failures==0 && f.state->observer_created==0,"table action acquired a result observer or failed after handoff");
    }
    // The consumer can retain a receipt beyond Job close and OutputTracker release.
    check(retained.selected && retained.selected->identity == TaskIdentity{"native-job", 1, 2, 0} &&
        retained.selected->outputs.size() == 1 && retained.selected->outputs[0].path == "/metadata/s1t2a0b0",
        "table receipt lost its selected manifest after tracker release");
    {
        Fixture f(false,{},false,true);f.begin();f.complete();
        auto error=std::make_exception_ptr(Cancelled());f.owner->close(error);
        check(f.state->failures==1 && f.state->failure==error && f.state->table_receipts.empty(),
            "cancel before table handoff emitted success or lost original error");
    }
    {
        Fixture f(false,{},false,true);auto job=f.begin();
        rejects([&] { f.owner->prepare_table_result(f.snapshot); });
        f.complete();
        check(f.outputs->invalidate({f.snapshot->query(), 1, 2, 0}), "fixture invalidates selected table output");
        rejects([&] { f.owner->prepare_table_result(f.snapshot); });
        f.owner->before_begin(f.snapshot,1,2,{2});
        f.select(1,2,1);f.outputs->commit(1,2);f.owner->stage_completed(1,2);
        f.owner->prepare_table_result(f.snapshot);
        auto error=std::make_exception_ptr(std::runtime_error("table listener"));
        f.state->throw_on_success=error;f.owner->table_handed_off();f.owner->close({});
        check(job->num_finished==2 && f.state->table_receipts.size()==2 && f.owner->action_failure()==error &&
            f.state->table_receipts[0].selected->identity.attempt_id==1 &&
            f.state->table_receipts[0].stage_round==2,
            "listener error interrupted complete table handoff cleanup");
    }
    {
        Fixture f(false,{},false,true);f.begin();f.complete();
        f.owner->prepare_table_result(f.snapshot);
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
        const auto metadata = std::get<s::RddOrigin>(result->native_input()->provenance().origin).rdd_infos.front();
        check(parent->is_available(), "native availability delegates original selected map outputs");
        const auto error = std::make_exception_ptr(std::runtime_error(reason));
        f.outputs->retire(); // Real original Shuffle scope fences dynamic readers.
        f.owner->close(error);
        check(!result->active_job() && result->job_ids.empty() && parent->job_ids.empty() && f.state->failure == error && f.state->failures == 1,
            "approved terminal close removes source backlinks and memberships before failure handoff");
        check(job->final_stage == result && result->parents.at(0) == parent && std::get<s::RddOrigin>(result->native_input()->provenance().origin).rdd_infos.front() == metadata &&
            result->native_input()->num_partitions() == 2 && parent->shuffle_id() == 79 && job->num_finished == 0,
            "retained external source objects keep actual parents, frozen provenance and readable static domain");
        rejects([&] { parent->num_available_outputs(); });
        rejects([&] { parent->find_missing_partitions(); });
        f.owner->close(error);
        check(f.state->failures == 1, "terminal source cleanup is idempotent");
    }
}
// Real installation owners with a test-only Backend barrier. This exercises
// the Coordinator's installation order through the production DAG boundary,
// without adding a fault switch to Coordinator or running a payload engine.
class InstallationGate {
public:
    void enter() {
        entered_.set_value();
        if (released_.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
            throw std::runtime_error("installation barrier release deadline");
    }
    void await() {
        check(entered_.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready,
            "installation barrier was not reached");
    }
    void open() { if (!open_.exchange(true)) release_.set_value(); }
private:
    std::atomic<bool> open_{false};
    std::promise<void> entered_, release_;
    std::shared_future<void> released_ = release_.get_future().share();
};
struct OpenInstallationGate {
    std::shared_ptr<InstallationGate> gate;
    ~OpenInstallationGate() { gate->open(); }
};
class InstallationBackend final : public test::SchedulerBackendFixture {
public:
    InstallationBackend(SchedulingWorker worker, std::shared_ptr<InstallationGate> gate, bool reading)
        : gate_(std::move(gate)), reading_(reading) {
        SchedulingNode node{worker.endpoint, worker.incarnation, true, worker.slots, worker.registration};
        node.task_protocol = worker.task_protocol; node.worker_id = worker.worker_id;
        node.remote_protocol = worker.remote_protocol;
        nodes_.push_back(std::move(node));
    }
    void initialize() override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes_; }
    void submit(size_t, const RemoteTask &) override {
        ++sent;
        // SchedulerBackendFixture holds the actual dispatch permit here.
        if (!reading_) gate_->enter();
    }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        return {"succeeded", 1, {}, ResultManifest{id,
            {{0, std::filesystem::path("/objects") / (remote_task_key(id)+"-port-0-part-0"), 1, 100}}}, {}};
    }
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { ++closes; return closed; }
    void cancel_submission_waiters(const std::set<uint32_t> & = {}) override { ++stops; }
    std::atomic<unsigned> sent{0}, closes{0}, stops{0};
    bool closed = false;
private:
    std::vector<SchedulingNode> nodes_;
    std::shared_ptr<InstallationGate> gate_;
    bool reading_;
};
enum class InstallationFailurePoint { Outputs, NativeJob, Dag, CurrentPlan };
void source_graph_installation_inflight(InstallationFailurePoint point, bool reading, bool cancelled) {
    const bool after_job = point != InstallationFailurePoint::Outputs;
    {
        Fixture f;
        f.select(0, 2); f.select(0, 5); f.outputs->commit(0, 1);
        WorkerInventory inventory;
        inventory.worker_id = "installation-worker"; inventory.duckdb_version = "v2.0.0";
        inventory.hash_semantics = "duckdb_hash_2_0_0"; inventory.slots = 3;
        ClusterRegistry registry(60000, 50, [inventory](const auto &, const auto &) { return inventory; });
        registry.register_worker(inventory.worker_id, "installation-incarnation", {"127.0.0.1", 1});
        const auto worker = registry.members().front().worker;
        auto gate = std::make_shared<InstallationGate>();
        auto backend = std::make_unique<InstallationBackend>(worker, gate, reading);
        auto *remote = backend.get();
        std::atomic<unsigned> selected{0};
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [] {};
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.submit_fenced = [](const auto &send) { send(); };
        callbacks.event = [](const auto &) {};
        callbacks.read_result = [gate, reading](const auto &, const auto &, const auto &) {
            if (reading) gate->enter();
            return std::vector<std::string>{std::string(64, 'a')};
        };
        callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
            return PreparedTaskResult{[&] { ++selected; }};
        };
        TaskSchedulerImpl host;
        const auto scheduling = registry.scheduling();
        auto query = host.create_query(f.snapshot->query(), {}, scheduling,
            test::with_dispatch(callbacks), std::move(backend));
        query->initialize();
        OpenInstallationGate release{gate};
        DAGScheduler dag(f.snapshot, *f.outputs);
        DAGScheduler::Callbacks hooks;
        hooks.make_task = [](const PlanStage &, const PlanTask &) -> RemoteTask {
            throw std::runtime_error("installation failure reached suffix task creation");
        };
        hooks.before_begin = [&](const auto &stage, auto round, const auto &missing) {
            f.owner->before_begin(f.snapshot, stage.id, round, missing);
        };
        hooks.committed = [&](auto stage, auto round) { f.owner->stage_completed(stage, round); };
        // Complete the retained producer via a real empty TaskSet event before
        // attempting its unstarted consumer revision.
        dag.submit_ready(*query, hooks);
        const auto events = query->wait_events(std::chrono::steady_clock::now()+std::chrono::seconds(3));
        check(events.size() == 1 && events.front().kind == TaskSetEventKind::Completed,
            "retained producer did not reach the real DAG completion boundary");
        dag.handle_events(*query, hooks, events, {}); query->acknowledge_events();
        const auto materialization = f.outputs->materialization_snapshot(0);
        const auto *prefix = f.outputs->find(0, 2);
        auto plan = f.plan;
        auto &target = plan.stages.back().tasks.front();
        for (const auto &input : plan.stages.back().tasks.back().inputs) {
            target.input_ports.front().inputs.push_back(uint32_t(target.inputs.size()));
            target.inputs.push_back(input);
        }
        plan.stages.back().tasks.resize(1);
        auto snapshot = make_plan_snapshot(plan, f.snapshot->query(), f.snapshot);
        auto compilation = std::make_shared<NativeJobCompilation>(*f.compilation);
        PlanValidationReuse reuse; validate_plan_reusing(plan, f.compilation->definition, compilation->definition, reuse);
        AdaptiveResultPlan decision;
        decision.snapshot = snapshot; decision.consumer_stage = 1; decision.revised_stages = {1};
        decision.query_id = f.snapshot->query(); decision.original_plan_sha256 = f.snapshot->sha256();
        decision.producer_stage = 0; decision.producer_generation = materialization->generation;
        decision.selected = materialization->statistics.selected; decision.rule = AdaptiveRule::SourceReplan;
        SourceAdaptiveRevision proposal{f.snapshot, std::move(decision), {1}, {materialization}};
        AdaptivePlanState state(f.snapshot);
        const auto lookup = [&](uint32_t stage) { return f.outputs->materialization_snapshot(stage); };
        auto candidate = state.prepare_source_revision(proposal, lookup, [](const auto &) { return true; });
        check(bool(candidate), "in-flight installation requires an admitted source revision");
        auto token = f.owner->prepare_plan(candidate->proof(), compilation);
        RemoteTask sibling;
        sibling.spec.identity = {f.snapshot->query(), 90, 0, 0};
        sibling.spec.native_fragment = test::native_dependency_fragment(1);
        sibling.spec.input_ports = {{sibling.spec.native_fragment->sources.front().port, {0}}};
        sibling.spec.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        sibling.spec.output_directory = "/output";
        sibling.spec.inputs = {{{}, 0, {}, true}}; sibling.files = {{}};
        query->submit_tasks({90, 1}, {sibling}); gate->await();
        const auto reserved = registry.members().front().reserved;
        check(remote->sent == 1 && (reading || reserved == 1),
            "fixture did not hold the intended in-flight work and reservation");
        const auto original = cancelled ? std::make_exception_ptr(Cancelled()) :
            std::make_exception_ptr(std::runtime_error("failure after actual graph installation step"));
        auto current_plan = f.snapshot;
        hooks.prepare = [&](uint32_t stage) {
            check(stage == 1, "installation did not target the ready unstarted consumer");
            state.commit_revision(std::move(*candidate), [&](const auto &installation) {
                detail::install_adaptive_objects([&] {
                    f.outputs->replace_unstarted_graph(installation.proof(), {1});
                    if (point == InstallationFailurePoint::Outputs) std::rethrow_exception(original);
                }, [&] {
                    f.owner->install_plan(std::move(token));
                    if (point == InstallationFailurePoint::NativeJob) std::rethrow_exception(original);
                }, [&](const auto &install_outputs) {
                    dag.replace_unstarted_graph(installation.proof(), {1}, install_outputs);
                    if (point == InstallationFailurePoint::Dag) std::rethrow_exception(original);
                }, [&] {
                    current_plan = snapshot;
                    // Model a later caller failure before AQE publishes its receipt.
                    std::rethrow_exception(original);
                });
            }, lookup);
        };
        try { dag.submit_ready(*query, hooks); check(false, "partial installation returned success"); }
        catch (...) { check(std::current_exception() == original, "partial installation replaced its original error"); }
        check(state.validated_plan().snapshot() == f.snapshot && f.outputs->missing(1).size() == 1 &&
            f.outputs->find(0, 2) == prefix && lookup(0) == materialization,
            "failed installation published a receipt, reverted its output step or changed selected prefix facts");
        check(current_plan == (point == InstallationFailurePoint::CurrentPlan ? snapshot : f.snapshot),
            "installation crossed the current-plan adoption boundary out of order");
        auto retry = state.prepare_source_revision(proposal, lookup, [](const auto &) { return true; });
        check(bool(retry), "failed installation advanced adaptive state");
        bool installed = false;
        rejects([&] { dag.replace_unstarted_graph(retry->proof(), {1}, [&] { installed = true; }); });
        check(!installed, "failed DAG resumed graph installation");
        if (after_job) rejects([&] { (void)f.owner->prepare_plan(retry->proof(), compilation); });
        else (void)f.owner->prepare_plan(retry->proof(), compilation);
        auto refused = sibling; refused.spec.identity.stage_id = 91;
        rejects([&] { query->submit_tasks({91, 1}, {refused}); });
        std::promise<void> detaching;
        auto detached = std::async(std::launch::async, [&] { detaching.set_value(); query->detach(); });
        OpenInstallationGate release_detach{gate}; // Opens before the future unwinds on assertion failure.
        detaching.get_future().wait();
        const auto detach_deadline = std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while (remote->stops < 2) {
            check(std::chrono::steady_clock::now() < detach_deadline, "detach did not reach its backend stop boundary");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        check(detached.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout,
            "local drain completed while a send/result callback still used the query");
        gate->open(); detached.get();
        check(remote->sent == 1 && selected == 0, "failed installation dispatched or selected late work");
        check(query->attempts().size() == 1 && query->attempts().front().state ==
            (cancelled ? "cancelled" : "abandoned"), "installation failure lost its cancellation classification");
        f.owner->close(original);
        const auto finish = [&](const auto &node, bool closed, std::exception_ptr error) {
            check(!error, "fixture close unexpectedly threw");
            scheduling.finish_query(node, f.snapshot->query(), closed);
        };
        const auto cleanup_workers = query->cleanup_workers();
        check(cleanup_workers.size() == 1, "in-flight work lost its historical cleanup owner");
        query->close_queries(cleanup_workers, finish);
        check(remote->closes == 1 && registry.members().front().reserved == reserved,
            "unconfirmed remote close released the original Registry reservation");
        remote->closed = true;
        query->close_queries(cleanup_workers, finish);
        check(remote->closes == 2 && registry.members().front().reserved == 0, "confirmed close failed to release the original reservation");
    }
}
void partitioned_saved_plan_contract(bool counted, bool stored = false) {
    auto plan = counted ? test::native_join_tasks({"a", "b"}, {"c"}) :
        test::native_shuffle_tasks({"a", "b"}, 2);
    auto &stage = plan.stages.back();
    const auto storage_schema = stage_output_schema(stage, plan.result_port);
    stage.table_output = TableOutput{plan.result_port, logical_scalar_schema(storage_schema),
        "/warehouse/table/data/partition-plan"};
    auto &output = *stage.table_output;
    const auto &first = output.schema.at(0);
    const auto &second = output.schema.at(1);
    output.partition_spec = IcebergWritePartitionSpec{7, first.id, 1000, first.name, "identity"};
    output.partition_spec->additional_fields.push_back({second.id, 1001, second.name, "identity"});

    if (counted) {
        const auto &third = output.schema.at(2);
        output.partition_spec->additional_fields.push_back({third.id, 1002, third.name, "identity"});
    }

    if (stored) output.storage_schema = storage_schema;
    const auto wire = encode_plan(plan, "partition-plan");
    const auto restored = make_plan_snapshot(decode_plan(wire, "partition-plan"), "partition-plan");
    const auto &saved_stage = restored->plan().stages.back();
    const auto &task = saved_stage.tasks.front();
    const auto bound = restored->task_base(saved_stage.id, task.native_variant)->bind(
        task, {"partition-plan", saved_stage.id, task.id, 0}, "/partition-plan");
    check(bound.table_output && bound.table_output->partition_spec == output.partition_spec &&
            bound.table_output->storage_schema == output.storage_schema &&
            required_task_protocol(bound) == lemo::current_task_protocol &&
            !task_protocol_compatible(bound, lemo::current_task_protocol + 1),
        "saved plan lost the additional partition field before Task binding");
    auto pending = restored->task_base(saved_stage.id, task.native_variant)->bind_without_inputs(
        task, {"partition-plan", saved_stage.id, task.id, 0}, "/partition-plan");
    check(pending.inputs.empty(), "table dispatch preparation constructed placeholder inputs");
    pending.inputs = bound.inputs;
    check(encode_task_spec(pending) == encode_task_spec(bound),
        "table dispatch preparation changed its complete partition/write contract");
    const auto task_wire = encode_task_spec(bound);
    check(encode_task_spec(decode_task_spec(task_wire)) == task_wire,
        "multi-field saved plan changed during Task transport");
}

void source_graph_installation() {
    for (const bool empty : {false,true}) {
        auto gate = std::make_shared<InstallationGate>();
        unsigned factories = 0;
        // Keep a prefix preparation in flight while installing the suffix.
        // The adapter models one ledger per factory, without executing payloads.
        Fixture f(true, {}, false, false, [&] {
            ++factories;
            return [gate, map_committed = std::make_shared<bool>(false)](
                    const TaskSpec &task, const ResultManifest &, bool result_task) {
                const auto stage = task.identity.stage_id;
                if (stage == 0) gate->enter();
                return [stage, result_task, map_committed] {
                    if (stage == 1) return result_task && *map_committed;
                    *map_committed = true;
                    return !result_task;
                };
            };
        });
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
        auto prefix = std::async(std::launch::async, [&] { return f.prepare_metrics(*f.owner, 0); });
        OpenInstallationGate release{gate};
        gate->await();
        state.commit_revision(std::move(*prepared),[&](const auto &installation) {
            f.outputs->replace_unstarted_graph(installation.proof(),installation.revision().revised_stages);
            f.owner->install_plan(std::move(token));
        },lookup);
        rejects([&] { f.owner->install_plan(std::move(stale)); });
        gate->open();
        check(prefix.get()(), "in-flight map lost its original completion adapter");
        if (!empty) check(f.prepare_metrics(*f.owner, 1)(), "installed result lost the prefix completion history or role");
        check(factories == 1, "graph preparation or installation recreated the completion ledger");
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

TEST(NativeJob, PartitionedSavedPlan) {
    partitioned_saved_plan_contract(false);
    partitioned_saved_plan_contract(false,true);
}

TEST(NativeJob, PartitionedSavedPlanRecovery) {
    partitioned_saved_plan_contract(true);
    partitioned_saved_plan_contract(true,true);
}

TEST(NativeJob, AdaptiveAdmissionLooksUpEachVariantOnceAndChecksEveryTask) {
    auto plan = test::native_shuffle_tasks({"a", "b", "c", "d"}, 2);
    auto &stage = plan.stages.front();
    ASSERT_EQ(stage.tasks.size(), 4u);
    stage.native_variants.push_back(*stage.native_fragment);
    stage.tasks[1].native_variant = stage.tasks[3].native_variant = 1;
    const auto snapshot = make_plan_snapshot(std::move(plan), "variant-admission");
    const auto &candidate = snapshot->plan().stages.front();
    // A rejected candidate must not leave a partially admitted variant set for the next turn.
    const auto accept_all = static_cast<uint32_t>(candidate.tasks.size());
    for (const auto reject : {1u, 3u, accept_all}) {
        SCOPED_TRACE(reject);
        std::vector<uint32_t> lookups, checked;
        const bool admitted = detail::admit_adaptive_stage(candidate, snapshot->query(),
            [&](uint32_t id, uint32_t variant) {
                lookups.push_back(variant);
                return snapshot->task_base(id, variant);
            }, [&](const TaskSpec &spec) {
                const auto id = spec.identity.task_id;
                checked.push_back(id);
                EXPECT_EQ(spec.computation_base, snapshot->task_base(candidate.id, id % 2)->computation());
                return id != reject;
            });
        EXPECT_EQ(admitted, reject == accept_all);
        EXPECT_EQ(lookups, (std::vector<uint32_t>{0, 1}));
        if (reject == 1) {
            EXPECT_EQ(checked, (std::vector<uint32_t>{0, 1}));
        } else {
            EXPECT_EQ(checked, (std::vector<uint32_t>{0, 1, 2, 3}));
        }
    }
}

TEST(NativeJob, RegistrationRollsBackPartialMembershipAndPreservesSharedAncestors) {
    // Sweep allocations after listener construction through registration. Each
    // failure gets a fresh graph so container capacity never masks a boundary.
    for (int budget = 0; budget < 128; ++budget) {
        SCOPED_TRACE(budget);
        std::optional<allocation_fault::Scope> fault;
        Fixture f(false);
        f.owner->close({});
        auto &sources = f.compilation->stages;
        auto branch = sources.front();
        branch.id = 12;
        branch.shuffle_id = 80;
        branch.parents = {10};
        sources.back().parents.push_back(branch.id);
        sources.push_back(branch);
        bool inject = true;
        f.compilation->make_listener = [&, make = f.compilation->make_listener] {
            auto listener = make();
            if (inject) fault.emplace(budget);
            return listener;
        };
        f.compilation->registered = [&, registered = f.compilation->registered](const auto &job) {
            fault.reset();
            registered(job);
        };
        f.owner = std::make_unique<NativeJobExecution>(f.compilation, f.snapshot, f.outputs, AsyncLogFile{});
        f.owner->before_begin(f.snapshot, 0, 1, {2, 5});
        f.select(0, 2);
        f.select(0, 5);
        f.outputs->commit(0, 1);
        f.owner->stage_completed(0, 1);
        bool failed = false;
        try {
            f.owner->before_begin(f.snapshot, 1, 1, {2, 5});
        } catch (const std::bad_alloc &) {
            fault.reset();
            failed = true;
            ASSERT_FALSE(f.owner->job());
            ASSERT_EQ(f.state->registrations, 0u);
            inject = false;
            f.owner->before_begin(f.snapshot, 1, 2, {2, 5});
        }
        ASSERT_FALSE(fault);
        const auto job = f.owner->job();
        ASSERT_TRUE(job);
        ASSERT_EQ(f.state->registrations, 1u);
        const auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage);
        ASSERT_TRUE(result);
        EXPECT_EQ(result->active_job(), job);
        ASSERT_EQ(result->parents.size(), 2u);
        const auto &ancestor = result->parents.front();
        const auto &other = result->parents.back();
        ASSERT_EQ(other->parents.size(), 1u);
        ASSERT_EQ(other->parents.front(), ancestor);
        EXPECT_EQ(result->job_ids.count(job->job_id), 1u);
        EXPECT_EQ(ancestor->job_ids.count(job->job_id), 1u);
        EXPECT_EQ(other->job_ids.count(job->job_id), 1u);
        // Stand in for a second Job retaining only the common ancestor.
        ancestor->job_ids.insert(73);
        f.owner->close({});
        EXPECT_FALSE(result->active_job());
        EXPECT_TRUE(result->job_ids.empty());
        EXPECT_TRUE(other->job_ids.empty());
        EXPECT_EQ(ancestor->job_ids, std::unordered_set<int32_t>{73});
        if (!failed) {
            EXPECT_GT(budget, 0);
            return;
        }
    }
    FAIL() << "registration never completed within the allocation sweep";
}

TEST(NativeJob, MissingTaskValidationPreservesUnorderedSubsetsAndRejectsForeignOrRepeatedIds) {
    Fixture f(false);
    for (const auto &ids : std::vector<std::vector<uint32_t>>{{2, 2}, {2, 7}, {5, 2, 5}}) {
        SCOPED_TRACE(::testing::PrintToString(ids));
        try {
            f.owner->before_begin(f.snapshot, 0, 1, ids);
            FAIL() << "accepted invalid missing Task IDs";
        } catch (const std::invalid_argument &error) {
            // The Stage's later compute-count guard must not mask duplicate IDs.
            EXPECT_STREQ(error.what(), "native Stage missing subset outside current Task domain");
        }
    }
    EXPECT_NO_THROW(f.owner->before_begin(f.snapshot, 0, 1, {5, 2}));
    EXPECT_NO_THROW(f.owner->before_begin(f.snapshot, 0, 2, {5}));
    EXPECT_NO_THROW(f.owner->before_begin(f.snapshot, 0, 3, {}));
}

TEST(NativeJob, SparseMapRepairUsesPlanPositionAndRejectsLateLossAfterReselection) {
    Fixture f(false, {}, false, false, {}, false, true);
    f.owner->before_begin(f.snapshot, 0, 1, {19, 7});
    f.select(0, 19);
    f.select(0, 7);
    f.outputs->commit(0, 1);
    f.owner->stage_completed(0, 1);
    EXPECT_EQ(f.state->registrations, 0u);
    f.owner->before_begin(f.snapshot, 1, 1, {2, 5});
    const auto job = f.owner->job();
    ASSERT_TRUE(job);
    const auto map = std::dynamic_pointer_cast<s::ShuffleMapStage>(job->final_stage->parents.at(0));
    ASSERT_TRUE(map);
    const TaskIdentity lost{f.snapshot->query(), 0, 7, 0};
    ASSERT_TRUE(f.outputs->invalidate(lost));
    EXPECT_EQ(map->find_missing_partitions(), (std::vector<int32_t>{1}));
    EXPECT_EQ(f.outputs->missing(0), (std::vector<uint32_t>{7}));
    f.owner->before_begin(f.snapshot, 0, 2, {7});
    f.select(0, 7, 1);
    f.outputs->commit(0, 2);
    f.owner->stage_completed(0, 2);
    EXPECT_FALSE(f.outputs->invalidate(lost));
    EXPECT_TRUE(map->is_available());
    EXPECT_EQ(f.outputs->find(0, 19)->local.identity.attempt_id, 0u);
    EXPECT_EQ(f.outputs->find(0, 7)->local.identity.attempt_id, 1u);
    EXPECT_EQ(f.state->registrations, 1u);
    EXPECT_TRUE(f.state->receipts.empty());
}

TEST(NativeJob, ShuffleAvailabilityTracksSparseSelectionsAcrossLossAndJobReuse) {
    Fixture f(false);
    const auto job = f.begin();
    const auto map = std::dynamic_pointer_cast<s::ShuffleMapStage>(job->final_stage->parents.at(0));
    ASSERT_TRUE(map);
    const auto expect = [&](int32_t available, const std::vector<int32_t> &missing) {
        EXPECT_EQ(map->num_available_outputs(), available);
        EXPECT_EQ(map->find_missing_partitions(), missing);
        EXPECT_EQ(map->is_available(), missing.empty());
    };
    expect(2, {});
    const TaskIdentity first{f.snapshot->query(), 0, 2, 0};
    const TaskIdentity second{f.snapshot->query(), 0, 5, 0};
    ASSERT_TRUE(f.outputs->invalidate(second));
    expect(1, {1});
    ASSERT_TRUE(f.outputs->invalidate(first));
    expect(0, {0, 1});
    f.select(0, 5, 1);
    expect(1, {0});
    f.select(0, 2, 1);
    ASSERT_FALSE(f.outputs->invalidate(first));
    ASSERT_FALSE(f.outputs->ready(0));
    expect(2, {});
    f.outputs->commit(0, 2);
    f.owner->close({});

    // A new result Job retains this exact Exchange with another snapshot.
    auto next = f.plan;
    ++next.stages.back().id;
    next.result_stage = next.stages.back().id;
    f.outputs->begin_job(make_plan_snapshot(next, f.snapshot->query()));
    ASSERT_FALSE(f.outputs->ready(0));
    expect(2, {});
    ASSERT_TRUE(f.outputs->invalidate({f.snapshot->query(), 0, 2, 1}));
    expect(1, {0});
    auto foreign = next.stages.front();
    foreign.tasks.front().id = 99;
    EXPECT_THROW(f.outputs->selected_count(foreign), std::runtime_error);
    f.outputs->retire();
    rejects([&] { map->num_available_outputs(); });
    rejects([&] { map->find_missing_partitions(); });
}

TEST(NativeJob, RevisedShuffleSelectionsSurviveAnInterveningJob) {
    Fixture f(false);
    auto revised = f.plan;
    revised.stages.front().tasks.back().id = 9;
    for (auto &task : revised.stages.back().tasks) for (auto &input : task.inputs)
        if (input.producer && input.producer->task_id == 5) input.producer->task_id = 9;
    f.outputs->replace_unstarted_tasks(revised, {0, 1});
    f.select(0, 2);
    f.select(0, 9);
    f.outputs->commit(0, 1);

    auto unrelated = f.plan;
    unrelated.stages.front().id = 10;
    unrelated.stages.back().id = unrelated.result_stage = 11;
    for (auto &task : unrelated.stages.back().tasks) for (auto &input : task.inputs)
        if (input.producer) input.producer->stage_id = 10;
    f.outputs->begin_job(make_plan_snapshot(unrelated, f.snapshot->query()));
    const auto &producer = revised.stages.front();
    EXPECT_EQ(f.outputs->selected_count(producer), 2u);
    EXPECT_THROW(f.outputs->selected_count(f.plan.stages.front()), std::runtime_error);
    ASSERT_TRUE(f.outputs->invalidate({f.snapshot->query(), 0, 9, 0}));
    EXPECT_EQ(f.outputs->selected_count(producer), 1u);
    f.outputs->begin_job(make_plan_snapshot(revised, f.snapshot->query()));
    EXPECT_EQ(f.outputs->missing(0), std::vector<uint32_t>{9});
}

TEST(NativeJob, SharedStagePreservesSourceOrderAndFencesTheWholeRound) {
    std::vector<int32_t> attempts;
    Fixture f(false);
    f.owner->close({});
    auto &sources = f.compilation->stages;
    // Interleave the result with two maps in reverse ID order.
    auto second = sources.front();
    second.id = 7;
    second.shuffle_id = 80;
    sources.back().parents.push_back(second.id);
    sources.push_back(second);
    for (auto &source : sources) {
        auto provenance = std::make_shared<s::NativeStageProvenance>(*source.provenance);
        provenance->make_registered_metrics = [&, id = source.id, make = provenance->make_registered_metrics] {
            attempts.push_back(id);
            return make();
        };
        source.provenance = std::move(provenance);
    }
    f.owner = std::make_unique<NativeJobExecution>(f.compilation, f.snapshot, f.outputs, AsyncLogFile{});
    const auto job = f.begin();
    EXPECT_EQ(attempts, (std::vector<int32_t>{10, 7, 11}));
    const auto &parents = job->final_stage->parents;
    ASSERT_EQ(parents.size(), 2u);
    const auto domain = parents.front()->native_input()->domain();
    EXPECT_EQ(domain, parents.back()->native_input()->domain());
    EXPECT_NE(domain, job->final_stage->native_input()->domain());
    const auto &parts = domain->partitions();
    ASSERT_EQ(parts.size(), 2u);
    EXPECT_EQ(parts[0].task_id, 2u);
    EXPECT_EQ(parts[0].original_partition, 0u);
    EXPECT_EQ(parts[1].task_id, 5u);
    EXPECT_EQ(parts[1].original_partition, 1u);
    const auto first_metrics = parents.front()->latest_info()->task_metrics;
    const auto second_metrics = parents.back()->latest_info()->task_metrics;
    EXPECT_NE(first_metrics, second_metrics);
    EXPECT_TRUE(parents.front()->latest_info()->completion_time);
    EXPECT_TRUE(parents.back()->latest_info()->completion_time);
    EXPECT_FALSE(job->final_stage->latest_info()->completion_time);

    // Simulate a late completion while only the second source advanced.
    f.owner->before_begin(f.snapshot, 0, 2, {2});
    parents.back()->observe_native_attempt(3, 1);
    EXPECT_THROW(f.owner->stage_completed(0, 2), std::invalid_argument);
    EXPECT_FALSE(parents.front()->latest_info()->completion_time);
    EXPECT_FALSE(parents.back()->latest_info()->completion_time);
    attempts.clear();
    f.owner->before_begin(f.snapshot, 0, 4, {2});
    f.owner->stage_completed(0, 4);
    EXPECT_EQ(attempts, (std::vector<int32_t>{10, 7}));
    EXPECT_EQ(domain, parents.front()->native_input()->domain());
    EXPECT_EQ(domain, parents.back()->native_input()->domain());
    EXPECT_NE(first_metrics, parents.front()->latest_info()->task_metrics);
    EXPECT_NE(second_metrics, parents.back()->latest_info()->task_metrics);
    EXPECT_NE(parents.front()->latest_info()->task_metrics, parents.back()->latest_info()->task_metrics);
    EXPECT_TRUE(parents.front()->latest_info()->completion_time);
    EXPECT_TRUE(parents.back()->latest_info()->completion_time);
    EXPECT_FALSE(job->final_stage->latest_info()->completion_time);
}

TEST(NativeJob, MetricRolesFollowSourceStages) {
    Fixture f(false);
    // Exercise routing before execution. The adapter records the role and
    // deliberately does no payload work for these synthetic receipts.
    std::vector<bool> roles;
    auto job = std::make_shared<NativeJobCompilation>(*f.compilation);
    job->make_metrics_completion = [&] {
        return [&](const TaskSpec &, const ResultManifest &, bool result_task) {
            roles.push_back(result_task);
            return [] { return true; };
        };
    };
    auto second = job->stages.front();
    second.id = 12;
    second.shuffle_id = 80;
    job->stages.push_back(second);
    {
        NativeJobExecution owner(job, f.snapshot, f.outputs, AsyncLogFile{});
        EXPECT_TRUE(f.prepare_metrics(owner, 0)());
        EXPECT_TRUE(f.prepare_metrics(owner, 1)());
        EXPECT_THROW(f.prepare_metrics(owner, 99), std::logic_error);
        owner.close({});
    }
    // One execution Stage may host multiple maps. A mix of map and
    // broadcast cannot give an incoming metric a unique completion rule.
    job->stages.back().broadcast = true;
    job->stages.back().shuffle_id.reset();
    {
        NativeJobExecution owner(job, f.snapshot, f.outputs, AsyncLogFile{});
        EXPECT_THROW(f.prepare_metrics(owner, 0), std::logic_error);
        owner.close({});
    }
    job->stages.erase(job->stages.begin());
    {
        NativeJobExecution owner(job, f.snapshot, f.outputs, AsyncLogFile{});
        EXPECT_TRUE(f.prepare_metrics(owner, 0)());
        owner.close({});
    }
    EXPECT_EQ(roles, (std::vector<bool>{false, true, true}));
}

TEST(NativeJob, ReplannedMetricTargetsLiveThroughPreparationOnly) {
    unsigned factories = 0, preparations = 0;
    std::weak_ptr<int> target;
    NativeJobCompilation::MetricsPreparation prepare;
    {
        NativeJobCompilation job, fresh;
        job.make_metrics_completion = [&] {
            ++factories;
            return [&](const TaskSpec &, const ResultManifest &, bool result_task) {
                ++preparations;
                return [result_task] { return result_task; };
            };
        };
        auto retained = std::make_shared<int>(1);
        target = retained;
        fresh.make_metrics_completion = [retained]() -> NativeJobCompilation::MetricsPreparation {
            (void)retained;
            throw std::logic_error("replanning created another metric ledger");
        };
        native_job_detail::retain_metric_targets(job, fresh);
        EXPECT_EQ(factories, 0u);
        prepare = job.make_metrics_completion();
    }
    EXPECT_FALSE(target.expired());
    EXPECT_TRUE(prepare(TaskSpec{}, ResultManifest{}, true)());
    EXPECT_FALSE(prepare(TaskSpec{}, ResultManifest{}, false)());
    EXPECT_EQ(factories, 1u);
    EXPECT_EQ(preparations, 2u);
    prepare = {};
    EXPECT_TRUE(target.expired());
}

TEST(NativeJob, SourceGraphInstallation) {
    source_graph_installation();
}

class NativeJobInstallationFailure : public ::testing::TestWithParam<
    std::tuple<InstallationFailurePoint, bool, bool>> {};

TEST_P(NativeJobInstallationFailure, FencesAndDrainsInflightWork) {
    const auto [point, reading, cancelled] = GetParam();
    source_graph_installation_inflight(point, reading, cancelled);
}

INSTANTIATE_TEST_SUITE_P(InstallationSteps, NativeJobInstallationFailure,
    ::testing::Combine(::testing::Values(InstallationFailurePoint::Outputs,
        InstallationFailurePoint::NativeJob, InstallationFailurePoint::Dag, InstallationFailurePoint::CurrentPlan),
        ::testing::Bool(), ::testing::Bool()),
    ([](const auto &info) {
        const auto [point, reading, cancelled] = info.param;
        const std::string step = point == InstallationFailurePoint::Outputs ? "AfterOutputs" :
            point == InstallationFailurePoint::NativeJob ? "AfterNativeJob" :
            point == InstallationFailurePoint::Dag ? "AfterDag" : "AfterCurrentPlan";
        return step + (reading ? "ResultCallback" : "Submission") + (cancelled ? "Cancelled" : "Failed");
    }));

TEST(NativeJob, ZeroResultJob) {
    zero_result_job();
}

TEST(NativeJob, SuccessAndSelection) {
    success_and_selection();
}

TEST(NativeJob, ResultReceiptsFollowPlanOrderForUnsortedTaskIds) {
    Fixture f(true, {}, false, false, {}, /*reverse_result_ids=*/true);
    const auto job = f.begin();
    const auto current = f.complete();
    ASSERT_EQ(current->statistics.selected.size(), 2u);
    EXPECT_EQ(current->statistics.selected[0].task_id, 2u);
    EXPECT_EQ(current->statistics.selected[1].task_id, 5u);
    f.owner->prepare_result(f.snapshot, current);
    f.owner->published(fingerprint_bytes("reordered"), false);
    ASSERT_FALSE(f.owner->action_failure());
    ASSERT_EQ(f.state->receipts.size(), 2u);
    EXPECT_EQ(f.state->receipts[0].output_id, 0u);
    EXPECT_EQ(f.state->receipts[0].selected->identity.task_id, 5u);
    EXPECT_EQ(f.state->receipts[1].output_id, 1u);
    EXPECT_EQ(f.state->receipts[1].selected->identity.task_id, 2u);
    EXPECT_EQ(job->num_finished, 2);
    EXPECT_TRUE(f.state->terminal_order_valid);
}

TEST(NativeJob, FailureListenerCannotReplaceFirstErrorOrInterruptCompletion) {
    for (bool table : {false, true}) {
        SCOPED_TRACE(table);
        Fixture f(!table, {}, false, table);
        const auto job = f.begin();
        const auto current = f.complete();
        const auto first = std::make_exception_ptr(std::runtime_error("partition callback"));
        const auto second = std::make_exception_ptr(std::runtime_error("failure callback"));
        f.state->throw_on_success = first;
        f.state->throw_on_failure = second;
        std::vector<std::exception_ptr> errors;
        f.compilation->action_failed = [&](auto error) { errors.push_back(error); };
        if (table) {
            f.owner->prepare_table_result(f.snapshot);
            f.owner->table_handed_off();
        } else {
            f.owner->prepare_result(f.snapshot, current);
            f.owner->published(fingerprint_bytes("durable"), true);
        }
        f.owner->close(first);
        EXPECT_EQ(errors, (std::vector<std::exception_ptr>{first, second}));
        EXPECT_EQ(f.owner->action_failure(), first);
        EXPECT_EQ(f.state->failure, first);
        EXPECT_EQ(f.state->failures, 1u);
        EXPECT_EQ(job->num_finished, 2);
        EXPECT_TRUE(job->final_stage->job_ids.empty());
        EXPECT_EQ(f.state->receipts.size(), table ? 0u : 2u);
        EXPECT_EQ(f.state->table_receipts.size(), table ? 2u : 0u);
        ASSERT_EQ(f.state->terminals.size(), table ? 0u : 1u);
        if (!table) {
            EXPECT_TRUE(f.state->terminal_order_valid);
            EXPECT_TRUE(f.state->terminals.front().first);
            EXPECT_EQ(f.state->terminals.front().second, first);
        }
    }
}

TEST(NativeJob, ExchangePreparationHandoff) {
    exchange_preparation_handoff();
}

TEST(NativeJob, ExchangePreparationNeverRequestsResultStorage) {
    lemo::ExecutionPlan plan;
    plan.result_stage = 32;
    plan.result_port = 2;
    lemo::NativeJobCompilation job;
    job.action = lemo::NativeJobCompilation::Action::ExchangePreparation;
    job.preparation_stages = {plan.result_stage};
    using lemo::master_detail::task_result_port;
    EXPECT_FALSE(task_result_port(plan, 32, &job));
    EXPECT_FALSE(task_result_port(plan, 31, &job));
    job.action = lemo::NativeJobCompilation::Action::TableWrite;
    EXPECT_FALSE(task_result_port(plan, 32, &job));
    job.action = lemo::NativeJobCompilation::Action::Result;
    EXPECT_EQ(task_result_port(plan, 32, &job), 2u);
    EXPECT_EQ(task_result_port(plan, 32, nullptr), 2u);
    EXPECT_FALSE(task_result_port(plan, 31, &job));
}

TEST(NativeJob, TableActionHandoff) {
    table_action_handoff();
}

TEST(NativeJob, ListenerAndTerminalCleanup) {
    listener_and_terminal_cleanup();
}

TEST(NativeJob, ResultActionTerminalHandoff) {
    result_action_terminal_handoff();
}

TEST(NativeJob, ManagedResultActionHandoff) {
    managed_result_action_handoff();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--exchange-preparation") {
            testing::GTEST_FLAG(filter) = "NativeJob.ExchangePreparation*";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    }
    return RUN_ALL_TESTS();
}
