#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/accumulator.hpp"
#include <iostream>
namespace lemo::test {
// Package visibility only for the node fixture. No production graph writer or
// scheduler is installed; every test backlink is explicitly cleared by RAII.
class SchedulerStageProbe {
public:
    static void set(scheduler::ResultStage &s, scheduler::ActiveJob::Ptr j) { s.set_active_job(std::move(j)); }
    static void clear(scheduler::ResultStage &s) { s.remove_active_job(); }
    static void add(scheduler::ShuffleMapStage &s, scheduler::ActiveJob::Ptr j) { s.add_active_job(std::move(j)); }
    static void remove(scheduler::ShuffleMapStage &s, const scheduler::ActiveJob::Ptr &j) { s.remove_active_job(j); }
};
}
namespace {
namespace s = lemo::scheduler;
namespace r = lemo::rdd;
void check(bool value, const char *text) { if (!value) throw std::runtime_error(text); }
template<class F> void rejects(F f, const std::string &part) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(part) != std::string::npos) return;throw; }
    throw std::runtime_error("expected node refusal");
}
class Cleaner final : public lemo::ContextCleaner {
public:
    bool fail = false;std::vector<int64_t> registered;
    void register_shuffle_for_cleanup(const std::shared_ptr<const r::ShuffleDependencyNode> &) override { throw std::logic_error("unused"); }
    void register_accumulator_for_cleanup(const std::shared_ptr<lemo::util::AccumulatorV2Node> &a) override {
        check(lemo::util::AccumulatorContext::get(a->id()) == a, "actual accumulator weak registration precedes cleaner");
        registered.push_back(a->id());if (fail) throw std::runtime_error("cleaner failed");
    }
};
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t next = 0;std::shared_ptr<Cleaner> cleanup = std::make_shared<Cleaner>();
    std::vector<int32_t> storage_reads;
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return cleanup; }
};
class Slice final : public r::Partition {
public: explicit Slice(int32_t i) : i_(i) {} int32_t index() const override { return i_; }
private: int32_t i_;
};
class Input final : public r::RDD<int> {
public:
    Input(std::shared_ptr<Context> c, int32_t count, Dependencies deps = {}) : RDD(c, std::move(deps)), c_(std::move(c)), count_(count) { set_name("input"); }
    IteratorPtr compute(const r::Partition &, lemo::TaskContext &) const override { throw std::logic_error("no compute in Stage metadata fixture"); }
    bool indeterminate = false, fail_storage = false;
    lemo::storage::StorageLevel::Ptr get_storage_level() const override { c_->storage_reads.push_back(id());if (fail_storage) throw std::runtime_error("storage metadata failed");return RDD::get_storage_level(); }
protected:
    Partitions get_partitions() const override { Partitions p;for (int32_t i = 0; i < count_; ++i) p.push_back(std::make_shared<Slice>(i));return p; }
    r::DeterministicLevel get_output_deterministic_level() const override { return indeterminate ? r::DeterministicLevel::INDETERMINATE : RDD::get_output_deterministic_level(); }
private: std::shared_ptr<Context> c_;int32_t count_;
};
class Dependency final : public r::ShuffleDependencyNode {
public:
    explicit Dependency(std::shared_ptr<r::RDDNode> input) : input_(std::move(input)) {}
    std::shared_ptr<r::RDDNode> shuffle_rdd() const override { return input_; }
    int32_t shuffle_id() const override { return 79; }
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
private: std::shared_ptr<r::RDDNode> input_;
};
class Tracker final : public lemo::MapOutputTrackerMaster {
public:
    int32_t available = 0;std::optional<std::vector<int32_t>> missing;
    int32_t get_num_available_outputs(int32_t id) const override { check(id == 79, "source shuffle id passed to tracker");return available; }
    std::optional<std::vector<int32_t>> find_missing_partitions(int32_t id) const override { check(id == 79, "source missing query id");return missing; }
};
struct ResultLink {
    s::ResultStage &stage;
    ~ResultLink() { lemo::test::SchedulerStageProbe::clear(stage); }
};
struct MapLinks {
    s::ShuffleMapStage &stage;std::vector<s::ActiveJob::Ptr> jobs;
    ~MapLinks() { for (const auto &job : jobs) lemo::test::SchedulerStageProbe::remove(stage, job); }
};
void nodes_and_jobs() {
    auto c = std::make_shared<Context>();auto ancestor = std::make_shared<Input>(c, 3);
    auto input = std::make_shared<Input>(c, 6, r::RDDNode::Dependencies{std::make_shared<r::OneToOneDependency<int>>(ancestor)});
    auto parent = std::make_shared<s::ResultStage>(10, ancestor, s::ResultStage::Function{}, std::vector<int32_t>{0}, std::vector<s::Stage::Ptr>{}, 4, lemo::util::CallSite{"parent", "parent details"}, 1);
    c->storage_reads.clear();
    auto result = std::make_shared<s::ResultStage>(11, input, s::ResultStage::Function{}, std::vector<int32_t>{2,5}, std::vector<s::Stage::Ptr>{parent}, 7, lemo::util::CallSite{"result", "result details"}, 9);
    check(result->rdd() == input && !result->native_input() && !result->func(), "actual RDD access remains actual-only");
    const auto info = result->latest_info();
    check(result->num_tasks == 2 && result->num_partitions == 6 && result->first_job_id == 7 && result->resource_profile_id == 9 && result->get_next_attempt_id() == 0, "source Stage task/RDD domains and initial attempt");
    check(info->attempt_number() == 0 && !info->task_metrics && !info->shuffle_dep_id && info->parent_ids == std::vector<int32_t>{10}, "source initial info exists before attempts with null metrics");
    check(info->rdd_infos.size() == 2 && info->rdd_infos[0]->id == input->id() && info->rdd_infos[1]->id == ancestor->id() && c->storage_reads == std::vector<int32_t>({ancestor->id(), input->id()}), "fromStage evaluates ancestors first, then returns self-first info order");
    check(info->name == "result" && info->details == "result details" && result->to_string() == "ResultStage 11", "source callsite metadata and result text");
    rejects([&] { result->find_missing_partitions(); }, "no active job");
    auto job = std::make_shared<s::ActiveJob>(21, result, lemo::util::CallSite::empty(), nullptr, nullptr, c->get_local_properties());
    check(job->final_stage == result && job->num_partitions == 2 && job->num_finished == 0 && job->finished == std::vector<bool>({false,false}), "ActiveJob uses selected result domain and real finalStage reference");
    {
        ResultLink guard{*result};lemo::test::SchedulerStageProbe::set(*result, job);
        check(result->find_missing_partitions() == std::vector<int32_t>({0,1}), "missing output indices are not actual RDD partition ids");
        job->finished[0] = true;++job->num_finished;
        check(result->find_missing_partitions() == std::vector<int32_t>{1} && result->partitions.at(1) == 5, "caller maps missing output index to original selected partition");
        job->finished[0] = false;
        job->finished[1] = true;
        check(result->find_missing_partitions() == std::vector<int32_t>{0} && result->partitions.at(0) == 2,
            "completion of the second selected output leaves the first original partition missing");
    }
    check(!result->active_job() && job->final_stage == result, "node removal clears only backlink, not externally retained job finalStage");
    auto dependency = std::make_shared<Dependency>(input);auto tracker = std::make_shared<Tracker>();
    auto map = std::make_shared<s::ShuffleMapStage>(11, input, 6, std::vector<s::Stage::Ptr>{}, 7, lemo::util::CallSite{"map", "map details"}, dependency, tracker, 9);
    check(map->shuffle_dep() == dependency && map->shuffle_id() == 79, "actual dependency access retains source identity");
    check(map->latest_info()->shuffle_dep_id == 79 && !map->latest_info()->task_metrics, "Scala parameter initialization precedes super: initial map info already has shuffle id");
    check(map->find_missing_partitions() == std::vector<int32_t>({0,1,2,3,4,5}) && !map->is_available(), "unknown tracker falls back to full map domain");
    tracker->missing = std::vector<int32_t>{};tracker->available = 6;map->pending_partitions.insert(0);
    check(map->find_missing_partitions().empty() && map->is_available(), "Some(empty) is complete; pendingPartitions is not output availability authority");
    tracker->missing = std::vector<int32_t>{2,5};check(map->find_missing_partitions() == std::vector<int32_t>({2,5}), "known missing map indices delegated unchanged");
    auto j1 = std::make_shared<s::ActiveJob>(22, map, lemo::util::CallSite::empty(), nullptr, nullptr, nullptr);
    auto j2 = std::make_shared<s::ActiveJob>(22, map, lemo::util::CallSite::empty(), nullptr, nullptr, nullptr);
    check(j1->num_partitions == 6 && j1->finished.size() == 6, "map job uses complete RDD domain");
    {
        MapLinks guard{*map,{j1,j2}};
        lemo::test::SchedulerStageProbe::add(*map,j1);lemo::test::SchedulerStageProbe::add(*map,j2);lemo::test::SchedulerStageProbe::add(*map,j1);
        const auto old = map->map_stage_jobs();check(old == std::vector<s::ActiveJob::Ptr>({j1,j2,j1}), "source map job list prepends and retains duplicates");
        lemo::test::SchedulerStageProbe::remove(*map,j1);
        check(map->map_stage_jobs() == std::vector<s::ActiveJob::Ptr>{j2} && old.size() == 3, "remove all same objects, preserve other object with same jobId and old list snapshot");
    }
    check(map->map_stage_jobs().empty(), "fixture breaks every test backlink before exit");
    s::StageSet set{result,map};check(set.size() == 1 && *result == *map && result->hash_code() == 11, "source Stage equality and set hashing use stage id across kinds");
    set.insert(s::Stage::Ptr{});check(set.size() == 2 && set.count(s::Stage::Ptr{}) == 1, "source Stage set null element is distinct from stage identity");
    auto override_info = s::StageInfo::from_stage(*map, 3, 0, {}, {}, 9);
    check(override_info->num_tasks == 0 && override_info->shuffle_dep_id == 79, "explicit zero task override and completed map type match");
}
void attempts() {
    auto c = std::make_shared<Context>();auto input = std::make_shared<Input>(c, 2);
    auto stage = std::make_shared<s::ResultStage>(30, input, s::ResultStage::Function{}, std::vector<int32_t>{0,1}, std::vector<s::Stage::Ptr>{}, 2, lemo::util::CallSite{"attempt", "details"}, 4);
    auto initial = stage->latest_info();stage->increase_attempt_id_on_first_skip();stage->increase_attempt_id_on_first_skip();
    check(stage->get_next_attempt_id() == 1 && stage->latest_info() == initial && c->cleanup->registered.empty(), "first skip advances once without metrics or info replacement");
    c->cleanup->fail = true;rejects([&] { stage->make_new_stage_attempt(1); }, "cleaner failed");
    check(stage->get_next_attempt_id() == 1 && stage->latest_info() == initial && c->cleanup->registered.size() == 1, "failed metrics registration does not replace info or increment attempt");
    c->cleanup->fail = false;
    s::StageInfo::LocalityPreferences locality{{s::TaskLocation::create("host")}};
    stage->make_new_stage_attempt(1, locality);auto first = stage->latest_info();
    check(first != initial && first->attempt_number() == 1 && first->num_tasks == 1 && first->task_metrics && first->task_locality_preferences == locality && stage->get_next_attempt_id() == 2 && c->cleanup->registered.size() == 38, "real 37 metrics registered before info publication and attempt increment");
    for (const auto &entry : first->task_metrics->name_to_accums()) check(entry.second->is_registered() && lemo::util::AccumulatorContext::get(entry.second->id()) == entry.second, "attempt metrics preserve original registry identity");
    stage->failed_attempt_ids.insert(1);stage->clear_failures();check(stage->failed_attempt_ids.empty() && !stage->is_indeterminate(), "source failure set and actual RDD determinism");
    input->fail_storage = true;const auto registrations = c->cleanup->registered.size();
    rejects([&] { stage->make_new_stage_attempt(2); }, "storage metadata failed");
    check(stage->latest_info() == first && stage->get_next_attempt_id() == 2 && c->cleanup->registered.size() == registrations + 37,
        "metadata factory failure occurs after registration but before latestInfo/counter publication");
    input->fail_storage = false;
    stage->make_new_stage_attempt(2);check(stage->latest_info()->attempt_number() == 2 && stage->latest_info()->task_metrics != first->task_metrics && stage->get_next_attempt_id() == 3, "each attempt owns fresh metrics and current source counter");
    auto unstable = std::make_shared<Input>(c, 1);unstable->indeterminate = true;
    auto unstable_stage = std::make_shared<s::ResultStage>(31, unstable, s::ResultStage::Function{}, std::vector<int32_t>{0}, std::vector<s::Stage::Ptr>{}, 2, lemo::util::CallSite::empty(), 4);
    check(unstable_stage->is_indeterminate(), "Stage cannot classify an indeterminate RDD as determinate");
}
class Domain final : public s::NativeStageDomain {
public:
    explicit Domain(std::vector<s::NativeExecutionPartition> parts) : parts_(std::move(parts)) {}
    void validate_binding() const override {
        ++binding_checks;
        if (invalid) throw std::logic_error("snapshot mismatch");
    }
    const std::vector<s::NativeExecutionPartition> &partitions() const override {
        ++partition_reads;
        return parts_;
    }
    mutable size_t binding_checks = 0;
    mutable size_t partition_reads = 0;
    bool invalid = false;
private:
    const std::vector<s::NativeExecutionPartition> parts_;
};
class Availability final : public s::NativeStageOutputAvailability {
public:
    bool retired = false;
    int32_t available = 0;
    std::optional<std::vector<int32_t>> missing;
    mutable size_t active_checks = 0;
    void require_active() const override {
        ++active_checks;
        if (retired) throw std::logic_error("retired output view");
    }
    int32_t num_available_outputs() const override { return available; }
    std::optional<std::vector<int32_t>> find_missing_partitions() const override { return missing; }
};
s::NativeStageProvenance provenance(const std::shared_ptr<Input> &input, const std::shared_ptr<Context> &context) {
    s::NativeStageProvenance p{s::RddOrigin{input->id(), {lemo::storage::RDDInfo::from_rdd(*input)}},
        {"native result", "compiled actual RDD"}, 7, input->output_deterministic_level(),
        [context] {
            auto metrics = std::make_shared<lemo::executor::TaskMetrics>();
            metrics->register_with_context(*context);
            return metrics;
        }};
    return p;
}
void native_nodes() {
    auto context = std::make_shared<Context>();
    auto actual = std::make_shared<Input>(context, 4);
    std::weak_ptr<Input> weak_rdd = actual;
    auto p = provenance(actual, context);
    auto external_info = std::const_pointer_cast<lemo::storage::RDDInfo>(std::get<s::RddOrigin>(p.origin).rdd_infos.front());
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, 2}});
    auto input = std::make_shared<s::NativeStageInput>(p, domain);
    auto result = std::make_shared<s::ResultStage>(40, input, std::vector<int32_t>{0}, std::vector<s::Stage::Ptr>{}, 8);
    actual.reset();
    check(weak_rdd.expired(), "native provenance and registration factory retain no actual RDD");
    check(result->num_partitions == 1 && result->num_tasks == 1 && result->latest_info()->rdd_infos.front()->num_partitions == 4,
        "native validated domain differs from original RDD provenance after coalescing");
    check(input->domain()->partitions().front().task_id == 19 && input->domain()->partitions().front().original_partition == 2,
        "native Task identity and optional anchor remain separate from dense execution partition");
    external_info->name = "mutated external metadata";
    result->latest_info()->rdd_infos.front()->name = "mutated observation";
    check(std::get<s::RddOrigin>(input->provenance().origin).rdd_infos.front()->name == "input", "native provenance deeply freezes mutable RDDInfo");
    rejects([&] { result->rdd(); }, "no runtime RDD");
    rejects([&] { result->func(); }, "no RDD function");
    rejects([&] { result->make_new_stage_attempt(1); }, "observes master");
    rejects([&] { result->increase_attempt_id_on_first_skip(); }, "observes master");
    rejects([&] { result->get_next_attempt_id(); }, "observes master");
    rejects([&] { result->observe_native_attempt(0, 1); }, "must advance");
    result->observe_native_attempt(1, 1);
    auto first = result->latest_info();
    check(result->native_round() == 1 && first->attempt_number() == 0 && first->resource_profile_id == 7 &&
        first->rdd_infos.front()->name == "input" && first->task_metrics && context->cleanup->registered.size() == 37,
        "native observation creates registered metrics and fresh metadata from real frozen provenance");
    rejects([&] { result->observe_native_attempt(1, 1); }, "must advance");
    rejects([&] { result->observe_native_attempt(2, 2); }, "outside task domain");
    context->cleanup->fail = true;
    rejects([&] { result->observe_native_attempt(3, 1); }, "cleaner failed");
    check(result->native_round() == 1 && result->latest_info() == first, "failed native registration publishes neither round nor info");
    context->cleanup->fail = false;
    result->observe_native_attempt(3, 1);
    check(result->native_round() == 3 && result->latest_info()->attempt_number() == 2 &&
        result->latest_info()->task_metrics != first->task_metrics, "native observation follows master round gaps without independent allocation");
    auto job = std::make_shared<s::ActiveJob>(9, result, p.call_site, nullptr, nullptr, nullptr);
    {
        ResultLink guard{*result};
        lemo::test::SchedulerStageProbe::set(*result, job);
        check(job->finished.size() == 1 && result->find_missing_partitions() == std::vector<int32_t>{0} && result->partitions.front() == 0,
            "late concrete native Result job sizes finished by current domain and returns source outputId");
        job->finished[0] = true;
        check(result->find_missing_partitions().empty(), "native finished output observed through source job");
    }
    check(job->final_stage == result && !result->active_job(), "native cleanup preserves externally retained source objects");
    domain->invalid = true;
    rejects([&] { result->observe_native_attempt(4, 1); }, "snapshot mismatch");
    check(result->native_round() == 3, "snapshot refusal leaves observation intact");
    domain->invalid = false;
    auto sparse = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{0, 0}, {3, 3}});
    auto map_input = std::make_shared<s::NativeStageInput>(p, sparse);
    auto availability = std::make_shared<Availability>();
    auto map = std::make_shared<s::ShuffleMapStage>(41, map_input, std::vector<s::Stage::Ptr>{result}, 9, 79, availability);
    check(map->num_partitions == 2 && map->latest_info()->shuffle_dep_id == 79 && map->latest_info()->parent_ids == std::vector<int32_t>{40},
        "native map retains source shuffle identity and source parent objects");
    check(map->find_missing_partitions() == std::vector<int32_t>({0, 1}), "unknown native output view falls back to dense domain");
    availability->missing = std::vector<int32_t>{1};
    check(map->find_missing_partitions() == std::vector<int32_t>{1}, "native output view returns dense indices rather than sparse Task IDs");
    availability->missing = std::vector<int32_t>{}; availability->available = 2;
    check(map->find_missing_partitions().empty() && map->is_available(), "native Some(empty) and availability use existing output authority");
    availability->missing = std::vector<int32_t>{3};
    rejects([&] { map->find_missing_partitions(); }, "outside unique dense domain");
    availability->available = 3;
    rejects([&] { map->num_available_outputs(); }, "outside domain");
    availability->retired = true;
    rejects([&] { map->find_missing_partitions(); }, "retired output view");
    rejects([&] { map->num_available_outputs(); }, "retired output view");
    check(map->shuffle_id() == 79 && map->native_input()->num_partitions() == 2 && map->parents.front() == result &&
        map->latest_info()->rdd_infos.front()->num_partitions == 4, "retirement rejects dynamic reads while preserving static metadata and parents");
    rejects([&] { map->shuffle_dep(); }, "no runtime dependency");
    auto bad_metrics = p;
    bad_metrics.make_registered_metrics = [] { return std::make_shared<lemo::executor::TaskMetrics>(); };
    auto unregistered = std::make_shared<s::NativeStageInput>(bad_metrics, domain);
    auto bad = std::make_shared<s::ResultStage>(42, unregistered, std::vector<int32_t>{0}, std::vector<s::Stage::Ptr>{}, 9);
    rejects([&] { bad->observe_native_attempt(1, 1); }, "registered metrics");
    check(!bad->native_round() && !bad->latest_info()->task_metrics, "invalid metrics cannot become an observed native attempt");
    rejects([&] { s::NativeStageInput invalid(p, std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{1, {}}, {1, {}}})); }, "duplicate Task");
    auto empty_input = std::make_shared<s::NativeStageInput>(p,
        std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{}));
    auto empty_result = std::make_shared<s::ResultStage>(44, empty_input, std::vector<int32_t>{},
        std::vector<s::Stage::Ptr>{}, 9);
    check(empty_result->num_partitions == 0 && empty_result->num_tasks == 0,
        "native zero Stage fabricated an execution partition");
    rejects([&] { s::ResultStage invalid(43, input, std::vector<int32_t>{1}, std::vector<s::Stage::Ptr>{}, 9); }, "outside unique dense domain");
}

}

TEST(StageCore, NodesAndJobs) {
    nodes_and_jobs();
}

TEST(StageCore, Attempts) {
    attempts();
}

TEST(StageCore, NativeNodes) {
    native_nodes();
}

TEST(StageCore, FragmentObservesFreshMetricsWithoutRddMetadata) {
    auto context = std::make_shared<Context>();
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}});
    s::NativeStageProvenance source{s::FragmentOrigin{41, 3}, {"projection", "fixed read"}, 7,
        r::DeterministicLevel::DETERMINATE, [context] {
            auto metrics = std::make_shared<lemo::executor::TaskMetrics>();
            metrics->register_with_context(*context);
            return metrics;
        }};
    auto input = std::make_shared<s::NativeStageInput>(source, domain);
    s::ResultStage stage(4, input, {0}, {}, 8);
    stage.observe_native_attempt(1, 1);
    const auto first = stage.latest_info();
    ASSERT_TRUE(first->fragment);
    EXPECT_EQ(first->fragment->execution_stage, 41u);
    EXPECT_EQ(first->fragment->output_port, 3u);
    EXPECT_TRUE(first->rdd_infos.empty());
    EXPECT_EQ(first->resource_profile_id, 7);
    ASSERT_TRUE(first->task_metrics);
    stage.observe_native_attempt(2, 1);
    const auto second = stage.latest_info();
    EXPECT_NE(first->task_metrics, second->task_metrics);
    EXPECT_EQ(stage.native_round(), 2u);
    EXPECT_TRUE(second->fragment);
    EXPECT_TRUE(second->rdd_infos.empty());
    const auto registrations = context->cleanup->registered.size();
    domain->invalid = true;
    rejects([&] { stage.observe_native_attempt(3, 1); }, "snapshot mismatch");
    EXPECT_EQ(context->cleanup->registered.size(), registrations);
    EXPECT_EQ(stage.latest_info(), second);
}

TEST(StageCore, FragmentKeepsAllResultPartitionsAcrossPartialRetries) {
    auto context = std::make_shared<Context>();
    auto source = provenance(std::make_shared<Input>(context, 1), context);
    source.origin = s::FragmentOrigin{41, 3};
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}, {7, {}}});
    auto input = std::make_shared<s::NativeStageInput>(source, domain);
    rejects([&] { s::ResultStage partial(4, input, {0}, {}, 8); }, "full task domain");
    s::ResultStage stage(4, input, {0, 1}, {}, 8);
    stage.observe_native_attempt(1, 2);
    const auto first = stage.latest_info();
    EXPECT_EQ(first->num_tasks, 2);
    stage.observe_native_attempt(2, 1);
    EXPECT_EQ(stage.latest_info()->num_tasks, 1);
    EXPECT_NE(first->task_metrics, stage.latest_info()->task_metrics);
    EXPECT_EQ(stage.num_tasks, 2);
    EXPECT_EQ(stage.num_partitions, 2);
    EXPECT_EQ(stage.partitions, (std::vector<int32_t>{0, 1}));
}

TEST(StageCore, FragmentWriterOwnsShuffleAndResultOnlyInheritsParent) {
    auto context = std::make_shared<Context>();
    auto source = provenance(std::make_shared<Input>(context, 1), context);
    source.origin = s::FragmentOrigin{41, 3, 11};
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}, {7, {}}});
    auto input = std::make_shared<s::NativeStageInput>(source, domain);
    auto view = std::make_shared<Availability>();
    rejects([&] { s::ShuffleMapStage wrong(4, input, {}, 8, 12, view); }, "Shuffle identity mismatch");
    rejects([&] { s::ResultStage wrong(4, input, {0, 1}, {}, 8); }, "Shuffle identity mismatch");
    auto writer = std::make_shared<s::ShuffleMapStage>(4, input, std::vector<s::Stage::Ptr>{}, 8, 11, view);
    writer->observe_native_attempt(1, 2);
    const auto first = writer->latest_info();
    EXPECT_EQ(first->shuffle_dep_id, 11);
    ASSERT_TRUE(first->fragment);
    EXPECT_EQ(first->fragment->shuffle_id, 11);
    source.origin = s::FragmentOrigin{72, 0};
    auto reader = std::make_shared<s::NativeStageInput>(source, domain);
    s::ResultStage result(9, reader, {0, 1}, {writer}, 8);
    result.observe_native_attempt(1, 2);
    EXPECT_EQ(result.latest_info()->parent_ids, (std::vector<int32_t>{4}));
    EXPECT_FALSE(result.latest_info()->shuffle_dep_id);
    EXPECT_NE(first->task_metrics, result.latest_info()->task_metrics);
    rejects([&] { s::ResultStage wrong(9, reader, {0, 1}, {writer, writer}, 8); }, "distinct fragment parents");
    writer->observe_native_attempt(2, 1);
    EXPECT_NE(first->task_metrics, writer->latest_info()->task_metrics);
    EXPECT_EQ(writer->latest_info()->num_tasks, 1);
    EXPECT_EQ(writer->latest_info()->shuffle_dep_id, 11);
}

TEST(StageCore, FragmentJoinAcceptsTwoMapsOrOneInternalCollection) {
    auto context = std::make_shared<Context>();
    auto source = provenance(std::make_shared<Input>(context, 1), context);
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}, {7, {}}});
    auto input = [&](s::FragmentOrigin origin) {
        source.origin = origin;
        return std::make_shared<s::NativeStageInput>(source, domain);
    };
    const std::vector<s::Stage::Ptr> none;
    auto map = [&](int32_t id, int32_t shuffle) {
        return std::make_shared<s::ShuffleMapStage>(id, input({uint32_t(id + 40), 0, shuffle}),
            none, 8, shuffle, std::make_shared<Availability>());
    };
    const auto reader = input({70, 0});
    auto left = map(1, 11), right = map(2, 12);
    s::ResultStage hash(9, reader, {0, 1}, {left, right}, 8);
    EXPECT_EQ(hash.latest_info()->parent_ids, (std::vector<int32_t>{1, 2}));
    rejects([&] { s::ResultStage wrong(9, reader, {0, 1}, {left, map(2, 11)}, 8); }, "distinct Shuffle");
    auto collect = std::make_shared<s::ResultStage>(3, input({43, 0, {}, true}), std::vector<int32_t>{0, 1}, none, 8);
    s::ResultStage probe(9, reader, {0, 1}, {collect}, 8);
    EXPECT_EQ(probe.latest_info()->parent_ids, (std::vector<int32_t>{3}));
    EXPECT_FALSE(collect->latest_info()->shuffle_dep_id);
    rejects([&] { s::ResultStage wrong(9, reader, {0, 1}, {left, collect}, 8); }, "single broadcast");
    auto final = std::make_shared<s::ResultStage>(4, input({44, 0}), std::vector<int32_t>{0, 1}, none, 8);
    rejects([&] { s::ResultStage wrong(9, reader, {0, 1}, {final}, 8); }, "single broadcast");
    rejects([&] { s::ShuffleMapStage wrong(4, input({44, 0, 11, true}), {}, 8, 11,
        std::make_shared<Availability>()); }, "Shuffle identity mismatch");
}

TEST(StageCore, RegroupWriterKeepsOnlyItsDirectParentsAndOwnShuffle) {
    auto context = std::make_shared<Context>();
    auto source = provenance(std::make_shared<Input>(context, 1), context);
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}, {7, {}}});
    const auto input = [&](s::FragmentOrigin origin) {
        source.origin = origin;
        return std::make_shared<s::NativeStageInput>(source, domain);
    };
    using Parents = std::vector<s::Stage::Ptr>;
    const auto map = [&](int32_t id, int32_t shuffle, Parents parents) {
        return std::make_shared<s::ShuffleMapStage>(id, input({uint32_t(40 + id), 0, shuffle}),
            std::move(parents), 8, shuffle, std::make_shared<Availability>());
    };
    auto left = map(1, 11, {}), right = map(2, 12, {});
    auto join = map(3, 13, {left, right});
    EXPECT_EQ(join->latest_info()->parent_ids, (std::vector<int32_t>{1, 2}));
    EXPECT_EQ(join->latest_info()->shuffle_dep_id, 13);
    s::ResultStage group(9, input({70, 0}), {0, 1}, {join}, 8);
    EXPECT_EQ(group.latest_info()->parent_ids, (std::vector<int32_t>{3}));
    auto build = std::make_shared<s::ResultStage>(4, input({44, 0, {}, true}), std::vector<int32_t>{0, 1}, Parents{}, 8);
    auto probe = map(5, 14, {build});
    EXPECT_EQ(probe->latest_info()->parent_ids, (std::vector<int32_t>{4}));
    rejects([&] { map(3, 11, {left, right}); }, "distinct Shuffle");
    rejects([&] { map(3, 13, {left}); }, "Join writer parents");
    rejects([&] { s::ResultStage wrong(9, input({70, 0}), {0, 1}, {left, join}, 8); }, "Join writer parents");
    rejects([&] { s::ResultStage wrong(4, input({44, 0, {}, true}), {0, 1}, {left}, 8); }, "non-root broadcast");
}

TEST(StageCore, FragmentRefusesShuffleAndUnstableProvenance) {
    auto context = std::make_shared<Context>();
    auto source = provenance(std::make_shared<Input>(context, 1), context);
    source.origin = s::FragmentOrigin{41, 3};
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, {}}});
    auto input = std::make_shared<s::NativeStageInput>(source, domain);
    rejects([&] { s::ShuffleMapStage map(4, input, {}, 8, 11, std::make_shared<Availability>()); },
        "Shuffle identity mismatch");
    source.determinism = r::DeterministicLevel::INDETERMINATE;
    rejects([&] { s::NativeStageInput invalid(source, domain); }, "deterministic input");
    EXPECT_TRUE(context->cleanup->registered.empty());
}

TEST(StageCore, NativeShuffleGuardsEachReadAndAcceptsUnorderedUniqueIndices) {
    auto context = std::make_shared<Context>();
    auto actual = std::make_shared<Input>(context, 4);
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, 2}, {42, 0}, {11, 1}});
    auto input = std::make_shared<s::NativeStageInput>(provenance(actual, context), domain);
    auto view = std::make_shared<Availability>();
    auto map = std::make_shared<s::ShuffleMapStage>(41, input, std::vector<s::Stage::Ptr>{}, 9, 79, view);
    view->available = 1;
    view->missing = std::vector<int32_t>{2, 0};
    EXPECT_EQ(map->num_available_outputs(), 1);
    EXPECT_EQ(view->active_checks, 1u);
    EXPECT_EQ(map->find_missing_partitions(), *view->missing);
    EXPECT_EQ(view->active_checks, 2u);
    view->missing = std::vector<int32_t>{0, 2, 0};
    rejects([&] { map->find_missing_partitions(); }, "outside unique dense domain");
    view->missing = std::vector<int32_t>{-1, 1};
    rejects([&] { map->find_missing_partitions(); }, "outside unique dense domain");
    view->missing = std::vector<int32_t>{0, 3};
    rejects([&] { map->find_missing_partitions(); }, "outside unique dense domain");
    view->retired = true;
    view->missing = std::vector<int32_t>{};
    rejects([&] { map->find_missing_partitions(); }, "retired output view");
    rejects([&] { map->num_available_outputs(); }, "retired output view");
    EXPECT_EQ(view->active_checks, 7u);
}

TEST(StageCore, NativeBindingChecksSurviveMetricsRegistration) {
    auto context = std::make_shared<Context>();
    auto actual = std::make_shared<Input>(context, 4);
    auto p = provenance(actual, context);
    auto domain = std::make_shared<Domain>(std::vector<s::NativeExecutionPartition>{{19, 2}, {42, 0}});
    bool invalidate = false;
    unsigned registrations = 0;
    p.make_registered_metrics = [&, make = p.make_registered_metrics] {
        ++registrations;
        auto metrics = make();
        if (invalidate) domain->invalid = true;
        return metrics;
    };
    auto input = std::make_shared<s::NativeStageInput>(p, domain);
    EXPECT_EQ(input->num_partitions(), 2);
    EXPECT_EQ(input->num_partitions(), 2);
    const auto checks = domain->binding_checks;
    auto map = std::make_shared<s::ShuffleMapStage>(41, input, std::vector<s::Stage::Ptr>{},
        9, 79, std::make_shared<Availability>());
    EXPECT_EQ(map->num_tasks, 2);
    EXPECT_EQ(domain->binding_checks, checks + 1);
    const auto initial = map->latest_info();
    domain->invalid = true;
    rejects([&] { input->num_partitions(); }, "snapshot mismatch");
    rejects([&] { map->observe_native_attempt(1, 2); }, "snapshot mismatch");
    rejects([&] { s::StageInfo::from_stage(*map, 0, 2, {}, {}, 7); }, "snapshot mismatch");
    EXPECT_EQ(registrations, 0u);
    EXPECT_FALSE(map->native_round());
    EXPECT_EQ(map->latest_info(), initial);

    domain->invalid = false;
    map->observe_native_attempt(1, 2);
    const auto first = map->latest_info();
    invalidate = true;
    rejects([&] { map->observe_native_attempt(2, 1); }, "snapshot mismatch");
    EXPECT_EQ(registrations, 2u);
    EXPECT_EQ(map->native_round(), 1u);
    EXPECT_EQ(map->latest_info(), first);

    domain->invalid = false;
    invalidate = false;
    map->observe_native_attempt(2, 1);
    EXPECT_EQ(registrations, 3u);
    EXPECT_EQ(map->native_round(), 2u);
    EXPECT_NE(map->latest_info()->task_metrics, first->task_metrics);
    EXPECT_EQ(map->latest_info()->num_tasks, 1);
    EXPECT_EQ(map->latest_info()->shuffle_dep_id, 79);
    EXPECT_EQ(domain->partition_reads, 1u);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
