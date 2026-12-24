#include "lemo/common/fingerprint.hpp"
#include "gtest_runner.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/selected_output_fixture.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include <iostream>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <memory>
#include <vector>
#include "lemo/common/cancellation.hpp"
#include <unistd.h>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
static int run_contract_scenario(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-dag-installation-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        require(argc == 2, "expected a DAG installation case");
        std::filesystem::create_directories(root);
        const auto plan = lemo::test::native_partitioned_scan({root / "source.parquet"});
        const auto snapshot = lemo::make_plan_snapshot(plan, "dag-install");
        lemo::StageOutputTracker outputs(snapshot, "dag-install", std::string(64, 'a'), root);
        lemo::DAGScheduler dag(snapshot, outputs);
        const auto stage = plan.stages.front().id;
        const std::string name = argv[1];
        unsigned installed = 0;
        if (name == "duplicate-stage") {
            bool rejected = false;
            try { dag.replace_unstarted_tasks(snapshot, {stage, stage}, [&] { ++installed; }); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()) ==
                    "DAG stage: adaptive stage changes dependencies or duplicates stage";
            }
            require(rejected && installed == 0, "duplicate stage reached output installation");
            dag.replace_unstarted_tasks(snapshot, {stage}, [&] { ++installed; });
            require(installed == 1, "invalid replacement damaged the waiting stage");
        } else if (name == "abort-fence") {
            dag.abort(true);
            dag.abort(true);
            bool rejected = false;
            try { dag.replace_unstarted_tasks(snapshot, {stage}, [&] { ++installed; }); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()) == "DAG stage: query already aborted";
            }
            require(rejected && installed == 0, "aborted DAG installed another output generation");
        } else {
            throw std::runtime_error("unknown DAG installation case");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(DagInstallationTest, abort_fence) {
    char program[] = "dag_installation_test";
    char scenario[] = "abort-fence";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(DagInstallationTest, duplicate_stage) {
    char program[] = "dag_installation_test";
    char scenario[] = "duplicate-stage";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

namespace {
using namespace lemo;
using namespace std::chrono_literals;
class DagInstallationContracts : public ::testing::Test {
protected:
    std::filesystem::path root;
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanSnapshot> initial;
    std::unique_ptr<StageOutputTracker> outputs;
    std::unique_ptr<DAGScheduler> dag;
    void SetUp() override {
        const auto name = (std::filesystem::temp_directory_path() / "lemo-dag-contract-XXXXXX").string();
        std::vector<char> pattern(name.begin(), name.end()); pattern.push_back('\0');
        const auto directory = mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        root = directory;
        plan = test::native_shuffle_tasks({root / "a.parquet", root / "b.parquet"}, 2);
        initial = make_plan_snapshot(plan, "dag-contract");
        outputs = std::make_unique<StageOutputTracker>(initial, "dag-contract", initial->sha256(), root);
        dag = std::make_unique<DAGScheduler>(initial, *outputs);
    }
    void TearDown() override {
        dag.reset(); outputs.reset();
        drain_logging(); // No role/control locks or query work exist in this fixture.
        if (root.empty()) return;
        if (HasFailure()) { std::cerr << "DAG UT artifacts: " << root << '\n'; return; }
        std::error_code error; std::filesystem::remove_all(root, error);
        EXPECT_FALSE(error) << error.message();
    }
    ExecutionPlan consumer_revision(bool coalesced = true) const {
        auto next = plan;
        if (coalesced) {
            auto &consumer = next.stages.back();
            for (const auto &input : consumer.tasks.back().inputs) {
                consumer.tasks.front().input_ports.front().inputs.push_back(
                    static_cast<uint32_t>(consumer.tasks.front().inputs.size()));
                consumer.tasks.front().inputs.push_back(input);
            }
            consumer.tasks.resize(1);
        }
        validate_plan(next);
        return next;
    }
    void install_consumer(bool coalesced, unsigned &installations) {
        const auto next = consumer_revision(coalesced);
        const auto snapshot = make_plan_snapshot(next, "dag-contract");
        dag->replace_unstarted_tasks(snapshot, {1}, [&] {
            outputs->replace_unstarted_tasks(next, {1}); ++installations;
        });
        EXPECT_EQ(outputs->missing(1), coalesced ? std::vector<uint32_t>{0} : std::vector<uint32_t>({0, 1}));
        EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0, 1}));
        EXPECT_FALSE(dag->finished());
    }
    void installation_failure(const std::exception_ptr &failure) {
        const auto snapshot = make_plan_snapshot(consumer_revision(), "dag-contract");
        unsigned installations = 0;
        bool external_step = false;
        try {
            dag->replace_unstarted_tasks(snapshot, {1}, [&] {
                ++installations; external_step = true; std::rethrow_exception(failure);
            });
            FAIL() << "installation exception was swallowed";
        } catch (...) { EXPECT_EQ(std::current_exception(), failure); }
        EXPECT_TRUE(external_step); // Fail-stop does not promise callback rollback.
        EXPECT_EQ(installations, 1u);
        EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0, 1}));
        EXPECT_FALSE(dag->finished());
        EXPECT_THROW(dag->replace_unstarted_tasks(initial, {1}, [&] { ++installations; }), std::runtime_error);
        EXPECT_THROW(dag->replace_unstarted_tasks(plan, {1}, [&] { ++installations; }), std::runtime_error);
        EXPECT_EQ(installations, 1u);
        EXPECT_NO_THROW(outputs->require_active());
    }
};

TEST_F(DagInstallationContracts, MissingInstallerAndNullSnapshotRejectBeforeValidInstallation) {
    unsigned installations = 0;
    EXPECT_THROW(dag->replace_unstarted_tasks(initial, {1}, {}), std::runtime_error);
    EXPECT_THROW(dag->replace_unstarted_tasks(std::shared_ptr<const ExecutionPlanSnapshot>{}, {1},
        [&] { ++installations; }), std::runtime_error);
    EXPECT_EQ(installations, 0u);
    EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0, 1}));
    ASSERT_NO_FATAL_FAILURE(install_consumer(true, installations));
    EXPECT_EQ(installations, 1u);
}

TEST_F(DagInstallationContracts, InvalidReplacementDomainsNeverInstallOrSealTheWaitingDag) {
    struct Candidate { const char *name; ExecutionPlan plan; std::vector<uint32_t> revised; };
    auto empty = plan; empty.stages[1].tasks.clear();
    auto duplicate = plan; duplicate.stages[1].tasks[1].id = duplicate.stages[1].tasks[0].id;
    auto changed_parent = plan;
    for (auto &task : changed_parent.stages[1].tasks) for (auto &input : task.inputs)
        if (input.producer) input.producer->stage_id = 99;
    // These deliberately malformed values target the DAG's own pre-installation
    // domain guards; they are not asserted to be fully certified plans.
    const std::vector<Candidate> candidates{
        {"empty-domain", empty, {1}}, {"duplicate-task", duplicate, {1}},
        {"changed-parent", changed_parent, {1}}, {"unknown-stage", plan, {99}},
        {"duplicate-stage", plan, {1, 1}}
    };
    unsigned installations = 0;
    for (size_t index = 0; index < candidates.size(); ++index) {
        const auto &candidate = candidates[index]; SCOPED_TRACE(candidate.name);
        EXPECT_THROW(dag->replace_unstarted_tasks(candidate.plan, candidate.revised,
            [&] { ++installations; }), std::exception);
        EXPECT_EQ(installations, index);
        EXPECT_FALSE(dag->finished());
        ASSERT_NO_FATAL_FAILURE(install_consumer(index % 2 == 0, installations));
        EXPECT_EQ(installations, index + 1);
    }
}

TEST_F(DagInstallationContracts, OrdinaryInstallationExceptionIsPreservedAndPermanentlySealsTheDag) {
    installation_failure(std::make_exception_ptr(std::runtime_error("installation failed")));
}

TEST_F(DagInstallationContracts, CancelledInstallationIsPreservedAndPermanentlySealsTheDag) {
    installation_failure(std::make_exception_ptr(Cancelled()));
}

TEST_F(DagInstallationContracts, ExplicitAbortIsIdempotentAndRejectsBothReplacementEntrypoints) {
    for (bool cancelled : {false, true}) {
        SCOPED_TRACE(cancelled);
        DAGScheduler owner(initial, *outputs);
        owner.abort(cancelled); owner.abort(cancelled);
        unsigned installations = 0;
        EXPECT_THROW(owner.replace_unstarted_tasks(initial, {1}, [&] { ++installations; }), std::runtime_error);
        EXPECT_THROW(owner.replace_unstarted_tasks(plan, {1}, [&] { ++installations; }), std::runtime_error);
        EXPECT_EQ(installations, 0u);
        EXPECT_FALSE(owner.finished());
        EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0, 1}));
        EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0, 1}));
    }
}

TEST(OptionalPreparationContract, LimitBoundsAndDisabledPolicyHaveExplicitState) {
    const auto start = OptionalPreparation::Time{};
    EXPECT_THROW(OptionalPreparation(-1ms), std::invalid_argument);
    EXPECT_THROW(OptionalPreparation(1001ms), std::invalid_argument);
    OptionalPreparation disabled(0ms);
    EXPECT_FALSE(disabled.finished()); EXPECT_FALSE(disabled.deadline());
    EXPECT_TRUE(disabled.ready(start, start + 5s));
    EXPECT_TRUE(disabled.finished()); EXPECT_FALSE(disabled.deadline());
    OptionalPreparation maximum(1000ms);
    EXPECT_FALSE(maximum.ready(start, start + 5s));
    EXPECT_EQ(maximum.deadline(), std::optional<OptionalPreparation::Time>{start + 1000ms});
}

TEST(OptionalPreparationContract, AbsentPastAndCurrentHintsFinishWithoutArmingADeadline) {
    const auto start = OptionalPreparation::Time{};
    const std::vector<std::optional<OptionalPreparation::Time>> hints{std::nullopt, start - 1ms, start};
    for (const auto &hint : hints) {
        OptionalPreparation pending;
        EXPECT_TRUE(pending.ready(start, hint));
        EXPECT_TRUE(pending.finished()); EXPECT_FALSE(pending.deadline());
        EXPECT_TRUE(pending.ready(start + 1ms, start + 10s));
        EXPECT_FALSE(pending.deadline());
    }
}

TEST(OptionalPreparationContract, EarlierFirstDeadlineResumesAtItsExactBoundary) {
    const auto start = OptionalPreparation::Time{};
    OptionalPreparation pending(20ms);
    EXPECT_FALSE(pending.ready(start, start + 7ms));
    EXPECT_EQ(pending.deadline(), std::optional<OptionalPreparation::Time>{start + 7ms});
    EXPECT_FALSE(pending.ready(start + 6ms, start + 30ms));
    EXPECT_FALSE(pending.finished());
    EXPECT_TRUE(pending.ready(start + 7ms, start + 30ms));
    EXPECT_TRUE(pending.finished()); EXPECT_FALSE(pending.deadline());
}

TEST(OptionalPreparationContract, MovingRequestsCannotExtendTheFirstBoundedDeadline) {
    const auto start = OptionalPreparation::Time{};
    OptionalPreparation pending;
    EXPECT_FALSE(pending.ready(start, start + 5s));
    EXPECT_EQ(pending.deadline(), std::optional<OptionalPreparation::Time>{start + 1000ms});
    EXPECT_FALSE(pending.ready(start + 1ms, start + 6s));
    EXPECT_FALSE(pending.ready(start + 999ms, start + 7s));
    EXPECT_EQ(pending.deadline(), std::optional<OptionalPreparation::Time>{start + 1000ms});
    EXPECT_TRUE(pending.ready(start + 1000ms, start + 8s));
    EXPECT_TRUE(pending.finished()); EXPECT_FALSE(pending.deadline());
}

TEST(OptionalPreparationContract, RemovingAHintCompletesPendingPreparationImmediately) {
    const auto start = OptionalPreparation::Time{};
    OptionalPreparation pending(20ms);
    ASSERT_FALSE(pending.ready(start, start + 20ms));
    EXPECT_TRUE(pending.ready(start + 1ms, std::nullopt));
    EXPECT_TRUE(pending.finished()); EXPECT_FALSE(pending.deadline());
    EXPECT_TRUE(pending.ready(start + 2ms, start + 10s));
    EXPECT_FALSE(pending.deadline());
}

TEST(OptionalPreparationContract, ANewlyExpiredHintCompletesBeforeTheOriginalDeadline) {
    const auto start = OptionalPreparation::Time{};
    OptionalPreparation pending;
    ASSERT_FALSE(pending.ready(start, start + 500ms));
    EXPECT_TRUE(pending.ready(start + 1ms, start + 1ms));
    EXPECT_TRUE(pending.finished()); EXPECT_FALSE(pending.deadline());
    EXPECT_TRUE(pending.ready(start + 2ms, start + 10s));
}

TEST(OptionalPreparationContract, IndependentObjectsDoNotShareDeadlineOrCompletion) {
    const auto start = OptionalPreparation::Time{};
    OptionalPreparation first(10ms), second(30ms);
    EXPECT_FALSE(first.ready(start, start + 100ms));
    EXPECT_FALSE(second.ready(start, start + 5ms));
    EXPECT_EQ(first.deadline(), std::optional<OptionalPreparation::Time>{start + 10ms});
    EXPECT_EQ(second.deadline(), std::optional<OptionalPreparation::Time>{start + 5ms});
    EXPECT_TRUE(second.ready(start + 5ms, start + 100ms));
    EXPECT_FALSE(first.ready(start + 6ms, start + 100ms));
    EXPECT_FALSE(first.finished());
    EXPECT_TRUE(first.ready(start + 10ms, start + 100ms));
    EXPECT_TRUE(first.finished()); EXPECT_TRUE(second.finished());
}

class StageOutputLifecycleContracts : public DagInstallationContracts {
protected:
    SelectedStageOutput output(uint32_t task, uint32_t attempt = 0) const {
        ResultManifest manifest{{"dag-contract", 0, task, attempt}, {}};
        for (uint32_t bucket = 0; bucket < 2; ++bucket) {
            const auto key = remote_task_key(manifest.identity) + output_suffix(0, bucket);
            manifest.outputs.push_back({bucket, std::filesystem::path("/objects") / key,
                bucket + 2, (bucket + 1) * 10});
        }
        return test::selected_output(manifest);
    }
    void expect_both_identities(const TaskIdentity &first, const TaskIdentity &second) const {
        const auto identities = outputs->stage_identities(0);
        ASSERT_EQ(identities.size(), 2u);
        EXPECT_NE(std::find(identities.begin(), identities.end(), first), identities.end());
        EXPECT_NE(std::find(identities.begin(), identities.end(), second), identities.end());
    }
};

TEST_F(StageOutputLifecycleContracts, PendingCollectAndCommitAreDistinctPublicationSteps) {
    const auto first = output(0), second = output(1);
    outputs->selected(first);
    EXPECT_EQ(outputs->find(0, 0), nullptr);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0, 1}));
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{first.local.identity}));
    EXPECT_FALSE(outputs->ready(0));
    EXPECT_THROW(outputs->commit(0), std::runtime_error);
    outputs->collect(0, {first.local});
    ASSERT_NE(outputs->find(0, 0), nullptr);
    EXPECT_EQ(outputs->find(0, 0)->local.identity, first.local.identity);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{1}));
    EXPECT_THROW(outputs->commit(0), std::runtime_error);
    EXPECT_FALSE(outputs->ready(0));
    EXPECT_THROW(outputs->completed(0), std::invalid_argument);
    outputs->selected(second); outputs->collect(0, {second.local});
    EXPECT_TRUE(outputs->missing(0).empty());
    EXPECT_FALSE(outputs->ready(0));
    outputs->commit(0, 7);
    const auto snapshot = outputs->materialization_snapshot(0);
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(outputs->ready(0));
    EXPECT_EQ(snapshot->generation, 1u);
    EXPECT_EQ(snapshot->statistics.port_partitions.at({0, 0}).rows, 4u);
    EXPECT_EQ(snapshot->statistics.port_partitions.at({0, 1}).rows, 6u);
    EXPECT_EQ(snapshot->statistics.port_partitions.at({0, 0}).stored_bytes, 20u);
    EXPECT_EQ(snapshot->statistics.port_partitions.at({0, 1}).stored_bytes, 40u);
    outputs->commit(0, 7);
    EXPECT_EQ(outputs->materialization_snapshot(0), snapshot);
    EXPECT_EQ(outputs->completed(0).size(), 2u);
}

TEST_F(StageOutputLifecycleContracts, DuplicatePendingAndForeignQueryCannotReplaceTheQueuedReceipt) {
    const auto first = output(0);
    outputs->selected(first);
    auto changed = first;
    changed.local.outputs[0].rows = 999;
    changed.sha256[0] = std::string(64, 'c');
    EXPECT_THROW(outputs->selected(changed), std::runtime_error);
    auto foreign = output(1); foreign.local.identity.query_id = "foreign";
    EXPECT_THROW(outputs->selected(foreign), std::runtime_error);
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{first.local.identity}));
    EXPECT_EQ(outputs->find(0, 0), nullptr);
    outputs->collect(0, {first.local});
    const auto *accepted = outputs->find(0, 0);
    ASSERT_NE(accepted, nullptr);
    EXPECT_EQ(accepted->local.outputs[0].rows, 2u);
    EXPECT_EQ(accepted->sha256[0], std::string(64, 'b'));
    const auto second = output(1);
    outputs->selected(second); outputs->collect(0, {second.local}); outputs->commit(0);
    EXPECT_EQ(outputs->materialization_snapshot(0)->generation, 1u);
}

TEST_F(StageOutputLifecycleContracts, CollectRequiresMatchingPendingIdentityAndScopeAndAllowsExactReplay) {
    const auto first = output(0), second = output(1);
    outputs->selected(first);
    auto foreign = first.local; foreign.identity.query_id = "foreign";
    auto wrong_attempt = first.local; ++wrong_attempt.identity.attempt_id;
    EXPECT_THROW(outputs->collect(0, {foreign}), std::runtime_error);
    EXPECT_THROW(outputs->collect(1, {first.local}), std::runtime_error);
    EXPECT_THROW(outputs->collect(0, {wrong_attempt}), std::runtime_error);
    EXPECT_THROW(outputs->collect(0, {second.local}), std::runtime_error);
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{first.local.identity}));
    EXPECT_EQ(outputs->find(0, 0), nullptr);
    outputs->collect(0, {first.local});
    const auto *accepted = outputs->find(0, 0);
    ASSERT_NE(accepted, nullptr);
    EXPECT_THROW(outputs->collect(0, {first.local}), std::runtime_error);
    EXPECT_EQ(outputs->find(0, 0), accepted);
    outputs->selected(first); outputs->collect(0, {first.local});
    EXPECT_EQ(outputs->find(0, 0), accepted);
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{first.local.identity}));
    outputs->selected(second); outputs->collect(0, {second.local}); outputs->commit(0);
    EXPECT_EQ(outputs->materialization_snapshot(0)->generation, 1u);
}

TEST_F(StageOutputLifecycleContracts, CollectCannotRewritePendingMetadataUsingTheNotificationPayload) {
    const auto first = output(0), second = output(1);
    outputs->selected(first); outputs->selected(second);
    auto notification = first.local;
    notification.outputs.clear(); notification.table_output = true;
    // collect consumes identities from the notification; the pending scheduler
    // selection remains the source of output locations, rows, bytes and hashes.
    outputs->collect(0, {notification, second.local});
    const auto *accepted = outputs->find(0, 0);
    ASSERT_NE(accepted, nullptr);
    EXPECT_FALSE(accepted->local.table_output);
    ASSERT_EQ(accepted->local.outputs.size(), 2u);
    EXPECT_EQ(accepted->local.outputs[0].rows, 2u);
    EXPECT_EQ(accepted->local.outputs[0].bytes, 10u);
    EXPECT_EQ(accepted->sources[0].key, first.sources[0].key);
    EXPECT_EQ(accepted->sha256[0], std::string(64, 'b'));
    outputs->commit(0);
    EXPECT_EQ(outputs->materialization_snapshot(0)->statistics.port_partitions.at({0, 0}).rows, 4u);
}

TEST_F(StageOutputLifecycleContracts, CollectFailureKeepsAcceptedPrefixAndUnconsumedSibling) {
    const auto first = output(0), second = output(1);
    outputs->selected(first); outputs->selected(second);
    auto absent = second.local; absent.identity.task_id = 99;
    EXPECT_THROW(outputs->collect(0, {first.local, absent}), std::runtime_error);
    const auto *accepted = outputs->find(0, 0);
    ASSERT_NE(accepted, nullptr);
    EXPECT_EQ(outputs->find(0, 1), nullptr);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{1}));
    expect_both_identities(first.local.identity, second.local.identity);
    EXPECT_FALSE(outputs->ready(0));
    outputs->collect(0, {second.local});
    EXPECT_EQ(outputs->find(0, 0), accepted);
    outputs->commit(0);
    EXPECT_EQ(outputs->materialization_snapshot(0)->generation, 1u);
}

TEST_F(StageOutputLifecycleContracts, PendingInvalidationUsesExactAttemptAndPreservesAcceptedSibling) {
    const auto first = output(0), second = output(1);
    outputs->selected(first); outputs->register_selected(second);
    const auto *sibling = outputs->find(0, 1);
    ASSERT_NE(sibling, nullptr);
    expect_both_identities(first.local.identity, second.local.identity);
    auto future = first.local.identity; ++future.attempt_id;
    auto foreign = first.local.identity; foreign.query_id = "foreign";
    EXPECT_FALSE(outputs->invalidate(future));
    EXPECT_FALSE(outputs->invalidate(foreign));
    expect_both_identities(first.local.identity, second.local.identity);
    EXPECT_TRUE(outputs->invalidate(first.local.identity));
    EXPECT_FALSE(outputs->invalidate(first.local.identity));
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{second.local.identity}));
    EXPECT_EQ(outputs->find(0, 1), sibling);
    EXPECT_THROW(outputs->collect(0, {first.local}), std::runtime_error);
    const auto repaired = output(0, 1);
    outputs->selected(repaired); outputs->collect(0, {repaired.local}); outputs->commit(0);
    EXPECT_EQ(outputs->find(0, 1), sibling);
    ASSERT_NE(outputs->find(0, 0), nullptr);
    EXPECT_EQ(outputs->find(0, 0)->local.identity, repaired.local.identity);
    EXPECT_EQ(outputs->materialization_snapshot(0)->generation, 1u);
}

TEST_F(StageOutputLifecycleContracts, PendingSelectionBlocksJobBoundaryAndOnlyItsOwnStageRevision) {
    const auto first = output(0), second = output(1);
    outputs->selected(first);
    auto next = consumer_revision(); next.stages.back().id = 2; next.result_stage = 2;
    const auto next_job = make_plan_snapshot(next, "dag-contract");
    EXPECT_THROW(outputs->begin_job(next_job), std::runtime_error);
    EXPECT_THROW(outputs->replace_unstarted_tasks(plan, {0}), std::runtime_error);
    EXPECT_EQ(outputs->stage_identities(0), (std::vector<TaskIdentity>{first.local.identity}));
    EXPECT_EQ(outputs->find(0, 0), nullptr);
    EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0, 1}));
    outputs->replace_unstarted_tasks(consumer_revision(), {1});
    EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0}));
    outputs->collect(0, {first.local});
    outputs->selected(second); outputs->collect(0, {second.local}); outputs->commit(0);
    const auto old = outputs->materialization_snapshot(0);
    const auto *owner = outputs->find(0, 0);
    outputs->begin_job(next_job);
    EXPECT_FALSE(outputs->ready(0));
    EXPECT_EQ(outputs->find(0, 0), owner);
    outputs->commit(0);
    EXPECT_EQ(outputs->materialization_snapshot(0)->generation, old->generation + 1);
    EXPECT_EQ(old->generation, 1u);
    EXPECT_EQ(outputs->missing(2), (std::vector<uint32_t>{0}));
    EXPECT_EQ(outputs->inputs(2).size(), 2u);
}

TEST_F(StageOutputLifecycleContracts, WorkerLookupFiltersPendingAndAcceptedByAllRegistrationIdentityFields) {
    const auto first = output(0), second = output(1);
    outputs->selected(first); outputs->register_selected(second);
    const auto matches = outputs->on_worker(first.worker);
    ASSERT_EQ(matches.size(), 2u);
    EXPECT_NE(std::find(matches.begin(), matches.end(), first.local.identity), matches.end());
    EXPECT_NE(std::find(matches.begin(), matches.end(), second.local.identity), matches.end());
    for (unsigned mode = 0; mode < 3; ++mode) {
        auto other = first.worker;
        if (mode == 0) ++other.endpoint.port;
        if (mode == 1) other.incarnation += "-other";
        if (mode == 2) other.registration += "-other";
        EXPECT_TRUE(outputs->on_worker(other).empty());
    }
    auto advisory = first.worker; advisory.slots = 99; advisory.worker_id = "display-id";
    EXPECT_EQ(outputs->on_worker(advisory).size(), 2u);
    outputs->collect(0, {first.local}); outputs->commit(0);
    EXPECT_EQ(outputs->on_worker(first.worker).size(), 2u);
}

TEST_F(StageOutputLifecycleContracts, RetirementFencesInputViewsAndReleaseDropsPendingAndAcceptedOwners) {
    const auto first = output(0), second = output(1);
    outputs->selected(first); outputs->register_selected(second);
    EXPECT_THROW(outputs->release(), std::invalid_argument);
    expect_both_identities(first.local.identity, second.local.identity);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0}));
    outputs->collect(0, {first.local}); outputs->commit(0);
    const ResultManifest consumer{{"dag-contract", 1, 0, 0}, {{0, "/objects/pending-result", 4, 30}}};
    outputs->selected(test::selected_output(consumer));
    // Establish readable inputs before retirement, so a missing scope fence
    // cannot hide behind an unrelated incomplete-producer error.
    EXPECT_NO_THROW(outputs->input({0, 1, 0, 0}));
    EXPECT_EQ(outputs->inputs(1).size(), 2u);
    outputs->retire(); outputs->retire();
    EXPECT_THROW(outputs->input({0, 1, 0, 0}), std::invalid_argument);
    EXPECT_THROW(outputs->inputs(1), std::invalid_argument);
    EXPECT_THROW(outputs->begin_job(initial), std::invalid_argument);
    EXPECT_THROW(outputs->replace_unstarted_tasks(plan, {1}), std::invalid_argument);
    EXPECT_EQ(outputs->on_worker(first.worker).size(), 3u);
    outputs->release(); outputs->release();
    EXPECT_TRUE(outputs->on_worker(first.worker).empty());
    EXPECT_THROW(outputs->find(0, 1), std::invalid_argument);
    EXPECT_THROW(outputs->input({0, 1, 0, 0}), std::invalid_argument);
    EXPECT_THROW(outputs->require_active(), std::invalid_argument);
}


class StageInputLossContracts : public StageOutputLifecycleContracts {
protected:
    RemoteTask failed_consumer() const {
        RemoteTask failed;
        failed.spec.identity = {"dag-contract", 1, 0, 0};
        // The failed worker's concrete inputs are the selected producer sources,
        // in exactly the order of consumer task 0's two PlanInput entries.
        failed.files = {output(0).sources.at(0), output(1).sources.at(0)};
        return failed;
    }
    void publish_producers() {
        outputs->register_selected(output(0));
        outputs->register_selected(output(1));
        outputs->commit(0);
    }
};

TEST_F(StageInputLossContracts, ConcreteFailureReportsEachBoundProducerWithoutInvalidatingIt) {
    publish_producers();
    const auto failed = failed_consumer();
    const auto snapshot = outputs->materialization_snapshot(0);
    for (uint32_t index = 0; index < 2; ++index) {
        const auto *owner = outputs->find(0, index);
        const auto loss = outputs->input_lost(failed, index);
        ASSERT_TRUE(loss.has_value());
        EXPECT_EQ(loss->stage, 0u);
        ASSERT_TRUE(loss->identity.has_value());
        EXPECT_EQ(*loss->identity, output(index).local.identity);
        EXPECT_EQ(outputs->find(0, index), owner);
    }
    EXPECT_TRUE(outputs->ready(0));
    EXPECT_EQ(outputs->materialization_snapshot(0), snapshot);
    EXPECT_TRUE(outputs->missing(0).empty());
}

TEST_F(StageInputLossContracts, ConcreteFailureIgnoresStaleKeyAndEndpointIndependently) {
    publish_producers();
    const auto original = failed_consumer();
    for (bool change_key : {false, true}) {
        auto failed = original;
        if (change_key) failed.files[0].key += "-stale";
        else ++failed.files[0].owner.port;
        EXPECT_FALSE(outputs->input_lost(failed, 0).has_value());
        ASSERT_TRUE(outputs->input_lost(original, 0).has_value());
        EXPECT_TRUE(outputs->ready(0));
    }
}

TEST_F(StageInputLossContracts, MissingProducerReportsLineageStageWithoutInventingAnAttempt) {
    outputs->register_selected(output(1));
    const auto failed = failed_consumer();
    const auto loss = outputs->input_lost(failed, 0);
    ASSERT_TRUE(loss.has_value());
    EXPECT_EQ(loss->stage, 0u);
    EXPECT_FALSE(loss->identity.has_value());
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0}));
    const auto sibling = outputs->input_lost(failed, 1);
    ASSERT_TRUE(sibling.has_value());
    ASSERT_TRUE(sibling->identity.has_value());
    EXPECT_EQ(*sibling->identity, output(1).local.identity);
}

TEST_F(StageInputLossContracts, OldConcreteReceiptDoesNotInvalidateReplacementAttempt) {
    publish_producers();
    auto failed = failed_consumer();
    ASSERT_TRUE(outputs->invalidate(output(0).local.identity));
    const auto replacement = output(0, 1);
    outputs->register_selected(replacement); outputs->commit(0);
    const auto snapshot = outputs->materialization_snapshot(0);
    EXPECT_FALSE(outputs->input_lost(failed, 0).has_value());
    failed.files[0] = replacement.sources.at(0);
    const auto loss = outputs->input_lost(failed, 0);
    ASSERT_TRUE(loss.has_value());
    ASSERT_TRUE(loss->identity.has_value());
    EXPECT_EQ(*loss->identity, replacement.local.identity);
    EXPECT_EQ(outputs->materialization_snapshot(0), snapshot);
    EXPECT_TRUE(outputs->ready(0));
}

TEST_F(StageInputLossContracts, MalformedConcreteNotificationsRejectBeforeChangingSelections) {
    publish_producers();
    const auto original = failed_consumer();
    const auto snapshot = outputs->materialization_snapshot(0);
    auto foreign = original; foreign.spec.identity.query_id = "foreign-query";
    EXPECT_THROW(outputs->input_lost(foreign, 0), std::runtime_error);
    EXPECT_THROW(outputs->input_lost(original, 2), std::runtime_error);
    auto absent = original; absent.spec.identity.task_id = 99;
    EXPECT_THROW(outputs->input_lost(absent, 0), std::runtime_error);
    EXPECT_THROW(outputs->input_lost(original, 0, ShuffleBlockIdentity{}), std::runtime_error);
    // Producer task 0 reads external storage and has no recomputable parent.
    auto external = original; external.spec.identity.stage_id = 0;
    EXPECT_THROW(outputs->input_lost(external, 0), std::runtime_error);
    ASSERT_TRUE(outputs->input_lost(original, 0).has_value());
    EXPECT_EQ(outputs->materialization_snapshot(0), snapshot);
    EXPECT_TRUE(outputs->missing(0).empty());
}


class SharedInputLossContracts : public StageInputLossContracts {
protected:
    void SetUp() override {
        StageInputLossContracts::SetUp();
        if (HasFatalFailure()) return;
        for (auto &task : plan.stages.back().tasks) {
            task.inputs.resize(1);
            task.inputs.front().shuffle = SharedShuffleRead{0, 2, task.id + 1};
            task.input_ports.front().inputs = {0};
        }
        validate_plan(plan);
        dag.reset(); outputs.reset();
        initial = make_plan_snapshot(plan, "dag-contract");
        outputs = std::make_unique<StageOutputTracker>(initial, "dag-contract", initial->sha256(), root);
    }
    RemoteTask shared_failure() const {
        auto failed = failed_consumer(); failed.files.resize(1);
        RemoteShuffleRead read;
        read.input = 0; read.tracker = {"127.0.0.1", 9002}; read.snapshot = "bound-output-snapshot";
        read.stage = 0; read.port = 0; read.exchange = 1;
        read.map_begin = 0; read.map_end = 2; read.bucket_begin = 0; read.bucket_end = 1;
        failed.shuffle_reads = {read};
        return failed;
    }
    ShuffleBlockIdentity block(uint32_t task = 0) const {
        return {output(task).local.identity, output(task).worker.incarnation, 0, 0, "bound-output-snapshot"};
    }
};

TEST_F(SharedInputLossContracts, SharedReadCanReportEitherMapWithoutChangingMaterialization) {
    publish_producers();
    const auto snapshot = outputs->materialization_snapshot(0);
    const auto failed = shared_failure();
    for (uint32_t task = 0; task < 2; ++task) {
        const auto loss = outputs->input_lost(failed, 0, block(task));
        ASSERT_TRUE(loss.has_value());
        EXPECT_EQ(loss->stage, 0u);
        ASSERT_TRUE(loss->identity.has_value());
        EXPECT_EQ(*loss->identity, output(task).local.identity);
    }
    EXPECT_TRUE(outputs->ready(0));
    EXPECT_EQ(outputs->materialization_snapshot(0), snapshot);
}

TEST_F(SharedInputLossContracts, SharedReadRequiresBlockIdentityWithinSnapshotAndBucketDomain) {
    publish_producers();
    const auto failed = shared_failure();
    EXPECT_THROW(outputs->input_lost(failed, 0), std::runtime_error);
    for (unsigned mode = 0; mode < 6; ++mode) {
        SCOPED_TRACE(mode);
        auto invalid = block();
        if (mode == 0) invalid.snapshot += "-old";
        if (mode == 1) invalid.producer.query_id = "foreign";
        if (mode == 2) invalid.producer.stage_id = 1;
        if (mode == 3) invalid.port = 1;
        if (mode == 4) invalid.bucket = 1; // Exclusive upper bound.
        if (mode == 5) invalid.producer.task_id = 99;
        EXPECT_THROW(outputs->input_lost(failed, 0, invalid), std::runtime_error);
        ASSERT_TRUE(outputs->input_lost(failed, 0, block()).has_value());
        EXPECT_TRUE(outputs->ready(0));
    }
}

TEST_F(SharedInputLossContracts, SharedMapBoundsAreHalfOpenAndIndependentOfBlockAttempt) {
    publish_producers();
    auto failed = shared_failure();
    // Restrict the worker descriptor to the second map, as a split read does.
    failed.shuffle_reads[0].map_begin = 1;
    EXPECT_THROW(outputs->input_lost(failed, 0, block(0)), std::runtime_error);
    ASSERT_TRUE(outputs->input_lost(failed, 0, block(1)).has_value());
    failed.shuffle_reads[0].map_begin = 0;
    failed.shuffle_reads[0].map_end = 1;
    EXPECT_THROW(outputs->input_lost(failed, 0, block(1)), std::runtime_error);
    ASSERT_TRUE(outputs->input_lost(failed, 0, block(0)).has_value());
    EXPECT_TRUE(outputs->missing(0).empty());
}

TEST_F(SharedInputLossContracts, SharedReadIgnoresOldAttemptAndWorkerIncarnation) {
    publish_producers();
    const auto failed = shared_failure();
    auto old_attempt = block(); ++old_attempt.producer.attempt_id;
    auto old_worker = block(); old_worker.incarnation += "-old";
    EXPECT_FALSE(outputs->input_lost(failed, 0, old_attempt).has_value());
    EXPECT_FALSE(outputs->input_lost(failed, 0, old_worker).has_value());
    const auto current = outputs->input_lost(failed, 0, block());
    ASSERT_TRUE(current.has_value());
    ASSERT_TRUE(current->identity.has_value());
    EXPECT_EQ(*current->identity, output(0).local.identity);
    EXPECT_TRUE(outputs->ready(0));
}

TEST_F(SharedInputLossContracts, AbsentSharedMapReportsStageOnlyAndKeepsSibling) {
    outputs->register_selected(output(1));
    const auto failed = shared_failure();
    const auto loss = outputs->input_lost(failed, 0, block());
    ASSERT_TRUE(loss.has_value());
    EXPECT_EQ(loss->stage, 0u);
    EXPECT_FALSE(loss->identity.has_value());
    const auto sibling = outputs->input_lost(failed, 0, block(1));
    ASSERT_TRUE(sibling.has_value());
    ASSERT_TRUE(sibling->identity.has_value());
    EXPECT_EQ(*sibling->identity, output(1).local.identity);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0}));
}

TEST_F(StageInputLossContracts, CacheLookupRejectsBadLineageAndReturnsNoCacheForProducerInput) {
    const auto failed = failed_consumer();
    EXPECT_FALSE(outputs->cached_input(failed, 0).has_value());
    EXPECT_FALSE(outputs->cached_input(failed, 1).has_value());
    auto foreign = failed; foreign.spec.identity.query_id = "foreign";
    EXPECT_THROW(outputs->cached_input(foreign, 0), std::runtime_error);
    EXPECT_THROW(outputs->cached_input(failed, 2), std::runtime_error);
    auto absent = failed; absent.spec.identity.task_id = 99;
    EXPECT_THROW(outputs->cached_input(absent, 0), std::runtime_error);
    absent = failed; absent.files.push_back(failed.files[0]);
    EXPECT_THROW(outputs->cached_input(absent, 2), std::runtime_error);
    EXPECT_FALSE(outputs->cached_input(failed, 0).has_value());
}

TEST_F(StageInputLossContracts, CacheLookupPreservesFullGenerationAndPartitionIdentity) {
    auto cached = plan;
    auto &input = cached.stages.front().tasks.front().inputs.front();
    input.uri.clear(); input.cache = CachedPartitionRef{UINT64_C(4294967297), 7};
    const auto snapshot = make_plan_snapshot(cached, "dag-contract");
    StageOutputTracker tracker(snapshot, "dag-contract", snapshot->sha256(), root / "cached");
    auto failed = failed_consumer(); failed.spec.identity.stage_id = 0;
    const auto ref = tracker.cached_input(failed, 0);
    ASSERT_TRUE(ref.has_value());
    EXPECT_EQ(ref->generation, UINT64_C(4294967297));
    EXPECT_EQ(ref->partition, 7u);
    failed.spec.identity.task_id = 1;
    EXPECT_FALSE(tracker.cached_input(failed, 0).has_value());
    EXPECT_EQ(tracker.missing(0), (std::vector<uint32_t>{0, 1}));
}


TEST_F(StageInputLossContracts, ProvenEmptyConcreteBucketDoesNotRequestProducerRepair) {
    auto empty = output(0);
    empty.local.outputs[0].rows = 0; empty.local.outputs[0].bytes = 0;
    empty.sources[0].bytes = 0; empty.sha256[0] = fingerprint_bytes("").sha256;
    auto spec = plan_task_spec(plan, plan.stages.front(), plan.stages.front().tasks.front(),
        empty.local.identity, root / "producer");
    spec.sparse_shuffle = true;
    auto compact = OutputTracker::prepare_selected(spec, std::move(empty));
    ASSERT_TRUE(compact.is_compact_empty(0, 0));
    outputs->register_selected(std::move(compact));
    outputs->register_selected(output(1)); outputs->commit(0);
    auto failed = failed_consumer();
    EXPECT_FALSE(outputs->input_lost(failed, 0).has_value());
    const auto sibling = outputs->input_lost(failed, 1);
    ASSERT_TRUE(sibling.has_value());
    ASSERT_TRUE(sibling->identity.has_value());
    EXPECT_EQ(*sibling->identity, output(1).local.identity);
    EXPECT_TRUE(outputs->ready(0));
}

TEST_F(SharedInputLossContracts, ProvenEmptySharedBucketIsNotAnUnavailablePayload) {
    auto empty = output(0);
    empty.local.outputs[0].rows = 0; empty.local.outputs[0].bytes = 0;
    empty.sources[0].bytes = 0; empty.sha256[0] = fingerprint_bytes("").sha256;
    auto spec = plan_task_spec(plan, plan.stages.front(), plan.stages.front().tasks.front(),
        empty.local.identity, root / "producer");
    spec.sparse_shuffle = true;
    auto compact = OutputTracker::prepare_selected(spec, std::move(empty));
    ASSERT_TRUE(compact.is_compact_empty(0, 0));
    outputs->register_selected(std::move(compact));
    outputs->register_selected(output(1)); outputs->commit(0);
    const auto failed = shared_failure();
    EXPECT_FALSE(outputs->input_lost(failed, 0, block()).has_value());
    const auto sibling = outputs->input_lost(failed, 0, block(1));
    ASSERT_TRUE(sibling.has_value());
    ASSERT_TRUE(sibling->identity.has_value());
    EXPECT_EQ(*sibling->identity, output(1).local.identity);
    EXPECT_TRUE(outputs->ready(0));
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
