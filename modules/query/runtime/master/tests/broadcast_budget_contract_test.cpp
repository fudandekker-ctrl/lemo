#include "gtest_runner.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../src/query/broadcast_description.hpp"
#include <optional>
#include <vector>

namespace {
class BudgetEnvironment {
    const std::vector<std::string> names_{"LEMO_MASTER_BROADCAST_DESCRIPTION_BYTES",
        "LEMO_MASTER_BROADCAST_DESCRIPTION_PER_QUERY_BYTES"};
    std::vector<std::optional<std::string>> previous_;
public:
    BudgetEnvironment(const std::string &total, const std::string &query) {
        for (const auto &name : names_) {
            const auto *value = std::getenv(name.c_str());
            previous_.push_back(value ? std::optional<std::string>(value) : std::nullopt);
            unsetenv(name.c_str());
        }
        setenv(names_[0].c_str(), total.c_str(), 1);
        setenv(names_[1].c_str(), query.c_str(), 1);
    }
    ~BudgetEnvironment() {
        for (size_t i = 0; i < names_.size(); ++i) {
            if (previous_[i]) setenv(names_[i].c_str(), previous_[i]->c_str(), 1);
            else unsetenv(names_[i].c_str());
        }
    }
};
using Budget = lemo::master_detail::BroadcastDescriptionBudget;

TEST(BroadcastBudgetContracts, BroadcastDescriptionCreditsRetainQueryAndProcessBytes) {
    BudgetEnvironment environment("10", "6");
    Budget first, second;
    EXPECT_FALSE(first.acquire(0));
    auto retained = first.acquire(6); ASSERT_TRUE(retained);
    EXPECT_FALSE(first.acquire(1)); // Actual query quota, despite spare process bytes.
    EXPECT_FALSE(second.acquire(5)); // Another query shares the process quota.
    auto sibling = second.acquire(4); ASSERT_TRUE(sibling);
    EXPECT_FALSE(second.acquire(1));
    auto alias = retained; retained.reset();
    EXPECT_FALSE(second.acquire(1));
    alias.reset();
    auto recovered = first.acquire(6); ASSERT_TRUE(recovered);
    sibling.reset();
    auto spare = second.acquire(4); EXPECT_TRUE(spare);
}

TEST(BroadcastBudgetContracts, BroadcastDescriptionGroupCapsRecoverOnLastCreditRelease) {
    BudgetEnvironment environment("1048576", "1048576");
    std::vector<std::unique_ptr<Budget>> queries;
    std::vector<std::vector<std::shared_ptr<void>>> credits(4);
    for (size_t query = 0; query < 4; ++query) {
        queries.push_back(std::make_unique<Budget>());
        for (unsigned group = 0; group < 256; ++group) {
            auto credit = queries.back()->acquire(1); ASSERT_TRUE(credit);
            credits[query].push_back(std::move(credit));
        }
        EXPECT_FALSE(queries.back()->acquire(1));
    }
    Budget fifth;
    EXPECT_FALSE(fifth.acquire(1)); // Four real query accounts fill process group quota.
    credits[0].pop_back();
    auto recovered = fifth.acquire(1); ASSERT_TRUE(recovered);
    EXPECT_FALSE(queries[0]->acquire(1));
    recovered.reset();
    EXPECT_TRUE(queries[0]->acquire(1));
}

TEST(BroadcastBudgetContracts, BroadcastDescriptionBudgetRejectsInvalidSettingsAndSupportsDisable) {
    for (const auto &invalid : std::vector<std::string>{"-1", "nan", "0x10", "17179869185", "7x"}) {
        { BudgetEnvironment environment(invalid, "10"); EXPECT_THROW((Budget{}), std::invalid_argument); }
        { BudgetEnvironment environment("10", invalid); EXPECT_THROW((Budget{}), std::invalid_argument); }
    }
    { BudgetEnvironment environment("0", "10"); Budget disabled; EXPECT_FALSE(disabled.acquire(1)); }
    { BudgetEnvironment environment("10", "0"); Budget disabled; EXPECT_FALSE(disabled.acquire(1)); }
    { BudgetEnvironment environment("10", "10"); Budget valid; EXPECT_TRUE(valid.acquire(10)); }
}

TEST(BroadcastBudgetContracts, BroadcastDescriptionGroupingRetainsActualReadAndVariantIdentity) {
    BudgetEnvironment environment("67108864", "67108864");
    auto budget = std::make_shared<Budget>();
    lemo::master_detail::StageBroadcastDescriptions cache(budget, std::make_shared<const lemo::OutputTracker::InputSnapshot>());
    lemo::PlanTask planned; planned.id = 3;
    planned.inputs = {{"", {}, true, {}}};
    planned.input_ports = {{1, {0}, lemo::PartitionReadKind::Broadcast, 11}};
    lemo::TaskSpec spec; spec.identity = {"broadcast-description-query", 8, 3, 0};
    spec.native_fragment = lemo::test::native_dependency_fragment(1);
    auto *first = cache.prepare(planned, spec); ASSERT_NE(first, nullptr);
    EXPECT_TRUE(first->credit); EXPECT_GT(first->charge, 0U);
    EXPECT_FALSE(first->attempted); EXPECT_FALSE(first->description);
    EXPECT_TRUE(cache.inputs().empty());
    auto sibling = planned; sibling.id = 91; sibling.partition_id = 17;
    auto dynamic = spec; dynamic.identity.task_id = 91; dynamic.identity.attempt_id = 2;
    EXPECT_EQ(cache.prepare(sibling, dynamic), first);
    auto variant = planned; variant.native_variant = 1;
    auto *other_variant = cache.prepare(variant, spec); ASSERT_NE(other_variant, nullptr); EXPECT_NE(other_variant, first);
    auto exchange = planned; ++exchange.input_ports[0].exchange;
    auto *other_exchange = cache.prepare(exchange, spec); ASSERT_NE(other_exchange, nullptr); EXPECT_NE(other_exchange, first);
    auto read = planned; read.input_ports[0].read_group = 42;
    auto *other_read = cache.prepare(read, spec); ASSERT_NE(other_read, nullptr); EXPECT_NE(other_read, first);
}
TEST(BroadcastBudgetContracts, BroadcastDescriptionUnsupportedBindingsBypassWithoutPublishingGroup) {
    BudgetEnvironment environment("67108864", "67108864");
    auto budget = std::make_shared<Budget>();
    lemo::master_detail::StageBroadcastDescriptions cache(budget, std::make_shared<const lemo::OutputTracker::InputSnapshot>());
    lemo::PlanTask planned; planned.inputs = {{"", {}, true, {}}};
    planned.input_ports = {{1, {0}, lemo::PartitionReadKind::Broadcast, 11}};
    lemo::TaskSpec spec; spec.native_fragment = lemo::test::native_dependency_fragment(1);
    auto pairs = planned; pairs.input_ports[0].kind = lemo::PartitionReadKind::PartitionPairs;
    EXPECT_EQ(cache.prepare(pairs, spec), nullptr);
    auto ranged = planned; ranged.inputs[0].range = lemo::ParquetReadRange{0, 1};
    EXPECT_EQ(cache.prepare(ranged, spec), nullptr);
    auto uri = planned; uri.inputs[0].uri = "file:///metadata-only.parquet";
    EXPECT_EQ(cache.prepare(uri, spec), nullptr);
    auto nonempty = planned; nonempty.inputs[0].empty = false;
    EXPECT_EQ(cache.prepare(nonempty, spec), nullptr);
    auto unbounded = planned; unbounded.inputs.resize(4097);
    EXPECT_EQ(cache.prepare(unbounded, spec), nullptr);
    auto no_broadcast = planned; no_broadcast.input_ports[0].kind = lemo::PartitionReadKind::Source;
    EXPECT_EQ(cache.prepare(no_broadcast, spec), nullptr);
    EXPECT_EQ(cache.prepare(planned, {}), nullptr);
    auto wrong_schema = spec; wrong_schema.native_fragment->sources[0].port = 2;
    EXPECT_THROW(cache.prepare(planned, wrong_schema), std::runtime_error);
    EXPECT_NE(cache.prepare(planned, spec), nullptr);
    EXPECT_TRUE(cache.inputs().empty());
}

lemo::RemoteTask selected_broadcast_request(uint32_t attempt = 0) {
    lemo::RemoteTask task;
    task.spec.identity = {"broadcast-description-query", 8, 3, 0};
    task.spec.inputs = {{"/fixture/input.parquet", 128}};
    task.spec.output_directory = "/fixture/broadcast-output";
    task.spec.input_ports = {{1, {0}}};
    task.spec.output_ports = {{0, lemo::OutputLayout::Single, 1, 0, 0}};
    task.spec.native_fragment = lemo::test::native_dependency_fragment(1);
    task.registration = "registration";
    task.files = {{{"127.0.0.1", 9001}, "producer", 128, {"127.0.0.1", 9002},
        attempt ? "replacement-backup" : "backup", lemo::InputOrigin::ExchangeOutput}};
    task.input_sha256 = {{0, std::string(64, 'a')}}; task.broadcast_inputs = task.input_sha256;
    lemo::BroadcastObject object; object.id = std::string(64, 'b'); object.port = 1;
    object.schema = task.spec.native_fragment->sources[0].schema;
    object.blocks = {{0, {task.spec.identity.query_id, 7, 0, attempt}, "producer-incarnation", 0, 0}};
    object.version = lemo::broadcast_version(task, object); task.broadcasts = {object};
    task.broadcast_metadata_eligible = true;
    return task;
}
lemo::OutputTracker::InputSnapshot selected_snapshot(const lemo::RemoteTask &task) {
    auto output = std::make_shared<lemo::SelectedTaskOutput>();
    output->local.identity = task.broadcasts[0].blocks[0].producer;
    output->local.outputs = {{0, "/producer", 1, 128, 0}};
    output->sources = task.files; output->sha256 = {task.input_sha256.at(0)};
    output->worker.endpoint = task.files[0].owner; output->worker.incarnation = "producer-incarnation";
    output->output_indices[std::make_pair(0, 0)] = 0;
    return {{{7, 0}, output}};
}
lemo::PlanTask selected_broadcast_plan() {
    lemo::PlanTask planned; planned.id = 3;
    planned.inputs = {{"", lemo::ProducerPartition{7, 0, 0, 0}, false, {}}};
    planned.input_ports = {{1, {0}, lemo::PartitionReadKind::Broadcast, 11}};
    return planned;
}
TEST(BroadcastBudgetContracts, InsufficientCreditsSkipDescriptionForEligibleInput) {
    const auto task = selected_broadcast_request();
    auto selection = std::make_shared<const lemo::OutputTracker::InputSnapshot>(selected_snapshot(task));
    const auto planned = selected_broadcast_plan();
    for (const auto *limit : {"0", "100", "67108864"}) {
        SCOPED_TRACE(limit);
        BudgetEnvironment environment("67108864", limit);
        lemo::master_detail::StageBroadcastDescriptions descriptions(std::make_shared<Budget>(), selection);
        EXPECT_EQ(descriptions.prepare(planned, task.spec) != nullptr, std::string(limit) == "67108864");
    }
}
TEST(BroadcastBudgetContracts, SharedSelectionRetainsReadsWithoutRetainingFactoryCredits) {
    using Descriptions = lemo::master_detail::StageBroadcastDescriptions;
    using Inputs = lemo::OutputTracker::InputSnapshot;
    BudgetEnvironment environment("67108864", "67108864");
    auto budget = std::make_shared<Budget>();
    EXPECT_THROW((void)Descriptions(budget, nullptr), std::invalid_argument);
    auto task = selected_broadcast_request();
    const auto canonical = lemo::encode_remote_task(task);
    auto selection = std::make_shared<const Inputs>(selected_snapshot(task));
    std::weak_ptr<const Inputs> weak_selection = selection;
    std::weak_ptr<const lemo::SelectedTaskOutput> weak_output = selection->at({7, 0});
    auto factory = std::make_shared<Descriptions>(budget, selection);
    std::weak_ptr<Descriptions> weak_factory = factory;
    EXPECT_EQ(&factory->inputs(), selection.get());
    auto *entry = factory->prepare(selected_broadcast_plan(), task.spec); ASSERT_NE(entry, nullptr);
    factory->publish(*entry, task); ASSERT_TRUE(task.broadcast_description);
    // Exercise RemoteTask's sender-local reading hold independently of the
    // mutable factory and its metadata credits. Coordinator also pins Views.
    task.shuffle_snapshot_hold = selection;
    EXPECT_EQ(lemo::encode_remote_task(task), canonical);
    selection.reset(); factory.reset();
    EXPECT_TRUE(weak_factory.expired());
    EXPECT_FALSE(weak_selection.expired()); EXPECT_FALSE(weak_output.expired());
    EXPECT_FALSE(budget->acquire(67108864)); // Published description still owns its credit.
    task.broadcast_description.reset();
    auto recovered = budget->acquire(67108864);
    EXPECT_TRUE(recovered); // The read hold does not own broadcast credits.
    EXPECT_FALSE(weak_selection.expired()); EXPECT_FALSE(weak_output.expired());
    task.shuffle_snapshot_hold.reset();
    EXPECT_TRUE(weak_selection.expired()); EXPECT_TRUE(weak_output.expired());
}
TEST(BroadcastBudgetContracts, BroadcastPublicationRetainsImmutableSelectedProducerAcrossRecompute) {
    BudgetEnvironment environment("67108864", "67108864");
    auto budget = std::make_shared<Budget>();
    auto task = selected_broadcast_request(); const auto canonical = lemo::encode_remote_task(task);
    const auto planned = selected_broadcast_plan();
    const auto selection = std::make_shared<const lemo::OutputTracker::InputSnapshot>(selected_snapshot(task));
    lemo::master_detail::StageBroadcastDescriptions original(budget, selection);
    EXPECT_EQ(&original.inputs(), selection.get());
    auto *entry = original.prepare(planned, task.spec); ASSERT_NE(entry, nullptr);
    original.publish(*entry, task);
    ASSERT_TRUE(entry->description); EXPECT_TRUE(entry->attempted);
    EXPECT_EQ(task.broadcast_description, entry->description); EXPECT_TRUE(entry->description->covers(0));
    EXPECT_EQ(lemo::encode_remote_task(task), canonical);
    auto dynamic = task; dynamic.spec.identity.task_id = 91; dynamic.spec.identity.attempt_id = 2;
    dynamic.broadcasts.clear(); dynamic.broadcast_description.reset();
    dynamic.spec.inputs.assign(1, {}); dynamic.files.assign(1, {});
    lemo::apply_shared_broadcast_description(dynamic, entry->description);
    EXPECT_EQ(dynamic.spec.identity.task_id, 91U); EXPECT_EQ(dynamic.spec.identity.attempt_id, 2U);
    EXPECT_EQ(dynamic.files[0].fallback_key, "backup");
    EXPECT_EQ(dynamic.broadcasts[0].blocks[0].producer.attempt_id, 0U);
    auto replacement = selected_broadcast_request(1);
    const auto replacement_selection = std::make_shared<const lemo::OutputTracker::InputSnapshot>(selected_snapshot(replacement));
    lemo::master_detail::StageBroadcastDescriptions recomputed(budget, replacement_selection);
    EXPECT_EQ(&recomputed.inputs(), replacement_selection.get());
    EXPECT_NE(&original.inputs(), &recomputed.inputs());
    auto *fresh = recomputed.prepare(planned, replacement.spec); ASSERT_NE(fresh, nullptr);
    recomputed.publish(*fresh, replacement); ASSERT_TRUE(fresh->description);
    EXPECT_NE(fresh->description, entry->description);
    EXPECT_NE(replacement.broadcasts[0].version, task.broadcasts[0].version);
    EXPECT_EQ(original.inputs().at({7, 0})->local.identity.attempt_id, 0U);
    EXPECT_EQ(recomputed.inputs().at({7, 0})->local.identity.attempt_id, 1U);
    EXPECT_EQ(task.files[0].fallback_key, "backup");
    EXPECT_EQ(replacement.files[0].fallback_key, "replacement-backup");
}
TEST(BroadcastBudgetContracts, BroadcastPublicationPropagatesFullRequestProofFailure) {
    BudgetEnvironment environment("67108864", "67108864");
    auto task = selected_broadcast_request();
    lemo::master_detail::StageBroadcastDescriptions cache(std::make_shared<Budget>(), std::make_shared<const lemo::OutputTracker::InputSnapshot>(selected_snapshot(task)));
    auto *entry = cache.prepare(selected_broadcast_plan(), task.spec); ASSERT_NE(entry, nullptr);
    task.broadcasts[0].version = std::string(64, 'c');
    try { cache.publish(*entry, task); FAIL() << "invalid request accepted"; }
    catch (const std::runtime_error &error) { EXPECT_NE(std::string(error.what()).find("network protocol:"), std::string::npos); }
    EXPECT_TRUE(entry->attempted); EXPECT_FALSE(entry->description); EXPECT_FALSE(task.broadcast_description);
}
}
