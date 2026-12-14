#include "gtest_runner.hpp"
#include "lemo/execution/datasources/file_format_writer.hpp"
#include <stdexcept>
#include <utility>
#include <duckdb/common/allocator.hpp>
#include <functional>
#include <tuple>

namespace {
namespace ds = lemo::execution::datasources;

// Host-side observations only: no filesystem, candidate selection, program
// authentication, data projection or durable publication is implemented here.
struct Calls {
    int opens = 0, closes = 0, commits = 0, aborts = 0, polls = 0;
    std::exception_ptr setup_error, close_error, abort_error;
    std::exception_ptr append_error;
    std::vector<std::tuple<std::string, size_t, size_t>> appended;
    std::vector<std::pair<std::exception_ptr, std::exception_ptr>> secondary;
};
class EmptyInput final : public lemo::NativeBatchIterator {
public:
    bool has_next() override { return false; }
    std::shared_ptr<duckdb::DataChunk> next() override { throw std::out_of_range("empty input"); }
    void close() override {
        ++closes;
        if (close_error) std::rethrow_exception(close_error);
    }
    int closes = 0;
    std::exception_ptr close_error;
};
class Output final : public ds::NativeFileOutputWriter {
public:
    Output(Calls &calls, std::string path) : calls_(calls), path_(std::move(path)) {}
    const std::string &path() const override { return path_; }
    void append(const duckdb::DataChunk &, size_t offset, size_t count) override {
        if (calls_.append_error) std::rethrow_exception(calls_.append_error);
        calls_.appended.emplace_back(path_, offset, count);
    }
    void close() override {
        ++calls_.closes;
        if (calls_.close_error) std::rethrow_exception(calls_.close_error);
    }
private:
    Calls &calls_;
    std::string path_;
};
class Files final : public ds::WriteFileStatsSource {
public:
    std::optional<int64_t> file_size(const std::string &) const override {
        throw std::logic_error("empty stats must not inspect files");
    }
    std::optional<std::string> file_length_xattr(const std::string &, const std::string &) const override {
        throw std::logic_error("empty stats must not inspect xattrs");
    }
};
class Host final : public ds::FileWriteTaskHost {
public:
    Calls calls;
    std::exception_ptr authentication_error;
    int authentications = 0, setups = 0;
    uint32_t partition = 1;
    ds::TaskCommitMessage message{"job", {}, "candidate", "digest"};
    std::vector<ds::FileNameSpec> names;
    std::function<std::vector<ds::NativeWriteBatch>(duckdb::DataChunk &)> route;
    std::function<lemo::NativeBatchIteratorPtr(lemo::NativeBatchIteratorPtr)> sorter;
    std::function<std::vector<std::unique_ptr<ds::WriteTaskStatsTracker>>()> stats_factory;
    int projections = 0;
    int sorts = 0;
    std::vector<std::optional<std::string>> partitions, absolute_locations;
    void validate_attempt(lemo::TaskContext &, const ds::FileWriteTaskIdentity &,
            const ds::NativeWriteJobDescription &) override {
        ++authentications;
        if (authentication_error) std::rethrow_exception(authentication_error);
        throw std::logic_error("fixture cannot authenticate a native program");
    }
    uint32_t partition_index(const ds::FileWriteTaskIdentity &) const override { return partition; }
    void setup_task(const ds::FileWriteTaskIdentity &, const ds::NativeWriteJobDescription &) override {
        ++setups;
        if (calls.setup_error) std::rethrow_exception(calls.setup_error);
    }
    ds::TaskCommitMessage commit_task(const ds::FileWriteTaskIdentity &,
            const ds::NativeWriteJobDescription &) override { ++calls.commits; return message; }
    void abort_task(const ds::FileWriteTaskIdentity &, const ds::NativeWriteJobDescription &) override {
        ++calls.aborts;
        if (calls.abort_error) std::rethrow_exception(calls.abort_error);
    }
    std::string new_task_temp_file(const ds::FileWriteTaskIdentity &, const ds::NativeWriteJobDescription &,
            const std::optional<std::string> &partition_path, const std::optional<std::string> &absolute,
            const ds::FileNameSpec &name) override {
        names.push_back(name);
        partitions.push_back(partition_path);
        absolute_locations.push_back(absolute);
        return "candidate-path-" + std::to_string(names.size());
    }
    std::string file_extension(const ds::NativeWriteJobDescription &,
            const ds::FileWriteTaskIdentity &) const override { return ".test"; }
    std::unique_ptr<ds::NativeFileOutputWriter> new_output_writer(const ds::NativeWriteJobDescription &,
            const ds::FileWriteTaskIdentity &, const std::string &path) override {
        ++calls.opens;
        return std::make_unique<Output>(calls, path);
    }
    std::vector<ds::NativeWriteBatch> project_and_route(const ds::NativeWriteJobDescription &,
            duckdb::DataChunk &batch) override {
        ++projections;
        if (!route) throw std::logic_error("empty input must not project");
        return route(batch);
    }
    lemo::NativeBatchIteratorPtr sort_remaining(const ds::NativeWriteJobDescription &,
            const ds::NativeConcurrentOutputWriterSpec &, lemo::NativeBatchIteratorPtr input) override {
        ++sorts;
        if (!sorter) throw std::logic_error("fixture has no native sorter");
        return sorter(std::move(input));
    }
    const ds::WriteFileStatsSource &file_stats_source() const override { return files_; }
    std::vector<std::unique_ptr<ds::WriteTaskStatsTracker>> native_task_stats(lemo::TaskContext &,
            const ds::FileWriteTaskIdentity &, const std::vector<ds::NativeWriteStatsSpec> &) override {
        return stats_factory ? stats_factory() : std::vector<std::unique_ptr<ds::WriteTaskStatsTracker>>{};
    }
    [[noreturn]] void rethrow_write_error(const std::string &, std::exception_ptr error) override {
        std::rethrow_exception(error);
    }
    void update_custom_metrics() override { ++calls.polls; }
    int64_t monotonic_time_ms() const override { return 17; }
    void record_secondary_failure(std::exception_ptr primary, std::exception_ptr cleanup) noexcept override {
        calls.secondary.emplace_back(primary, cleanup);
    }
private:
    Files files_;
};
std::shared_ptr<lemo::TaskContextImpl> source_context(int32_t partition = 1) {
    return std::make_shared<lemo::TaskContextImpl>(7, 2, partition, (int64_t(1) << 40) + 9, 3, 4,
        nullptr, std::make_shared<lemo::LocalProperties>(), nullptr, nullptr, 1);
}
ds::NativeWriteJobDescription description() {
    ds::NativeWriteJobDescription result;
    result.uuid = "job";
    result.path = "job-path";
    return result;
}
template<class Action> std::exception_ptr failure(Action action) {
    try { action(); } catch (...) { return std::current_exception(); }
    return {};
}
class BatchInput final : public lemo::NativeBatchIterator {
public:
    explicit BatchInput(std::shared_ptr<duckdb::DataChunk> batch) : batch_(std::move(batch)) {}
    bool has_next() override { return !consumed_; }
    std::shared_ptr<duckdb::DataChunk> next() override {
        if (consumed_) throw std::out_of_range("batch input exhausted");
        consumed_ = true;
        return batch_;
    }
    void close() override { ++closes; if (close_error) std::rethrow_exception(close_error); }
    int closes = 0;
    std::exception_ptr close_error;
private:
    std::shared_ptr<duckdb::DataChunk> batch_;
    bool consumed_ = false;
};
std::shared_ptr<duckdb::DataChunk> batch(size_t rows,
        std::vector<duckdb::LogicalType> types = {duckdb::LogicalType::BIGINT}) {
    auto result = std::make_shared<duckdb::DataChunk>();
    result->Initialize(duckdb::Allocator::DefaultAllocator(),
        duckdb::vector<duckdb::LogicalType>(types.begin(), types.end()));
    result->SetCardinality(rows);
    return result;
}
ds::NativeWriteJobDescription typed_description() {
    auto result = description();
    result.all_schema.fields.push_back({"value", duckdb::LogicalType::BIGINT, true, {}, {}});
    result.data_schema = result.all_schema;
    result.data_ordinals = {0};
    return result;
}
std::vector<ds::NativeWriteBatch> reference_batch(duckdb::DataChunk &input) {
    auto view = std::make_shared<duckdb::DataChunk>();
    view->InitializeEmpty(input.GetTypes());
    view->Reference(input);
    return {{0, view, {}, {}, {}, {}}};
}

TEST(FileWriteTaskContract, CapturesOriginalIdentityWithoutInventingSourceCoordinates) {
    const auto source = source_context();
    const auto original = ds::FileWriteTaskIdentity::capture(*source, "tracker");
    ASSERT_TRUE(original.source);
    EXPECT_EQ(original.domain, lemo::TaskContextDomain::SourceTask);
    EXPECT_EQ(original.job_tracker_id, "tracker");
    EXPECT_EQ(original.source->stage, 7);
    EXPECT_EQ(original.source->partition, 1);
    EXPECT_EQ(original.source->attempt, 9);
    EXPECT_FALSE(original.native);
    lemo::TaskContextImpl native(lemo::NativeExecutionIdentity{"query", 11, 23, 31},
        lemo::NativeCancellationView{[] { return false; }, [] {}});
    const auto captured = ds::FileWriteTaskIdentity::capture(native, "native-tracker");
    EXPECT_FALSE(captured.source);
    ASSERT_TRUE(captured.native);
    EXPECT_EQ(captured.domain, lemo::TaskContextDomain::NativeExecution);
    EXPECT_EQ(captured.native->query_id, "query");
    EXPECT_EQ(captured.native->stage_id, 11U);
    EXPECT_EQ(captured.native->task_id, 23U);
    EXPECT_EQ(captured.native->attempt_id, 31U);
}

TEST(FileWriteTaskContract, EmptyNonzeroPartitionCommitsWithoutOpeningAFile) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host host;
    const auto input = std::make_shared<EmptyInput>();
    const auto result = ds::FileFormatWriter::execute_task(description(), identity, host, *context, input, {});
    ASSERT_TRUE(result);
    EXPECT_EQ(result->commit_message.candidate_reference, "candidate");
    EXPECT_EQ(result->commit_message.candidate_digest, "digest");
    EXPECT_TRUE(result->summary.updated_partitions.empty());
    EXPECT_TRUE(result->summary.stats.empty());
    EXPECT_EQ(host.calls.opens, 0);
    EXPECT_EQ(host.calls.commits, 1);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 1);
}

TEST(FileWriteTaskContract, EmptyFirstPartitionProducesOneCandidateFile) {
    const auto context = source_context(0);
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host host; host.partition = 0;
    const auto input = std::make_shared<EmptyInput>();
    ASSERT_TRUE(ds::FileFormatWriter::execute_task(description(), identity, host, *context, input, {}));
    ASSERT_EQ(host.names.size(), 1U);
    EXPECT_EQ(host.names.front().prefix, "");
    EXPECT_EQ(host.names.front().suffix, "-c000.test");
    EXPECT_EQ(host.calls.opens, 1);
    EXPECT_EQ(host.calls.closes, 1);
    EXPECT_EQ(host.calls.commits, 1);
    EXPECT_EQ(input->closes, 1);
}

TEST(FileWriteTaskContract, SetupFailureRetainsOriginalErrorAndCloseSidecar) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host host;
    const auto primary = std::make_exception_ptr(std::runtime_error("setup"));
    const auto cleanup = std::make_exception_ptr(std::runtime_error("cursor close"));
    host.calls.setup_error = primary;
    const auto input = std::make_shared<EmptyInput>(); input->close_error = cleanup;
    EXPECT_EQ(failure([&] { ds::FileFormatWriter::execute_task(description(), identity, host, *context, input, {}); }), primary);
    EXPECT_EQ(host.calls.commits, 0);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 1);
    ASSERT_EQ(host.calls.secondary.size(), 1U);
    EXPECT_EQ(host.calls.secondary[0].first, primary);
    EXPECT_EQ(host.calls.secondary[0].second, cleanup);
}

TEST(FileWriteTaskContract, OutputCloseFailureAbortsWithoutRepeatingCloseOrReplacingError) {
    const auto context = source_context(0);
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host host; host.partition = 0;
    const auto primary = std::make_exception_ptr(std::runtime_error("output close"));
    const auto cleanup = std::make_exception_ptr(std::runtime_error("abort"));
    host.calls.close_error = primary; host.calls.abort_error = cleanup;
    const auto input = std::make_shared<EmptyInput>();
    EXPECT_EQ(failure([&] { ds::FileFormatWriter::execute_task(description(), identity, host, *context, input, {}); }), primary);
    EXPECT_EQ(host.calls.closes, 1);
    EXPECT_EQ(host.calls.commits, 0);
    EXPECT_EQ(host.calls.aborts, 1);
    EXPECT_EQ(input->closes, 1);
    ASSERT_EQ(host.calls.secondary.size(), 1U);
    EXPECT_EQ(host.calls.secondary[0].first, primary);
    EXPECT_EQ(host.calls.secondary[0].second, cleanup);
}

TEST(FileWriteTaskContract, RejectsChangedPartitionJobAndNativeCandidateIdentity) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host changed_partition; changed_partition.partition = 2;
    EXPECT_THROW(ds::FileFormatWriter::execute_task(description(), identity, changed_partition, *context,
        std::make_shared<EmptyInput>(), {}), std::invalid_argument);
    EXPECT_EQ(changed_partition.calls.opens, 0);
    EXPECT_EQ(changed_partition.calls.commits, 0);
    EXPECT_EQ(changed_partition.calls.aborts, 1);
    Host changed_job; changed_job.message.write_job_uuid = "other-job";
    EXPECT_THROW(ds::FileFormatWriter::execute_task(description(), identity, changed_job, *context,
        std::make_shared<EmptyInput>(), {}), std::logic_error);
    EXPECT_EQ(changed_job.calls.commits, 1);
    EXPECT_EQ(changed_job.calls.aborts, 1);

    lemo::TaskContextImpl native(lemo::NativeExecutionIdentity{"query", 11, 23, 31},
        lemo::NativeCancellationView{[] { return false; }, [] {}});
    const auto captured = ds::FileWriteTaskIdentity::capture(native, "tracker");
    const auto valid = lemo::NativeExecutionIdentity{"query", 11, 23, 31};
    for (int mutation = 0; mutation != 8; ++mutation) {
        Host host; host.message.native_identity = valid;
        if (mutation == 0) host.message.native_identity.reset();
        if (mutation == 1) host.message.native_identity->query_id = "other";
        if (mutation == 2) ++host.message.native_identity->stage_id;
        if (mutation == 3) ++host.message.native_identity->task_id;
        if (mutation == 4) ++host.message.native_identity->attempt_id;
        if (mutation == 5) host.message.candidate_reference.clear();
        if (mutation == 6) host.message.candidate_digest.clear();
        const auto run = [&] { return ds::FileFormatWriter::execute_task(description(), captured, host, native,
            std::make_shared<EmptyInput>(), {}); };
        if (mutation == 7) { EXPECT_TRUE(run()); EXPECT_EQ(host.calls.aborts, 0); }
        else { EXPECT_THROW(run(), std::invalid_argument); EXPECT_EQ(host.calls.aborts, 1); }
        EXPECT_EQ(host.calls.commits, 1);
    }
}

TEST(FileWriteTaskContract, RecordLimitAndMetricPollingPreserveBatchOffsets) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    auto job = typed_description(); job.max_records_per_file = 80;
    Host host; host.route = reference_batch;
    const auto input = std::make_shared<BatchInput>(batch(205));
    ASSERT_TRUE(ds::FileFormatWriter::execute_task(job, identity, host, *context, input, {}));
    EXPECT_EQ(host.projections, 1);
    EXPECT_EQ(host.calls.opens, 3);
    EXPECT_EQ(host.calls.closes, 3);
    EXPECT_EQ(host.calls.polls, 4);
    EXPECT_EQ(host.calls.commits, 1);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 1);
    const std::vector<std::tuple<std::string, size_t, size_t>> expected{
        {"candidate-path-1", 0, 80}, {"candidate-path-2", 80, 20},
        {"candidate-path-2", 100, 60}, {"candidate-path-3", 160, 40},
        {"candidate-path-3", 200, 5}};
    EXPECT_EQ(host.calls.appended, expected);
    ASSERT_EQ(host.names.size(), 3U);
    EXPECT_EQ(host.names[0].suffix, "-c000.test");
    EXPECT_EQ(host.names[1].suffix, "-c001.test");
    EXPECT_EQ(host.names[2].suffix, "-c002.test");
}

TEST(FileWriteTaskContract, InvalidInputSchemaFailsBeforeProjectionOrAppend) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    for (bool wrong_width : {false, true}) {
        Host host; host.route = reference_batch;
        auto types = wrong_width ? std::vector<duckdb::LogicalType>{duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT} :
            std::vector<duckdb::LogicalType>{duckdb::LogicalType::INTEGER};
        const auto input = std::make_shared<BatchInput>(batch(3, types));
        EXPECT_THROW(ds::FileFormatWriter::execute_task(typed_description(), identity, host, *context, input, {}),
            std::invalid_argument);
        EXPECT_EQ(host.projections, 0);
        EXPECT_TRUE(host.calls.appended.empty());
        EXPECT_EQ(host.calls.commits, 0);
        EXPECT_EQ(host.calls.aborts, 1);
        EXPECT_EQ(host.calls.closes, 1);
        EXPECT_EQ(input->closes, 1);
    }
}

TEST(FileWriteTaskContract, InvalidRouteCannotDropDuplicateOrChangeTypedInput) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    for (int mutation = 0; mutation != 7; ++mutation) {
        Host host;
        host.route = [mutation](duckdb::DataChunk &input) {
            auto groups = reference_batch(input);
            if (mutation == 0) groups[0].data.reset();
            if (mutation == 1) groups[0].input_offset = 1;
            if (mutation == 2) groups[0].data = batch(0);
            if (mutation == 3) groups[0].data = batch(3, {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT});
            if (mutation == 4) groups[0].data = batch(3, {duckdb::LogicalType::INTEGER});
            if (mutation == 5) groups[0].data = batch(2);
            if (mutation == 6) groups[0].data = batch(4);
            return groups;
        };
        const auto input = std::make_shared<BatchInput>(batch(3));
        const auto run = [&] { ds::FileFormatWriter::execute_task(typed_description(), identity, host, *context, input, {}); };
        if (mutation == 4) { EXPECT_THROW(run(), std::invalid_argument); }
        else { EXPECT_THROW(run(), std::logic_error); }
        EXPECT_EQ(host.projections, 1);
        EXPECT_TRUE(host.calls.appended.empty());
        EXPECT_EQ(host.calls.commits, 0);
        EXPECT_EQ(host.calls.aborts, 1);
        EXPECT_EQ(input->closes, 1);
    }
}

TEST(FileWriteTaskContract, AppendFailureKeepsPrimaryAndReportsInputCloseFailure) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    Host host; host.route = reference_batch;
    const auto primary = std::make_exception_ptr(std::runtime_error("append"));
    const auto cleanup = std::make_exception_ptr(std::runtime_error("input close"));
    host.calls.append_error = primary;
    const auto input = std::make_shared<BatchInput>(batch(3)); input->close_error = cleanup;
    EXPECT_EQ(failure([&] { ds::FileFormatWriter::execute_task(typed_description(), identity, host, *context, input, {}); }), primary);
    EXPECT_EQ(host.calls.commits, 0);
    EXPECT_EQ(host.calls.aborts, 1);
    EXPECT_EQ(host.calls.closes, 1);
    EXPECT_EQ(input->closes, 1);
    ASSERT_EQ(host.calls.secondary.size(), 1U);
    EXPECT_EQ(host.calls.secondary[0].first, primary);
    EXPECT_EQ(host.calls.secondary[0].second, cleanup);
}

TEST(FileWriteTaskContract, DynamicPartitionsResetFileCounterAndRetainCustomLocations) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    auto job = typed_description();
    job.all_schema.fields.push_back({"partition", duckdb::LogicalType::BIGINT, false, {}, {}});
    job.partition_schema.fields = {job.all_schema.fields[1]};
    job.partition_ordinals = {1};
    job.max_records_per_file = 2;
    job.custom_partition_locations[ds::TablePartitionSpec{{"partition", "1"}}] = "custom-location";
    Host host;
    // Explicit provider results, not a C++ partition evaluator. The writer
    // consumes typed group metadata and buffers without interpreting values.
    host.route = [](duckdb::DataChunk &) {
        ds::NativeWriteBatch first{0, batch(3), {duckdb::Value::BIGINT(1)}, "partition=1",
            {{"partition", "1"}}, {}};
        ds::NativeWriteBatch second{3, batch(2), {duckdb::Value::BIGINT(2)}, "partition=2",
            {{"partition", "2"}}, {}};
        return std::vector<ds::NativeWriteBatch>{first, second};
    };
    const auto input = std::make_shared<BatchInput>(batch(5, {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT}));
    const auto result = ds::FileFormatWriter::execute_task(job, identity, host, *context, input, {});
    ASSERT_TRUE(result);
    EXPECT_EQ(result->summary.updated_partitions, (std::set<std::string>{"partition=1", "partition=2"}));
    ASSERT_EQ(host.names.size(), 3U);
    EXPECT_EQ(host.names[0].suffix, ".c000.test");
    EXPECT_EQ(host.names[1].suffix, ".c001.test");
    EXPECT_EQ(host.names[2].suffix, ".c000.test");
    EXPECT_EQ(host.partitions, (std::vector<std::optional<std::string>>{"partition=1", "partition=1", "partition=2"}));
    EXPECT_EQ(host.absolute_locations, (std::vector<std::optional<std::string>>{"custom-location", "custom-location", {}}));
    EXPECT_EQ(host.calls.opens, 3);
    EXPECT_EQ(host.calls.closes, 3);
    EXPECT_EQ(host.calls.commits, 1);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 1);
}

TEST(FileWriteTaskContract, ConcurrentLimitHandsOnlyUnconsumedSuffixToSorter) {
    const auto context = source_context();
    const auto identity = ds::FileWriteTaskIdentity::capture(*context, "tracker");
    auto job = typed_description(); job.bucketed = true;
    Host host;
    std::vector<size_t> routed_rows;
    host.route = [&](duckdb::DataChunk &input) {
        routed_rows.push_back(input.size());
        if (input.size() == 6) return std::vector<ds::NativeWriteBatch>{
            {0, batch(2), {}, {}, {}, 1}, {2, batch(2), {}, {}, {}, 2}, {4, batch(2), {}, {}, {}, 3}};
        if (input.size() == 3) return std::vector<ds::NativeWriteBatch>{
            {0, batch(1), {}, {}, {}, 2}, {1, batch(2), {}, {}, {}, 3}};
        throw std::logic_error("sort handoff changed unconsumed input size");
    };
    // This fixture is already in bucket order. Returning the actual cursor
    // observes the handoff only; it does not implement or validate native sort.
    host.sorter = [](lemo::NativeBatchIteratorPtr input) { return input; };
    const auto input = std::make_shared<BatchInput>(batch(6));
    const ds::NativeConcurrentOutputWriterSpec concurrent{2, {}};
    ASSERT_TRUE(ds::FileFormatWriter::execute_task(job, identity, host, *context, input, concurrent));
    EXPECT_EQ(routed_rows, (std::vector<size_t>{6, 3}));
    EXPECT_EQ(host.sorts, 1);
    EXPECT_EQ(host.calls.opens, 3);
    EXPECT_EQ(host.calls.closes, 3);
    EXPECT_EQ(host.calls.commits, 1);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 1);
    const std::vector<std::tuple<std::string, size_t, size_t>> expected{
        {"candidate-path-1", 0, 2}, {"candidate-path-2", 0, 1},
        {"candidate-path-2", 0, 1}, {"candidate-path-3", 0, 2}};
    EXPECT_EQ(host.calls.appended, expected);
    ASSERT_EQ(host.names.size(), 3U);
    EXPECT_EQ(host.names[0].suffix, "_00001.c000.test");
    EXPECT_EQ(host.names[1].suffix, "_00002.c000.test");
    EXPECT_EQ(host.names[2].suffix, "_00003.c000.test");
}

ds::FileWriteTaskHost &unexpected_lookup(lemo::TaskContext &) {
    throw std::logic_error("metadata validation must not look up a Task host");
}
ds::NativeWriteJobDescription frozen_job() {
    auto job = typed_description();
    job.format = "test-format";
    job.all_column_ids = {lemo::catalyst::ExprId(1)};
    return job;
}
ds::NativeFileWriteProgram program(const ds::NativeWriteJobDescription &job) {
    // Opaque descriptor presence only. The host remains responsible for
    // authenticating an installed compiler recipe, which this fixture refuses.
    return {"test-implementation", "test-build", "opaque-definition", job.all_schema, job.data_schema};
}

TEST(FileWriteTaskContract, FrozenRoleRequiresOriginalJobAndProjectionMetadata) {
    EXPECT_NO_THROW(ds::NativeWriteTaskRole::create(frozen_job(), unexpected_lookup, {}, "tracker").validate());
    for (int mutation = 0; mutation != 8; ++mutation) {
        auto job = frozen_job();
        ds::FileWriteTaskHostLookup lookup = unexpected_lookup;
        std::string tracker = "tracker";
        if (mutation == 0) lookup = nullptr;
        if (mutation == 1) tracker.clear();
        if (mutation == 2) job.uuid.clear();
        if (mutation == 3) job.format.clear();
        if (mutation == 4) job.all_column_ids.clear();
        if (mutation == 5) job.data_ordinals.clear();
        if (mutation == 6) job.data_ordinals = {1};
        if (mutation == 7) job.data_schema.fields[0].data_type = duckdb::LogicalType::INTEGER;
        EXPECT_THROW(ds::NativeWriteTaskRole::create(job, lookup, {}, tracker), std::invalid_argument);
    }
}

TEST(FileWriteTaskContract, FrozenRoutingNeedsOpaqueProgramWithExactSchemas) {
    for (bool partitioned : {false, true}) {
        auto job = frozen_job();
        if (partitioned) { job.partition_ordinals = {0}; job.partition_schema = job.all_schema; }
        else job.bucketed = true;
        EXPECT_THROW(ds::NativeWriteTaskRole::create(job, unexpected_lookup, {}, "tracker"),
            lemo::execution::UnsupportedQueryExecutionPath);
        job.native_preparation = program(job);
        EXPECT_NO_THROW(ds::NativeWriteTaskRole::create(job, unexpected_lookup, {}, "tracker").validate());
        for (int mutation = 0; mutation != 5; ++mutation) {
            auto wrong = job;
            if (mutation == 0) wrong.native_preparation->implementation.clear();
            if (mutation == 1) wrong.native_preparation->build_id.clear();
            if (mutation == 2) wrong.native_preparation->definition.clear();
            if (mutation == 3) wrong.native_preparation->input_schema.fields[0].name = "other-input";
            if (mutation == 4) wrong.native_preparation->output_schema.fields[0].nullable = false;
            if (mutation < 3) {
                EXPECT_THROW(ds::NativeWriteTaskRole::create(wrong, unexpected_lookup, {}, "tracker"),
                    lemo::execution::UnsupportedQueryExecutionPath);
            } else {
                EXPECT_THROW(ds::NativeWriteTaskRole::create(wrong, unexpected_lookup, {}, "tracker"), std::invalid_argument);
            }
        }
    }
    const auto job = frozen_job();
    const ds::NativeConcurrentOutputWriterSpec valid{2, program(job)};
    EXPECT_NO_THROW(ds::NativeWriteTaskRole::create(job, unexpected_lookup, valid, "tracker").validate());
    for (int mutation = 0; mutation != 5; ++mutation) {
        auto wrong = valid;
        if (mutation == 0) wrong.max_writers = 0;
        if (mutation == 1) wrong.max_writers = -1;
        if (mutation == 2) wrong.native_sorter.definition.clear();
        if (mutation == 3) wrong.native_sorter.input_schema.fields[0].name = "other-input";
        if (mutation == 4) wrong.native_sorter.output_schema.fields[0].nullable = false;
        if (mutation == 2) {
            EXPECT_THROW(ds::NativeWriteTaskRole::create(job, unexpected_lookup, wrong, "tracker"),
                lemo::execution::UnsupportedQueryExecutionPath);
        } else {
            EXPECT_THROW(ds::NativeWriteTaskRole::create(job, unexpected_lookup, wrong, "tracker"), std::invalid_argument);
        }
    }
}

class HostContext final : public lemo::TaskContextImpl {
public:
    explicit HostContext(Host &value) : TaskContextImpl(lemo::NativeExecutionIdentity{"query", 11, 23, 31},
        lemo::NativeCancellationView{[] { return false; }, [] {}}), host(value) {}
    Host &host;
};
ds::FileWriteTaskHost &context_host(lemo::TaskContext &context) { return dynamic_cast<HostContext &>(context).host; }

TEST(FileWriteTaskContract, AuthenticationFailurePrecedesTaskScopeAndSideEffects) {
    Host host;
    const auto original = std::make_exception_ptr(std::runtime_error("uninstalled recipe"));
    host.authentication_error = original;
    const auto context = std::make_shared<HostContext>(host);
    const auto input = std::make_shared<EmptyInput>();
    const auto role = ds::NativeWriteTaskRole::create(frozen_job(), context_host, {}, "tracker");
    const auto prior = lemo::TaskContext::get();
    EXPECT_EQ(failure([&] { role.execute_task(*context, input); }), original);
    EXPECT_EQ(lemo::TaskContext::get(), prior);
    EXPECT_EQ(host.authentications, 1);
    EXPECT_EQ(host.setups, 0);
    EXPECT_EQ(host.calls.opens, 0);
    EXPECT_EQ(host.calls.commits, 0);
    EXPECT_EQ(host.calls.aborts, 0);
    EXPECT_EQ(input->closes, 0);
    input->close(); // Authentication never transfers this caller-owned cursor.
}

TEST(FileWriteTaskContract, RejectsMissingNativeStatisticsAndUnknownSourceImplementation) {
    auto job = description();
    job.stats.push_back({"test-stats", lemo::execution::metric::SQLMetricMapLease::acquire({}), {}});
    const auto source = source_context();
    const auto source_identity = ds::FileWriteTaskIdentity::capture(*source, "tracker");
    Host source_host;
    EXPECT_THROW(ds::EmptyDirectoryDataWriter(job, source_identity, source_host, *source),
        lemo::execution::UnsupportedQueryExecutionPath);
    lemo::TaskContextImpl native(lemo::NativeExecutionIdentity{"query", 11, 23, 31},
        lemo::NativeCancellationView{[] { return false; }, [] {}});
    const auto identity = ds::FileWriteTaskIdentity::capture(native, "tracker");
    Host missing;
    EXPECT_THROW(ds::EmptyDirectoryDataWriter(job, identity, missing, native), std::logic_error);
    missing.stats_factory = [] {
        std::vector<std::unique_ptr<ds::WriteTaskStatsTracker>> trackers;
        trackers.emplace_back(nullptr);
        return trackers;
    };
    EXPECT_THROW(ds::EmptyDirectoryDataWriter(job, identity, missing, native), std::logic_error);
    EXPECT_EQ(missing.calls.commits, 0);
    EXPECT_EQ(missing.calls.aborts, 0);
    EXPECT_EQ(missing.calls.opens, 0);
    auto no_implementation = frozen_job();
    no_implementation.stats.push_back({"", lemo::execution::metric::SQLMetricMapLease::acquire({}), {}});
    EXPECT_THROW(ds::NativeWriteTaskRole::create(no_implementation, unexpected_lookup, {}, "tracker"), std::invalid_argument);
}
} // namespace
