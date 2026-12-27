#include "catalog_sqlite_fixture.hpp"
#include "iceberg_memory_io.hpp"
#include "../../transaction/src/iceberg/file_plan_cache.hpp"
#include "../../transaction/src/iceberg/service_algorithms.hpp"
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/writer.h>
namespace {
using namespace lemo;
namespace algorithm = lemo::metadata::service_algorithms;
namespace fs = std::filesystem;
TEST(NdvMaintenance, DemandOrderDeduplicatesAndSkipsIneligibleOrOccupiedFields) {
    using namespace lemo::metadata;
    MetadataRead read;
    read.selected_file_rows = 2;
    read.files = {"same", "same"};
    read.schema = {{1, "low", {LogicalTypeId::BigInt}, true}, {2, "text", {LogicalTypeId::Varchar}, true},
                   {3, "high", {LogicalTypeId::BigInt}, true}, {4, "next", {LogicalTypeId::BigInt}, true}};
    NdvPolicy policy{true, 2, 2, {2, 99, 3, 3, 4}, {3, 1}};
    std::vector<uint32_t> seen;
    auto choose = [&](uint32_t missing) {
        seen.clear();
        return algorithm::choose_ndv(read, policy, {}, [&](uint32_t id) {
            seen.push_back(id);
            if (id == missing) return SqliteStore::NdvProbe{true, false, {}};
            if (id == 4) return SqliteStore::NdvProbe{true, true, {}};
            return SqliteStore::NdvProbe{true, true, SqliteStore::NdvCounts{0, 1}};
        });
    };
    EXPECT_EQ(choose(3).field_id, 3u);
    EXPECT_EQ(seen, (std::vector<uint32_t>{3}));
    EXPECT_EQ(choose(1).field_id, 1u);
    EXPECT_EQ(seen, (std::vector<uint32_t>{3, 4, 1}));
    EXPECT_EQ(choose(0).reason, NdvReason::UnusableCache);
    policy.key_fields = {99, 2};
    policy.other_fields.clear();
    EXPECT_EQ(choose(1).reason, NdvReason::NoEligibleField);
    EXPECT_TRUE(seen.empty());
}

TEST(NdvMaintenance, CheapRejectionsAvoidProbesAndCancellationDiscardsDecision) {
    using namespace lemo::metadata;
    MetadataRead read;
    read.schema = {{1, "key", {LogicalTypeId::BigInt}, true}};
    read.files = {"same", "same"};
    NdvPolicy policy;
    policy.key_fields = {1};
    int probes = 0;
    bool cancelled = false;
    auto decide = [&] {
        return algorithm::choose_ndv(read, policy, [&] { return cancelled; }, [&](uint32_t) {
            ++probes;
            cancelled = true;
            return SqliteStore::NdvProbe{true, false, {}};
        });
    };
    EXPECT_EQ(decide().reason, NdvReason::Disabled);
    policy.enabled = true;
    EXPECT_EQ(decide().reason, NdvReason::InvalidInput);
    read.selected_file_rows = 0;
    EXPECT_EQ(decide().reason, NdvReason::Empty);
    read.selected_file_rows = 2;
    EXPECT_EQ(decide().reason, NdvReason::RowBudget);
    policy.max_rows = 2;
    policy.max_files = 1;
    EXPECT_EQ(decide().reason, NdvReason::FileBudget);
    EXPECT_EQ(probes, 0);
    policy.max_files = 2;
    const auto during_probe = decide();
    EXPECT_EQ(during_probe.reason, NdvReason::Cancelled);
    EXPECT_EQ(during_probe.field_id, 0u);
    EXPECT_EQ(probes, 1);
    const auto at_entry = decide();
    EXPECT_EQ(at_entry.reason, NdvReason::Cancelled);
    EXPECT_EQ(at_entry.field_id, 0u);
    EXPECT_EQ(probes, 1);
}

TEST(IcebergFileRows, InvalidOrOverflowingCountsStayUnknown) {
    std::optional<uint64_t> total = 0;
    algorithm::add_file_rows(total, -1);
    algorithm::add_file_rows(total, 7);
    EXPECT_FALSE(total);
    total = UINT64_MAX - 1;
    algorithm::add_file_rows(total, 1);
    EXPECT_EQ(total, UINT64_MAX);
    algorithm::add_file_rows(total, 1);
    algorithm::add_file_rows(total, 0);
    EXPECT_FALSE(total);
}
TEST(ManifestColumns, FoldFileOccurrencesAndDropIncompleteMetricsIndependently) {
    const LogicalSchema schema{{7, "key", {LogicalTypeId::BigInt}, true}, {3, "day", {LogicalTypeId::Date}, true}};
    algorithm::ManifestColumns columns(schema);
    iceberg::DataFile file;
    file.record_count = 4;
    file.value_counts = {{7, 4}, {3, 4}};
    file.null_value_counts = {{7, 1}, {3, 4}};
    file.lower_bounds[7] = algorithm::take(iceberg::Literal::Long(-8).Serialize());
    file.upper_bounds[7] = algorithm::take(iceberg::Literal::Long(5).Serialize());
    columns.add(file);
    columns.add(file);
    file.null_value_counts = {{7, 0}};
    file.upper_bounds[7] = algorithm::take(iceberg::Literal::Long(20).Serialize());
    file.lower_bounds[3] = algorithm::take(iceberg::Literal::Date(-1).Serialize());
    file.upper_bounds[3] = algorithm::take(iceberg::Literal::Date(7).Serialize());
    columns.add(file);
    const auto summary = columns.finish();
    ASSERT_EQ(summary.size(), 2u);
    EXPECT_EQ(summary[0].null_count, 2u);
    EXPECT_EQ(summary[0].minimum, -8);
    EXPECT_EQ(summary[0].maximum, 20);
    EXPECT_FALSE(summary[1].null_count);
    EXPECT_EQ(summary[1].minimum, -1);
    EXPECT_EQ(summary[1].maximum, 7);
    file.lower_bounds[7] = {42};
    file.value_counts.erase(3);
    columns.add(file);
    const auto incomplete = columns.finish();
    ASSERT_EQ(incomplete.size(), 1u);
    EXPECT_EQ(incomplete[0].field_id, 7u);
    EXPECT_EQ(incomplete[0].null_count, 2u);
    EXPECT_FALSE(incomplete[0].minimum);
    EXPECT_FALSE(incomplete[0].maximum);
}

TEST(ManifestColumns, ExceedingEitherBudgetNeverPublishesAPrefix) {
    LogicalSchema schema(max_manifest_columns + 1, LogicalField{1, "col", {LogicalTypeId::Integer}, true});
    EXPECT_FALSE(algorithm::ManifestColumns(schema).enabled());
    schema.resize(1);
    algorithm::ManifestColumns columns(schema);
    iceberg::DataFile file;
    file.record_count = 1;
    file.value_counts[1] = file.null_value_counts[1] = 1;
    for (unsigned i = 0; i < 65536; ++i) columns.add(file);
    const auto full = columns.finish();
    ASSERT_EQ(full.size(), 1u);
    EXPECT_EQ(full.front().null_count, 65536u);
    EXPECT_FALSE(full.front().minimum);
    columns.add(file);
    EXPECT_TRUE(columns.finish().empty());
}

class IcebergFilePlanTest : public ::testing::Test {
protected:
    std::shared_ptr<test::IcebergMemoryIO> io = std::make_shared<test::IcebergMemoryIO>();
    algorithm::FilePlanCache cache;
    MetadataRead read;
    const MetadataIntegerEquality filter{7, -1};

    void SetUp() override {
        io->state->files = {{"meta", "metadata"}, {"list", "avro list"}, {"manifest", "entries"}};
        read.table_id = "table";
        read.revision = 2;
        read.snapshot = 17;
        read.metadata = "meta";
        read.files = {"part2", "part1"};
    }
    void plan() {
        algorithm::PlanInputs inputs(io);
        for (auto name : {"meta", "list", "manifest"}) algorithm::take(inputs.ReadFile(name, {}));
        cache.remember(inputs, read, filter);
    }
    bool reuse(MetadataRead &request, std::optional<MetadataIntegerEquality> predicate) {
        algorithm::PlanInputs inputs(io);
        algorithm::take(inputs.ReadFile(request.metadata, {}));
        return cache.reuse(inputs, request, predicate);
    }
};

TEST_F(IcebergFilePlanTest, NdvValidationReusesFilesWithoutConsumingOrRemovingColumnSummaries) {
    read.selected_file_rows = 17;
    read.manifest_columns = {{7, 3, -5, 14}};
    plan();
    auto current = read;
    current.files.clear();
    current.selected_file_rows.reset();
    algorithm::PlanInputs inputs(io);
    algorithm::take(inputs.ReadFile(current.metadata, {}));
    ASSERT_TRUE(cache.reuse(inputs, current, filter, algorithm::FilePlanUse::NdvValidation));
    EXPECT_EQ(current.files, read.files);
    EXPECT_EQ(current.selected_file_rows, 17u);
    EXPECT_TRUE(current.manifest_columns.empty());
    ASSERT_TRUE(reuse(current, filter));
    ASSERT_EQ(current.manifest_columns.size(), 1u);
    EXPECT_EQ(current.manifest_columns.front().maximum, 14);
}

TEST_F(IcebergFilePlanTest, ReusesOnlyFilesForTheSameIdentityVersionAndPredicate) {
    read.selected_file_rows = 17;
    read.manifest_columns = {{7, 3, -5, 14}};
    plan();
    auto current = read;
    current.manifest_columns.clear();
    current.selected_file_rows.reset();
    current.transaction_id = "another-reader";
    current.files.clear();
    EXPECT_FALSE(reuse(current, {}));
    EXPECT_FALSE(reuse(current, MetadataIntegerEquality{8, -1}));
    EXPECT_FALSE(reuse(current, MetadataIntegerEquality{7, 1}));
    for (auto change : {0, 1, 2}) {
        auto other = current;
        if (change == 0) other.table_id = "replacement";
        if (change == 1) ++other.revision;
        if (change == 2) ++other.snapshot;
        EXPECT_FALSE(reuse(other, filter));
        EXPECT_TRUE(other.files.empty());
    }
    ASSERT_TRUE(reuse(current, filter));
    EXPECT_EQ(current.transaction_id, "another-reader");
    EXPECT_EQ(current.files, read.files);
    EXPECT_EQ(current.selected_file_rows, 17u);
    ASSERT_EQ(current.manifest_columns.size(), 1u);
    EXPECT_EQ(current.manifest_columns.front().minimum, -5);
    read.manifest_columns.clear();
    read.selected_file_rows.reset();
    plan();
    ASSERT_TRUE(reuse(current, filter));
    EXPECT_FALSE(current.selected_file_rows);
    EXPECT_TRUE(current.manifest_columns.empty());
    read.selected_file_rows = 0;
    read.files.clear();
    plan();
    ASSERT_TRUE(reuse(current, filter));
    EXPECT_TRUE(current.files.empty());
    EXPECT_EQ(current.selected_file_rows, 0u);
}

TEST_F(IcebergFilePlanTest, RechecksEveryInputEvenAfterHitAndRejectsReadFailures) {
    plan();
    auto current = read;
    for (auto path : {"meta", "list", "manifest"}) {
        ASSERT_TRUE(reuse(current, filter));
        io->state->files.at(path).front() ^= 1;
        current.files.clear();
        EXPECT_FALSE(reuse(current, filter));
        EXPECT_TRUE(current.files.empty());
        io->state->files.at(path).front() ^= 1;
    }
    for (auto step : {"size", "open", "read", "input-close"}) {
        algorithm::PlanInputs inputs(io);
        algorithm::take(inputs.ReadFile("meta", {}));
        io->state->failures.insert(step);
        EXPECT_FALSE(cache.reuse(inputs, current, filter));
        io->state->failures.clear();
    }
    io->state->files.erase("manifest");
    EXPECT_FALSE(reuse(current, filter));
    EXPECT_TRUE(current.files.empty());
}

TEST_F(IcebergFilePlanTest, ColdReadPropagatesFirstSizeErrorAndBypassUsesOneSizeQuery) {
    algorithm::PlanInputs inputs(io);
    io->state->fail_once.insert("size");
    auto failed = inputs.ReadFile("meta", {});
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().kind, iceberg::ErrorKind::kIOError);
    EXPECT_EQ(failed.error().message, "size");
    EXPECT_EQ(io->state->events, (std::vector<std::string>{"input", "size"}));
    EXPECT_EQ(algorithm::take(inputs.ReadFile("meta", {})), "metadata");
    io->state->events.clear();
    io->state->files["manifest"].resize(512 * 1024);
    EXPECT_EQ(algorithm::take(inputs.ReadFile("manifest", {})), io->state->files.at("manifest"));
    EXPECT_EQ(std::count(io->state->events.begin(), io->state->events.end(), "size"), 1);
    cache.remember(inputs, read, filter);
    EXPECT_FALSE(reuse(read, filter));
}

TEST_F(IcebergFilePlanTest, OnlyAdmitsCompleteSequentialInputsWithinBudget) {
    for (int mode = 0; mode < 4; ++mode) {
        algorithm::PlanInputs inputs(io);
        algorithm::take(inputs.ReadFile("meta", {}));
        auto manifest = algorithm::take(inputs.NewInputFile("manifest"));
        auto stream = algorithm::take(manifest->Open());
        std::array<std::byte, 7> data;
        auto first = std::span(data).first(3);
        ASSERT_EQ(algorithm::take(stream->Read(first)), 3);
        if (mode != 0) ASSERT_EQ(algorithm::take(stream->Read(std::span(data).subspan(3))), 4);
        if (mode == 1) algorithm::take(stream->Seek(0));
        if (mode == 2) algorithm::take(manifest->Open());
        algorithm::take(stream->Close());
        cache.remember(inputs, read, filter);
        EXPECT_EQ(reuse(read, filter), mode == 3);
    }
    ++read.snapshot;
    io->state->files["manifest"].resize(512 * 1024);
    plan();
    EXPECT_FALSE(reuse(read, filter));
    io->state->files["manifest"] = "entries";
    read.files = {std::string(512 * 1024, 'a')};
    plan();
    EXPECT_FALSE(reuse(read, filter));
}

TEST_F(IcebergFilePlanTest, EvictionKeepsRecentlyUsedPlansAndDoesNotRetainReaders) {
    for (read.snapshot = 1; read.snapshot <= 16; ++read.snapshot) plan();
    read.snapshot = 1;
    ASSERT_TRUE(reuse(read, filter));
    read.snapshot = 17;
    plan();
    read.snapshot = 2;
    EXPECT_FALSE(reuse(read, filter));
    read.snapshot = 1;
    EXPECT_TRUE(reuse(read, filter));
    std::weak_ptr<iceberg::FileIO> reader = io;
    io.reset();
    EXPECT_TRUE(reader.expired());
}

TEST(MetadataAlgorithmsUnit, ErrorMappingPreservesUnknownConflictIoNotFoundAndMessages) {
    const std::vector<std::pair<iceberg::ErrorKind, MetadataErrorCode>> cases{
        {iceberg::ErrorKind::kCommitStateUnknown, MetadataErrorCode::Unknown}, {iceberg::ErrorKind::kCommitFailed, MetadataErrorCode::Conflict},
        {iceberg::ErrorKind::kAlreadyExists, MetadataErrorCode::Conflict}, {iceberg::ErrorKind::kIOError, MetadataErrorCode::IO},
        {iceberg::ErrorKind::kNotFound, MetadataErrorCode::NotFound}, {iceberg::ErrorKind::kNoSuchNamespace, MetadataErrorCode::NotFound}, {iceberg::ErrorKind::kNoSuchTable, MetadataErrorCode::NotFound}, {iceberg::ErrorKind::kInvalidArgument, MetadataErrorCode::Validation}};
    for (auto entry : cases) { const auto result = algorithm::convert({entry.first, "diagnostic"}); EXPECT_EQ(result.code, entry.second); EXPECT_STREQ(result.what(), "diagnostic"); }
}
TEST(MetadataAlgorithmsUnit, ServerErrorBoundaryMapsOnlyItsOwnedExceptionsAndKeepsUnknownOutcome) {
    const std::vector<std::pair<MetadataErrorCode, grpc::StatusCode>> cases{
        {MetadataErrorCode::Validation, grpc::StatusCode::INVALID_ARGUMENT}, {MetadataErrorCode::Conflict, grpc::StatusCode::ALREADY_EXISTS},
        {MetadataErrorCode::NotFound, grpc::StatusCode::NOT_FOUND}, {MetadataErrorCode::IO, grpc::StatusCode::DATA_LOSS},
        {MetadataErrorCode::Unsupported, grpc::StatusCode::UNIMPLEMENTED}, {MetadataErrorCode::PermissionDenied, grpc::StatusCode::PERMISSION_DENIED},
        {MetadataErrorCode::Unknown, grpc::StatusCode::FAILED_PRECONDITION}};
    for (auto entry : cases) {
        try { algorithm::checked([&] { throw MetadataError(entry.first, "diagnostic"); }); FAIL() << "expected mapped status"; }
        catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), entry.second); EXPECT_STREQ(error.what(), "diagnostic"); }
    }
    try { algorithm::checked([] { throw lemo::metadata::CatalogStorageError("storage"); }); FAIL() << "expected storage status"; }
    catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), grpc::StatusCode::DATA_LOSS); }
    try { algorithm::checked([] { throw std::out_of_range("missing"); }); FAIL() << "expected not-found status"; }
    catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), grpc::StatusCode::NOT_FOUND); }
    try { algorithm::checked([] { throw std::runtime_error("unclassified"); }); FAIL() << "expected original failure"; }
    catch (const RpcStatusError &) { FAIL() << "unclassified failure changed type"; }
    catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(), "unclassified"); }
}
TEST(MetadataAlgorithmsUnit, ObservationCancellationChecksLiveContextAndKeepsCancelledStatus) {
    struct Context { bool cancelled = false; bool IsCancelled() const { return cancelled; } } context;
    const auto check = algorithm::observation_check(&context); EXPECT_NO_THROW(check()); context.cancelled = true;
    try { check(); FAIL() << "expected cancellation"; }
    catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), grpc::StatusCode::CANCELLED); EXPECT_STREQ(error.what(), "metadata observation cancelled"); }
}
TEST(MetadataAlgorithmsUnit, IdentifiersAndPgReceiptOperationsUseDifferentExactDomains) {
    EXPECT_NO_THROW(algorithm::identifier("a_b-C9"));
    EXPECT_NO_THROW(algorithm::identifier(std::string(128, 'x')));
    for (const auto &invalid : {std::string{}, std::string(129, 'x'), std::string("with space"), std::string("a\0b", 3)}) EXPECT_THROW(algorithm::identifier(invalid), std::runtime_error);
    EXPECT_TRUE(algorithm::valid_pg_receipt_operation("pg-receipt-" + std::string(64, 'a')));
    EXPECT_FALSE(algorithm::valid_pg_receipt_operation("pg-receipt-" + std::string(63, 'a')));
    EXPECT_FALSE(algorithm::valid_pg_receipt_operation("pg-receipt-" + std::string(64, 'A')));
    EXPECT_FALSE(algorithm::valid_pg_receipt_operation("pg-receipt-" + std::string(63, 'a') + "g"));
}
TEST(MetadataAlgorithmsUnit, CommandTextBudgetsRejectNulAndOversizedIdentityBeforeStatefulWork) {
    algorithm::Command command; command.action = "catalogs";
    EXPECT_NO_THROW(algorithm::validate_command(command));
    command.operation.assign(16384, 'x'); EXPECT_NO_THROW(algorithm::validate_command(command));
    command.operation.push_back('x'); EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.operation = std::string("op\0id", 5); EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.operation.clear(); command.write.query.assign(1048577, 'x'); EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.write.query.clear(); command.write.rewrite_files = {""}; EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.write.rewrite_files = {std::string(4097, 'x')}; EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
}
TEST(MetadataAlgorithmsUnit, CommandPropertiesAndPublicSchemaHaveIndependentValidationDomains) {
    algorithm::Command command; command.action = "manage";
    for (const auto &key : {"", "exists", "location"}) { command.properties = {{key, "value"}}; EXPECT_THROW(algorithm::validate_command(command), std::runtime_error); }
    command.properties = {{"key", std::string(16384, 'x')}}; EXPECT_NO_THROW(algorithm::validate_command(command));
    command.properties["key"].push_back('x'); EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.properties.clear(); for (int i = 0; i < 1001; ++i) command.properties["key" + std::to_string(i)] = "value";
    EXPECT_THROW(algorithm::validate_command(command), std::runtime_error);
    command.properties.clear(); command.action = "create"; EXPECT_THROW(algorithm::validate_command(command), std::invalid_argument);
    command.schema = {{9, "id", {LogicalTypeId::BigInt}, false}}; EXPECT_NO_THROW(algorithm::validate_command(command));
    command.schema.push_back(command.schema[0]); EXPECT_THROW(algorithm::validate_command(command), std::invalid_argument);
}
TEST(MetadataAlgorithmsUnit, PublicTypesMapToNamedIcebergTypesAndRetainSchemaCoordinates) {
    const std::vector<std::pair<LogicalType, iceberg::TypeId>> kinds{
        {{LogicalTypeId::BigInt}, iceberg::TypeId::kLong}, {{LogicalTypeId::Integer}, iceberg::TypeId::kInt},
        {{LogicalTypeId::Boolean}, iceberg::TypeId::kBoolean}, {{LogicalTypeId::Varchar}, iceberg::TypeId::kString},
        {{LogicalTypeId::Date}, iceberg::TypeId::kDate}, {{LogicalTypeId::Float}, iceberg::TypeId::kFloat},
        {{LogicalTypeId::Double}, iceberg::TypeId::kDouble}, {{LogicalTypeId::Blob}, iceberg::TypeId::kBinary},
        {{LogicalTypeId::Timestamp}, iceberg::TypeId::kTimestamp}, {{LogicalTypeId::TimestampTz}, iceberg::TypeId::kTimestampTz},
        {{LogicalTypeId::Time}, iceberg::TypeId::kTime}, {{LogicalTypeId::Uuid}, iceberg::TypeId::kUuid}, {{LogicalTypeId::Decimal, 18, 3}, iceberg::TypeId::kDecimal}};
    for (const auto &entry : kinds) {
        const auto type = algorithm::ice_type(entry.first); ASSERT_TRUE(type);
        EXPECT_EQ(type->type_id(), entry.second);
    }
    const auto decimal = std::dynamic_pointer_cast<iceberg::DecimalType>(algorithm::ice_type({LogicalTypeId::Decimal, 18, 3}));
    ASSERT_TRUE(decimal); EXPECT_EQ(decimal->precision(), 18); EXPECT_EQ(decimal->scale(), 3);
    for (auto kind : {LogicalTypeId::TinyInt, LogicalTypeId::UTinyInt, LogicalTypeId::SmallInt, LogicalTypeId::USmallInt})
        EXPECT_EQ(algorithm::ice_type({kind})->type_id(), iceberg::TypeId::kInt);
    EXPECT_EQ(algorithm::ice_type({LogicalTypeId::UInteger})->type_id(), iceberg::TypeId::kLong);
    const auto unsigned_wide = std::dynamic_pointer_cast<iceberg::DecimalType>(algorithm::ice_type({LogicalTypeId::UBigInt}));
    ASSERT_TRUE(unsigned_wide); EXPECT_EQ(unsigned_wide->precision(), 20); EXPECT_EQ(unsigned_wide->scale(), 0);
    EXPECT_THROW(algorithm::ice_type({static_cast<LogicalTypeId>(20)}), MetadataError);
    EXPECT_THROW(algorithm::ice_type({static_cast<LogicalTypeId>(19)}), MetadataError);
    const auto schema = algorithm::ice_schema({{9, "id", {LogicalTypeId::BigInt}, false}, {2, "name", {LogicalTypeId::Varchar}, true}});
    ASSERT_TRUE(schema); ASSERT_EQ(schema->fields().size(), 2u); EXPECT_EQ(schema->fields()[0].field_id(), 9); EXPECT_EQ(schema->fields()[0].name(), "id"); EXPECT_FALSE(schema->fields()[0].optional()); EXPECT_EQ(schema->fields()[1].field_id(), 2); EXPECT_TRUE(schema->fields()[1].optional());
}
TEST(MetadataAlgorithmsUnit, SealSummariesUseIndependentMarkersAndRejectMalformedOrTrailingContent) {
    const std::string digest(64, 'a');
    for (const auto &marker : {"seal_log_v1 ", "seal_summary_v1 "}) {
        const auto result = algorithm::seal_summary(std::string(marker) + digest + " 4294967301"); ASSERT_TRUE(result); EXPECT_EQ(result->digest, digest); EXPECT_EQ(result->rows, 4294967301ULL); EXPECT_EQ(result->has_log, std::string(marker) == "seal_log_v1 "); EXPECT_EQ(result->encode(), std::string(marker) + digest + " 4294967301");
    }
    EXPECT_FALSE(algorithm::seal_summary("0\n"));
    for (const auto &record : std::vector<std::string>{"seal_log_v1 bad 0", "seal_summary_v1 " + std::string(64, 'A') + " 0", "seal_log_v1 " + digest + " 0 trailing", "seal_log_v1 " + digest}) EXPECT_THROW(algorithm::seal_summary(record), std::runtime_error);
    EXPECT_TRUE(algorithm::decode_seal("0\n").empty()); EXPECT_THROW(algorithm::decode_seal("0\ntrailing"), std::runtime_error);
}
TEST(MetadataAlgorithmsUnit, ReceiptRowSumChecksUnsignedOverflowRatherThanWrapping) {
    MetadataFile first, second; first.rows = 4294967301ULL; second.rows = 7;
    EXPECT_EQ(algorithm::selected_row_count({first, second}), 4294967308ULL);
    first.rows = std::numeric_limits<uint64_t>::max(); second.rows = 0; EXPECT_EQ(algorithm::selected_row_count({first, second}), first.rows);
    second.rows = 1; EXPECT_THROW(algorithm::selected_row_count({first, second}), std::runtime_error);
}
TEST(MetadataAlgorithmsUnit, DayBoundsUseHalfOpenFiniteTimestampIntervalsForPositiveAndNegativeDays) {
    EXPECT_EQ(algorithm::overwrite_day_bounds(0), (std::pair<int64_t, int64_t>{0, 86400000000LL}));
    EXPECT_EQ(algorithm::overwrite_day_bounds(-1), (std::pair<int64_t, int64_t>{-86400000000LL, 0}));
    EXPECT_THROW(algorithm::overwrite_day_bounds(std::numeric_limits<int32_t>::max()), std::runtime_error);
    EXPECT_THROW(algorithm::overwrite_day_bounds(std::numeric_limits<int32_t>::min()), std::runtime_error);
}
TEST(MetadataAlgorithmsUnit, RewritePartitionEqualityKeepsNullAndEmptyAndDifferentTypesDistinct) {
    iceberg::PartitionValues null_value, empty_value, text_value;
    null_value.AddValue(iceberg::Literal::Null(iceberg::string())); empty_value.AddValue(iceberg::Literal::String("")); text_value.AddValue(iceberg::Literal::String("value"));
    EXPECT_TRUE(algorithm::same_rewrite_partition(null_value, null_value)); EXPECT_FALSE(algorithm::same_rewrite_partition(null_value, empty_value)); EXPECT_FALSE(algorithm::same_rewrite_partition(empty_value, text_value));
    iceberg::DataFile file; file.partition_spec_id = 0;
    EXPECT_TRUE(algorithm::rewrite_partition_matches(file, *iceberg::PartitionSpec::Unpartitioned(), {})); EXPECT_FALSE(algorithm::rewrite_partition_matches(file, *iceberg::PartitionSpec::Unpartitioned(), 0));
    file.partition_spec_id = 1; EXPECT_FALSE(algorithm::rewrite_partition_matches(file, *iceberg::PartitionSpec::Unpartitioned(), {}));
}
TEST(MetadataAlgorithmsUnit, TypedOverwriteLiteralsKeepNullAndLittleEndianIntegerAndRejectWrongWidth) {
    MetadataWrite write; write.schema = {{9, "id", {LogicalTypeId::Integer}, true}};
    const std::string bytes("\x2a\0\0\0", 4); write.overwrite_values = MetadataPartitionValues{9, {bytes, std::nullopt}};
    const auto result = algorithm::typed_overwrite_literals(write, false); ASSERT_EQ(result.size(), 2u); EXPECT_TRUE(result[0].IsNull()); EXPECT_EQ(std::get<int32_t>(result[1].value()), 42);
    write.overwrite_values->values = {std::string(3, '\0')}; EXPECT_THROW(algorithm::typed_overwrite_literals(write, false), MetadataError);
    write.overwrite_values->source_id = 99; EXPECT_THROW(algorithm::typed_overwrite_literals(write, false), std::runtime_error);
}
TEST(MetadataAlgorithmsUnit, SelectedOverwriteFileMustStayInsideTypedScopeExceptZeroRowOutput) {
    MetadataWrite write; write.overwrite = true; write.overwrite_values = MetadataPartitionValues{9, {std::nullopt, std::string{}}};
    iceberg::DataFile file; file.record_count = 3; file.partition.AddValue(iceberg::Literal::String(""));
    EXPECT_NO_THROW(algorithm::validate_overwrite_file(write, file));
    iceberg::DataFile outside; outside.record_count = 3; outside.partition.AddValue(iceberg::Literal::String("other")); EXPECT_THROW(algorithm::validate_overwrite_file(write, outside), std::runtime_error);
    outside.record_count = 0; EXPECT_NO_THROW(algorithm::validate_overwrite_file(write, outside));
}
class MetadataAlgorithmsFiles : public lemo::test::CatalogSqliteFixture {
protected:
    MetadataFile file;
    LogicalSchema schema{{9, "id", {LogicalTypeId::BigInt}, false}};
    void parquet(bool nullable = false, bool with_null = false, int field_id = 9) {
        const auto path = root / "file.parquet"; arrow::Int64Builder builder;
        if (!builder.Append(1).ok() || !(with_null ? builder.AppendNull() : builder.Append(2)).ok()) throw std::runtime_error("fixture array append");
        std::shared_ptr<arrow::Array> array; if (!builder.Finish(&array).ok()) throw std::runtime_error("fixture array finish");
        auto field = arrow::field("id", arrow::int64(), nullable, arrow::key_value_metadata({"PARQUET:field_id"}, {std::to_string(field_id)}));
        auto table = arrow::Table::Make(arrow::schema({field}), {array}); auto output = arrow::io::FileOutputStream::Open(path.string()); if (!output.ok()) throw std::runtime_error(output.status().ToString());
        auto status = ::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 1024); if (!status.ok()) throw std::runtime_error(status.ToString());
        status = (*output)->Close(); if (!status.ok()) throw std::runtime_error(status.ToString());
        const auto digest = fingerprint_local_file(path); file.path = path.string(); file.rows = 2; file.bytes = digest.bytes; file.sha256 = digest.sha256;
    }
};
TEST_F(MetadataAlgorithmsFiles, OwnedInputChecksTheWarehouseOnFreshReusedAndBypassedReads) {
    struct SavedEnvironment {
        const char *key;
        std::optional<std::string> previous;
        explicit SavedEnvironment(const char *name) : key(name) {
            if (auto value = std::getenv(name)) previous = value;
        }
        ~SavedEnvironment() {
            if (previous) setenv(key, previous->c_str(), 1);
            else unsetenv(key);
        }
    } location("LEMO_METADATA_WAREHOUSE_URI"), reuse("LEMO_METADATA_IO_REUSE_ENABLED");
    ASSERT_EQ(unsetenv(location.key), 0);
    ASSERT_EQ(setenv(reuse.key, "1", 1), 0);
    auto warehouse = std::make_shared<metadata::Warehouse>(root, false);
    algorithm::OwnedIO io(root, warehouse, nullptr);
    const auto name = (root / "metadata.json").string();
    const auto staged = root / "staged.json";
    publish_local_bytes("original", name);
    publish_local_bytes("staged", staged);
    EXPECT_EQ(algorithm::take(io.ReadFile(name, {})), "original");
    io.reuse_verified_input(name, warehouse->stage(staged.string()));
    EXPECT_EQ(algorithm::take(io.ReadFile(name, {})), "staged");
    fs::remove(name);
    fs::create_symlink(staged, name);
    auto reject = [](auto result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().kind, iceberg::ErrorKind::kIOError);
        EXPECT_NE(result.error().message.find("invalid local warehouse object"), std::string::npos);
    };
    reject(io.NewInputFile(name));
    algorithm::OwnedIO fresh(root, warehouse, nullptr);
    reject(fresh.NewInputFile(name));
    ASSERT_EQ(setenv(reuse.key, "0", 1), 0);
    reject(io.NewInputFile(name, 6));
    fs::remove(name);
    publish_local_bytes("restored", name);
    EXPECT_EQ(algorithm::take(io.ReadFile(name, {})), "restored");
}
TEST_F(MetadataAlgorithmsFiles, LocalParquetValidationBindsFingerprintRowsStableFieldIdsAndNativeStatistics) {
    parquet(); const auto result = algorithm::validate_parquet(file.path, file, schema, *iceberg::PartitionSpec::Unpartitioned());
    ASSERT_TRUE(result);
    EXPECT_EQ(result->record_count, 2); EXPECT_EQ(result->file_size_in_bytes, static_cast<int64_t>(file.bytes)); EXPECT_EQ(result->value_counts.at(9), 2); EXPECT_EQ(result->null_value_counts.at(9), 0);
    StorageSchema layout{{9, "id", {StorageTypeId::BigInt}, false}};
    const auto verify_layout = [&] {
        return algorithm::validate_parquet(file.path, file, schema, *iceberg::PartitionSpec::Unpartitioned(),
                                           {}, nullptr, nullptr, &layout);
    };
    EXPECT_NO_THROW(verify_layout());
    layout[0].id = 10;
    EXPECT_THROW(verify_layout(), std::runtime_error);
    layout.clear();
    EXPECT_THROW(verify_layout(), std::runtime_error);
    auto bad = file; bad.sha256.assign(64, 'b'); EXPECT_THROW(algorithm::validate_parquet(bad.path, bad, schema, *iceberg::PartitionSpec::Unpartitioned()), std::runtime_error);
    bad = file; bad.rows = 3; EXPECT_THROW(algorithm::validate_parquet(bad.path, bad, schema, *iceberg::PartitionSpec::Unpartitioned()), std::runtime_error);
}
TEST_F(MetadataAlgorithmsFiles, UnpartitionedDateMetricsRequireCompleteFiniteRowGroupBounds) {
    const LogicalSchema dates{{9, "day", {LogicalTypeId::Date}, true}};
    const auto field = arrow::field("day", arrow::date32(), true,
        arrow::key_value_metadata({"PARQUET:field_id"}, {"9"}));
    const auto read_metrics = [&](std::vector<std::optional<int32_t>> days, bool statistics = true) {
        arrow::Date32Builder builder;
        for (const auto day : days) {
            const auto status = day ? builder.Append(*day) : builder.AppendNull();
            if (!status.ok()) throw std::runtime_error(status.ToString());
        }
        auto array = builder.Finish();
        if (!array.ok()) throw std::runtime_error(array.status().ToString());
        auto table = arrow::Table::Make(arrow::schema({field}), {*array});
        const auto path = root / "dates.parquet";
        auto output = arrow::io::FileOutputStream::Open(path.string());
        if (!output.ok()) throw std::runtime_error(output.status().ToString());
        ::parquet::WriterProperties::Builder properties;
        if (!statistics) properties.disable_statistics();
        auto status = ::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 2, properties.build());
        if (!status.ok()) throw std::runtime_error(status.ToString());
        status = (*output)->Close();
        if (!status.ok()) throw std::runtime_error(status.ToString());
        const auto digest = fingerprint_local_file(path);
        file.path = path.string();
        file.rows = days.size();
        file.bytes = digest.bytes;
        file.sha256 = digest.sha256;
        return algorithm::validate_parquet(file.path, file, dates, *iceberg::PartitionSpec::Unpartitioned());
    };
    const auto complete = read_metrics({2, 9, {}, {}, -7, 1});
    algorithm::ManifestColumns columns(dates);
    columns.add(*complete);
    const auto summary = columns.finish();
    ASSERT_EQ(summary.size(), 1u);
    EXPECT_EQ(summary[0].minimum, -7);
    EXPECT_EQ(summary[0].maximum, 9);
    EXPECT_EQ(summary[0].null_count, 2u);
    for (const auto &missing : {read_metrics({{}, {}}), read_metrics({1, 2}, false),
             read_metrics({1, 2, INT32_MAX}), read_metrics({1, 2, -INT32_MAX})}) {
        EXPECT_EQ(missing->lower_bounds.count(9), 0u);
        EXPECT_EQ(missing->upper_bounds.count(9), 0u);
    }
}
TEST_F(MetadataAlgorithmsFiles, WrongParquetFieldIdentityAndRequiredNullsAreRejected) {
    parquet(false, false, 10); EXPECT_THROW(algorithm::validate_parquet(file.path, file, schema, *iceberg::PartitionSpec::Unpartitioned()), std::runtime_error);
    parquet(true, true, 9); EXPECT_THROW(algorithm::validate_parquet(file.path, file, schema, *iceberg::PartitionSpec::Unpartitioned()), std::runtime_error);
    schema[0].nullable = true; EXPECT_NO_THROW(algorithm::validate_parquet(file.path, file, schema, *iceberg::PartitionSpec::Unpartitioned()));
}
TEST_F(MetadataAlgorithmsFiles, DurableSealLogMustMatchDigestAndNeverSilentlyFallBackWhenMissing) {
    fs::create_directory(root / "sealed-writes"); const auto path = algorithm::seal_log_path(root, "payload");
    const std::string contents = "0\n"; durable_metadata::write(path, contents);
    const algorithm::SealSummary summary{fingerprint_bytes(contents).sha256, 0, true}; EXPECT_EQ(algorithm::read_seal_log(path, summary), contents);
    auto wrong = summary; wrong.digest.assign(64, 'b'); EXPECT_THROW(algorithm::read_seal_log(path, wrong), MetadataError);
    fs::remove(path); EXPECT_THROW(algorithm::read_seal_log(path, summary), MetadataError);
}
TEST_F(MetadataAlgorithmsFiles, ManifestRewriteThresholdRequiresZeroOrAtLeastTwoAndRestoresEnvironment) {
    const char *before = std::getenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT"); const auto previous = before ? std::optional<std::string>(before) : std::nullopt;
    struct Restore { std::optional<std::string> value; ~Restore() { if (value) setenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT", value->c_str(), 1); else unsetenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT"); } } restore{previous};
    unsetenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT"); EXPECT_EQ(algorithm::manifest_rewrite_threshold(), 100);
    for (const auto &text : {"0", "2", "100"}) { setenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT", text, 1); EXPECT_EQ(algorithm::manifest_rewrite_threshold(), std::stoi(text)); }
    for (const auto &text : {"1", "-1", "2x", ""}) { setenv("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT", text, 1); EXPECT_THROW(algorithm::manifest_rewrite_threshold(), std::runtime_error); }
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
