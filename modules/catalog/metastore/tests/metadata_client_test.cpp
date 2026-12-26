#include "gtest_runner.hpp"
#include "../src/metadata_client_operations.hpp"
#include <exception>
#include <type_traits>

namespace {
using namespace lemo;
using Stub = wire::Metadata::Stub;
class FakeRpc {
public:
    int calls = 0;
    int timeout = 300000;
    std::string expected_method;
    std::function<void(const google::protobuf::Message &)> inspect;
    std::shared_ptr<google::protobuf::Message> response;
    std::exception_ptr error;
    int cancellation_checks = 0;
    template<class Response, class Request, class Method>
    Response invoke(const Endpoint &endpoint, int budget, const Request &request, Method method,
                    transport_detail::RpcClass kind, const CancellationContext &cancelled) {
        ++calls;
        EXPECT_EQ(endpoint.host, "metadata.invalid"); EXPECT_EQ(endpoint.port, 8124);
        EXPECT_EQ(budget, timeout); EXPECT_EQ(kind, transport_detail::RpcClass::Control);
        cancelled(); ++cancellation_checks;
        bool matched = false;
#define CHECK_METHOD(name) \
        if constexpr (std::is_same_v<Method, decltype(&Stub::name)>) { \
            if (expected_method == #name && method == &Stub::name) matched = true; \
        }
        CHECK_METHOD(AbortReadTransaction)
        CHECK_METHOD(AbortSchemaChange)
        CHECK_METHOD(AbortUnsealedRewrite)
        CHECK_METHOD(AbortWrite)
        CHECK_METHOD(AddNullableColumn)
        CHECK_METHOD(AttachCatalog)
        CHECK_METHOD(BeginReadTransaction)
        CHECK_METHOD(BeginWrite)
        CHECK_METHOD(BindAttemptUploadInode)
        CHECK_METHOD(CancelReadAcquisition)
        CHECK_METHOD(CommitReadTransaction)
        CHECK_METHOD(CommitViewDefinition)
        CHECK_METHOD(CommitWrite)
        CHECK_METHOD(CountDataRewriteChecks)
        CHECK_METHOD(CreateCatalog)
        CHECK_METHOD(CreateNamespace)
        CHECK_METHOD(CreateTable)
        CHECK_METHOD(DescribeCatalog)
        CHECK_METHOD(DescribeLayout)
        CHECK_METHOD(DescribeNamespace)
        CHECK_METHOD(DescribeTable)
        CHECK_METHOD(DescribeTableVersion)
        CHECK_METHOD(DetachCatalog)
        CHECK_METHOD(DropCatalog)
        CHECK_METHOD(DropNamespace)
        CHECK_METHOD(DropTable)
        CHECK_METHOD(DropTableStatus)
        CHECK_METHOD(ExpireSnapshots)
        CHECK_METHOD(FinishDataRewriteCheck)
        CHECK_METHOD(GetRewriteOperation)
        CHECK_METHOD(ListCatalogs)
        CHECK_METHOD(ListDataRewriteChecks)
        CHECK_METHOD(ListNamespaces)
        CHECK_METHOD(ListTables)
        CHECK_METHOD(LoadCurrentView)
        CHECK_METHOD(LoadView)
        CHECK_METHOD(LookupWriteReceipt)
        CHECK_METHOD(MaintenanceStatus)
        CHECK_METHOD(PreviewExpiration)
        CHECK_METHOD(PreviewRewrite)
        CHECK_METHOD(ReclaimWrite)
        CHECK_METHOD(RecordWriteAttempt)
        CHECK_METHOD(RefreshCatalog)
        CHECK_METHOD(RegisterAttemptUploads)
        CHECK_METHOD(RenameCatalog)
        CHECK_METHOD(ReplaceNamespaceProperties)
        CHECK_METHOD(ResumeRewriteOperation)
        CHECK_METHOD(SchemaChangeStatus)
        CHECK_METHOD(SchemaControl)
        CHECK_METHOD(SealWrite)
        CHECK_METHOD(TableExists)
        CHECK_METHOD(WriteStatus)
#undef CHECK_METHOD
        EXPECT_TRUE(matched) << expected_method;
        if (inspect) inspect(request);
        if (error) std::rethrow_exception(error);
        Response result; if (response) result.CopyFrom(*response); return result;
    }
    template<class Message> Message &reply() {
        auto value = std::make_shared<Message>(); response = value; return *value;
    }
};
class MetadataClientUnit : public ::testing::Test {
protected:
    FakeRpc rpc;
    metadata_client_detail::Operations<FakeRpc> client{{"metadata.invalid", 8124}, rpc};
    MetadataTable table{"warehouse", "analytics", "orders"};
    MetadataWrite write;
    MetadataFile file;
    void SetUp() override {
        write.table = table; write.operation = "operation"; write.query = "query"; write.table_id = "table-id";
        write.base_metadata = "/metadata"; write.schema_id = 7;
        write.schema = {{9, "id", {LogicalTypeId::BigInt}, false}};
        file.query = "query"; file.stage = 3; file.task = 4; file.attempt = 5;
        file.path = "/data"; file.rows = 6; file.bytes = 7; file.sha256.assign(64, 'a');
    }
    static void expect_table(const wire::MetadataTable &value) {
        EXPECT_EQ(value.catalog(), "warehouse"); EXPECT_EQ(value.ns(), "analytics"); EXPECT_EQ(value.name(), "orders");
    }
    void expect_write(const std::string &method) {
        rpc.expected_method = method;
        rpc.inspect = [](const auto &message) {
            const auto *value = dynamic_cast<const wire::MetadataWrite *>(&message);
            ASSERT_NE(value, nullptr); expect_table(value->table());
            EXPECT_EQ(value->operation(), "operation"); EXPECT_EQ(value->table_id(), "table-id");
            EXPECT_EQ(value->base_metadata(), "/metadata"); EXPECT_EQ(value->schema_id(), 7);
            ASSERT_EQ(value->schema_size(), 1); EXPECT_EQ(value->schema(0).id(), 9u);
        };
    }
    static void expect_validation(const std::function<void()> &action) {
        try { action(); FAIL() << "expected validation error"; }
        catch (const MetadataError &error) { EXPECT_EQ(error.code, MetadataErrorCode::Validation); }
    }
};
TEST_F(MetadataClientUnit, RpcErrorCodesMapWithoutRetryAndLocalFailuresKeepTheirType) {
    const std::vector<std::pair<grpc::StatusCode, MetadataErrorCode>> cases{
        {grpc::StatusCode::INVALID_ARGUMENT, MetadataErrorCode::Validation},
        {grpc::StatusCode::ALREADY_EXISTS, MetadataErrorCode::Conflict}, {grpc::StatusCode::ABORTED, MetadataErrorCode::Conflict},
        {grpc::StatusCode::NOT_FOUND, MetadataErrorCode::NotFound}, {grpc::StatusCode::DATA_LOSS, MetadataErrorCode::IO},
        {grpc::StatusCode::UNIMPLEMENTED, MetadataErrorCode::Unsupported}, {grpc::StatusCode::PERMISSION_DENIED, MetadataErrorCode::PermissionDenied},
        {grpc::StatusCode::UNAVAILABLE, MetadataErrorCode::Unknown}, {grpc::StatusCode::DEADLINE_EXCEEDED, MetadataErrorCode::Unknown}};
    expect_write("WriteStatus");
    for (auto item : cases) {
        SCOPED_TRACE(static_cast<int>(item.first));
        rpc.error = std::make_exception_ptr(RpcStatusError({item.first, "remote failure"}));
        try { client.status(write); FAIL() << "expected mapped error"; }
        catch (const MetadataError &error) { EXPECT_EQ(error.code, item.second); EXPECT_STREQ(error.what(), "remote failure"); }
    }
    EXPECT_EQ(rpc.calls, 9);
    rpc.error = std::make_exception_ptr(NetworkError("offline"));
    EXPECT_THROW(client.status(write), NetworkError);
    EXPECT_EQ(rpc.calls, 10);
    rpc.error = {}; rpc.reply<wire::Ack>().set_state("committed"); EXPECT_EQ(client.status(write), "committed");
    EXPECT_EQ(rpc.calls, 11);
}
TEST_F(MetadataClientUnit, WriteLifecycleDoesNotConfuseAbortAcknowledgementWithCommit) {
    expect_write("BeginWrite"); client.begin(write);
    expect_write("CommitWrite"); rpc.reply<wire::MetadataRead>().set_metadata("/committed");
    EXPECT_EQ(client.commit(write).metadata, "/committed");
    expect_write("WriteStatus"); rpc.reply<wire::Ack>().set_state("prepared"); EXPECT_EQ(client.status(write), "prepared");
    expect_write("AbortWrite"); rpc.timeout = 237;
    for (const auto &state : {"", "prepared", "committed"}) {
        rpc.reply<wire::Ack>().set_state(state);
        try { client.abort(write, 237); FAIL() << "abort must be confirmed"; }
        catch (const MetadataError &error) { EXPECT_EQ(error.code, MetadataErrorCode::Unknown); }
    }
    rpc.reply<wire::Ack>().set_state("aborted"); EXPECT_NO_THROW(client.abort(write, 237));
    expect_write("ReclaimWrite"); rpc.timeout = 300000; client.reclaim(write);
    expect_write("AbortUnsealedRewrite"); rpc.timeout = 238; rpc.reply<wire::Ack>().set_state("aborted");
    EXPECT_EQ(client.abort_unsealed_rewrite(write, 238), "aborted");
    EXPECT_EQ(rpc.calls, 9);
}
TEST_F(MetadataClientUnit, ReadWithExplicitIdentityForwardsEqualitySnapshotOnlyAndCancellation) {
    rpc.expected_method = "BeginReadTransaction"; int checks = 0;
    const CancellationContext cancelled([&] { ++checks; });
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataBeginReadTransactionRequest *>(&message);
        ASSERT_NE(value, nullptr); expect_table(value->table()); EXPECT_EQ(value->transaction_id(), "tx");
        EXPECT_EQ(value->revision(), 4294967301LL); EXPECT_EQ(value->expected_table_id(), "expected-id");
        EXPECT_TRUE(value->snapshot_only()); ASSERT_TRUE(value->has_integer_equality());
        EXPECT_EQ(value->integer_equality().field_id(), 9u); EXPECT_EQ(value->integer_equality().value(), 0);
    };
    rpc.reply<wire::MetadataRead>().set_transaction_id("reply-tx");
    const auto result = client.begin_read_transaction(table, "tx", 4294967301LL, "expected-id", MetadataIntegerEquality{9, 0}, true, cancelled);
    EXPECT_EQ(result.transaction_id, "reply-tx"); EXPECT_EQ(checks, 1); EXPECT_EQ(rpc.calls, 1);
    EXPECT_FALSE(result.whole_table_ndv_absent);
}
TEST_F(MetadataClientUnit, MissingReadIdentityDescribesOnceAndOnlyKnownAbsenceUsesUnresolved) {
    rpc.expected_method = "DescribeTable";
    rpc.inspect = [&](const auto &message) {
        if (rpc.calls == 1) {
            const auto *value = dynamic_cast<const wire::MetadataTable *>(&message); ASSERT_NE(value, nullptr); expect_table(*value);
            rpc.reply<wire::MetadataTableDescription>().mutable_table()->set_table_id("described-id");
        } else {
            const auto *value = dynamic_cast<const wire::MetadataBeginReadTransactionRequest *>(&message); ASSERT_NE(value, nullptr);
            EXPECT_EQ(value->expected_table_id(), "described-id"); EXPECT_FALSE(value->has_integer_equality()); EXPECT_FALSE(value->snapshot_only());
            auto &reply = rpc.reply<wire::MetadataRead>();
            reply.set_transaction_id("tx");
            reply.set_whole_table_ndv_absent(true);
        }
        // Configure the following invocation only after this one's route check.
        rpc.expected_method = "BeginReadTransaction";
    };
    const auto read = client.begin_read_transaction(table, "tx");
    EXPECT_EQ(read.transaction_id, "tx"); EXPECT_EQ(rpc.calls, 2);
    EXPECT_TRUE(read.whole_table_ndv_absent);
    for (auto code : {MetadataErrorCode::NotFound, MetadataErrorCode::Unsupported}) {
        rpc.calls = 0; rpc.expected_method = "DescribeTable"; rpc.response.reset();
        rpc.inspect = [&](const auto &message) {
            if (rpc.calls == 1) { rpc.expected_method = "BeginReadTransaction"; rpc.error = std::make_exception_ptr(MetadataError(code, "absent")); }
            else {
                rpc.error = {};
                const auto *value = dynamic_cast<const wire::MetadataBeginReadTransactionRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->expected_table_id(), "unresolved");
            }
        };
        EXPECT_NO_THROW(client.begin_read_transaction(table, "tx")); EXPECT_EQ(rpc.calls, 2);
    }
    rpc.calls = 0; rpc.expected_method = "DescribeTable"; rpc.inspect = {};
    rpc.error = std::make_exception_ptr(MetadataError(MetadataErrorCode::PermissionDenied, "denied"));
    EXPECT_THROW(client.begin_read_transaction(table, "tx"), MetadataError); EXPECT_EQ(rpc.calls, 1);
}
TEST_F(MetadataClientUnit, ReadCompletionAbortAndAcquisitionCancelUseDistinctMethods) {
    int checked = 0; CancellationContext context([&] { ++checked; });
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataReadTransactionRequest *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->transaction_id(), "tx");
    };
    rpc.expected_method = "CommitReadTransaction"; client.commit_read_transaction(table, "tx", context);
    rpc.expected_method = "CancelReadAcquisition"; client.cancel_read_acquisition(table, "tx", context);
    rpc.expected_method = "AbortReadTransaction"; client.abort_read_transaction(table, "tx");
    EXPECT_EQ(checked, 2); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(MetadataClientUnit, AttemptRecordingForwardsCompleteRoleAndNeverSendsIncompatibleFiles) {
    rpc.expected_method = "RecordWriteAttempt"; rpc.timeout = 237;
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataWriteAttempt *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_EQ(value->write().operation(), "operation"); EXPECT_EQ(value->file().path(), "/data");
        EXPECT_EQ(value->file().stage(), 3u); EXPECT_EQ(value->file().task(), 4u); EXPECT_EQ(value->file().attempt(), 5u);
        EXPECT_EQ(value->worker(), "worker"); EXPECT_EQ(value->previous_worker(), "previous"); EXPECT_TRUE(value->closed()); EXPECT_FALSE(value->partitioned());
    };
    client.record_write_attempt(write, file, "worker", true, "previous", 237, {});
    auto deletion = file; deletion.position_delete = MetadataPositionDeleteFile{{"/data"}};
    expect_validation([&] { client.record_write_attempt(write, deletion, "worker", true, "", 237, {}); });
    auto delta = write; delta.row_delta = MetadataRowDelta{IcebergRowWriteCommand::Update, 0};
    file.matched_rows = 0;
    expect_validation([&] { client.record_write_attempt(delta, file, "worker", true, "", 237, {}); });
    EXPECT_EQ(rpc.calls, 1);
}
TEST_F(MetadataClientUnit, PartitionAttemptDerivesClosedFromSelectedFilesAndValidatesEveryRole) {
    rpc.expected_method = "RecordWriteAttempt"; rpc.timeout = 237;
    bool closed = false;
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataWriteAttempt *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_TRUE(value->partitioned()); EXPECT_EQ(value->closed(), closed); EXPECT_EQ(value->worker(), "worker"); EXPECT_EQ(value->previous_worker(), "previous");
        EXPECT_EQ(value->file().path(), "/data"); EXPECT_EQ(value->closed_files_size(), closed ? 1 : 0);
        if (closed) EXPECT_EQ(value->closed_files(0).path(), "/data");
    };
    client.record_partition_attempt(write, file, "worker", "previous", {}, 237, {});
    closed = true; client.record_partition_attempt(write, file, "worker", "previous", {file}, 237, {});
    auto invalid = file; invalid.position_delete = MetadataPositionDeleteFile{{"/data"}};
    expect_validation([&] { client.record_partition_attempt(write, file, "worker", "previous", {invalid}, 237, {}); });
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, HdfsUploadRegistrationAllowsMetastoreWaitWithoutShorteningLongerDeadlines) {
    using metadata_client_detail::write_registration_timeout_ms;
    const std::string root = "hdfs://cluster/table/data/attempt.parquet";
    EXPECT_EQ(write_registration_timeout_ms(root, 500), 10000);
    EXPECT_EQ(write_registration_timeout_ms(root, 15000), 15000);
    EXPECT_EQ(write_registration_timeout_ms("s3://bucket/file", 500), 500);
    EXPECT_EQ(write_registration_timeout_ms("/local/file", 3000), 3000);
    file.path = root;
    rpc.timeout = 10000;
    rpc.expected_method = "RegisterAttemptUploads";
    client.register_attempt_uploads(root, "worker", {file});
    rpc.expected_method = "BindAttemptUploadInode";
    client.bind_attempt_upload_inode(root, "worker", root, 4294967301ULL);
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, UploadIdentityAndIntentUseShortBudgetAndRejectDeleteRole) {
    rpc.expected_method = "BindAttemptUploadInode"; rpc.timeout = 3000;
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataUploadInode *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_EQ(value->root(), "/root"); EXPECT_EQ(value->worker(), "worker"); EXPECT_EQ(value->path(), "/data"); EXPECT_EQ(value->file_id(), 4294967301ULL);
    };
    client.bind_attempt_upload_inode("/root", "worker", "/data", 4294967301ULL);
    rpc.expected_method = "RegisterAttemptUploads";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataUploadIntent *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_EQ(value->root(), "/root"); EXPECT_EQ(value->worker(), "worker"); ASSERT_EQ(value->files_size(), 1); EXPECT_EQ(value->files(0).path(), "/data");
    };
    client.register_attempt_uploads("/root", "worker", {file});
    file.position_delete = MetadataPositionDeleteFile{{"/data"}};
    expect_validation([&] { client.register_attempt_uploads("/root", "worker", {file}); });
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, SealValidatesSelectionBeforeSendingAndPreservesChosenAttempt) {
    rpc.expected_method = "SealWrite";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataSealRequest *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_EQ(value->write().operation(), "operation"); ASSERT_EQ(value->files_size(), 1);
        EXPECT_EQ(value->files(0).query(), "query"); EXPECT_EQ(value->files(0).stage(), 3u); EXPECT_EQ(value->files(0).task(), 4u); EXPECT_EQ(value->files(0).attempt(), 5u);
    };
    client.seal(write, {file});
    auto invalid = file; invalid.position_delete = MetadataPositionDeleteFile{{"/data"}};
    expect_validation([&] { client.seal(write, {invalid}); });
    EXPECT_EQ(rpc.calls, 1);
    expect_validation([&] { client.seal(write, std::vector<MetadataFile>(metadata_seal_file_limit + 1, file)); });
    EXPECT_EQ(rpc.calls, 1);
    auto huge = write; huge.query.assign(metadata_seal_request_limit, 'x');
    expect_validation([&] { client.seal(huge, {file}); });
    EXPECT_EQ(rpc.calls, 1);
}
TEST_F(MetadataClientUnit, RewritePreviewKeepsOptionalPartitionIncludingOlderServerZeroFallback) {
    rpc.expected_method = "PreviewRewrite"; rpc.timeout = 237; std::optional<int64_t> partition;
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataRewritePreviewRequest *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->has_partition(), partition.has_value());
        if (partition) EXPECT_EQ(value->partition(), *partition);
        EXPECT_EQ(value->minimum_files(), 3u); EXPECT_EQ(value->target_bytes(), 4294967301ULL);
    };
    auto &reply = rpc.reply<wire::MetadataRewritePreview>(); reply.mutable_base()->set_table_id("table-id");
    auto *first = reply.add_files(); first->set_path("/z"); first->set_bytes(8); first->set_rows(9);
    auto result = client.preview_rewrite(table, partition, 237, 3, 4294967301ULL);
    EXPECT_FALSE(result.partition); EXPECT_EQ(result.base.table_id, "table-id"); ASSERT_EQ(result.files.size(), 1u);
    EXPECT_EQ(result.files[0].path, "/z"); EXPECT_EQ(result.files[0].bytes, 8u); EXPECT_EQ(result.files[0].rows, 9u);
    partition = 0; EXPECT_EQ(client.preview_rewrite(table, partition, 237, 3, 4294967301ULL).partition, 0);
    partition = 7; EXPECT_FALSE(client.preview_rewrite(table, partition, 237, 3, 4294967301ULL).partition);
    reply.set_partition(8); EXPECT_EQ(client.preview_rewrite(table, partition, 237, 3, 4294967301ULL).partition, 8);
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(MetadataClientUnit, RewriteResumeAndLookupUseSameOperationButDifferentMethods) {
    rpc.timeout = 237;
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataRewriteOperationRequest *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->operation(), "operation");
    };
    auto &reply = rpc.reply<wire::MetadataRewriteOperation>(); reply.set_state("committed"); reply.set_conflict("conflict");
    reply.mutable_receipt()->set_table_id("reply-id"); reply.mutable_receipt()->set_metadata("/reply"); reply.mutable_receipt()->set_rows(12); reply.mutable_receipt()->set_revision(13);
    for (bool resume : {false, true}) {
        rpc.expected_method = resume ? "ResumeRewriteOperation" : "GetRewriteOperation";
        const auto result = client.rewrite_operation(table, "operation", resume, 237);
        EXPECT_EQ(result.state, "committed"); EXPECT_EQ(result.conflict, "conflict"); EXPECT_EQ(result.table_id, "reply-id");
        EXPECT_EQ(result.metadata, "/reply"); EXPECT_EQ(result.rows, 12u); EXPECT_EQ(result.revision, 13);
    }
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, RewriteCheckPagesEnforceRequestedLimitAndPreserveResumeCursor) {
    rpc.expected_method = "ListDataRewriteChecks"; rpc.timeout = 237;
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataDataRewriteChecksRequest *>(&message); ASSERT_NE(value, nullptr);
        EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->ns(), "analytics"); EXPECT_EQ(value->after(), "cursor"); EXPECT_EQ(value->limit(), 1u);
    };
    auto &reply = rpc.reply<wire::MetadataDataRewriteChecks>(); auto *check = reply.add_checks();
    check->mutable_table()->set_name("orders"); check->set_table_id("id"); check->set_metadata("/metadata");
    const auto result = client.list_data_rewrite_checks("warehouse", "analytics", "cursor", 1, 237);
    ASSERT_EQ(result.size(), 1u); EXPECT_EQ(result[0].table.name, "orders"); EXPECT_EQ(result[0].table_id, "id"); EXPECT_EQ(result[0].metadata, "/metadata");
    reply.add_checks(); expect_validation([&] { client.list_data_rewrite_checks("warehouse", "analytics", "cursor", 1, 237); });
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, RewriteCheckCountBatches128WithoutDroppingOrRepeatingScopes) {
    rpc.expected_method = "CountDataRewriteChecks"; rpc.timeout = 237;
    std::vector<MetadataTable> scopes;
    for (int i = 0; i < 257; ++i) scopes.push_back({"warehouse", "analytics", "table" + std::to_string(i)});
    size_t consumed = 0;
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataDataRewriteCountRequest *>(&message); ASSERT_NE(value, nullptr);
        ASSERT_EQ(value->scopes_size(), consumed == 256 ? 1 : 128);
        for (const auto &scope : value->scopes()) {
            EXPECT_EQ(scope.catalog(), "warehouse"); EXPECT_EQ(scope.ns(), "analytics"); EXPECT_EQ(scope.name(), "table" + std::to_string(consumed++));
        }
        rpc.reply<wire::MetadataDataRewriteCount>().set_tables(4294967301ULL);
    };
    EXPECT_EQ(client.count_data_rewrite_checks({}, 237), 0u); EXPECT_EQ(rpc.calls, 0);
    EXPECT_EQ(client.count_data_rewrite_checks(scopes, 237), 3ULL * 4294967301ULL); EXPECT_EQ(consumed, 257u); EXPECT_EQ(rpc.calls, 3);
    rpc.expected_method = "FinishDataRewriteCheck"; rpc.response.reset();
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataDataRewriteCheck *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->table_id(), "id"); EXPECT_EQ(value->metadata(), "/metadata");
    };
    client.finish_data_rewrite_check({table, "id", "/metadata"}, 237);
}
TEST_F(MetadataClientUnit, ExpirationAndMaintenanceKeepAllRetentionCoordinates) {
    rpc.expected_method = "PreviewExpiration";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataExpirationRequest *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->older_than_ms(), 4294967301LL); EXPECT_EQ(value->retain_last(), 3);
    };
    auto &preview = rpc.reply<wire::MetadataExpirationPreview>(); preview.set_metadata("/base"); preview.add_expired_snapshots(9); preview.add_expired_snapshots(2);
    const auto result = client.preview_expiration(table, 4294967301LL, 3); EXPECT_EQ(result.metadata, "/base"); EXPECT_EQ(result.expired_snapshots, (std::vector<int64_t>{9, 2}));
    rpc.expected_method = "ExpireSnapshots";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataExpirationRequest *>(&message); ASSERT_NE(value, nullptr);
        expect_table(value->table()); EXPECT_EQ(value->operation(), "operation"); EXPECT_EQ(value->expected_metadata(), "/base");
        EXPECT_EQ(value->older_than_ms(), 4294967301LL); EXPECT_EQ(value->retain_last(), 3); EXPECT_EQ(value->retain_metadata(), 4);
    };
    auto &reply = rpc.reply<wire::MetadataMaintenanceResult>(); reply.set_state("done"); reply.set_metadata("/next"); reply.set_error("diagnostic");
    const auto maintained = client.expire_snapshots(table, "operation", "/base", 4294967301LL, 3, 4);
    EXPECT_EQ(maintained.state, "done"); EXPECT_EQ(maintained.metadata, "/next"); EXPECT_EQ(maintained.error, "diagnostic");
    rpc.expected_method = "MaintenanceStatus";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataMaintenanceRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table()); EXPECT_EQ(value->operation(), "operation"); };
    EXPECT_EQ(client.maintenance_status(table, "operation").state, "done"); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(MetadataClientUnit, SchemaRequestsKeepFixedIdentityTypeAndUseDistinctActions) {
    MetadataAddColumn add{table, "operation", "table-id", "/metadata", 7, "extra", {LogicalTypeId::Decimal, 18, 3}};
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataAddColumnRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table());
        EXPECT_EQ(value->operation(), "operation"); EXPECT_EQ(value->expected_table_id(), "table-id"); EXPECT_EQ(value->expected_metadata(), "/metadata"); EXPECT_EQ(value->expected_schema_id(), 7);
        EXPECT_EQ(value->column_name(), "extra"); EXPECT_EQ(value->column_type().kind(), wire::TYPEKIND_DECIMAL); EXPECT_EQ(value->column_type().precision(), 18u); EXPECT_EQ(value->column_type().scale(), 3u);
    };
    rpc.expected_method = "AddNullableColumn"; rpc.reply<wire::MetadataRead>().set_metadata("/next"); EXPECT_EQ(client.add_nullable_column(add).metadata, "/next");
    rpc.expected_method = "SchemaChangeStatus"; rpc.reply<wire::Ack>().set_state("prepared"); EXPECT_EQ(client.schema_change_status(add), "prepared");
    rpc.expected_method = "AbortSchemaChange"; client.abort_schema_change(add); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(MetadataClientUnit, SerializedControlAndReceiptKeepTheirProtocolAndShortReceiptBudget) {
    rpc.expected_method = "LookupWriteReceipt"; rpc.timeout = 5000;
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::WriteReceiptRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->operation(), "operation"); };
    const auto expected_receipt = rpc.reply<wire::WriteReceiptResponse>().SerializeAsString();
    EXPECT_EQ(client.lookup_write_receipt("operation"), expected_receipt);
    rpc.expected_method = "SchemaControl"; rpc.timeout = 300000;
    rpc.inspect = [](const auto &message) { EXPECT_EQ(message.GetTypeName(), wire::SchemaControlRequest{}.GetTypeName()); };
    const auto expected_control = rpc.reply<wire::SchemaControlResponse>().SerializeAsString();
    EXPECT_EQ(client.schema_control(wire::SchemaControlRequest{}.SerializeAsString()), expected_control);
    EXPECT_THROW(client.schema_control(std::string(1, '\xff')), std::invalid_argument);
    EXPECT_THROW(client.schema_control(std::string(1024 * 1024 + 1, 'x')), std::invalid_argument);
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, DropRequestAndStatusKeepSeparateIdentityAndFullReply) {
    rpc.expected_method = "DropTable";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataDropRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table());
        EXPECT_EQ(value->operation(), "operation"); EXPECT_EQ(value->expected_table_id(), "table-id"); EXPECT_EQ(value->expected_metadata(), "/metadata"); EXPECT_EQ(value->mode(), "purge");
    };
    auto &reply = rpc.reply<wire::MetadataDropResult>(); reply.set_operation("reply-op"); reply.set_table_id("reply-id"); reply.set_metadata("/reply"); reply.set_mode("purge"); reply.set_state("done"); reply.set_error("detail");
    auto check = [](const MetadataDropResult &value) { EXPECT_EQ(value.operation, "reply-op"); EXPECT_EQ(value.table_id, "reply-id"); EXPECT_EQ(value.metadata, "/reply"); EXPECT_EQ(value.mode, "purge"); EXPECT_EQ(value.state, "done"); EXPECT_EQ(value.error, "detail"); };
    check(client.drop_table(table, "operation", "table-id", "/metadata", "purge"));
    rpc.expected_method = "DropTableStatus"; rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataDropStatusRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->operation(), "operation"); };
    check(client.drop_table_status("operation")); EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, ViewLookupKeepsOptionalCurrentDefinitionAndOrderedRepresentations) {
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataTable *>(&message); ASSERT_NE(value, nullptr); expect_table(*value); };
    rpc.expected_method = "LoadView"; auto &reply = rpc.reply<wire::MetadataViewSnapshot>(); reply.set_view_id("view-id"); reply.set_metadata("/view"); reply.set_document("document");
    auto result = client.load_view(table); EXPECT_EQ(result.head.view_id, "view-id"); EXPECT_EQ(result.head.metadata, "/view"); EXPECT_EQ(result.document, "document"); EXPECT_FALSE(result.current);
    auto *current = reply.mutable_current(); current->set_version_id(7); current->set_timestamp_ms(4294967301LL); current->set_default_catalog(""); current->add_default_namespace("analytics"); current->add_default_namespace("nested"); (*current->mutable_properties())["key"] = "value";
    auto *field = current->add_schema(); field->set_id(9); field->set_name("id"); field->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
    auto *representation = current->add_representations(); representation->set_dialect("spark"); representation->set_sql("select 1"); representation = current->add_representations(); representation->set_dialect("postgresql"); representation->set_sql("select 2");
    rpc.expected_method = "LoadCurrentView"; result = client.load_current_view(table); ASSERT_TRUE(result.current); EXPECT_EQ(result.current->version_id, 7); EXPECT_EQ(result.current->timestamp_ms, 4294967301LL); EXPECT_EQ(result.current->default_catalog, ""); EXPECT_EQ(result.current->default_namespace, (std::vector<std::string>{"analytics", "nested"})); EXPECT_EQ(result.current->properties.at("key"), "value"); EXPECT_EQ(result.current->schema, write.schema); ASSERT_EQ(result.current->representations.size(), 2u); EXPECT_EQ(result.current->representations[0].dialect, "spark"); EXPECT_EQ(result.current->representations[0].sql, "select 1"); EXPECT_EQ(result.current->representations[1].dialect, "postgresql"); EXPECT_EQ(result.current->representations[1].sql, "select 2");
    current->clear_default_catalog();
    const auto without_catalog = client.load_current_view(table);
    ASSERT_TRUE(without_catalog.current);
    EXPECT_FALSE(without_catalog.current->default_catalog);
    auto *type = current->mutable_schema(0)->mutable_type();
    type->set_kind(wire::TYPEKIND_INTERNAL_LIST);
    type->add_children()->set_kind(wire::TYPEKIND_BIGINT);
    EXPECT_THROW(client.load_current_view(table), std::invalid_argument);
}
TEST_F(MetadataClientUnit, ViewCommitKeepsPropertyModeExpectedHeadAndDefaultCatalogPresence) {
    rpc.expected_method = "CommitViewDefinition";
    MetadataViewDefinition definition; definition.sql = "select 1"; definition.dialect = "postgresql"; definition.schema = write.schema; definition.properties = {{"key", "value"}}; definition.default_namespace = {"analytics"};
    std::optional<MetadataViewHead> expected;
    wire::MetadataViewCommit::PropertyUpdate mode = wire::MetadataViewCommit::MERGE;
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::MetadataViewCommit *>(&message); ASSERT_NE(value, nullptr); expect_table(value->view());
        EXPECT_EQ(value->sql(), "select 1"); EXPECT_EQ(value->dialect(), "postgresql"); EXPECT_EQ(value->has_default_catalog(), definition.default_catalog.has_value());
        if (definition.default_catalog) EXPECT_EQ(value->default_catalog(), *definition.default_catalog);
        ASSERT_EQ(value->default_namespace_size(), 1); EXPECT_EQ(value->default_namespace(0), "analytics"); EXPECT_EQ(value->schema_size(), 1); EXPECT_EQ(value->properties().at("key"), "value"); EXPECT_EQ(value->property_update(), mode);
        EXPECT_EQ(value->expected_view_id(), expected ? "view-id" : ""); EXPECT_EQ(value->expected_metadata(), expected ? "/base" : "");
    };
    client.commit_view(table, definition);
    expected = MetadataViewHead{"view-id", "/base"}; definition.default_catalog = ""; definition.property_update = MetadataViewPropertyUpdate::Replace; mode = wire::MetadataViewCommit::REPLACE;
    client.commit_view(table, definition, expected);
    definition.property_update = MetadataViewPropertyUpdate::RefreshDefinition; mode = wire::MetadataViewCommit::REFRESH_DEFINITION;
    client.commit_view(table, definition, expected); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(MetadataClientUnit, CatalogAndTableDescriptionsUseCorrectLookupAndFixedVersion) {
    rpc.expected_method = "DescribeCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataName *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "warehouse"); };
    auto &catalog = rpc.reply<wire::MetadataCatalogDescription>(); catalog.set_kind("internal"); catalog.mutable_catalog()->set_id("catalog-id");
    EXPECT_EQ(client.describe_catalog_v2("warehouse").kind, "internal"); EXPECT_EQ(client.describe_catalog("warehouse").id, "catalog-id");
    rpc.expected_method = "DescribeTable"; rpc.timeout = 237;
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataTable *>(&message); ASSERT_NE(value, nullptr); expect_table(*value); };
    auto &description = rpc.reply<wire::MetadataTableDescription>(); description.mutable_table()->set_table_id("table-id"); description.set_source_identity("source");
    EXPECT_EQ(client.describe_table_v2(table, {}, 237).source_identity, "source");
    rpc.timeout = 300000; EXPECT_EQ(client.describe_table(table).table_id, "table-id");
    rpc.expected_method = "DescribeTableVersion";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataDescribeVersionRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table()); EXPECT_EQ(value->metadata_uri(), "/version"); };
    EXPECT_EQ(client.describe_table_version(table, "/version").table.table_id, "table-id");
    rpc.expected_method = "DescribeLayout";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataLayoutRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table()); EXPECT_EQ(value->metadata_uri(), "/version"); };
    EXPECT_EQ(client.describe_layout(table, "/version").table.table_id, "table-id");
    rpc.expected_method = "TableExists";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataTable *>(&message); ASSERT_NE(value, nullptr); expect_table(*value); };
    auto &exists = rpc.reply<wire::BoolResponse>(); EXPECT_FALSE(client.table_exists(table)); exists.set_value(true); EXPECT_TRUE(client.table_exists(table)); EXPECT_EQ(rpc.calls, 8);
}
TEST_F(MetadataClientUnit, NamespaceDescriptionAndCreateTableCarryFullCoordinates) {
    rpc.expected_method = "DescribeNamespace";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataNamespaceRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->ns(), "analytics"); };
    auto &ns = rpc.reply<wire::MetadataNamespace>(); ns.set_catalog("warehouse"); ns.set_name("analytics"); (*ns.mutable_properties())["key"] = "value";
    EXPECT_EQ(client.describe_namespace("warehouse", "analytics").properties.at("key"), "value");
    rpc.expected_method = "CreateTable";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataCreateRequest *>(&message); ASSERT_NE(value, nullptr); expect_table(value->table()); EXPECT_EQ(value->operation(), "operation"); ASSERT_EQ(value->schema_size(), 1); EXPECT_EQ(value->schema(0).id(), 9u); EXPECT_EQ(value->schema(0).name(), "id"); };
    rpc.reply<wire::MetadataRead>().set_table_id("created-id"); EXPECT_EQ(client.create(table, "operation", write.schema).table_id, "created-id"); EXPECT_EQ(rpc.calls, 2);
}
TEST_F(MetadataClientUnit, ManagementActionsUseCorrectTypedRequestAndImmutableOperation) {
    rpc.expected_method = "CreateCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataCatalogOperation *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->operation(), "operation"); };
    client.create_catalog("warehouse", "operation"); rpc.expected_method = "DropCatalog"; client.drop_catalog("warehouse", "operation");
    rpc.expected_method = "RenameCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataRenameRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->replacement(), "new-name"); EXPECT_EQ(value->operation(), "operation"); };
    client.rename_catalog("warehouse", "new-name", "operation");
    rpc.expected_method = "CreateNamespace";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataNamespaceProperties *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->ns(), "analytics"); EXPECT_EQ(value->operation(), "operation"); EXPECT_EQ(value->properties().at("key"), "value"); };
    client.create_namespace("warehouse", "analytics", "operation", {{"key", "value"}});
    rpc.expected_method = "ReplaceNamespaceProperties"; client.replace_namespace_properties("warehouse", "analytics", "operation", {{"key", "value"}});
    rpc.expected_method = "DropNamespace";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataNamespaceOperation *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->ns(), "analytics"); EXPECT_EQ(value->operation(), "operation"); };
    client.drop_namespace("warehouse", "analytics", "operation"); EXPECT_EQ(rpc.calls, 6);
}
TEST_F(MetadataClientUnit, AttachmentDetachAndRefreshUseOwnProtocolMethods) {
    rpc.expected_method = "AttachCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataAttachmentRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "external"); EXPECT_EQ(value->connector(), "hudi"); EXPECT_EQ(value->root(), "/warehouse"); EXPECT_EQ(value->operation(), "operation"); };
    client.attach_catalog("external", "hudi", "/warehouse", "operation");
    rpc.expected_method = "DetachCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataDetachRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "external"); EXPECT_EQ(value->operation(), "operation"); };
    client.detach_catalog("external", "operation"); rpc.expected_method = "RefreshCatalog";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataName *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "external"); };
    client.refresh_catalog("external"); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(MetadataClientUnit, ListsKeepOrderAndRejectResponsesBeyondOneHundredThousand) {
    rpc.expected_method = "ListCatalogs";
    rpc.inspect = [](const auto &message) { EXPECT_EQ(message.GetTypeName(), wire::Empty{}.GetTypeName()); };
    auto &catalogs = rpc.reply<wire::CatalogsResponse>(); catalogs.add_catalogs()->set_name("z"); catalogs.add_catalogs()->set_name("a");
    auto result = client.list_catalogs(); ASSERT_EQ(result.size(), 2u); EXPECT_EQ(result[0].name, "z"); EXPECT_EQ(result[1].name, "a");
    while (catalogs.catalogs_size() < 100000) catalogs.add_catalogs();
    EXPECT_EQ(client.list_catalogs().size(), 100000u); catalogs.add_catalogs(); expect_validation([&] { client.list_catalogs(); });
    rpc.expected_method = "ListNamespaces";
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataName *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "warehouse"); };
    auto &namespaces = rpc.reply<wire::NamespacesResponse>(); namespaces.add_namespaces()->set_name("z"); namespaces.add_namespaces()->set_name("a");
    const auto ns = client.list_namespaces("warehouse"); ASSERT_EQ(ns.size(), 2u); EXPECT_EQ(ns[0].name, "z"); EXPECT_EQ(ns[1].name, "a");
    while (namespaces.namespaces_size() <= 100000) namespaces.add_namespaces(); expect_validation([&] { client.list_namespaces("warehouse"); });
    rpc.expected_method = "ListTables"; rpc.timeout = 237;
    rpc.inspect = [](const auto &message) { const auto *value = dynamic_cast<const wire::MetadataNamespaceRequest *>(&message); ASSERT_NE(value, nullptr); EXPECT_EQ(value->catalog(), "warehouse"); EXPECT_EQ(value->ns(), "analytics"); };
    auto &tables = rpc.reply<wire::TablesResponse>(); tables.add_tables()->set_name("z"); tables.add_tables()->set_name("a");
    const auto table_list = client.list_tables("warehouse", "analytics", 237); ASSERT_EQ(table_list.size(), 2u); EXPECT_EQ(table_list[0].name, "z"); EXPECT_EQ(table_list[1].name, "a");
    while (tables.tables_size() <= 100000) tables.add_tables(); expect_validation([&] { client.list_tables("warehouse", "analytics", 237); });
    EXPECT_EQ(rpc.calls, 7);
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
