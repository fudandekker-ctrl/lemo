#include "gtest_runner.hpp"
#include "../src/catalog_client_operations.hpp"
#include <exception>
#include <type_traits>

namespace {
using namespace lemo;
using Stub = wire::Catalog::Stub;
class FakeRpc {
public:
    int calls = 0;
    std::string expected_method;
    std::function<void(const google::protobuf::Message &)> inspect;
    std::shared_ptr<google::protobuf::Message> response;
    std::exception_ptr error;
    template<class Response, class Request, class Method>
    Response invoke(const Endpoint &endpoint, int timeout, const Request &request, Method method) {
        ++calls;
        EXPECT_EQ(endpoint.host, "catalog.invalid"); EXPECT_EQ(endpoint.port, 8123);
        EXPECT_EQ(timeout, 237);
        bool matched = false;
#define CHECK_METHOD(name) \
        if constexpr (std::is_same_v<Method, decltype(&Stub::name)>) { \
            if (expected_method == #name && method == &Stub::name) matched = true; \
        }
        CHECK_METHOD(BeginWrite) CHECK_METHOD(RebaseWrite) CHECK_METHOD(WriteRequest)
        CHECK_METHOD(AbortWrite) CHECK_METHOD(AbortWriteRequest) CHECK_METHOD(WriteState)
        CHECK_METHOD(ReferenceIndex) CHECK_METHOD(SnapshotReferenceIndex) CHECK_METHOD(PublishedFiles)
        CHECK_METHOD(FenceOrphanFiles) CHECK_METHOD(Committed) CHECK_METHOD(OwnedFiles)
        CHECK_METHOD(RecordPublishedFile) CHECK_METHOD(ReferenceGroupRegistered) CHECK_METHOD(RegisterReferenceGroup)
        CHECK_METHOD(SealReferenceGroups) CHECK_METHOD(BackfillReferences) CHECK_METHOD(Commit)
        CHECK_METHOD(Load) CHECK_METHOD(ReserveFiles) CHECK_METHOD(SealReferences)
#undef CHECK_METHOD
        EXPECT_TRUE(matched) << expected_method;
        if (inspect) inspect(request);
        if (error) std::rethrow_exception(error);
        Response result;
        if (response) result.CopyFrom(*response);
        return result;
    }
    template<class Message>
    Message &reply() {
        auto value = std::make_shared<Message>(); response = value; return *value;
    }
};
class CatalogClientUnit : public ::testing::Test {
protected:
    Endpoint endpoint{"catalog.invalid", 8123};
    FakeRpc rpc;
    catalog_client_detail::Operations<FakeRpc> client{endpoint, 237, rpc};
    CatalogCommit request{"operation", "table-id", "orders", 4294967301LL, "/metadata/current",
                          {{7, "id", {LogicalTypeId::BigInt}, false}}};
    const PublishedFile file{"/data/group", 4294967302LL, std::string(64, 'a')};
    void expect_id(const std::string &method) {
        rpc.expected_method = method;
        rpc.inspect = [](const auto &message) {
            const auto *id = dynamic_cast<const wire::CatalogId *>(&message);
            ASSERT_NE(id, nullptr); EXPECT_EQ(id->request_id(), "operation");
        };
    }
    void expect_commit(const std::string &method) {
        rpc.expected_method = method;
        rpc.inspect = [](const auto &message) {
            const auto *value = dynamic_cast<const wire::CatalogCommit *>(&message);
            ASSERT_NE(value, nullptr);
            EXPECT_EQ(value->request_id(), "operation"); EXPECT_EQ(value->table_id(), "table-id");
            EXPECT_EQ(value->name(), "orders"); EXPECT_EQ(value->expected_revision(), 4294967301LL);
            EXPECT_EQ(value->metadata_uri(), "/metadata/current"); ASSERT_EQ(value->schema_size(), 1);
            EXPECT_EQ(value->schema(0).id(), 7u); EXPECT_EQ(value->schema(0).name(), "id");
            EXPECT_EQ(value->schema(0).type().kind(), wire::TYPEKIND_BIGINT); EXPECT_FALSE(value->schema(0).nullable());
        };
    }
    void snapshot_reply() {
        auto *value = rpc.reply<wire::CatalogSnapshotResponse>().mutable_snapshot();
        value->set_table_id("reply-table"); value->set_name("reply-name");
        value->set_revision(4294967303LL); value->set_metadata_uri("/reply/metadata");
        auto *field = value->add_schema(); field->set_id(9); field->set_name("reply-column");
        field->mutable_type()->set_kind(wire::TYPEKIND_BOOLEAN); field->set_nullable(true);
    }
    void expect_snapshot(const CatalogSnapshot &value) {
        EXPECT_EQ(value.table_id, "reply-table"); EXPECT_EQ(value.name, "reply-name");
        EXPECT_EQ(value.revision, 4294967303LL); EXPECT_EQ(value.metadata_uri, "/reply/metadata");
        EXPECT_EQ(value.schema, (LogicalSchema{{9, "reply-column", {LogicalTypeId::Boolean}, true}}));
    }
};
TEST_F(CatalogClientUnit, BeginAndBothAbortOverloadsUseDistinctMethodsAndRequiredState) {
    rpc.reply<wire::CatalogState>().set_state(wire::WRITE_ABORTED);
    expect_commit("BeginWrite"); EXPECT_EQ(client.begin_write(request), WriteState::Aborted);
    expect_commit("AbortWriteRequest"); EXPECT_EQ(client.abort_write(request), WriteState::Aborted);
    expect_id("AbortWrite"); EXPECT_EQ(client.abort_write("operation"), WriteState::Aborted);
    EXPECT_EQ(rpc.calls, 3);
    rpc.reply<wire::CatalogState>();
    EXPECT_THROW(client.abort_write("operation"), std::invalid_argument);
    expect_commit("BeginWrite");
    EXPECT_THROW(client.begin_write(request), std::invalid_argument);
    expect_commit("AbortWriteRequest");
    EXPECT_THROW(client.abort_write(request), std::invalid_argument);
    EXPECT_EQ(rpc.calls, 6);
}
TEST_F(CatalogClientUnit, RebaseSendsBothCompleteCandidatesAndRequiresState) {
    auto next = request; next.expected_revision = 4294967302LL; next.metadata_uri = "/metadata/next";
    rpc.expected_method = "RebaseWrite";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::RebaseWriteRequest *>(&message);
        ASSERT_NE(value, nullptr); ASSERT_TRUE(value->has_previous()); ASSERT_TRUE(value->has_next());
        EXPECT_EQ(value->previous().request_id(), "operation"); EXPECT_EQ(value->next().request_id(), "operation");
        EXPECT_EQ(value->previous().table_id(), "table-id"); EXPECT_EQ(value->next().table_id(), "table-id");
        EXPECT_EQ(value->previous().expected_revision(), 4294967301LL); EXPECT_EQ(value->next().expected_revision(), 4294967302LL);
        EXPECT_EQ(value->previous().metadata_uri(), "/metadata/current"); EXPECT_EQ(value->next().metadata_uri(), "/metadata/next");
        EXPECT_EQ(value->previous().schema_size(), 1); EXPECT_EQ(value->next().schema_size(), 1);
    };
    rpc.reply<wire::CatalogState>().set_state(wire::WRITE_PREPARED);
    EXPECT_EQ(client.rebase_write(request, next), WriteState::Prepared);
    rpc.reply<wire::CatalogState>();
    EXPECT_THROW(client.rebase_write(request, next), std::invalid_argument);
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(CatalogClientUnit, OptionalStateDistinguishesUnknownPreparedAndInvalid) {
    expect_id("WriteState");
    auto &reply = rpc.reply<wire::CatalogState>();
    EXPECT_FALSE(client.write_state("operation"));
    reply.set_state(wire::WRITE_PREPARED); EXPECT_EQ(client.write_state("operation"), WriteState::Prepared);
    reply.set_state(static_cast<wire::WriteStateValue>(77));
    EXPECT_THROW(client.write_state("operation"), std::invalid_argument);
    reply.set_state(wire::WRITE_COMMITTED); EXPECT_EQ(client.write_state("operation"), WriteState::Committed);
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(CatalogClientUnit, CommitAndCommittedHaveDifferentResponsePresenceContracts) {
    expect_commit("Commit");
    EXPECT_THROW(client.commit(request), std::invalid_argument);
    snapshot_reply(); expect_snapshot(client.commit(request));
    expect_id("Committed"); const auto committed = client.committed("operation");
    ASSERT_TRUE(committed); expect_snapshot(*committed);
    rpc.reply<wire::CatalogSnapshotResponse>(); EXPECT_FALSE(client.committed("operation"));
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(CatalogClientUnit, LoadPreservesAbsentAndExplicitRevisionAndRequiresSnapshot) {
    rpc.expected_method = "Load";
    bool present = false; int64_t number = 0;
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::CatalogLoadRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->name(), "orders");
        EXPECT_EQ(value->has_revision(), present); if (present) EXPECT_EQ(value->revision(), number);
    };
    snapshot_reply(); expect_snapshot(client.load("orders", {}));
    present = true; expect_snapshot(client.load("orders", 0));
    number = 4294967303LL; expect_snapshot(client.load("orders", number));
    rpc.reply<wire::CatalogSnapshotResponse>();
    EXPECT_THROW(client.load("orders", number), std::invalid_argument);
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(CatalogClientUnit, WriteRequestKeepsMissingAndPresentPayloadDistinct) {
    expect_id("WriteRequest"); EXPECT_FALSE(client.write_request("operation"));
    auto *value = rpc.reply<wire::CatalogWriteRequestResponse>().mutable_request();
    value->set_request_id("returned-operation"); value->set_table_id("returned-table"); value->set_name("returned-name");
    value->set_expected_revision(4294967301LL); value->set_metadata_uri("/returned");
    const auto result = client.write_request("operation"); ASSERT_TRUE(result);
    EXPECT_EQ(result->request_id, "returned-operation"); EXPECT_EQ(result->table_id, "returned-table");
    EXPECT_EQ(result->name, "returned-name"); EXPECT_EQ(result->metadata_uri, "/returned");
    EXPECT_EQ(result->expected_revision, 4294967301LL); EXPECT_TRUE(result->schema.empty());
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(CatalogClientUnit, ReferenceLookupsPreservePresenceAndSnapshotCoordinates) {
    expect_id("ReferenceIndex"); EXPECT_FALSE(client.reference_index("operation"));
    auto *index = rpc.reply<wire::ReferenceIndexResponse>().mutable_index();
    index->add_roots("/z"); index->add_roots("/a");
    auto *group = index->add_groups(); group->set_uri("/group"); group->set_bytes(8); group->set_sha256("hash");
    const auto result = client.reference_index("operation"); ASSERT_TRUE(result);
    EXPECT_EQ(result->roots, (std::vector<std::string>{"/z", "/a"})); ASSERT_EQ(result->groups.size(), 1u);
    EXPECT_EQ(result->groups[0].uri, "/group"); EXPECT_EQ(result->groups[0].bytes, 8); EXPECT_EQ(result->groups[0].sha256, "hash");
    rpc.expected_method = "SnapshotReferenceIndex";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::CatalogRevisionRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->table_id(), "table-id"); EXPECT_EQ(value->revision(), 4294967301LL);
    };
    ASSERT_TRUE(client.snapshot_reference_index("table-id", 4294967301LL));
    rpc.reply<wire::ReferenceIndexResponse>(); EXPECT_FALSE(client.snapshot_reference_index("table-id", 4294967301LL));
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(CatalogClientUnit, OwnedAndPublishedListsPreserveOrderAndChecksummedDescriptors) {
    expect_id("OwnedFiles"); EXPECT_TRUE(client.owned_files("operation").empty());
    auto &strings = rpc.reply<wire::StringListResponse>(); strings.add_values("/z"); strings.add_values("/a"); strings.add_values("/z");
    EXPECT_EQ(client.owned_files("operation"), (std::vector<std::string>{"/z", "/a", "/z"}));
    for (const auto &method : {"PublishedFiles", "FenceOrphanFiles"}) {
        expect_id(method); auto &files = rpc.reply<wire::PublishedFilesResponse>();
        auto *first = files.add_files(); first->set_uri("/z"); first->set_bytes(4294967302LL); first->set_sha256(std::string(64,'a'));
        auto *second = files.add_files(); second->set_uri("/a"); second->set_bytes(0); second->set_sha256(std::string(64,'b'));
        const auto result = method == std::string("PublishedFiles") ? client.published_files("operation") : client.fence_orphan_files("operation");
        ASSERT_EQ(result.size(), 2u); EXPECT_EQ(result[0].uri, "/z"); EXPECT_EQ(result[0].bytes, 4294967302LL); EXPECT_EQ(result[0].sha256, std::string(64,'a'));
        EXPECT_EQ(result[1].uri, "/a"); EXPECT_EQ(result[1].bytes, 0); EXPECT_EQ(result[1].sha256,std::string(64,'b'));
    }
    EXPECT_EQ(rpc.calls, 4);
}
TEST_F(CatalogClientUnit, InvalidPublicationResponseFailsWithoutFallbackAndNextCallRecovers) {
    for (const auto &method : {"PublishedFiles", "FenceOrphanFiles"}) {
        expect_id(method);
        for (const auto &digest : {std::string{},std::string(63,'a'),std::string(64,'g'),std::string(64,'A'),std::string(64,'a')+std::string("\0tail",5)}) {
            auto &response=rpc.reply<wire::PublishedFilesResponse>();
            auto *file=response.add_files();file->set_uri("/object");file->set_bytes(0);file->set_sha256(digest);
            const auto before=rpc.calls;
            EXPECT_THROW((method==std::string("PublishedFiles")?client.published_files("operation"):client.fence_orphan_files("operation")),std::runtime_error);
            EXPECT_EQ(rpc.calls,before+1);
        }
        auto &response=rpc.reply<wire::PublishedFilesResponse>();
        auto *file=response.add_files();file->set_uri("/object");file->set_bytes(0);file->set_sha256(std::string(64,'a'));
        const auto result=method==std::string("PublishedFiles")?client.published_files("operation"):client.fence_orphan_files("operation");
        ASSERT_EQ(result.size(),1u);EXPECT_EQ(result[0].sha256,std::string(64,'a'));
    }
}

TEST_F(CatalogClientUnit, ReserveAndFlatSealKeepRequestIdAndOriginalUriSequence) {
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::CatalogFileList *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->request_id(), "operation");
        ASSERT_EQ(value->uris_size(), 3); EXPECT_EQ(value->uris(0), "/z"); EXPECT_EQ(value->uris(1), "/a"); EXPECT_EQ(value->uris(2), "/z");
    };
    rpc.expected_method = "ReserveFiles"; client.reserve_files("operation", {"/z", "/a", "/z"});
    rpc.expected_method = "SealReferences"; client.seal_references("operation", {"/z", "/a", "/z"});
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(CatalogClientUnit, PublicationAndGroupLookupUseCorrectIdentityAndCompleteFingerprint) {
    rpc.expected_method = "RecordPublishedFile";
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::CatalogPublishedFile *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->request_id(), "operation"); ASSERT_TRUE(value->has_file());
        EXPECT_EQ(value->file().uri(), file.uri); EXPECT_EQ(value->file().bytes(), file.bytes); EXPECT_EQ(value->file().sha256(), file.sha256);
    };
    client.record_published_file("operation", file);
    rpc.expected_method = "ReferenceGroupRegistered";
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::ReferenceGroupRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->table_id(), "table-id");
        EXPECT_EQ(value->object().uri(), file.uri); EXPECT_EQ(value->object().bytes(), file.bytes); EXPECT_EQ(value->object().sha256(), file.sha256);
    };
    auto &reply = rpc.reply<wire::BoolResponse>(); EXPECT_FALSE(client.reference_group_registered("table-id", file));
    reply.set_value(true); EXPECT_TRUE(client.reference_group_registered("table-id", file)); EXPECT_EQ(rpc.calls, 3);
}
TEST_F(CatalogClientUnit, RegisterGroupAndHierarchicalSealKeepMembersRootsAndDescriptors) {
    rpc.expected_method = "RegisterReferenceGroup";
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::RegisterReferenceGroupRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->request_id(), "operation");
        EXPECT_EQ(value->object().uri(), file.uri); EXPECT_EQ(value->object().bytes(), file.bytes); EXPECT_EQ(value->object().sha256(), file.sha256);
        ASSERT_EQ(value->leaves_size(), 2); EXPECT_EQ(value->leaves(0), "/z"); EXPECT_EQ(value->leaves(1), "/a");
    };
    client.register_reference_group("operation", file, {"/z", "/a"});
    rpc.expected_method = "SealReferenceGroups";
    rpc.inspect = [&](const auto &message) {
        const auto *value = dynamic_cast<const wire::SealReferenceGroupsRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->request_id(), "operation");
        ASSERT_EQ(value->roots_size(), 2); EXPECT_EQ(value->roots(0), "/z"); EXPECT_EQ(value->roots(1), "/a");
        ASSERT_EQ(value->groups_size(), 1); EXPECT_EQ(value->groups(0).uri(), file.uri);
        EXPECT_EQ(value->groups(0).bytes(), file.bytes); EXPECT_EQ(value->groups(0).sha256(), file.sha256);
    };
    client.seal_reference_groups("operation", {"/z", "/a"}, {file}); EXPECT_EQ(rpc.calls, 2);
}
TEST_F(CatalogClientUnit, BackfillCarriesTableRevisionMetadataAndOrderedClosure) {
    rpc.expected_method = "BackfillReferences";
    rpc.inspect = [](const auto &message) {
        const auto *value = dynamic_cast<const wire::BackfillReferencesRequest *>(&message);
        ASSERT_NE(value, nullptr); EXPECT_EQ(value->table_id(), "table-id"); EXPECT_EQ(value->revision(), 4294967301LL);
        EXPECT_EQ(value->metadata_uri(), "/metadata"); ASSERT_EQ(value->uris_size(), 2);
        EXPECT_EQ(value->uris(0), "/z"); EXPECT_EQ(value->uris(1), "/a");
    };
    client.backfill_references("table-id", 4294967301LL, "/metadata", {"/z", "/a"}); EXPECT_EQ(rpc.calls, 1);
}
TEST_F(CatalogClientUnit, OnlyDefiniteRevisionConflictGetsRevisionTypeAndNeverRetries) {
    expect_id("WriteState");
    rpc.error = std::make_exception_ptr(RpcStatusError({grpc::StatusCode::ABORTED, "revision changed"}));
    try { client.write_state("operation"); FAIL() << "expected revision conflict"; }
    catch (const CatalogRevisionConflict &error) { EXPECT_STREQ(error.what(), "revision changed"); }
    EXPECT_EQ(rpc.calls, 1);
    rpc.error = std::make_exception_ptr(RpcStatusError({grpc::StatusCode::ALREADY_EXISTS, "payload differs"}));
    try { client.write_state("operation"); FAIL() << "expected ordinary conflict"; }
    catch (const CatalogRevisionConflict &) { FAIL() << "ordinary conflict must not authorize rebase"; }
    catch (const CatalogConflict &error) { EXPECT_STREQ(error.what(), "payload differs"); }
    EXPECT_EQ(rpc.calls, 2);
}
TEST_F(CatalogClientUnit, OtherRpcStatusAndNetworkFailuresPropagateWithoutReplay) {
    expect_id("WriteState");
    for (auto code : {grpc::StatusCode::DEADLINE_EXCEEDED, grpc::StatusCode::UNAVAILABLE,
                      grpc::StatusCode::INVALID_ARGUMENT, grpc::StatusCode::INTERNAL}) {
        rpc.error = std::make_exception_ptr(RpcStatusError({code, "remote failure", "details"}));
        try { client.write_state("operation"); FAIL() << "expected original RPC status"; }
        catch (const RpcStatusError &error) {
            EXPECT_EQ(error.status.error_code(), code); EXPECT_EQ(error.status.error_details(), "details");
            EXPECT_STREQ(error.what(), "remote failure");
        }
    }
    rpc.error = std::make_exception_ptr(NetworkError("connection lost"));
    EXPECT_THROW(client.write_state("operation"), NetworkError);
    EXPECT_EQ(rpc.calls, 5);
    rpc.error = {}; rpc.reply<wire::CatalogState>().set_state(wire::WRITE_COMMITTED);
    EXPECT_EQ(client.write_state("operation"), WriteState::Committed); EXPECT_EQ(rpc.calls, 6);
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
