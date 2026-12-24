#include "gtest_runner.hpp"
#include "../src/catalog_rpc_operations.hpp"

namespace {
using namespace lemo;
struct FakeServer {
    std::vector<std::string> events;
    const void *registered = nullptr;
    int dispatches = 0;
    template<class Service> void add_service(Service *service) { registered = service; events.push_back("register"); }
    void stop() { events.push_back("stop"); }
    void join() { events.push_back("join"); }
    template<class Action> grpc::ServerUnaryReactor *dispatch(grpc::CallbackServerContext *context, Action action) {
        EXPECT_EQ(context, nullptr); ++dispatches; action(); return nullptr;
    }
};
struct FakeStore {
    mutable std::string called;
    mutable std::vector<std::string> strings;
    mutable std::vector<PublishedFile> descriptors;
    mutable CatalogCommit first, second;
    mutable int64_t revision = 0;
    std::exception_ptr error;
    std::optional<WriteState> state = WriteState::Prepared;
    std::optional<CatalogCommit> request = CatalogCommit{"reply-op", "reply-id", "reply-name", 7, "/reply", {}};
    std::optional<CatalogSnapshot> snapshot = CatalogSnapshot{"reply-id", "reply-name", 8, "/reply", {}};
    std::optional<ReferenceIndex> index = ReferenceIndex{{"/z", "/a"}, {{"/group", 9, "digest"}}};
    std::vector<PublishedFile> files{{"/z", 7, "digest"}, {"/a", 0, ""}};
    bool registered = true;
    void call(std::string name) const { called = std::move(name); if (error) std::rethrow_exception(error); }
    WriteState begin_write(const CatalogCommit &value) const { first = value; call("begin"); return *state; }
    WriteState rebase_write(const CatalogCommit &a, const CatalogCommit &b) const { first = a; second = b; call("rebase"); return *state; }
    WriteState abort_write(const CatalogCommit &value) const { first = value; call("abort-request"); return *state; }
    WriteState abort_write(const std::string &value) const { strings = {value}; call("abort-id"); return *state; }
    std::optional<WriteState> write_state(const std::string &value) const { strings = {value}; call("state"); return state; }
    std::optional<CatalogCommit> write_request(const std::string &value) const { strings = {value}; call("request"); return request; }
    CatalogSnapshot commit(const CatalogCommit &value) const { first = value; call("commit"); return *snapshot; }
    CatalogSnapshot load(const std::string &name, std::optional<int64_t> version) const { strings = {name}; revision = version.value_or(-1); call("load"); return *snapshot; }
    std::optional<CatalogSnapshot> committed(const std::string &value) const { strings = {value}; call("committed"); return snapshot; }
    void reserve_files(const std::string &id, std::vector<std::string> values) const { strings = {id}; strings.insert(strings.end(), values.begin(), values.end()); call("reserve"); }
    std::vector<std::string> owned_files(const std::string &id) const { strings = {id}; call("owned"); return {"/z", "/a"}; }
    void record_published_file(const std::string &id, const PublishedFile &file) const { strings = {id}; descriptors = {file}; call("record"); }
    std::vector<PublishedFile> published_files(const std::string &id) const { strings = {id}; call("published"); return files; }
    std::vector<PublishedFile> fence_orphan_files(const std::string &id) const { strings = {id}; call("fence"); return files; }
    void seal_references(const std::string &id, std::vector<std::string> values) const { strings = {id}; strings.insert(strings.end(), values.begin(), values.end()); call("flat-seal"); }
    void register_reference_group(const std::string &id, const PublishedFile &file, std::vector<std::string> values) const { descriptors = {file}; strings = {id}; strings.insert(strings.end(), values.begin(), values.end()); call("register-group"); }
    bool reference_group_registered(const std::string &id, const PublishedFile &file) const { strings = {id}; descriptors = {file}; call("registered"); return registered; }
    void seal_reference_groups(const std::string &id, std::vector<std::string> roots, std::vector<PublishedFile> groups) const { strings = {id}; strings.insert(strings.end(), roots.begin(), roots.end()); descriptors = std::move(groups); call("group-seal"); }
    std::optional<ReferenceIndex> reference_index(const std::string &id) const { strings = {id}; call("index"); return index; }
    std::optional<ReferenceIndex> snapshot_reference_index(const std::string &id, int64_t value) const { strings = {id}; revision = value; call("snapshot-index"); return index; }
    void backfill_references(const std::string &id, int64_t value, const std::string &metadata, std::vector<std::string> uris) const { revision = value; strings = {id, metadata}; strings.insert(strings.end(), uris.begin(), uris.end()); call("backfill"); }
};
class CatalogRpcUnit : public ::testing::Test {
protected:
    FakeServer server;
    FakeStore store;
    catalog_rpc_detail::Service<FakeServer, FakeStore> service{server, store};
    wire::CatalogCommit request() {
        wire::CatalogCommit value; value.set_request_id("operation"); value.set_table_id("table-id"); value.set_name("orders"); value.set_expected_revision(4294967301LL); value.set_metadata_uri("/metadata");
        auto *column = value.add_schema(); column->set_id(9); column->set_name("id"); column->mutable_type()->set_kind(wire::TYPEKIND_BIGINT); return value;
    }
    static void expect_commit(const CatalogCommit &value) {
        EXPECT_EQ(value.request_id, "operation"); EXPECT_EQ(value.table_id, "table-id"); EXPECT_EQ(value.name, "orders"); EXPECT_EQ(value.expected_revision, 4294967301LL); EXPECT_EQ(value.metadata_uri, "/metadata"); EXPECT_EQ(value.schema, (LogicalSchema{{9, "id", {LogicalTypeId::BigInt}, false}}));
    }
};
TEST(CatalogRpcLifecycle, RegistrationPrecedesStopAndJoinOnDestruction) {
    FakeServer server; FakeStore store;
    { catalog_rpc_detail::Service<FakeServer, FakeStore> service(server, store); EXPECT_EQ(server.registered, &service); EXPECT_EQ(server.events, (std::vector<std::string>{"register"})); }
    EXPECT_EQ(server.events, (std::vector<std::string>{"register", "stop", "join"}));
}
TEST_F(CatalogRpcUnit, BeginRebaseAndBothAbortRoutesKeepPayloadsDistinct) {
    auto input = request(); wire::CatalogState response;
    service.BeginWrite(nullptr, &input, &response); EXPECT_EQ(store.called, "begin"); expect_commit(store.first); ASSERT_TRUE(response.has_state()); EXPECT_EQ(response.state(), wire::WRITE_PREPARED);
    service.AbortWriteRequest(nullptr, &input, &response); EXPECT_EQ(store.called, "abort-request"); expect_commit(store.first);
    wire::CatalogId id; id.set_request_id("operation"); service.AbortWrite(nullptr, &id, &response); EXPECT_EQ(store.called, "abort-id"); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation"}));
    wire::RebaseWriteRequest rebase; *rebase.mutable_previous() = input; *rebase.mutable_next() = input; rebase.mutable_next()->set_metadata_uri("/next"); rebase.mutable_next()->set_expected_revision(4294967302LL);
    service.RebaseWrite(nullptr, &rebase, &response); EXPECT_EQ(store.called, "rebase"); expect_commit(store.first); EXPECT_EQ(store.second.metadata_uri, "/next"); EXPECT_EQ(store.second.expected_revision, 4294967302LL); EXPECT_EQ(server.dispatches, 4);
}
TEST_F(CatalogRpcUnit, RequestStateAndReceiptAbsenceAreNotInvented) {
    wire::CatalogId id; id.set_request_id("operation"); wire::CatalogState state;
    store.state.reset(); service.WriteState(nullptr, &id, &state); EXPECT_FALSE(state.has_state()); EXPECT_EQ(store.called, "state");
    wire::CatalogWriteRequestResponse request_response; store.request.reset(); service.WriteRequest(nullptr, &id, &request_response); EXPECT_FALSE(request_response.has_request());
    store.request = CatalogCommit{"reply", "id", "name", 3, "/metadata", {}}; service.WriteRequest(nullptr, &id, &request_response); EXPECT_EQ(request_response.request().request_id(), "reply"); EXPECT_EQ(request_response.request().expected_revision(), 3);
    wire::CatalogSnapshotResponse snapshot_response; store.snapshot.reset(); service.Committed(nullptr, &id, &snapshot_response); EXPECT_FALSE(snapshot_response.has_snapshot());
    store.snapshot = CatalogSnapshot{"id", "name", 4, "/metadata", {}}; service.Committed(nullptr, &id, &snapshot_response); EXPECT_EQ(snapshot_response.snapshot().revision(), 4); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation"}));
}
TEST_F(CatalogRpcUnit, CommitAndLoadKeepRequiredSnapshotAndRevisionPresence) {
    auto input = request(); wire::CatalogSnapshotResponse committed;
    service.Commit(nullptr, &input, &committed); EXPECT_EQ(store.called, "commit"); expect_commit(store.first);
    ASSERT_TRUE(committed.has_snapshot()); EXPECT_EQ(committed.snapshot().table_id(), "reply-id"); EXPECT_EQ(committed.snapshot().metadata_uri(), "/reply"); EXPECT_EQ(committed.snapshot().revision(), 8);
    wire::CatalogLoadRequest load; load.set_name("orders"); wire::CatalogSnapshotResponse response;
    service.Load(nullptr, &load, &response); EXPECT_EQ(store.called, "load"); EXPECT_EQ(store.revision, -1); EXPECT_EQ(store.strings, (std::vector<std::string>{"orders"}));
    load.set_revision(0); service.Load(nullptr, &load, &response); EXPECT_EQ(store.revision, 0);
    load.set_revision(4294967301LL); service.Load(nullptr, &load, &response); EXPECT_EQ(store.revision, 4294967301LL);
}
TEST_F(CatalogRpcUnit, ReservationAndFlatSealKeepUriOrderAndOwnedFilesResponse) {
    wire::CatalogFileList input; input.set_request_id("operation"); input.add_uris("/z"); input.add_uris("/a"); input.add_uris("/z"); wire::Empty empty;
    service.ReserveFiles(nullptr, &input, &empty); EXPECT_EQ(store.called, "reserve"); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation", "/z", "/a", "/z"}));
    service.SealReferences(nullptr, &input, &empty); EXPECT_EQ(store.called, "flat-seal"); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation", "/z", "/a", "/z"}));
    wire::CatalogId id; id.set_request_id("operation"); wire::StringListResponse response;
    service.OwnedFiles(nullptr, &id, &response); EXPECT_EQ(store.called, "owned"); ASSERT_EQ(response.values_size(), 2); EXPECT_EQ(response.values(0), "/z"); EXPECT_EQ(response.values(1), "/a");
}
TEST_F(CatalogRpcUnit, PublicationAndFenceKeepEveryFingerprintIncludingHistoricalEmptyDigest) {
    wire::CatalogPublishedFile input; input.set_request_id("operation"); input.mutable_file()->set_uri("/file"); input.mutable_file()->set_bytes(4294967301LL); input.mutable_file()->set_sha256("hash"); wire::Empty empty;
    service.RecordPublishedFile(nullptr, &input, &empty); EXPECT_EQ(store.called, "record"); ASSERT_EQ(store.descriptors.size(), 1u); EXPECT_EQ(store.descriptors[0].uri, "/file"); EXPECT_EQ(store.descriptors[0].bytes, 4294967301LL); EXPECT_EQ(store.descriptors[0].sha256, "hash");
    wire::CatalogId id; id.set_request_id("operation"); wire::PublishedFilesResponse response;
    service.PublishedFiles(nullptr, &id, &response); EXPECT_EQ(store.called, "published"); ASSERT_EQ(response.files_size(), 2); EXPECT_EQ(response.files(0).uri(), "/z"); EXPECT_EQ(response.files(0).bytes(), 7); EXPECT_EQ(response.files(0).sha256(), "digest"); EXPECT_EQ(response.files(1).uri(), "/a"); EXPECT_TRUE(response.files(1).sha256().empty());
    response.Clear(); service.FenceOrphanFiles(nullptr, &id, &response); EXPECT_EQ(store.called, "fence"); EXPECT_EQ(response.files_size(), 2);
}
TEST_F(CatalogRpcUnit, GroupRegistrationLookupAndSealCarryCorrectIdentityAndDescriptors) {
    wire::RegisterReferenceGroupRequest input; input.set_request_id("operation"); input.mutable_object()->set_uri("/group"); input.mutable_object()->set_bytes(9); input.mutable_object()->set_sha256("hash"); input.add_leaves("/z"); input.add_leaves("/a"); wire::Empty empty;
    service.RegisterReferenceGroup(nullptr, &input, &empty); EXPECT_EQ(store.called, "register-group"); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation", "/z", "/a"})); ASSERT_EQ(store.descriptors.size(), 1u); EXPECT_EQ(store.descriptors[0].uri, "/group"); EXPECT_EQ(store.descriptors[0].bytes, 9); EXPECT_EQ(store.descriptors[0].sha256, "hash");
    wire::ReferenceGroupRequest lookup; lookup.set_table_id("table-id"); *lookup.mutable_object() = input.object(); wire::BoolResponse response;
    service.ReferenceGroupRegistered(nullptr, &lookup, &response); EXPECT_EQ(store.called, "registered"); EXPECT_EQ(store.strings, (std::vector<std::string>{"table-id"})); EXPECT_TRUE(response.value()); store.registered = false; service.ReferenceGroupRegistered(nullptr, &lookup, &response); EXPECT_FALSE(response.value());
    wire::SealReferenceGroupsRequest seal; seal.set_request_id("operation"); seal.add_roots("/z"); seal.add_roots("/a"); *seal.add_groups() = input.object();
    service.SealReferenceGroups(nullptr, &seal, &empty); EXPECT_EQ(store.called, "group-seal"); EXPECT_EQ(store.strings, (std::vector<std::string>{"operation", "/z", "/a"})); ASSERT_EQ(store.descriptors.size(), 1u); EXPECT_EQ(store.descriptors[0].sha256, "hash");
}
TEST_F(CatalogRpcUnit, ReferenceQueriesKeepOptionalIndexAndHistoricalCoordinates) {
    wire::CatalogId input; input.set_request_id("operation"); wire::ReferenceIndexResponse response;
    service.ReferenceIndex(nullptr, &input, &response); EXPECT_EQ(store.called, "index"); ASSERT_TRUE(response.has_index()); ASSERT_EQ(response.index().roots_size(), 2); EXPECT_EQ(response.index().roots(0), "/z"); EXPECT_EQ(response.index().roots(1), "/a"); ASSERT_EQ(response.index().groups_size(), 1); EXPECT_EQ(response.index().groups(0).sha256(), "digest");
    store.index.reset(); response.Clear(); service.ReferenceIndex(nullptr, &input, &response); EXPECT_FALSE(response.has_index());
    wire::CatalogRevisionRequest historical; historical.set_table_id("table-id"); historical.set_revision(4294967301LL);
    service.SnapshotReferenceIndex(nullptr, &historical, &response); EXPECT_EQ(store.called, "snapshot-index"); EXPECT_EQ(store.revision, 4294967301LL); EXPECT_EQ(store.strings, (std::vector<std::string>{"table-id"})); EXPECT_FALSE(response.has_index());
}
TEST_F(CatalogRpcUnit, BackfillCarriesMetadataAndClosureWithoutCallingOtherOperations) {
    wire::BackfillReferencesRequest input; input.set_table_id("table-id"); input.set_revision(4294967301LL); input.set_metadata_uri("/metadata"); input.add_uris("/z"); input.add_uris("/a"); wire::Empty empty;
    service.BackfillReferences(nullptr, &input, &empty); EXPECT_EQ(store.called, "backfill"); EXPECT_EQ(store.revision, 4294967301LL); EXPECT_EQ(store.strings, (std::vector<std::string>{"table-id", "/metadata", "/z", "/a"})); EXPECT_EQ(server.dispatches, 1);
}
TEST_F(CatalogRpcUnit, OnlyRevisionAndOrdinaryConflictsMapToTheirSeparateRpcStatuses) {
    auto input = request(); wire::CatalogState response;
    store.error = std::make_exception_ptr(CatalogRevisionConflict("revision"));
    try { service.BeginWrite(nullptr, &input, &response); FAIL() << "expected status"; }
    catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), grpc::StatusCode::ABORTED); EXPECT_STREQ(error.what(), "revision"); }
    store.error = std::make_exception_ptr(CatalogConflict("payload"));
    try { service.BeginWrite(nullptr, &input, &response); FAIL() << "expected status"; }
    catch (const RpcStatusError &error) { EXPECT_EQ(error.status.error_code(), grpc::StatusCode::ALREADY_EXISTS); EXPECT_STREQ(error.what(), "payload"); }
    store.error = std::make_exception_ptr(std::runtime_error("storage"));
    EXPECT_THROW(service.BeginWrite(nullptr, &input, &response), std::runtime_error);
    EXPECT_EQ(server.dispatches, 3);
}
TEST_F(CatalogRpcUnit, OversizedMessageNeverReachesStoreAndExactBudgetIsAccepted) {
    wire::CatalogId input; wire::CatalogState response;
    input.set_request_id(std::string(8 * 1024 * 1024 - 5, 'x'));
    ASSERT_EQ(input.ByteSizeLong(), 8u * 1024 * 1024);
    service.WriteState(nullptr, &input, &response); EXPECT_EQ(store.called, "state");
    store.called.clear(); input.mutable_request_id()->push_back('x');
    EXPECT_THROW(service.WriteState(nullptr, &input, &response), std::invalid_argument); EXPECT_TRUE(store.called.empty());
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
