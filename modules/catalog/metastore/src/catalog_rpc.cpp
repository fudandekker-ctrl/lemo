#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/catalog/catalog.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include "catalog_wire.hpp"
#include <transport.grpc.pb.h>

namespace lemo {
using namespace catalog_wire_detail;
struct CatalogRpcService::Impl : wire::Catalog::CallbackService {
    NetworkServer &server;const CatalogStore &store;
    Impl(NetworkServer &s,const CatalogStore &value):server(s),store(value){server.add_service(this);}
    ~Impl(){server.stop();server.join();}
    template<class Request,class Response,class Action>
    grpc::ServerUnaryReactor *dispatch(grpc::CallbackServerContext *context,const Request *request,Response *response,Action action) {
        return server.dispatch(context,[=] {
            if(request->ByteSizeLong()>8*1024*1024)throw std::invalid_argument("catalog request too large");
            try {action(*request,*response);}
            catch(const CatalogRevisionConflict &e){throw RpcStatusError({grpc::StatusCode::ABORTED,e.what()});}
            catch(const CatalogConflict &e){throw RpcStatusError({grpc::StatusCode::ALREADY_EXISTS,e.what()});}
        });
    }

    grpc::ServerUnaryReactor *BeginWrite(grpc::CallbackServerContext *context,const wire::CatalogCommit *request,wire::CatalogState *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r=state(store.begin_write(convert(q)));});
    }
    grpc::ServerUnaryReactor *RebaseWrite(grpc::CallbackServerContext *context,const wire::RebaseWriteRequest *request,wire::CatalogState *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r=state(store.rebase_write(convert(q.previous()),convert(q.next())));});
    }
    grpc::ServerUnaryReactor *WriteRequest(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::CatalogWriteRequestResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.write_request(q.request_id()))*r.mutable_request()=convert(*value);});
    }
    grpc::ServerUnaryReactor *AbortWrite(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::CatalogState *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r=state(store.abort_write(q.request_id()));});
    }
    grpc::ServerUnaryReactor *AbortWriteRequest(grpc::CallbackServerContext *context,const wire::CatalogCommit *request,wire::CatalogState *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r=state(store.abort_write(convert(q)));});
    }
    grpc::ServerUnaryReactor *WriteState(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::CatalogState *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r=state(store.write_state(q.request_id()));});
    }
    grpc::ServerUnaryReactor *ReserveFiles(grpc::CallbackServerContext *context,const wire::CatalogFileList *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.reserve_files(q.request_id(),{q.uris().begin(),q.uris().end()});});
    }
    grpc::ServerUnaryReactor *OwnedFiles(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::StringListResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {for(const auto &file:store.owned_files(q.request_id()))r.add_values(file);});
    }
    grpc::ServerUnaryReactor *RecordPublishedFile(grpc::CallbackServerContext *context,const wire::CatalogPublishedFile *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.record_published_file(q.request_id(),convert(q.file()));});
    }
    grpc::ServerUnaryReactor *PublishedFiles(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::PublishedFilesResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {for(const auto &file:store.published_files(q.request_id()))*r.add_files()=convert(file);});
    }
    grpc::ServerUnaryReactor *SealReferences(grpc::CallbackServerContext *context,const wire::CatalogFileList *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.seal_references(q.request_id(),{q.uris().begin(),q.uris().end()});});
    }
    grpc::ServerUnaryReactor *RegisterReferenceGroup(grpc::CallbackServerContext *context,const wire::RegisterReferenceGroupRequest *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.register_reference_group(q.request_id(),convert(q.object()),{q.leaves().begin(),q.leaves().end()});});
    }
    grpc::ServerUnaryReactor *ReferenceGroupRegistered(grpc::CallbackServerContext *context,const wire::ReferenceGroupRequest *request,wire::BoolResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {r.set_value(store.reference_group_registered(q.table_id(),convert(q.object())));});
    }
    grpc::ServerUnaryReactor *SealReferenceGroups(grpc::CallbackServerContext *context,const wire::SealReferenceGroupsRequest *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {std::vector<PublishedFile> groups;for(const auto &g:q.groups())groups.push_back(convert(g));store.seal_reference_groups(q.request_id(),{q.roots().begin(),q.roots().end()},groups);});
    }
    grpc::ServerUnaryReactor *ReferenceIndex(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::ReferenceIndexResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.reference_index(q.request_id()))*r.mutable_index()=convert(*value);});
    }
    grpc::ServerUnaryReactor *SnapshotReferenceIndex(grpc::CallbackServerContext *context,const wire::CatalogRevisionRequest *request,wire::ReferenceIndexResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.snapshot_reference_index(q.table_id(),q.revision()))*r.mutable_index()=convert(*value);});
    }
    grpc::ServerUnaryReactor *BackfillReferences(grpc::CallbackServerContext *context,const wire::BackfillReferencesRequest *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.backfill_references(q.table_id(),q.revision(),q.metadata_uri(),{q.uris().begin(),q.uris().end()});});
    }
    grpc::ServerUnaryReactor *FenceOrphanFiles(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::PublishedFilesResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {for(const auto &file:store.fence_orphan_files(q.request_id()))*r.add_files()=convert(file);});
    }
    grpc::ServerUnaryReactor *Commit(grpc::CallbackServerContext *context,const wire::CatalogCommit *request,wire::CatalogSnapshotResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {*r.mutable_snapshot()=convert(store.commit(convert(q)));});
    }
    grpc::ServerUnaryReactor *Load(grpc::CallbackServerContext *context,const wire::CatalogLoadRequest *request,wire::CatalogSnapshotResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {*r.mutable_snapshot()=convert(store.load(q.name(),q.has_revision()?std::optional<int64_t>(q.revision()):std::nullopt));});
    }
    grpc::ServerUnaryReactor *Committed(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::CatalogSnapshotResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.committed(q.request_id()))*r.mutable_snapshot()=convert(*value);});
    }
};
CatalogRpcService::CatalogRpcService(NetworkServer &server,const CatalogStore &store):impl_(std::make_unique<Impl>(server,store)){}
CatalogRpcService::~CatalogRpcService()=default;
} // namespace lemo
