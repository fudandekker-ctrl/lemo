#include "cspark/catalog/catalog_service.hpp"
#include "cspark/transport/grpc.hpp"
#include "../transport/value_wire.hpp"
#include <transport.grpc.pb.h>
namespace cspark {
namespace {
wire::CatalogCommit convert(const CatalogCommit &v);
CatalogCommit convert(const wire::CatalogCommit &v);
wire::CatalogSnapshot convert(const CatalogSnapshot &v);
CatalogSnapshot convert(const wire::CatalogSnapshot &v);
wire::PublishedFile convert(const PublishedFile &v);
PublishedFile convert(const wire::PublishedFile &v);
wire::ReferenceIndex convert(const ReferenceIndex &v);
ReferenceIndex convert(const wire::ReferenceIndex &v);
wire::CatalogCommit convert(const CatalogCommit &v) {
    wire::CatalogCommit r;
    r.set_request_id(v.request_id);
    r.set_table_id(v.table_id);
    r.set_name(v.name);
    r.set_expected_revision(v.expected_revision);
    r.set_metadata_uri(v.metadata_uri);
    for(const auto &item:v.schema)*r.add_schema()=protobuf::to_wire(item);
    return r;
}
CatalogCommit convert(const wire::CatalogCommit &v) {
    CatalogCommit r;
    r.request_id=v.request_id();
    r.table_id=v.table_id();
    r.name=v.name();
    r.expected_revision=v.expected_revision();
    r.metadata_uri=v.metadata_uri();
    for(const auto &item:v.schema())r.schema.push_back(protobuf::from_wire(item));
    return r;
}
wire::CatalogSnapshot convert(const CatalogSnapshot &v) {
    wire::CatalogSnapshot r;
    r.set_table_id(v.table_id);
    r.set_name(v.name);
    r.set_revision(v.revision);
    r.set_metadata_uri(v.metadata_uri);
    for(const auto &item:v.schema)*r.add_schema()=protobuf::to_wire(item);
    return r;
}
CatalogSnapshot convert(const wire::CatalogSnapshot &v) {
    CatalogSnapshot r;
    r.table_id=v.table_id();
    r.name=v.name();
    r.revision=v.revision();
    r.metadata_uri=v.metadata_uri();
    for(const auto &item:v.schema())r.schema.push_back(protobuf::from_wire(item));
    return r;
}
wire::PublishedFile convert(const PublishedFile &v) {
    wire::PublishedFile r;
    r.set_uri(v.uri);
    r.set_bytes(v.bytes);
    r.set_sha256(v.sha256);
    return r;
}
PublishedFile convert(const wire::PublishedFile &v) {
    PublishedFile r;
    r.uri=v.uri();
    r.bytes=v.bytes();
    r.sha256=v.sha256();
    return r;
}
wire::ReferenceIndex convert(const ReferenceIndex &v) {
    wire::ReferenceIndex r;
    for(const auto &item:v.roots)r.add_roots(item);
    for(const auto &item:v.groups)*r.add_groups()=convert(item);
    return r;
}
ReferenceIndex convert(const wire::ReferenceIndex &v) {
    ReferenceIndex r;
    r.roots={v.roots().begin(),v.roots().end()};
    for(const auto &item:v.groups())r.groups.push_back(convert(item));
    return r;
}
wire::CatalogState state(std::optional<WriteState> value) {
    wire::CatalogState response;if(value)response.set_state(static_cast<wire::WriteStateValue>(*value));return response;
}
std::optional<WriteState> state(const wire::CatalogState &value) {
    if(!value.has_state())return {};
    if(!wire::WriteStateValue_IsValid(value.state()))throw std::invalid_argument("invalid write state");
    return static_cast<WriteState>(value.state());
}
WriteState present_state(const wire::CatalogState &value) {
    auto result=state(value);if(!result)throw std::invalid_argument("missing write state");return *result;
}
wire::CatalogId request_id(const std::string &id) {wire::CatalogId request;request.set_request_id(id);return request;}
wire::CatalogRevisionRequest revision(const std::string &id,int64_t value) {wire::CatalogRevisionRequest request;request.set_table_id(id);request.set_revision(value);return request;}
template<class Response,class Request,class Method>
Response exchange(const Endpoint &endpoint,int timeout,const Request &request,Method method) {
    try {return invoke_rpc<Response,wire::Catalog::Stub>(endpoint,timeout,request,method);}
    catch(const RpcStatusError &error) {
        if(error.status.error_code()==grpc::StatusCode::ABORTED)throw CatalogRevisionConflict(error.what());
        if(error.status.error_code()==grpc::StatusCode::ALREADY_EXISTS)throw CatalogConflict(error.what());
        throw;
    }
}
std::optional<CatalogSnapshot> snapshot(const wire::CatalogSnapshotResponse &value) {return value.has_snapshot()?std::optional<CatalogSnapshot>(convert(value.snapshot())):std::nullopt;}
std::optional<ReferenceIndex> index(const wire::ReferenceIndexResponse &value) {return value.has_index()?std::optional<ReferenceIndex>(convert(value.index())):std::nullopt;}
std::optional<std::vector<std::string>> reference_values(const wire::ReferencesResponse &value) {
    if(!value.sealed())return {};return std::vector<std::string>(value.uris().begin(),value.uris().end());
}
std::vector<PublishedFile> files(const wire::PublishedFilesResponse &value) {
    std::vector<PublishedFile> result;for(const auto &file:value.files())result.push_back(convert(file));return result;
}
}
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
    grpc::ServerUnaryReactor *References(grpc::CallbackServerContext *context,const wire::CatalogId *request,wire::ReferencesResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.references(q.request_id())){r.set_sealed(true);for(const auto &uri:*value)r.add_uris(uri);}});
    }
    grpc::ServerUnaryReactor *BackfillReferences(grpc::CallbackServerContext *context,const wire::BackfillReferencesRequest *request,wire::Empty *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {store.backfill_references(q.table_id(),q.revision(),q.metadata_uri(),{q.uris().begin(),q.uris().end()});});
    }
    grpc::ServerUnaryReactor *SnapshotReferences(grpc::CallbackServerContext *context,const wire::CatalogRevisionRequest *request,wire::ReferencesResponse *response) override {
        return dispatch(context,request,response,[this](const auto &q,auto &r) {if(auto value=store.snapshot_references(q.table_id(),q.revision())){r.set_sealed(true);for(const auto &uri:*value)r.add_uris(uri);}});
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
CatalogClient::CatalogClient(Endpoint endpoint,int timeout_ms):endpoint_(std::move(endpoint)),timeout_ms_(timeout_ms){}
WriteState CatalogClient::begin_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::BeginWrite));}
WriteState CatalogClient::abort_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::AbortWriteRequest));}
WriteState CatalogClient::abort_write(const std::string &id) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::AbortWrite));}
std::optional<WriteState> CatalogClient::write_state(const std::string &id) {return state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::WriteState));}
std::optional<ReferenceIndex> CatalogClient::reference_index(const std::string &id) {return index(exchange<wire::ReferenceIndexResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::ReferenceIndex));}
std::optional<ReferenceIndex> CatalogClient::snapshot_reference_index(const std::string &id,int64_t rev) {return index(exchange<wire::ReferenceIndexResponse>(endpoint_,timeout_ms_,revision(id,rev),&wire::Catalog::Stub::SnapshotReferenceIndex));}
std::optional<std::vector<std::string>> CatalogClient::references(const std::string &id) {return reference_values(exchange<wire::ReferencesResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::References));}
std::optional<std::vector<std::string>> CatalogClient::snapshot_references(const std::string &id,int64_t rev) {return reference_values(exchange<wire::ReferencesResponse>(endpoint_,timeout_ms_,revision(id,rev),&wire::Catalog::Stub::SnapshotReferences));}
std::vector<PublishedFile> CatalogClient::published_files(const std::string &id) {return files(exchange<wire::PublishedFilesResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::PublishedFiles));}
std::vector<PublishedFile> CatalogClient::fence_orphan_files(const std::string &id) {return files(exchange<wire::PublishedFilesResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::FenceOrphanFiles));}
std::optional<CatalogSnapshot> CatalogClient::committed(const std::string &id) {return snapshot(exchange<wire::CatalogSnapshotResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::Committed));}
WriteState CatalogClient::rebase_write(const CatalogCommit &previous,const CatalogCommit &next) {
    wire::RebaseWriteRequest q;*q.mutable_previous()=convert(previous);*q.mutable_next()=convert(next);
    auto r=exchange<wire::CatalogState>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RebaseWrite);return present_state(r);
}
std::optional<CatalogCommit> CatalogClient::write_request(const std::string &id) {
    auto q=request_id(id);
    auto r=exchange<wire::CatalogWriteRequestResponse>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::WriteRequest);if(!r.has_request())return {};return convert(r.request());
}
std::vector<std::string> CatalogClient::owned_files(const std::string &id) {
    auto q=request_id(id);
    auto r=exchange<wire::StringListResponse>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::OwnedFiles);return {r.values().begin(),r.values().end()};
}
void CatalogClient::record_published_file(const std::string &id,const PublishedFile &file) {
    wire::CatalogPublishedFile q;q.set_request_id(id);*q.mutable_file()=convert(file);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RecordPublishedFile);
}
bool CatalogClient::reference_group_registered(const std::string &id,const PublishedFile &object) {
    wire::ReferenceGroupRequest q;q.set_table_id(id);*q.mutable_object()=convert(object);
    auto r=exchange<wire::BoolResponse>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::ReferenceGroupRegistered);return r.value();
}
void CatalogClient::register_reference_group(const std::string &id,const PublishedFile &object,const std::vector<std::string> &leaves) {
    wire::RegisterReferenceGroupRequest q;q.set_request_id(id);*q.mutable_object()=convert(object);for(const auto &uri:leaves)q.add_leaves(uri);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RegisterReferenceGroup);
}
void CatalogClient::seal_reference_groups(const std::string &id,const std::vector<std::string> &roots,const std::vector<PublishedFile> &groups) {
    wire::SealReferenceGroupsRequest q;q.set_request_id(id);for(const auto &uri:roots)q.add_roots(uri);for(const auto &g:groups)*q.add_groups()=convert(g);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::SealReferenceGroups);
}
void CatalogClient::backfill_references(const std::string &id,int64_t rev,const std::string &metadata,const std::vector<std::string> &uris) {
    wire::BackfillReferencesRequest q;q.set_table_id(id);q.set_revision(rev);q.set_metadata_uri(metadata);for(const auto &uri:uris)q.add_uris(uri);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::BackfillReferences);
}
CatalogSnapshot CatalogClient::commit(const CatalogCommit &request) {
    auto q=convert(request);
    auto r=exchange<wire::CatalogSnapshotResponse>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::Commit);auto result=snapshot(r);if(!result)throw std::invalid_argument("missing committed snapshot");return *result;
}
CatalogSnapshot CatalogClient::load(const std::string &name,std::optional<int64_t> rev) {
    wire::CatalogLoadRequest q;q.set_name(name);if(rev)q.set_revision(*rev);
    auto r=exchange<wire::CatalogSnapshotResponse>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::Load);auto result=snapshot(r);if(!result)throw std::invalid_argument("missing loaded snapshot");return *result;
}
void CatalogClient::reserve_files(const std::string &id,const std::vector<std::string> &uris) {
    wire::CatalogFileList q;q.set_request_id(id);for(const auto &uri:uris)q.add_uris(uri);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::ReserveFiles);
}
void CatalogClient::seal_references(const std::string &id,const std::vector<std::string> &uris) {
    wire::CatalogFileList q;q.set_request_id(id);for(const auto &uri:uris)q.add_uris(uri);
    auto r=exchange<wire::Empty>(endpoint_,timeout_ms_,q,&wire::Catalog::Stub::SealReferences);
}
} // namespace cspark
