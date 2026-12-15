#pragma once
// Private shared request/response implementation; Rpc substitutes only transport.
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/transport/grpc.hpp"
#include "catalog_wire.hpp"
#include <transport.grpc.pb.h>
namespace lemo::catalog_client_detail {
using namespace catalog_wire_detail;
inline wire::CatalogId request_id(const std::string &id) {wire::CatalogId request;request.set_request_id(id);return request;}
inline wire::CatalogRevisionRequest revision(const std::string &id,int64_t value) {wire::CatalogRevisionRequest request;request.set_table_id(id);request.set_revision(value);return request;}
template<class Response,class Rpc,class Request,class Method>
Response exchange(Rpc &rpc,const Endpoint &endpoint,int timeout,const Request &request,Method method) {
    try {return rpc.template invoke<Response>(endpoint,timeout,request,method);}
    catch(const RpcStatusError &error) {
        if(error.status.error_code()==grpc::StatusCode::ABORTED)throw CatalogRevisionConflict(error.what());
        if(error.status.error_code()==grpc::StatusCode::ALREADY_EXISTS)throw CatalogConflict(error.what());
        throw;
    }
}
inline std::optional<CatalogSnapshot> snapshot(const wire::CatalogSnapshotResponse &value) {return value.has_snapshot()?std::optional<CatalogSnapshot>(convert(value.snapshot())):std::nullopt;}
inline std::optional<ReferenceIndex> index(const wire::ReferenceIndexResponse &value) {return value.has_index()?std::optional<ReferenceIndex>(convert(value.index())):std::nullopt;}
inline std::vector<PublishedFile> files(const wire::PublishedFilesResponse &value) {
    std::vector<PublishedFile> result;
    for (const auto &file : value.files()) {
        if (file.sha256().size() != 64 || file.sha256().find_first_not_of("0123456789abcdef") != std::string::npos)
            throw std::runtime_error("catalog: invalid SHA-256 in publication response");
        result.push_back(convert(file));
    }
    return result;
}
struct NativeRpc {
    template<class Response, class Request, class Method>
    Response invoke(const Endpoint &endpoint, int timeout, const Request &request, Method method) {
        return invoke_rpc<Response, wire::Catalog::Stub>(endpoint, timeout, request, method);
    }
};
template<class Rpc>
class Operations {
public:
    Operations(const Endpoint &endpoint, int timeout, Rpc &rpc)
        : endpoint_(endpoint), timeout_ms_(timeout), rpc_(rpc) {}
    WriteState begin_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(rpc_,endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::BeginWrite));}
    WriteState abort_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(rpc_,endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::AbortWriteRequest));}
    WriteState abort_write(const std::string &id) {return present_state(exchange<wire::CatalogState>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::AbortWrite));}
    std::optional<WriteState> write_state(const std::string &id) {return state(exchange<wire::CatalogState>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::WriteState));}
    std::optional<ReferenceIndex> reference_index(const std::string &id) {return index(exchange<wire::ReferenceIndexResponse>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::ReferenceIndex));}
    std::optional<ReferenceIndex> snapshot_reference_index(const std::string &id,int64_t rev) {return index(exchange<wire::ReferenceIndexResponse>(rpc_,endpoint_,timeout_ms_,revision(id,rev),&wire::Catalog::Stub::SnapshotReferenceIndex));}
    std::vector<PublishedFile> published_files(const std::string &id) {return files(exchange<wire::PublishedFilesResponse>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::PublishedFiles));}
    std::vector<PublishedFile> fence_orphan_files(const std::string &id) {return files(exchange<wire::PublishedFilesResponse>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::FenceOrphanFiles));}
    std::optional<CatalogSnapshot> committed(const std::string &id) {return snapshot(exchange<wire::CatalogSnapshotResponse>(rpc_,endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::Committed));}
    WriteState rebase_write(const CatalogCommit &previous,const CatalogCommit &next) {
        wire::RebaseWriteRequest q;*q.mutable_previous()=convert(previous);*q.mutable_next()=convert(next);
        auto r=exchange<wire::CatalogState>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RebaseWrite);return present_state(r);
    }
    std::optional<CatalogCommit> write_request(const std::string &id) {
        auto q=request_id(id);
        auto r=exchange<wire::CatalogWriteRequestResponse>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::WriteRequest);if(!r.has_request())return {};return convert(r.request());
    }
    std::vector<std::string> owned_files(const std::string &id) {
        auto q=request_id(id);
        auto r=exchange<wire::StringListResponse>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::OwnedFiles);return {r.values().begin(),r.values().end()};
    }
    void record_published_file(const std::string &id,const PublishedFile &file) {
        wire::CatalogPublishedFile q;q.set_request_id(id);*q.mutable_file()=convert(file);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RecordPublishedFile);
    }
    bool reference_group_registered(const std::string &id,const PublishedFile &object) {
        wire::ReferenceGroupRequest q;q.set_table_id(id);*q.mutable_object()=convert(object);
        auto r=exchange<wire::BoolResponse>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::ReferenceGroupRegistered);return r.value();
    }
    void register_reference_group(const std::string &id,const PublishedFile &object,const std::vector<std::string> &leaves) {
        wire::RegisterReferenceGroupRequest q;q.set_request_id(id);*q.mutable_object()=convert(object);for(const auto &uri:leaves)q.add_leaves(uri);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::RegisterReferenceGroup);
    }
    void seal_reference_groups(const std::string &id,const std::vector<std::string> &roots,const std::vector<PublishedFile> &groups) {
        wire::SealReferenceGroupsRequest q;q.set_request_id(id);for(const auto &uri:roots)q.add_roots(uri);for(const auto &g:groups)*q.add_groups()=convert(g);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::SealReferenceGroups);
    }
    void backfill_references(const std::string &id,int64_t rev,const std::string &metadata,const std::vector<std::string> &uris) {
        wire::BackfillReferencesRequest q;q.set_table_id(id);q.set_revision(rev);q.set_metadata_uri(metadata);for(const auto &uri:uris)q.add_uris(uri);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::BackfillReferences);
    }
    CatalogSnapshot commit(const CatalogCommit &request) {
        auto q=convert(request);
        auto r=exchange<wire::CatalogSnapshotResponse>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::Commit);auto result=snapshot(r);if(!result)throw std::invalid_argument("missing committed snapshot");return *result;
    }
    CatalogSnapshot load(const std::string &name,std::optional<int64_t> rev) {
        wire::CatalogLoadRequest q;q.set_name(name);if(rev)q.set_revision(*rev);
        auto r=exchange<wire::CatalogSnapshotResponse>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::Load);auto result=snapshot(r);if(!result)throw std::invalid_argument("missing loaded snapshot");return *result;
    }
    void reserve_files(const std::string &id,const std::vector<std::string> &uris) {
        wire::CatalogFileList q;q.set_request_id(id);for(const auto &uri:uris)q.add_uris(uri);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::ReserveFiles);
    }
    void seal_references(const std::string &id,const std::vector<std::string> &uris) {
        wire::CatalogFileList q;q.set_request_id(id);for(const auto &uri:uris)q.add_uris(uri);
        auto r=exchange<wire::Empty>(rpc_,endpoint_,timeout_ms_,q,&wire::Catalog::Stub::SealReferences);
    }
private:
    const Endpoint &endpoint_;
    int timeout_ms_;
    Rpc &rpc_;
};
} // namespace lemo::catalog_client_detail
