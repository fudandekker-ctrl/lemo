#include "lemo/catalog/catalog_client.hpp"
#include "lemo/transport/grpc.hpp"
#include "catalog_wire.hpp"
#include <transport.grpc.pb.h>

namespace lemo {
using namespace catalog_wire_detail;
namespace {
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
std::vector<PublishedFile> files(const wire::PublishedFilesResponse &value) {
    std::vector<PublishedFile> result;for(const auto &file:value.files())result.push_back(convert(file));return result;
}
}
CatalogClient::CatalogClient(Endpoint endpoint,int timeout_ms):endpoint_(std::move(endpoint)),timeout_ms_(timeout_ms){}
WriteState CatalogClient::begin_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::BeginWrite));}
WriteState CatalogClient::abort_write(const CatalogCommit &request) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,convert(request),&wire::Catalog::Stub::AbortWriteRequest));}
WriteState CatalogClient::abort_write(const std::string &id) {return present_state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::AbortWrite));}
std::optional<WriteState> CatalogClient::write_state(const std::string &id) {return state(exchange<wire::CatalogState>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::WriteState));}
std::optional<ReferenceIndex> CatalogClient::reference_index(const std::string &id) {return index(exchange<wire::ReferenceIndexResponse>(endpoint_,timeout_ms_,request_id(id),&wire::Catalog::Stub::ReferenceIndex));}
std::optional<ReferenceIndex> CatalogClient::snapshot_reference_index(const std::string &id,int64_t rev) {return index(exchange<wire::ReferenceIndexResponse>(endpoint_,timeout_ms_,revision(id,rev),&wire::Catalog::Stub::SnapshotReferenceIndex));}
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
} // namespace lemo
