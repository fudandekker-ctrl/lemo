#include "catalog_client_operations.hpp"
namespace lemo {
CatalogClient::CatalogClient(Endpoint endpoint,int timeout_ms):endpoint_(std::move(endpoint)),timeout_ms_(timeout_ms){}
WriteState CatalogClient::begin_write(const CatalogCommit &request) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).begin_write(request);
}
WriteState CatalogClient::abort_write(const CatalogCommit &request) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).abort_write(request);
}
WriteState CatalogClient::abort_write(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).abort_write(id);
}
std::optional<WriteState> CatalogClient::write_state(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).write_state(id);
}
std::optional<ReferenceIndex> CatalogClient::reference_index(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).reference_index(id);
}
std::optional<ReferenceIndex> CatalogClient::snapshot_reference_index(const std::string &id,int64_t rev) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).snapshot_reference_index(id,rev);
}
std::vector<PublishedFile> CatalogClient::published_files(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).published_files(id);
}
std::vector<PublishedFile> CatalogClient::fence_orphan_files(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).fence_orphan_files(id);
}
std::optional<CatalogSnapshot> CatalogClient::committed(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).committed(id);
}
WriteState CatalogClient::rebase_write(const CatalogCommit &previous,const CatalogCommit &next) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).rebase_write(previous,next);
}
std::optional<CatalogCommit> CatalogClient::write_request(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).write_request(id);
}
std::vector<std::string> CatalogClient::owned_files(const std::string &id) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).owned_files(id);
}
void CatalogClient::record_published_file(const std::string &id,const PublishedFile &file) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).record_published_file(id,file);
}
bool CatalogClient::reference_group_registered(const std::string &id,const PublishedFile &object) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).reference_group_registered(id,object);
}
void CatalogClient::register_reference_group(const std::string &id,const PublishedFile &object,const std::vector<std::string> &leaves) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).register_reference_group(id,object,leaves);
}
void CatalogClient::seal_reference_groups(const std::string &id,const std::vector<std::string> &roots,const std::vector<PublishedFile> &groups) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).seal_reference_groups(id,roots,groups);
}
void CatalogClient::backfill_references(const std::string &id,int64_t rev,const std::string &metadata,const std::vector<std::string> &uris) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).backfill_references(id,rev,metadata,uris);
}
CatalogSnapshot CatalogClient::commit(const CatalogCommit &request) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).commit(request);
}
CatalogSnapshot CatalogClient::load(const std::string &name,std::optional<int64_t> rev) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).load(name,rev);
}
void CatalogClient::reserve_files(const std::string &id,const std::vector<std::string> &uris) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).reserve_files(id,uris);
}
void CatalogClient::seal_references(const std::string &id,const std::vector<std::string> &uris) {
    catalog_client_detail::NativeRpc rpc;
    return catalog_client_detail::Operations<catalog_client_detail::NativeRpc>(endpoint_,timeout_ms_,rpc).seal_references(id,uris);
}
} // namespace lemo
