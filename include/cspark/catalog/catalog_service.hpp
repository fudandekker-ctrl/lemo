#pragma once
#include "cspark/catalog/catalog.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/transport/server.hpp"

namespace cspark {
// Versioned internal RPC, not the Iceberg REST protocol. Transport exceptions
// leave a commit outcome unknown; recover by request ID or exact request replay.
class CatalogRpcService {
public:
    CatalogRpcService(NetworkServer &server,const CatalogStore &store);
    ~CatalogRpcService();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
class CatalogClient {
public:
    explicit CatalogClient(Endpoint endpoint, int timeout_ms = 10000);
    WriteState begin_write(const CatalogCommit &request);
    // Explicit CAS of a prepared candidate; preserves identity/ownership, clears its reference seal.
    WriteState rebase_write(const CatalogCommit &previous, const CatalogCommit &next);
    std::optional<CatalogCommit> write_request(const std::string &request_id);
    WriteState abort_write(const std::string &request_id);
    // Bind the full payload and fence even a request whose begin was never registered.
    WriteState abort_write(const CatalogCommit &request);
    std::optional<WriteState> write_state(const std::string &request_id);
    void reserve_files(const std::string &request_id, const std::vector<std::string> &uris);
    std::vector<std::string> owned_files(const std::string &request_id);
    void record_published_file(const std::string &request_id, const PublishedFile &file);
    std::vector<PublishedFile> published_files(const std::string &request_id);
    void seal_references(const std::string &request_id, const std::vector<std::string> &uris);
    void register_reference_group(const std::string &request_id, const PublishedFile &object,
                                  const std::vector<std::string> &leaves);
    bool reference_group_registered(const std::string &table_id, const PublishedFile &object);
    void seal_reference_groups(const std::string &request_id, const std::vector<std::string> &roots,
                               const std::vector<PublishedFile> &groups);
    std::optional<ReferenceIndex> reference_index(const std::string &request_id);
    std::optional<ReferenceIndex> snapshot_reference_index(const std::string &table_id, int64_t revision);
    std::optional<std::vector<std::string>> references(const std::string &request_id);
    void backfill_references(const std::string &table_id, int64_t revision, const std::string &metadata_uri,
        const std::vector<std::string> &uris);
    std::optional<std::vector<std::string>> snapshot_references(const std::string &table_id, int64_t revision);
    // Permanently fences eligible acknowledged objects of an Aborted write.
    // Enables mandatory indexed commits. Does not perform storage deletion.
    std::vector<PublishedFile> fence_orphan_files(const std::string &request_id);
    CatalogSnapshot commit(const CatalogCommit &request);
    CatalogSnapshot load(const std::string &name, std::optional<int64_t> revision = {});
    std::optional<CatalogSnapshot> committed(const std::string &request_id);
private:
    Endpoint endpoint_;
    int timeout_ms_;
};
} // namespace cspark
