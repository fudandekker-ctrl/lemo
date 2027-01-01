#pragma once
#include "lemo/frontend/duckdb.hpp"
#include "lemo/common/message_key.hpp"
#include "lemo/common/query_partitions.h"
#include "lemo/transport/server.hpp"
#include <csignal>
#include <filesystem>
#include <memory>
#include <set>
#include <string>

namespace lemo::duckdb_frontend {
struct ServiceOptions {
    Endpoint listen, master;
    std::filesystem::path root;
    std::string role;
    std::set<std::string> sources;
    std::string managed_schema;
    uint32_t partitions = LEMO_QUERY_PARTITIONS_DEFAULT;
    ProjectionExporter exporter = nullptr;
    std::shared_ptr<const MessageKey> projection_key = {};
};
// The transport drains outstanding RPCs before destroying the callbacks
// and their configuration. Port zero selects a listener at startup.
class Server {
public:
    explicit Server(ServiceOptions options);
    ~Server();
    Endpoint endpoint() const { return server_.endpoint(); }
private:
    ServiceOptions options_;
    std::unique_ptr<grpc::Service> service_;
    NetworkServer server_;
};
void serve(const ServiceOptions &options, const volatile std::sig_atomic_t &stopped);
} // namespace lemo::duckdb_frontend
