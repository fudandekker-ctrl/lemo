#pragma once
#include <memory>

namespace lemo {
class CatalogStore;
class NetworkServer;
// Versioned internal RPC, not the Iceberg REST protocol. Store retains state.
class CatalogRpcService {
public:
    CatalogRpcService(NetworkServer &server,const CatalogStore &store);
    ~CatalogRpcService();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
