#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/catalog/catalog.hpp"
#include "lemo/transport/server.hpp"
#include "catalog_rpc_operations.hpp"
namespace lemo {
struct CatalogRpcService::Impl : catalog_rpc_detail::Service<NetworkServer, CatalogStore> {
    using Service::Service;
};
CatalogRpcService::CatalogRpcService(NetworkServer &server,const CatalogStore &store):impl_(std::make_unique<Impl>(server,store)){}
CatalogRpcService::~CatalogRpcService()=default;
} // namespace lemo
