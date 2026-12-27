#include "lemo/catalog/metadata_runtime.hpp"
#include "../../transaction/src/iceberg/service.hpp"
#include "lemo/transport/server.hpp"

namespace lemo::metadata {
struct Runtime::Impl {
    Service service;
    NetworkServer server;
    Impl(const Endpoint &listen, const std::filesystem::path &root)
        : service(root), server(listen, listen.host, root / "tmp") {
        service.install_rpc(server);
    }
};
Runtime::Runtime(const Endpoint &listen, const std::filesystem::path &root)
    : impl_(std::make_unique<Impl>(listen, root)) {}
void Runtime::initialize(const std::filesystem::path &root) { Service::initialize(root); }
Runtime::~Runtime() = default;
void Runtime::start() { impl_->server.start(); }
void Runtime::stop() { impl_->server.stop(); }
void Runtime::wait() { impl_->server.wait(); }
Endpoint Runtime::endpoint() const { return impl_->server.endpoint(); }
}
