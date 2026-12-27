#pragma once
#include "lemo/transport/endpoint.hpp"
#include <filesystem>
#include <memory>

namespace lemo::metadata {
// One metastore role, shared by process entry points and composed hosts.
// The service owns metadata; the host owns this role's lifetime.
class Runtime final {
public:
    Runtime(const Endpoint &listen, const std::filesystem::path &root);
    static void initialize(const std::filesystem::path &root);
    ~Runtime();
    Runtime(const Runtime &) = delete;
    Runtime &operator=(const Runtime &) = delete;
    void start();
    void stop();
    void wait();
    Endpoint endpoint() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
