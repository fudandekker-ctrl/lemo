#pragma once
#include "../../transaction/src/iceberg/warehouse.hpp"
#include "../../transaction/src/iceberg/service.hpp"

namespace lemo::metadata {
// In-process transaction tests own their data files and never start a deployment.
class WarehouseFixture final : public Warehouse {
public:
    explicit WarehouseFixture(const std::filesystem::path &root) {
        std::filesystem::create_directories(root);
        root_ = std::filesystem::canonical(root);
        location_ = root_.string();
    }
};

class ServiceFixture final : public Service {
public:
    explicit ServiceFixture(const std::filesystem::path &root, std::function<void(bool)> publish = {},
                            std::function<void(const std::string &)> read = {}, std::string bridge = {})
        : Service(root, std::move(publish), std::move(read), std::move(bridge),
                  std::make_shared<WarehouseFixture>(root)) {}
};
} // namespace lemo::metadata
