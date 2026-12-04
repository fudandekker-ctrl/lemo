#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include <filesystem>
#include <memory>
#include <functional>
namespace lemo { class NetworkServer; }
namespace lemo::metadata {
class Service {
  public:
    explicit Service(std::filesystem::path root, std::function<void(bool)> publication_observer = {},
                     std::function<void(const std::string &)> description_observer = {},
                     std::string hudi_bridge = {});
    ~Service();
    void install_rpc(NetworkServer &server);

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo::metadata
