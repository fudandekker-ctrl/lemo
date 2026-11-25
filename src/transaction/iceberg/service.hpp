#pragma once
#include "lemo/catalog/metadata_client.hpp"
#include <filesystem>
#include <memory>
#include <functional>
namespace lemo { class NetworkServer; }
namespace lemo::metadata {
class Service {
  public:
    explicit Service(std::filesystem::path root, std::function<void(bool)> publication_observer = {});
    ~Service();
    void install_rpc(NetworkServer &server);

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo::metadata
