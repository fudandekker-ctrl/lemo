#pragma once
#include "cspark/catalog/metadata_client.hpp"
#include <filesystem>
#include <memory>
#include <functional>
namespace cspark::metadata {
class Service {
  public:
    explicit Service(std::filesystem::path root, std::function<void(bool)> publication_observer = {});
    ~Service();
    std::string request(const std::string &);

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark::metadata
