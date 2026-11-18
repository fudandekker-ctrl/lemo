#pragma once
#include "hdfs_status.hpp"
namespace cspark {
std::unique_ptr<HdfsReadBackend> web_hdfs_backend(WebHdfsReader reader);
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend();
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend(std::string endpoint, std::string authority, std::string user);
}
