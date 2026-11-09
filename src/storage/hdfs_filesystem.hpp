#pragma once
#include "cspark/storage/hdfs.hpp"
#include <memory>
namespace cspark {
class DuckDBExecutor;
class HdfsReadBackend;
// Task-owned capabilities for the instance-owned DuckDB filesystem. Backend
// resources remain private; handles retain stopped state after session teardown.
class HdfsScanFiles {
public:
    HdfsScanFiles(DuckDBExecutor &executor, WebHdfsReader reader);
    HdfsScanFiles(DuckDBExecutor &executor, std::unique_ptr<HdfsReadBackend> reader);
    ~HdfsScanFiles();
    std::string location(const std::string &uri);
    void request_stop();
    HdfsReadStats stats() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
