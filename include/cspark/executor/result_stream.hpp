#pragma once
#include "cspark/common/result_batch.hpp"
#include "cspark/executor/executor.hpp"

namespace cspark {
// Master-owned immutable result file adapter, never loaded into PG. Retains one
// DuckDB chunk and one pending row; callers impose encoded batch limits.
class ParquetResultStream {
public:
    ParquetResultStream(std::shared_ptr<DuckDBInstance> instance, const std::string &file, Schema schema);
    ~ParquetResultStream();
    ParquetResultStream(const ParquetResultStream &) = delete;
    ParquetResultStream &operator=(const ParquetResultStream &) = delete;
    std::optional<ResultRow> next();
    void request_stop();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
