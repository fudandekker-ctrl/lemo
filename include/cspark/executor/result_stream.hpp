#pragma once
#include "cspark/common/result_batch.hpp"
#include "cspark/executor/executor.hpp"

namespace cspark {
enum class ResultStreamStart { Immediate, Deferred };
// Immutable result file adapter for backend roles, never loaded into PG. Retains one
// DuckDB chunk and one pending row; callers impose encoded batch limits.
class ParquetResultStream {
public:
    // Deferred mode creates only the connection; publish the stream to its
    // cancellation owner before next() opens the file and starts the query.
    ParquetResultStream(std::shared_ptr<DuckDBInstance> instance, const std::string &file, Schema schema,
                        ResultStreamStart start = ResultStreamStart::Immediate);
    ~ParquetResultStream();
    ParquetResultStream(const ParquetResultStream &) = delete;
    ParquetResultStream &operator=(const ParquetResultStream &) = delete;
    std::optional<ResultRow> next();
    void request_stop();
private:
    void initialize();
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
