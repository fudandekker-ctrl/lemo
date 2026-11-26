#pragma once

#include "lemo/executor/executor.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <functional>

namespace lemo {
// Worker-local factory: never serialized or retained across task connections.
// Binding must finish before returning; the executor resolves types and transfers
// ownership to ClientContext for optimization and execution.
struct DuckDBPlan {
    std::function<duckdb::unique_ptr<duckdb::LogicalOperator>(duckdb::Connection &)> bind;
    std::function<duckdb::unique_ptr<duckdb::SQLStatement>(
        duckdb::Connection &, duckdb::unique_ptr<duckdb::LogicalOperator>)> statement = {};
    bool preserve_input_order = false; // Derived from the authenticated native computation (Tail or ordered native concatenation).
};
// Single-consumer native cursor. Only cancellation through its owned executor
// is concurrent. No background bridge, row codec or extra result copy. Close
// aborts an unfinished query; successful execution requires draining to EOF.
class NativeQueryStream {
public:
    static std::unique_ptr<NativeQueryStream> open(std::shared_ptr<DuckDBExecutor>, const DuckDBPlan &);
    ~NativeQueryStream();
    NativeQueryStream(const NativeQueryStream &) = delete;
    NativeQueryStream &operator=(const NativeQueryStream &) = delete;
    std::shared_ptr<duckdb::DataChunk> fetch();
    QueryStats stats() const { return stats_; }
    void close();
private:
    struct Impl;
    explicit NativeQueryStream(std::unique_ptr<Impl>);
    std::unique_ptr<Impl> impl_;
    QueryStats stats_;
    void close_no_throw() noexcept;
};
duckdb::unique_ptr<duckdb::SQLStatement> native_create_table_statement(
    duckdb::Connection &connection, const std::string &sql,
    duckdb::unique_ptr<duckdb::LogicalOperator> source, duckdb::vector<duckdb::Identifier> names);
} // namespace lemo
