#include "cspark/duckdb/builtin_identity.hpp"
#include "cspark/common/query_trace.h"
#include "cspark/common/log_record.hpp"
#include <chrono>
#include <iostream>
#include <unistd.h>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <atomic>
#include <mutex>
#include <stdexcept>

namespace cspark {
namespace {
struct Identities {
    std::once_flag once;
    std::atomic<bool> ready{false};
    duckdb::shared_ptr<const duckdb::TableFunction> series;
    duckdb::shared_ptr<const duckdb::ScalarFunction> add, error;
};
Identities &identities() { static Identities value; return value; }
const Identities &checked_identities() {
    const auto &value=identities();
    if(!value.ready.load(std::memory_order_acquire))
        throw std::logic_error("fixed builtin identities require an initialized engine owner");
    return value;
}
}
void initialize_builtin_identities(duckdb::Connection &connection) {
    auto &value=identities();
    std::call_once(value.once,[&] {
        const bool trace=cspark_query_trace_enabled();
        const auto begin=std::chrono::steady_clock::now();
        const auto unix_begin=std::chrono::system_clock::now();
        if(std::string(duckdb::DuckDB::LibraryVersion())!="v2.0.0")
            throw std::runtime_error("fixed builtin identities require DuckDB v2.0.0");
        duckdb::shared_ptr<const duckdb::TableFunction> series;
        duckdb::shared_ptr<const duckdb::ScalarFunction> add,error;
        connection.context->RunFunctionInTransaction([&] {
            auto &table=duckdb::Catalog::GetEntry<duckdb::TableFunctionCatalogEntry>(*connection.context,"system","main","generate_series");
            series=table.functions.GetFunctionByArguments(*connection.context,duckdb::vector<duckdb::LogicalType>(3,duckdb::LogicalType::BIGINT));
            auto &plus=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,"system","main","+");
            add=plus.functions.GetFunctionByArguments(*connection.context,{duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT});
            auto &failure=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,"system","main","error");
            error=failure.functions.GetFunctionByArguments(*connection.context,{duckdb::LogicalType::VARCHAR});
        });
        value.series=std::move(series);value.add=std::move(add);value.error=std::move(error);
        value.ready.store(true,std::memory_order_release);
        const auto end=std::chrono::steady_clock::now();
        if(trace)capture_log([&] {
            LogRecord record("engine","startup","DEBUG","startup_timing");
            record.field("phase","native.builtin_identity_capture")
                .field("begin_unix_ns",uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(unix_begin.time_since_epoch()).count()))
                .field("duration_ns",uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count()))
                .field("pid",uint64_t(getpid())).field("completed",uint64_t(1));
            emit_log(std::cerr,std::move(record));
        });
    });
}
bool builtin_identities_ready() noexcept { return identities().ready.load(std::memory_order_acquire); }
const duckdb::TableFunction &fixed_integer_series_identity() { return *checked_identities().series; }
const duckdb::ScalarFunction &fixed_bigint_add_identity() { return *checked_identities().add; }
const duckdb::ScalarFunction &fixed_scalar_error_identity() { return *checked_identities().error; }
}
