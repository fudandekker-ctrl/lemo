#pragma once

#include "lemo/common/sql_dialect.hpp"
#include <string>

namespace duckdb { class Connection; class ClientContext; }

namespace lemo {
// Select once on a fresh connection, before freezing the full environment.
void configure_binding_dialect(duckdb::Connection &, SqlDialect, DivisionPolicy = DivisionPolicy::Native);
SqlDialect binding_dialect(duckdb::Connection &);
SqlDialect binding_dialect(duckdb::ClientContext &);

// Effective inputs for native binding and restoration. The registered profile
// is static. The settings belong to this connection, never to a process cache.
struct BoundDialectPolicy {
    const DialectProfile &profile;
    bool ieee;
    bool error_on_zero;

    bool spark_legacy_division() const { return profile.supports_spark_ansi() && !error_on_zero; }
};
BoundDialectPolicy binding_policy(duckdb::ClientContext &);
BoundDialectPolicy binding_policy(duckdb::Connection &);

// Versioned compiler metadata, never row data. The caller exclusively owns an
// idle connection (or its active native transaction). No global SET is used.
std::string capture_native_binding_environment(duckdb::Connection &);
// Read the actual settings and check an installed frozen environment, without
// producing export metadata. Like capture, an unfrozen connection is permitted.
void check_native_binding_environment(duckdb::Connection &, DivisionPolicy = DivisionPolicy::Native);
void freeze_native_binding_environment(duckdb::Connection &);
void validate_native_binding_environment(duckdb::Connection &, const std::string &);
// An execution connection adopts one environment for its entire lifetime.
// Failed installation poisons this attachment; it cannot execute another plan.
void adopt_native_binding_environment(duckdb::Connection &, const std::string &);
// Native graph copying already owns the binder's context/transaction.
void adopt_native_binding_environment(duckdb::ClientContext &, const std::string &);
} // namespace lemo
