#pragma once

#include <string>

namespace duckdb { class Connection; class ClientContext; }

namespace lemo {
// Versioned compiler metadata, never row data. The caller exclusively owns an
// idle connection (or its active native transaction). No global SET is used.
std::string capture_native_binding_environment(duckdb::Connection &);
void freeze_native_binding_environment(duckdb::Connection &);
void validate_native_binding_environment(duckdb::Connection &, const std::string &);
// An execution connection adopts one environment for its entire lifetime.
// Failed installation poisons this attachment; it cannot execute another plan.
void adopt_native_binding_environment(duckdb::Connection &, const std::string &);
// Native graph copying already owns the binder's context/transaction.
void adopt_native_binding_environment(duckdb::ClientContext &, const std::string &);
} // namespace lemo
