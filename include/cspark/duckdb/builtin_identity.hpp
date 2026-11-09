#pragma once

namespace duckdb { class Connection; class TableFunction; class ScalarFunction; }
namespace cspark {
// Called only by an owner of a freshly created, unpublished fixed-kernel engine.
// Retains immutable definitions, never a Connection or database instance.
void initialize_builtin_identities(duckdb::Connection &);
bool builtin_identities_ready() noexcept;
const duckdb::TableFunction &fixed_integer_series_identity();
const duckdb::ScalarFunction &fixed_bigint_add_identity();
const duckdb::ScalarFunction &fixed_scalar_error_identity();
}
