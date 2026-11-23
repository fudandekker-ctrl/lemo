#pragma once
#include "cspark/catalyst/expressions/string_expressions.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
std::shared_ptr<const catalyst::Length> bind_native_string_unary(duckdb::Connection &, const std::shared_ptr<const catalyst::Length> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Length &);
std::shared_ptr<const catalyst::BitLength> bind_native_string_unary(duckdb::Connection &, const std::shared_ptr<const catalyst::BitLength> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::BitLength &);
std::shared_ptr<const catalyst::OctetLength> bind_native_string_unary(duckdb::Connection &, const std::shared_ptr<const catalyst::OctetLength> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::OctetLength &);
std::shared_ptr<const catalyst::Ascii> bind_native_string_unary(duckdb::Connection &, const std::shared_ptr<const catalyst::Ascii> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Ascii &);
std::shared_ptr<const catalyst::Chr> bind_native_string_unary(duckdb::Connection &, const std::shared_ptr<const catalyst::Chr> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Chr &);
} // namespace cspark
