#pragma once
#include "cspark/catalyst/expressions/regexp_expressions.hpp"
#include "cspark/duckdb/semantic.hpp"
namespace cspark {
std::shared_ptr<const catalyst::Like> bind_native_like(
    duckdb::Connection &, const std::shared_ptr<const catalyst::Like> &);
std::shared_ptr<const catalyst::MultiLikeBase> bind_native_multi_like(
    duckdb::Connection &, const std::shared_ptr<const catalyst::MultiLikeBase> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_like(duckdb::Connection &, const catalyst::Like &);
duckdb::unique_ptr<duckdb::Expression> restore_native_multi_like(duckdb::Connection &, const catalyst::MultiLikeBase &);
} // namespace cspark
