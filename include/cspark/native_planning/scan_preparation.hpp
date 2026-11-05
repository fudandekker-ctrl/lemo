#pragma once
#include "cspark/native_planning/task.hpp"

namespace cspark {
// Native complete-domain membership restriction. The final business Join is
// retained; its cardinality and payload are never replaced by this restriction.
void bind_native_scan_keys(duckdb::Connection &, duckdb::Binder &,
    duckdb::unique_ptr<duckdb::LogicalOperator> &, const NativeFragmentSource &,
    const std::vector<NativeFileInput::KeyDomain> &);
// Link only the already bound Worker plan to native dynamic scan filters.
void prepare_native_scan_filters(duckdb::Connection &, duckdb::LogicalOperator &);
} // namespace cspark
