#pragma once
#include <duckdb/planner/column_binding.hpp>
#include <set>
namespace lemo::detail {
struct RowBindingLess {
    bool operator()(const duckdb::ColumnBinding &a,const duckdb::ColumnBinding &b) const {
        if (a.table_index.index!=b.table_index.index) return a.table_index.index<b.table_index.index;
        return a.column_index.GetIndex()<b.column_index.GetIndex();
    }
};
using RowWitnesses=std::set<duckdb::ColumnBinding,RowBindingLess>;
} // namespace lemo::detail
