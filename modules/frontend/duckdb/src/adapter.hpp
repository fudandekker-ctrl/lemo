#pragma once

#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
#include <functional>

namespace lemo::duckdb_frontend {
struct PreparedRead {
    NativeQuery query;
    bool explain = false;
};
using ResolveSources = std::function<std::vector<SourceBinding>(const std::vector<std::string> &)>;
PreparedRead prepare_read(const std::string &sql, const ResolveSources &resolve, const std::string &managed_schema = {});
} // namespace lemo::duckdb_frontend
