#pragma once
#include <iosfwd>
#include <string>

namespace lemo::duckdb_frontend {
void run_query(const std::string &addresses, const std::string &sql, std::ostream &out);
}
