#pragma once
#include "cspark/frontend/sql.hpp"
namespace cspark {
BoundPlan bind_sql_private_for_debug(const std::string &sql, const TableCatalog &tables);
}
