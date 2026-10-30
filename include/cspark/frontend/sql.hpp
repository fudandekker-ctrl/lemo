#pragma once
#include "cspark/plan/native_query.hpp"

namespace cspark {
// Resident PG analyze/rewrite -> owned native Query through libpq.
// CSPARK_FRONTEND_DSN selects the official resident service.
// Fixed catalog is checked against every referenced source, within native budgets.
// Unsupported SQL is rejected without fallback.
NativeQuery bind_sql(const std::string &sql, const TableCatalog &tables);
} // namespace cspark
