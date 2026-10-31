#pragma once
#include "cspark/common/expression.hpp"

namespace duckdb { class ClientContext; }
namespace cspark {
// Borrow an already locked, transactional binding context. No engine objects
// escape the scope. Descriptor construction outside execution uses a private
// metadata-only context instead, never a query/Task execution path.
class DuckDBExpressionBinding {
public:
    explicit DuckDBExpressionBinding(duckdb::ClientContext &context);
    ~DuckDBExpressionBinding();
    DuckDBExpressionBinding(const DuckDBExpressionBinding &) = delete;
    DuckDBExpressionBinding &operator=(const DuckDBExpressionBinding &) = delete;
private:
    duckdb::ClientContext *previous_;
};
void validate_duckdb_expression_signature(const Expression &expression);
} // namespace cspark
