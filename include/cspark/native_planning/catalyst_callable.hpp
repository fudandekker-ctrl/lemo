#pragma once
#include "cspark/catalyst/expressions/native_callable.hpp"
#include "cspark/duckdb/expression_definition.hpp"
namespace cspark {
// Bind one native scalar function to argument slot zero, then freeze only its
// native definition. Native function environment provisioning stays explicit.
catalyst::NativeCallablePtr bind_native_callable(duckdb::Connection &, const std::string &schema,
    const std::string &name, catalyst::AnnotatedType argument);
// Type-only scalar binding for the complete argument sequence, including zero
// arguments. Constant-dependent binding and logical result annotations need
// their own qualified provider; this entry never evaluates actual children.
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_scalar_function(
    duckdb::Connection &, const std::string &schema, const std::string &name,
    std::vector<catalyst::AnnotatedType> arguments);
// Empty optional means no key transformation is needed. Nonempty definitions
// preserve the native collation key and must be paired with first(original).
std::optional<catalyst::NativeCallablePtr> bind_native_grouping_callable(duckdb::Connection &, catalyst::AnnotatedType);
bool is_native_grouping_callable(const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> restore_native_scalar_function(duckdb::Connection &, const catalyst::NativeScalarFunction &);
duckdb::unique_ptr<duckdb::Expression> restore_native_callable(duckdb::Connection &, const catalyst::NativeScalarCallable &);
} // namespace cspark
