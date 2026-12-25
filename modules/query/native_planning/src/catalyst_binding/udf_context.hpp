#pragma once

#include "lemo/native_planning/udf_selection.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include <duckdb/common/enums/dialect_compatibility_mode.hpp>

namespace lemo::binding_detail {
inline udf::Dialect udf_dialect(int32_t mode) {
    switch (static_cast<duckdb::DialectCompatibilityMode>(mode)) {
    case duckdb::DialectCompatibilityMode::NONE: return udf::Dialect::Default;
    case duckdb::DialectCompatibilityMode::SPARK: return udf::Dialect::Spark;
    }
    throw std::invalid_argument("unsupported native UDF dialect");
}
inline udf::Dialect udf_dialect(duckdb::Connection &connection) {
    return udf_dialect(native_expression_dialect(connection));
}

// Observe the approved local definition using its frozen facts. A display
// name from an arbitrary native call never authenticates a provider.
template<class Id, size_t N, size_t M>
NativeScalarSelection describe_catalog(Id id, size_t arity, int32_t dialect,
        const udf::LogicalUdf<Id> (&ops)[N], const udf::PhysicalUdf<Id, const char *> (&providers)[M],
        udf::Domain domain = udf::Domain::Standard, NativeScalarKernel kernel = NativeScalarKernel::Catalog) {
    const auto &op = udf::lookup(ops, id);
    const auto native = udf::select(op, arity, {udf_dialect(dialect), domain}, providers);
    return {op.name, std::string("main.") + native, kernel};
}
std::optional<NativeScalarSelection> string_unary_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> string_predicate_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> case_conversion_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> concat_selection(const catalyst::NativeScalarFunction &);
} // namespace lemo::binding_detail
