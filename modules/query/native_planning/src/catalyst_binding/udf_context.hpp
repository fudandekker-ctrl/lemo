#pragma once

#include "lemo/native_planning/udf_selection.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include "lemo/duckdb/binding_environment.hpp"

namespace lemo::binding_detail {
// Runtime candidates always see the complete settings, including when a
// family currently shares its provider across all setting combinations.
inline udf::Facts udf_facts(const BoundDialectPolicy &policy, udf::Domain domain = udf::Domain::Standard) {
    return {policy.profile.id, domain, policy.ieee, policy.error_on_zero};
}
inline udf::Facts udf_facts(duckdb::Connection &connection, udf::Domain domain = udf::Domain::Standard) {
    return udf_facts(binding_policy(connection), domain);
}

// Observe the approved local definition using its frozen facts. A display
// name from an arbitrary native call never authenticates a provider.
template<class Id, size_t N, size_t M>
NativeScalarSelection describe_catalog(Id id, size_t arity, udf::Dialect dialect,
        const udf::LogicalUdf<Id> (&ops)[N], const udf::PhysicalUdf<Id, const char *> (&providers)[M],
        udf::Domain domain = udf::Domain::Standard, NativeScalarKernel kernel = NativeScalarKernel::Catalog) {
    const auto &op = udf::lookup(ops, id);
    const auto native = udf::select(op, arity, {dialect, domain}, providers);
    return {op.name, std::string("main.") + native, kernel};
}
NativeScalarSelection pattern_selection(udf::Dialect dialect, bool negated);
std::optional<NativeScalarSelection> like_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> string_unary_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> string_predicate_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> case_conversion_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> concat_selection(const catalyst::NativeScalarFunction &);
} // namespace lemo::binding_detail
