// Spark 4.0.1 DataSourceStrategy.normalizeExprs / DataSourceUtils filter splitting.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution::datasources {
class DataSourceUtils : private catalyst::PredicateHelper {
public:
    using Expressions = catalyst::Expression::Children;
    static Expressions normalize_exprs(const Expressions &, const catalyst::LogicalPlan::Attributes &);
    static std::pair<Expressions, Expressions> get_partition_filters_and_data_filters(
        const catalyst::AnnotatedType &partition_schema, const Expressions &normalized_filters);
};
} // namespace lemo::execution::datasources
