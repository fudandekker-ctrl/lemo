#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::native_rdd {
// Layouts preserve the complete ordered output, including qualifiers and nullability.
inline bool same_attributes(const SparkPlan::Attributes &left, const SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}

// After binding by ExprId, FinishAnalysis may remove a qualifier and InferFilters
// may strengthen the input. A non-null reference still requires a non-null input.
inline bool same_key_reference(const catalyst::Attribute &reference, const catalyst::Attribute &input) {
    if (input.nullable() && !reference.nullable()) return false;
    return reference.with_qualifier({})->with_nullability(input.nullable())->fast_equals(*input.with_qualifier({}));
}
} // namespace lemo::execution::native_rdd
