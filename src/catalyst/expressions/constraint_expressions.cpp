// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// constraintExpressions.scala:66-69; execution delegates to the native child.
#include "cspark/catalyst/expressions/constraint_expressions.hpp"

namespace cspark::catalyst {
Expression::Ptr KnownFloatingPointNormalized::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("KnownFloatingPointNormalized requires one child");
    return NodeFactory<KnownFloatingPointNormalized>::make(access, std::move(children[0]));
}
} // namespace cspark::catalyst
