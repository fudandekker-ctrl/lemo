#include "gtest_runner.hpp"
#include "evaluation_demand_contracts.hpp"
#include "cte_scope_contracts.hpp"

namespace {
TEST(NativeMetadataScopeContract, EvaluationDemandRetainsCompleteAndFiniteReaderBoundaries) {
    // The helper binds native metadata against source proxies. Its large SQL
    // range is replaced by a compile-only source; it never produces data rows.
    EXPECT_NO_THROW(lemo::test::verify_evaluation_demand_contracts());
}
TEST(NativeMetadataScopeContract, GroupingCteNormalizationPreservesOwnerReadAndPublicBindingIdentity) {
    // Producer/read/operator identities are observed in the owned native tree.
    // The local sequence is only registered to bind a side-effectful expression;
    // neither the expression nor a source row is evaluated.
    EXPECT_NO_THROW(lemo::test::verify_cte_scope_contracts());
}
}
