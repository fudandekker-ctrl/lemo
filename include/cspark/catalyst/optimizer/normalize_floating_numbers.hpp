// C++ adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// NormalizeFloatingNumbers.scala:61-164. Query-owned backend collaborators.
#pragma once
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/normalize_nan_and_zero.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/default_literal_factory.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include <functional>
#include <stdexcept>
namespace cspark::catalyst {
class UnsupportedNormalizeFloatingNumbersPath : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
struct NormalizeFloatingNumbersBindings {
    DefaultLiteralFactory default_literal;
    std::function<std::shared_ptr<const CreateNamedStruct>(const std::shared_ptr<const CreateNamedStruct> &)> bind_named_struct;
    std::function<std::shared_ptr<const BinaryComparison>(const std::shared_ptr<const BinaryComparison> &)> bind_comparison;
    std::function<std::shared_ptr<const NormalizeNaNAndZero>(const std::shared_ptr<const NormalizeNaNAndZero> &)> bind_normalize;
};
class NormalizeFloatingNumbers final : public Rule<LogicalPlan> {
public:
    explicit NormalizeFloatingNumbers(NormalizeFloatingNumbersBindings bindings = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers"), bindings_(std::move(bindings)) {}
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &) const override;
    Expression::Ptr normalize(const Expression::Ptr &) const;
private:
    static bool need_normalize(const Expression::Ptr &);
    static bool need_normalize_type(const duckdb::LogicalType &);
    const NormalizeFloatingNumbersBindings bindings_;
};
} // namespace cspark::catalyst
