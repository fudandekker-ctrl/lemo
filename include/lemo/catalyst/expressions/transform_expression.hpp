// Spark 4.0.1 TransformExpression.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/catalog/functions/partition_transform_function.hpp"
#include <mutex>

namespace lemo::catalyst {

class TransformExpression final : public Expression {
    using Fields = PlanningFields<cppgc::Member<const BoundFunction>,
        std::vector<cppgc::Member<const Expression>>, std::optional<int32_t>>;
    struct GCArgs {
        PreparedOrigin origin;
        Fields fields;
    };
    friend struct NodeFactory<TransformExpression>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const BoundFunction>,
        Children, std::optional<int32_t> = {});
public:
    TransformExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const BoundFunction> function() const {
        return CurrentAccess::get().local(fields_.get<0>());
    }
    Children children() const override {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, fields_.get<1>());
    }
    const std::optional<int32_t> &num_buckets_opt() const { return fields_.get<2>(); }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { return function()->result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return function()->result_type().annotations; }
    bool is_same_function(const TransformExpression &) const;
    bool is_compatible(const TransformExpression &) const;
    Reducer::Ptr reducers(const TransformExpression &) const;
    // Ordinary successful lazy val. Non-ScalarFunction source metadata cannot
    // be evaluated; provider exceptions leave initialization retryable.
    Expression::Ptr resolved_function() const;
    std::string node_name() const override { return "TransformExpression"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"function", quote_json(function()->name())}}; }
    void Trace(cppgc::Visitor *visitor) const override {
        Expression::Trace(visitor);
        fields_.Trace(visitor);
        visitor->Trace(resolved_);
    }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    static Reducer::Ptr reducer(const ReducibleFunction &, std::optional<int32_t>,
        const ReducibleFunction &, std::optional<int32_t>);
    Fields fields_;
    mutable cppgc::Member<const Expression> resolved_;
    mutable bool resolved_initialized_ = false;
    mutable std::recursive_mutex resolved_mutex_;
};

} // namespace lemo::catalyst
