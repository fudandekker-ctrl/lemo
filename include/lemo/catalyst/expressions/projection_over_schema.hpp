// Spark 4.0.1 ProjectionOverSchema.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"

namespace lemo::catalyst {

class ProjectionOverSchema final : public execution::PlanningHeapObject {
    using Fields = PlanningFields<QualifiedNative<AnnotatedType>, AttributeSetStored>;
    struct GCArgs {
        Fields fields;
    };
    friend struct NodeFactory<ProjectionOverSchema>;
    static GCArgs prepare(PlanningOwnerAccess &, AnnotatedType, AttributeSet);
public:
    ProjectionOverSchema(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    std::optional<Expression::Ptr> unapply(Expression::Ptr) const;
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    Expression::Ptr project(Expression::Ptr) const;
    Fields fields_;
};

} // namespace lemo::catalyst
