// Spark 4.0.1 Project companion's native AST construction boundary. Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// These methods create/bind existing engine expressions only. No row evaluator,
// parser, aggregate state or Task service is introduced or retained by Project.
// The provider is borrowed synchronously; Project retains only the returned AST.
// Unbound descriptions remain subject to the existing native expression/physical
// admission checks. Supplying a provider is not an execution qualification.
// Actual provider errors propagate; they must not be converted to "not applicable".
class ProjectSchemaExpressionDescription : public execution::PlanningHeapObject {
protected: explicit ProjectSchemaExpressionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    // known_not_null requests GetStructField(KnownNotNull(input), ordinal).
    virtual Expression::Ptr struct_field(Expression::Ptr, size_t ordinal, bool known_not_null) const = 0;
    virtual Expression::Ptr create_struct(const std::vector<NamedExpressionPtr> &) const = 0;
    // If(IsNull(input), Literal(NULL, null_type), otherwise), including annotations.
    virtual Expression::Ptr if_null_else(Expression::Ptr input, const AnnotatedType &null_type, Expression::Ptr otherwise) const = 0;
    virtual Expression::Ptr lambda_variable(const std::string &, const AnnotatedType &, bool nullable) const = 0;
    // Return ArrayTransform(input, LambdaFunction(body, Seq(parameter))).
    virtual Expression::Ptr array_transform(Expression::Ptr input, Expression::Ptr parameter, Expression::Ptr body) const = 0;
    virtual Expression::Ptr map_keys(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_values(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_from_arrays(Expression::Ptr keys, Expression::Ptr values) const = 0;
    // A native adapter must qualify source ANSI store-assignment semantics;
    // generic native castability alone is not sufficient permission.
    // Called only after the recursive complex-type cases and exact type equality.
    // cast_ansi receives the actual SQLConf session timezone and throwing policy;
    // native conversion/NULL facts must still be bound by the existing backend.
    virtual bool can_ansi_store_assign(const AnnotatedType &, const AnnotatedType &) const = 0;
    virtual Expression::Ptr cast_ansi(Expression::Ptr, const AnnotatedType &, const std::string &timezone) const = 0;
};
} // namespace lemo::catalyst
