// Spark 4.0.1 Project companion's native AST construction boundary. Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// These methods create/bind existing engine expressions only. No row evaluator,
// parser, aggregate state or Task service is introduced or retained by Project.
class ProjectSchemaExpressionDescription : public execution::PlanningHeapObject {
protected: explicit ProjectSchemaExpressionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual Expression::Ptr struct_field(Expression::Ptr, size_t ordinal, bool known_not_null) const = 0;
    virtual Expression::Ptr create_struct(const std::vector<NamedExpressionPtr> &) const = 0;
    virtual Expression::Ptr if_null_else(Expression::Ptr input, const AnnotatedType &null_type, Expression::Ptr otherwise) const = 0;
    virtual Expression::Ptr lambda_variable(const std::string &, const AnnotatedType &, bool nullable) const = 0;
    // Return ArrayTransform(input, LambdaFunction(body, Seq(parameter))).
    virtual Expression::Ptr array_transform(Expression::Ptr input, Expression::Ptr parameter, Expression::Ptr body) const = 0;
    virtual Expression::Ptr map_keys(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_values(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_from_arrays(Expression::Ptr keys, Expression::Ptr values) const = 0;
    // A native adapter must qualify source ANSI store-assignment semantics;
    // generic native castability alone is not sufficient permission.
    virtual bool can_ansi_store_assign(const AnnotatedType &, const AnnotatedType &) const = 0;
    virtual Expression::Ptr cast_ansi(Expression::Ptr, const AnnotatedType &, const std::string &timezone) const = 0;
};
} // namespace lemo::catalyst
