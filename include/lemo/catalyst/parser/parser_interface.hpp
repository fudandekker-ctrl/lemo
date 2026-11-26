// Native PG parser boundary used by Spark 4.0.1 SQLFunction/UserDefinedFunction.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// A call-scoped frontend adapter, not a second SQL parser. Its results belong
// to the active planning owner. SQL routine declarations retain no parser.
class ParserInterface {
public:
    virtual ~ParserInterface() = default;
    virtual Expression::Ptr parse_expression(const std::string &) = 0;
    virtual LogicalPlan::Ptr parse_plan(const std::string &) = 0;
    virtual PlanSchema parse_routine_param(const std::string &) = 0;
    virtual PlanSchema parse_table_schema(const std::string &) = 0;
    virtual AnnotatedType parse_data_type(const std::string &) = 0;
    // Source CharVarcharUtils.failIfHasCharVarchar at the native type boundary.
    virtual void validate_routine_type(const AnnotatedType &) = 0;
    virtual void validate_routine_schema(const PlanSchema &) = 0;
};
} // namespace lemo::catalyst
