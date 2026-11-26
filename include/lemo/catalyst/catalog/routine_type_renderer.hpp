// Native type/DDL boundary for Spark 4.0.1 SQLFunction.sqlFunctionToProps.
#pragma once
#include "lemo/catalyst/plans/query_plan.hpp"
namespace lemo::catalyst {
// Invocation-local capability. No renderer/parser/connection is retained in a
// routine declaration. Native adapters own type spelling and field metadata;
// the catalog mechanism owns property keys, precedence and resource framing.
class RoutineTypeRenderer {
public:
    virtual ~RoutineTypeRenderer() = default;
    virtual std::string data_type_sql(const AnnotatedType &) const = 0;
    virtual std::string field_ddl(const StructField &) const = 0;
    virtual std::string table_schema_ddl(const PlanSchema &) const = 0;
};
} // namespace lemo::catalyst
