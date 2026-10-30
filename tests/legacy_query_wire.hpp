#pragma once
#include "../src/plan/query_wire.hpp"
#include <legacy_values.pb.h>
#include "cspark/plan/bound_plan.hpp"
namespace cspark::protobuf {
wire::BoundRelation to_wire(const BoundRelation &value);
BoundRelation from_wire(const wire::BoundRelation &value);
wire::BoundProjection to_wire(const BoundProjection &value);
BoundProjection from_wire(const wire::BoundProjection &value);
wire::LogicalPlan to_wire(const LogicalPlan &value);
LogicalPlan from_wire(const wire::LogicalPlan &value);

wire::PlanExpression to_wire(const PlanExpression &value);
PlanExpression from_wire(const wire::PlanExpression &value);
wire::PlanOutput to_wire(const PlanOutput &value);
PlanOutput from_wire(const wire::PlanOutput &value);
wire::PlanAggregate to_wire(const PlanAggregate &value);
PlanAggregate from_wire(const wire::PlanAggregate &value);
wire::BoundPlanNode to_wire(const BoundPlanNode &value);
BoundPlanNode from_wire(const wire::BoundPlanNode &value);
wire::BoundScalarSubquery to_wire(const BoundScalarSubquery &value);
BoundScalarSubquery from_wire(const wire::BoundScalarSubquery &value);
wire::BoundUniqueOrder to_wire(const BoundUniqueOrder &value);
BoundUniqueOrder from_wire(const wire::BoundUniqueOrder &value);
wire::BoundUnique to_wire(const BoundUnique &value);
BoundUnique from_wire(const wire::BoundUnique &value);
wire::BoundSharedScope to_wire(const BoundSharedScope &value);
BoundSharedScope from_wire(const wire::BoundSharedScope &value);
wire::BoundSlice to_wire(const BoundSlice &value);
BoundSlice from_wire(const wire::BoundSlice &value);
wire::BoundBlockingDemand to_wire(const BoundBlockingDemand &value);
BoundBlockingDemand from_wire(const wire::BoundBlockingDemand &value);
wire::BoundAggregateDemand to_wire(const BoundAggregateDemand &value);
BoundAggregateDemand from_wire(const wire::BoundAggregateDemand &value);
wire::BoundAggregatePassthrough to_wire(const BoundAggregatePassthrough &value);
BoundAggregatePassthrough from_wire(const wire::BoundAggregatePassthrough &value);
wire::BoundProjectSet to_wire(const BoundProjectSet &value);
BoundProjectSet from_wire(const wire::BoundProjectSet &value);
wire::BoundAggregateFilter to_wire(const BoundAggregateFilter &value);
BoundAggregateFilter from_wire(const wire::BoundAggregateFilter &value);
wire::BoundAggregateCardinality to_wire(const BoundAggregateCardinality &value);
BoundAggregateCardinality from_wire(const wire::BoundAggregateCardinality &value);
wire::BoundOperatorGraph to_wire(const BoundOperatorGraph &value);
BoundOperatorGraph from_wire(const wire::BoundOperatorGraph &value);
wire::BoundPlan to_wire(const BoundPlan &value);
BoundPlan from_wire(const wire::BoundPlan &value);
}
