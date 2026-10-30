#pragma once
#include "../transport/value_wire.hpp"
#include "cspark/protocol/local_plan.hpp"
namespace cspark::protobuf {
wire::Expression to_wire(const Expression &value);
Expression from_wire(const wire::Expression &value);
wire::LocalSortKey to_wire(const LocalSortKey &value);
LocalSortKey from_wire(const wire::LocalSortKey &value);
wire::LocalInputPort to_wire(const LocalInputPort &value);
LocalInputPort from_wire(const wire::LocalInputPort &value);
wire::LocalAggregate to_wire(const LocalAggregate &value);
LocalAggregate from_wire(const wire::LocalAggregate &value);
wire::LocalRowsFrame to_wire(const LocalRowsFrame &value);
LocalRowsFrame from_wire(const wire::LocalRowsFrame &value);
wire::LocalCalendarOffset to_wire(const LocalCalendarOffset &value);
LocalCalendarOffset from_wire(const wire::LocalCalendarOffset &value);
wire::LocalRangeFrame to_wire(const LocalRangeFrame &value);
LocalRangeFrame from_wire(const wire::LocalRangeFrame &value);
wire::LocalOffsetWindow to_wire(const LocalOffsetWindow &value);
LocalOffsetWindow from_wire(const wire::LocalOffsetWindow &value);
wire::LocalValueWindow to_wire(const LocalValueWindow &value);
LocalValueWindow from_wire(const wire::LocalValueWindow &value);
wire::LocalPlanNode to_wire(const LocalPlanNode &value);
LocalPlanNode from_wire(const wire::LocalPlanNode &value);
wire::LocalOutputPort to_wire(const LocalOutputPort &value);
LocalOutputPort from_wire(const wire::LocalOutputPort &value);
wire::LocalPlan to_wire(const LocalPlan &value);
LocalPlan from_wire(const wire::LocalPlan &value);
} // namespace cspark::protobuf
