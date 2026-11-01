#pragma once
#include "cspark/plan/plan.hpp"

namespace cspark::test {
// Source Task values carry input/output bindings, independent of computation.
inline PlanTask source_task(uint32_t id, std::vector<PlanInput> inputs,
                            TaskOutputPort output = {0, OutputLayout::Single, 1, 0, 0}) {
    PlanTask result; result.id = id; result.inputs = std::move(inputs);
    PlanInputPort port; port.port = 0;
    for (uint32_t i = 0; i < result.inputs.size(); ++i) port.inputs.push_back(i);
    result.input_ports = {port}; result.output_ports = {output}; return result;
}
} // namespace cspark::test
