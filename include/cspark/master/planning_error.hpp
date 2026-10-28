#pragma once
#include <stdexcept>

namespace cspark {
// A valid semantic shape for which lowering is not implemented. Keep this
// separate from malformed plans and failures during task execution.
class PlanningCapabilityError : public std::invalid_argument {
public:
    using std::invalid_argument::invalid_argument;
};
} // namespace cspark
