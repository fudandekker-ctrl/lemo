#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
namespace lemo {
struct PlanHandle {
    NativeQuery plan;
    std::optional<SourceBinding> binding;
    LogicalSchema schema;
    std::string wire;
};
} // namespace lemo
