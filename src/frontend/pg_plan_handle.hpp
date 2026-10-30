#pragma once
#include "cspark/plan/native_query.hpp"
#include "cspark/plan/source_binding.hpp"
namespace cspark {
struct PlanHandle {
    NativeQuery plan;
    std::optional<SourceBinding> binding;
    Schema schema;
    std::string wire;
    bool analysis_only = false;
};
} // namespace cspark
