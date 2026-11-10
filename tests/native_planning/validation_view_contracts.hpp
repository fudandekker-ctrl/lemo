#pragma once
#include "cspark/plan/plan.hpp"
#include <set>
#include <stdexcept>

namespace cspark::test {
inline void verify_validation_view(const ExecutionPlan &plan,
    const std::shared_ptr<const ExecutionPlanValidation> &base={}) {
    bool owning_ok=false,view_ok=false,reuse_ok=false;
    std::vector<uint32_t> owning_order,view_order,reuse_order;
    size_t nodes=0;
    try {
        const auto expanded=expand_native_execution_regions_for_validation(plan);
        nodes=expanded.stages.size();const auto order=validate_plan(expanded);
        std::set<uint32_t> originals;for(const auto &stage:plan.stages)originals.insert(stage.id);
        for(auto id:order)if(originals.count(id))owning_order.push_back(id);
        owning_ok=true;
    } catch(const std::exception &) {}
    try {view_order=validate_plan(plan);view_ok=true;}catch(const std::exception &) {}
    auto next=base;PlanValidationReuse reused;
    try {reuse_order=validate_plan_reusing(plan,base,next,reused);reuse_ok=true;}catch(const std::exception &) {}
    const auto check=[](bool ok,const char *message){if(!ok)throw std::runtime_error(message);};
    check(owning_ok==view_ok && view_ok==reuse_ok,"Region view changed full/incremental rejection behavior");
    if(view_ok) {
        check(owning_order==view_order && view_order==reuse_order,"Region view changed outer topological order");
        check(reused.reused_stages+reused.checked_stages==nodes,"Region view lost logical computation capacity accounting");
        if(!base)check(reused.checked_stages==nodes,"fresh Region view skipped mandatory validation");
    } else check(next==base,"failed Region view published partial evidence");
}
}
