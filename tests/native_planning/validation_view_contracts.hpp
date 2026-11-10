#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/protocol/detail/task_binding_validation.hpp"
#include <set>
#include <stdexcept>

namespace cspark::test {
// Test-only legacy projection: retain the former TaskSpec conversion as a
// differential input adapter, without keeping it on the production path.
inline void verify_binding_projection(const PlanStage &stage,const PlanTask &task) {
    std::shared_ptr<const TaskComputationBase> computation;
    try { computation=StageTaskBase(stage,task.native_variant).computation(); }
    catch(const std::exception &) { return; } // Computation/variant rejection is checked by the full-plan oracle.
    bool projected=false,direct=false;
    try {
        const StageTaskBase base(stage,task.native_variant);
        validate_task_spec(base.bind(task,{"binding-reference",stage.id,task.id,0},"/validate"));
        projected=true;
    } catch(const std::exception &) {}
    try {
        const NativeTaskRegion empty;
        task_binding_detail::validate(computation->fragment(),computation->region()?*computation->region():empty,
            task_binding_detail::view(task,stage.table_output),[](bool ok,const char *message) {
                if(!ok)throw std::runtime_error(message);
            });
        direct=true;
    } catch(const std::exception &) {}
    if(projected!=direct)throw std::runtime_error("direct binding validation differs from TaskSpec projection");
}
inline void verify_validation_view(const ExecutionPlan &plan,
    const std::shared_ptr<const ExecutionPlanValidation> &base={}) {
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)verify_binding_projection(stage,task);
    bool owning_ok=false,view_ok=false,reuse_ok=false;
    std::vector<uint32_t> owning_order,view_order,reuse_order;
    size_t nodes=0;
    try {
        const auto expanded=expand_native_execution_regions_for_validation(plan);
        for(const auto &stage:expanded.stages)for(const auto &task:stage.tasks)verify_binding_projection(stage,task);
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
