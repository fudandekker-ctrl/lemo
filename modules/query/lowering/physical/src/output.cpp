#include "lemo/compilation/table_output.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace lemo {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(std::string("table output planning: ") + message);
}
void native_target(const NativeTaskFragment &fragment,uint32_t port,const LogicalSchema &target, bool count_matched_rows) {
    validate_native_task_fragment(fragment);
    require(port==0,"native output port must be zero");
    require(fragment.output_schema.size()==target.size()+count_matched_rows,"native output width mismatch");
    for(size_t i=0;i<target.size();++i)
        require(fragment.output_schema[i].type==scalar_storage_type(target[i].type) && target[i].id<=INT32_MAX,"native target type/field ID mismatch");
}

}
void plan_table_output(ExecutionPlan &plan, const LogicalSchema &target, bool count_matched_rows) {
    validate_output_action(plan,false); validate_schema(target);
    // Build a complete candidate before replacing the caller's immutable work.
    auto candidate = plan;
    auto stage = std::find_if(candidate.stages.begin(),candidate.stages.end(),[&](const auto &s){ return s.id == candidate.result_stage; });
    require(stage != candidate.stages.end() && stage->exchanges.empty(),
        "result is not a terminal fragment stage");
    if(stage->native_fragment) {
        // Field identity and NOT NULL belong to the writer acceptance contract.
        // Keep the compiled native payload and its real result signature intact.
        native_target(*stage->native_fragment,candidate.result_port,target,count_matched_rows);
    }
    stage->table_output = TableOutput{candidate.result_port,target};
    stage->table_output->count_matched_rows = count_matched_rows;
    for (auto &task : stage->tasks) {
        const auto output = std::find_if(task.output_ports.begin(),task.output_ports.end(),[&](const auto &p){ return p.port == candidate.result_port; });
        require(output != task.output_ports.end() && output->layout == OutputLayout::Single,
            "table output requires one complete file per task");
        const auto selected = *output; task.output_ports = {selected};
    }
    validate_output_action(candidate,true); plan = std::move(candidate);
}
} // namespace lemo
