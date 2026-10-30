#include "cspark/master/planning.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(std::string("table output planning: ") + message);
}
void native_target(const NativeTaskFragment &fragment,uint32_t port,const Schema &target) {
    validate_native_task_fragment(fragment);
    require(port==0,"native output port must be zero");
    require(fragment.output_schema.size()==target.size(),"native output width mismatch");
    for(size_t i=0;i<target.size();++i)
        require(fragment.output_schema[i].type==target[i].type && target[i].id<=INT32_MAX,"native target type/field ID mismatch");
}
void project_target(LocalPlan &plan, uint32_t port, const Schema &target) {
    auto output = std::find_if(plan.outputs.begin(),plan.outputs.end(),[&](const auto &o){ return o.id == port; });
    require(output != plan.outputs.end(), "missing result port");
    const auto source = std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &n){ return n.id == output->node; });
    require(source != plan.nodes.end() && source->schema.size() == target.size(), "output width mismatch");
    LocalPlanNode project; project.kind = LocalNodeKind::Project; project.children = {source->id}; project.schema = target;
    for (const auto &node : plan.nodes) {
        require(node.id < std::numeric_limits<uint32_t>::max(), "node ID overflow");
        project.id = std::max(project.id,node.id + 1);
    }
    for (size_t i = 0; i < target.size(); ++i) {
        const auto &field = source->schema[i];
        require(field.type == target[i].type && target[i].id <= INT32_MAX, "target type/field ID mismatch");
        project.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));
        // Narrowing nullable to NOT NULL is an output acceptance constraint,
        // not permission for the local optimizer to assume input is non-NULL.
        project.schema[i].nullable = field.nullable || target[i].nullable;
    }
    for (const auto &declared : plan.outputs)
        require(declared.id == port || !declared.required, "other required outputs need an explicit sink contract");
    output->required = true;
    output->node = project.id; plan.nodes.push_back(std::move(project));
    validate_local_plan(plan);
}
}
void plan_table_output(ExecutionPlan &plan, const Schema &target) {
    validate_output_action(plan,false); validate_schema(target);
    require(plan.result_sql == "SELECT * FROM input", "table output requires a typed result");
    // Build a complete candidate before replacing the caller's immutable work.
    auto candidate = plan;
    auto stage = std::find_if(candidate.stages.begin(),candidate.stages.end(),[&](const auto &s){ return s.id == candidate.result_stage; });
    require(stage != candidate.stages.end() && stage->operation == TaskOperation::LocalPlan && stage->exchanges.empty(),
        "result is not a terminal fragment stage");
    if(stage->native_fragment) {
        require(!stage->local_plan,"mixed native/local output");
        // Field identity and NOT NULL belong to the writer acceptance contract.
        // Keep the compiled native payload and its real result signature intact.
        native_target(*stage->native_fragment,candidate.result_port,target);
    } else {
        require(stage->local_plan.has_value(),"missing terminal computation");
        project_target(*stage->local_plan,candidate.result_port,target);
    }
    stage->table_output = TableOutput{candidate.result_port,target};
    for (auto &task : stage->tasks) {
        if (task.local_plan) project_target(*task.local_plan,candidate.result_port,target);
        const auto output = std::find_if(task.output_ports.begin(),task.output_ports.end(),[&](const auto &p){ return p.port == candidate.result_port; });
        require(output != task.output_ports.end() && output->layout == OutputLayout::Single,
            "table output requires one complete file per task");
        const auto selected = *output; task.output_ports = {selected};
    }
    validate_output_action(candidate,true); plan = std::move(candidate);
}
} // namespace cspark
