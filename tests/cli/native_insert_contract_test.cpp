#include "cspark/master/planning.hpp"
#include "cspark/native_planning/query.hpp"
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>

using namespace cspark;
namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid native table output accepted");
}
}
int main() {
    const auto root = (std::filesystem::temp_directory_path() /
        ("cspark-native-insert-" + std::to_string(getpid()))).lexically_normal();
    try {
        NativeQuery query;query.format_version=3;query.native_query=true;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
        Schema computed{{1,"computed_value",{},true}};NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";input.schema=computed;input.rows={{integer_expression(7)},{null_expression()}};
        NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=computed;block.projections={{computed[0].name,bind_column(1,"s1",computed,computed[0].name)}};
        query.native_blocks={block};query.relational->output_schema=computed;
        const auto native=compile_native_query(query,{},2);auto writing=native;
        const auto before=*writing.stages.back().native_fragment;Schema target{{501,"stored_value",{},false}};
        plan_table_output(writing,target);
        check(writing.stages.size()==native.stages.size() && writing.stages.back().tasks.size()==native.stages.back().tasks.size(),"native table output changed Stage/Task work");
        check(writing.stages.back().native_fragment->payload==before.payload && writing.stages.back().native_fragment->output_schema==before.output_schema && !writing.stages.back().local_plan,"native target replaced computation signature");
        check(stage_output_schema(writing.stages.back(),0)==computed && table_output_schema(writing.stages.back())==target,"native computed and target Schema were conflated");
        validate_output_action(writing,true);rejects([&]{validate_output_action(writing,false);});
        const auto wire=encode_plan(writing,"native-insert");check(encode_plan(decode_plan(wire,"native-insert"),"native-insert")==wire,"native table intent saved-plan roundtrip");
        const auto task=plan_task_spec(writing,writing.stages.back(),writing.stages.back().tasks.front(),{"native-insert",writing.result_stage,0,0},root/"native-task");
        check(task.native_fragment && task.table_output && task.table_output->schema==target && task.native_fragment->output_schema==computed,"native Task lost separate output acceptance contract");
        auto wrong_target=target;wrong_target[0].type={TypeKind::Double};auto rejected=native;
        rejects([&]{plan_table_output(rejected,wrong_target);});check(rejected.stages.back().native_fragment->payload==before.payload && !rejected.stages.back().table_output,"rejected native target partially mutated plan");
        wrong_target=target;wrong_target.push_back({502,"extra",{},true});rejects([&]{auto copy=native;plan_table_output(copy,wrong_target);});
        wrong_target=target;wrong_target[0].id=uint32_t(INT32_MAX)+1;rejects([&]{auto copy=native;plan_table_output(copy,wrong_target);});
        auto invalid=writing;invalid.stages.back().native_fragment->output_schema[0].type={TypeKind::Double};rejects([&]{validate_plan(invalid);});
        invalid=writing;invalid.stages.back().tasks[0].output_ports[0].layout=OutputLayout::Hash;rejects([&]{validate_plan(invalid);});
        std::cout << "PASS native computed/target Schema separation and table output contracts\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
