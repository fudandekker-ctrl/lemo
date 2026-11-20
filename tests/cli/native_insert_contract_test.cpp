#include "cspark/master/planning.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/runtime.hpp"
#include "cspark/plan/statement.hpp"
#include <filesystem>
#include <functional>
#include <iostream>
#include <tuple>
#include <unistd.h>
#include "../../src/protocol/worker_wire.hpp"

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
        NativeQuery query;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
        Schema computed{{1,"computed_value",{},true}};NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";input.schema=computed;input.rows={{integer_expression(7)},{null_expression()}};
        NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=computed;block.projections={{computed[0].name,bind_column(1,"s1",computed,computed[0].name)}};
        query.native_blocks={block};
        NativePlanningRuntime partition_runtime;
        const auto scope_query = [&](DataType type, std::vector<Expression> values) {
            auto scope = query;
            auto &scope_block = scope.native_blocks.front();
            auto &source = scope_block.inputs.front();
            source.schema.front().type = type;
            source.rows.clear();
            for (const auto &value : values) source.rows.push_back({value});
            scope_block.output_schema = source.schema;
            scope_block.projections = {{"computed_value", bind_column(1,"s1",source.schema,"computed_value")}};
            return scope;
        };
        const auto text_value = [](const std::string &text, DataType type) {
            return cast_expression(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text,0,{}}),type);
        };
        const auto integer_keys = bind_identity_partition_values(query,{TypeKind::Integer},partition_runtime);
        check(integer_keys == std::vector<std::optional<std::string>>{std::string("\7\0\0\0",4),std::nullopt},
            "typed integer/NULL partition encoding");
        const DataType decimal_type{TypeKind::Decimal,38,2};
        check(bind_identity_partition_values(scope_query(decimal_type,{text_value("-1.23",decimal_type)}),
            decimal_type,partition_runtime).front() == std::string("\x85",1), "decimal single-value encoding");
        const DataType uuid_type{TypeKind::Uuid};
        check(bind_identity_partition_values(scope_query(uuid_type,{text_value("80000000-0000-0000-8000-000000000000",uuid_type)}),
            uuid_type,partition_runtime).front() == std::string("\x80\0\0\0\0\0\0\0\x80\0\0\0\0\0\0\0",16),
            "UUID network byte order");
        for (const auto &sample : std::vector<std::tuple<TypeKind,std::string,std::string>>{
            {TypeKind::Date,"1969-12-31",std::string(4,'\xff')},
            {TypeKind::Time,"00:00:00.000001",std::string("\1\0\0\0\0\0\0\0",8)},
            {TypeKind::Timestamp,"1969-12-31 23:59:59.999999",std::string(8,'\xff')},
            {TypeKind::TimestampTz,"1970-01-01 02:00:00.000001+02",std::string("\1\0\0\0\0\0\0\0",8)},
            {TypeKind::Blob,"\\x00\\xFF",std::string("\0\xff",2)},
            {TypeKind::Varchar,"",std::string{}}}) {
            const DataType type{std::get<0>(sample)};
            const auto values = bind_identity_partition_values(scope_query(type,
                {text_value(std::get<1>(sample),type),null_expression(type)}),type,partition_runtime);
            check(values.front() == std::get<2>(sample) && !values.back(),
                "logical temporal/binary/text partition encoding or NULL presence");
        }
        for (const auto kind : {TypeKind::Float, TypeKind::Double}) {
            const DataType type{kind};
            const auto floating = [&](const std::string &value) {
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::DoubleLiteral,type,false,0,0,{},value,0,{}});
            };
            const auto values = bind_identity_partition_values(scope_query(type,{floating("-0"),floating("0"),floating("NaN")}),type,partition_runtime);
            check(values[0] != values[1] && values[2] && values[2]->size() == (kind == TypeKind::Float ? 4 : 8),
                "float signed zero identity and canonical NaN");
        }
        const DataType time_type{TypeKind::Time};
        rejects([&] {bind_identity_partition_values(scope_query(time_type,{text_value("24:00:00",time_type)}),time_type,partition_runtime);});
        rejects([&] {bind_identity_partition_values(scope_query(decimal_type,{text_value("1.23",decimal_type)}),DataType{},partition_runtime);});
        auto invalid_scope = query;
        invalid_scope.native_blocks.front().filter = integer_expression(1);
        rejects([&] {overwrite_scope_literals(invalid_scope);});
        const auto native=compile_native_query(query,{},2);auto writing=native;
        const auto before=*writing.stages.back().native_fragment;Schema target{{501,"stored_value",{},false}};
        plan_table_output(writing,target);
        check(writing.stages.size()==native.stages.size() && writing.stages.back().tasks.size()==native.stages.back().tasks.size(),"native table output changed Stage/Task work");
        check(writing.stages.back().native_fragment->payload==before.payload && writing.stages.back().native_fragment->output_schema==before.output_schema,"native target replaced computation signature");
        check(stage_output_schema(writing.stages.back(),0)==computed && table_output_schema(writing.stages.back())==target,"native computed and target Schema were conflated");
        validate_output_action(writing,true);rejects([&]{validate_output_action(writing,false);});
        const auto wire=encode_plan(writing,"native-insert");check(encode_plan(decode_plan(wire,"native-insert"),"native-insert")==wire,"native table intent saved-plan roundtrip");
        const auto task=plan_task_spec(writing,writing.stages.back(),writing.stages.back().tasks.front(),{"native-insert",writing.result_stage,0,0},root/"native-task");
        check(task.native_fragment && task.table_output && task.table_output->schema==target && task.native_fragment->output_schema==computed,"native Task lost separate output acceptance contract");
        auto direct=writing;
        direct.stages.back().table_output->destination="hdfs://warehouse/tables/orders/data/op-1";
        auto direct_wire=encode_plan(direct,"direct-insert");
        check(encode_plan(decode_plan(direct_wire,"direct-insert"),"direct-insert")==direct_wire,"direct table plan roundtrip");
        auto direct_task=plan_task_spec(direct,direct.stages.back(),direct.stages.back().tasks.front(),
            {"direct-insert",direct.result_stage,0,2},root/"direct-task");
        check(required_task_protocol(direct_task)==76 && !task_protocol_compatible(direct_task,75),"old Worker accepted direct write");
        check(decode_task_spec(encode_task_spec(direct_task)).table_output->destination==direct_task.table_output->destination,"Task76 lost destination");
        check(protobuf::from_wire(protobuf::to_wire(direct_task)).table_output->destination==direct_task.table_output->destination,"protobuf lost destination");
        auto registered = direct;
        registered.stages.back().table_output->upload_registry = "127.0.0.1:7001";
        const auto registered_wire = encode_plan(registered, "registered-insert");
        check(registered_wire.rfind("CSPARK_EXECUTION_PLAN 25\n", 0) == 0,
              "single-file registered output lost saved-plan version");
        auto restored = decode_plan(registered_wire, "registered-insert");
        const auto &restored_stage = restored.stages.back();
        const auto restored_task = plan_task_spec(restored, restored_stage, restored_stage.tasks.front(),
            {"registered-insert", restored.result_stage, 0, 0}, root / "registered-task");
        check(encode_plan(restored, "registered-insert") == registered_wire &&
              required_task_protocol(restored_task) == 81 &&
              restored_task.table_output->upload_registry == "127.0.0.1:7001",
              "single-file upload registry lost in saved-plan roundtrip");
        ResultManifest candidate{direct_task.identity,{{0,root/"direct-task/file.parquet",2,128,0,
            table_candidate_uri(*direct_task.table_output,direct_task.identity),std::string(64,'a')}},true};
        validate_result_layout(direct_task,candidate);
        check(decode_result_manifest(encode_result_manifest(candidate)).outputs[0].uri==candidate.outputs[0].uri,"candidate URI roundtrip");
        auto stale=candidate;stale.outputs[0].uri+="-foreign";rejects([&]{validate_result_layout(direct_task,stale);});
        stale=candidate;stale.outputs[0].sha256.clear();rejects([&]{validate_result_layout(direct_task,stale);});
        stale=candidate;stale.identity.attempt_id=1;rejects([&]{validate_result_layout(direct_task,stale);});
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
