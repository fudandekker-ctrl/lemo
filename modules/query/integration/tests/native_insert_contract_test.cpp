#include "lemo/compilation/table_output.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/cli/query_write_preparation.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/native_read_application.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/executor/executor.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/plan/statement.hpp"
#include <filesystem>
#include <algorithm>
#include <functional>
#include <iostream>
#include <tuple>
#include <unistd.h>
#include "lemo/protocol/worker_wire.hpp"

using namespace lemo;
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
        ("lemo-native-insert-" + std::to_string(getpid()))).lexically_normal();
    try {
        std::filesystem::create_directories(root);
        struct Cleanup {
            std::filesystem::path path;
            ~Cleanup() {std::error_code error;std::filesystem::remove_all(path,error);}
        } cleanup{root};
        NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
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
        {
            auto runtime=NativePlanningRuntime::create_native_safe();
            auto application=make_native_read_application(runtime);
            FixedSourceResolver resolver({}, {}, {}, {}, false, {},
                [](const std::string &) { return std::optional<std::string>{}; });
            ScopedQueryCompiler compiler({}, {}, [](const std::string &) { return std::optional<std::string>{}; },
                runtime,application,FixedQuerySources(resolver,[](const std::string &) {},false,false),
                {JoinStrategy::Auto,{},true,1024,1000,true,true,true,false,true,true,true});
            for(auto engine : {QueryPlanningEngine::Spark,QueryPlanningEngine::DuckDB}) {
                auto compiled=compiler(query,2,"writer",[] {},{}, {},false,engine,nullptr,true);
                check(bool(compiled.native_job)==(engine==QueryPlanningEngine::Spark),
                    "write compiler did not honor its selected planning engine");
                const auto original=compiled;
                rejects([&] {bind_table_write_output(compiled,TableOutput{compiled.result_port+1,target});});
                check(compiled.validation==original.validation && compiled.native_job==original.native_job,
                    "foreign table writer port changed the compilation");
                auto bad=compiled;auto wrong=target;wrong[0].type={TypeKind::Double};
                rejects([&] {bind_table_write_output(bad,TableOutput{bad.result_port,wrong});});
                check(bad.validation==original.validation && bad.native_job==original.native_job &&
                    !bad.stages.back().table_output,"rejected table action partially replaced native compilation");
                TableOutput output{compiled.result_port,target};output.destination="hdfs://warehouse/table/data/op";
                bind_table_write_output(compiled,output);
                check(compiled.stages.size()==original.stages.size() && !compiled.adaptive &&
                    !compiled.result_action_factory && !compiled.preparation && execution_plan_matches_validation(compiled,compiled.validation),
                    "table binding changed computation or retained a read-result action");
                if(compiled.native_job) {
                    check(compiled.native_job->action==NativeJobCompilation::Action::TableWrite &&
                        execution_plan_matches_validation(compiled,compiled.native_job->definition) &&
                        compiled.native_job!=original.native_job &&
                        original.native_job->action==NativeJobCompilation::Action::Result &&
                        compiled.native_job->stages.size()==original.native_job->stages.size(),
                        "table binding lost validation or mutated the original source Job");
                    for(size_t i=0;i<compiled.native_job->stages.size();++i)
                        check(compiled.native_job->stages[i].provenance==original.native_job->stages[i].provenance,
                            "table binding replaced actual RDD provenance");
                }
                const auto definition=std::move(compiled).bind_execution("spark-table-write");
                check(definition.plan->plan().stages.back().table_output->destination==output.destination,
                    "bound execution lost table output destination");
            }
            auto empty=query;
            BoundExpression no_rows{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false};
            empty.native_blocks.front().filter=std::make_shared<const BoundExpression>(no_rows);
            auto empty_write=compiler(empty,2,"writer",[] {},{}, {},false,QueryPlanningEngine::Spark,nullptr,true);
            bind_table_write_output(empty_write,TableOutput{empty_write.result_port,target});
            const auto terminal=std::find_if(empty_write.stages.begin(),empty_write.stages.end(),
                [&](const auto &stage) {return stage.id==empty_write.result_stage;});
            check(terminal!=empty_write.stages.end() && terminal->tasks.size()==1 && empty_write.native_job,
                "empty Spark write lost the real empty writer Task required by table publication");
        }
        {
            DuckDBExecutor db;
            const auto left=root/"filter-left.parquet",right=root/"filter-right.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(2,20),(3,30)) t(k,v)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,100),(2,200)) t(k,v)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            const Schema fields{{1,"k",{},false},{2,"v",{},false}};
            TableCatalog tables{{"l",TableDefinition({left},fields)},{"r",TableDefinition({right},fields)},
                {"dimension",TableDefinition({right},fields)}};
            for(const auto &name:{"l","r","dimension"}) {
                auto &table=tables.at(name);table.statistics=TableStatistics{0,std::string(name)=="dimension"?240U:128ULL*1024*1024};
                table.statistics->rows_known=false;
            }
            auto join=test::join_query_fixture(tables,"l","r");
            join.relational->relations.push_back({3,"dimension","d",TableDefinition({},fields)});
            auto &block=join.native_blocks.front();block.inputs.push_back({3,0,"d",fields});
            block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
            block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(test::query_column(join,1,"k"),test::query_column(join,3,"k"))});
            block.join_root=5;
            block.filter=comparison_expression("<=",test::query_column(join,3,"v"),integer_expression(101));
            NativePlanningOptions options;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=true;
            options.auto_broadcast_threshold_bytes=1024;
            auto compiled=compile_native_query(join,tables,3,options);
            check(bool(compiled.preparation),"DuckDB compatibility fixture did not produce its real runtime-filter preparation");
            const auto stage=std::find_if(compiled.stages.begin(),compiled.stages.end(),
                [&](const auto &value) {return value.id==compiled.result_stage;});
            auto target_schema=stage_output_schema(*stage,compiled.result_port);
            bind_table_write_output(compiled,TableOutput{compiled.result_port,target_schema});
            check(!compiled.preparation && !compiled.adaptive && compiled.stages.back().table_output,
                "static DuckDB write retained read-result preparation or lost its terminal writer");
        }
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
        check(registered_wire.rfind("LEMO_EXECUTION_PLAN 26\n", 0) == 0,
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
