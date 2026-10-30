#include "../task_plan_fixture.hpp"
#include "cspark/cli/insert_execution.hpp"
#include "../legacy_planning_api.hpp"
#include "cspark/native_planning/query.hpp"
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <unistd.h>

namespace fs = std::filesystem;
using namespace cspark;
namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid INSERT context accepted");
}
std::string read(const fs::path &path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-insert-context-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "test directory exists");
        ExecutionPlan plan;
        PlanStage stage; stage.operation = TaskOperation::LocalPlan;
        stage.local_plan=cspark::test::identity_fragment(raw_schema());
        stage.table_output=TableOutput{0,raw_schema()};
        stage.tasks = {cspark::test::source_task(0,{{{}, {}, {}, true}})};
        plan.stages = {stage};
        InsertRecoveryContext original{"q-1", Endpoint::parse("127.0.0.1:18080"), "table-uuid",
            {"orders", 7, "request-1", 1234, 1792600000000, "", root / "write files", root / "extensions"},
            "local", ""};
        for (const auto &storage : {"local", "s3"}) {
            auto expected = original; expected.storage = storage;
            if (expected.storage == "s3") expected.s3_prefix = "s3://bucket/new-write";
            const auto job = root / storage; fs::create_directory(job);
            save_insert_context(job, expected, plan);
            const auto actual = read_insert_context(job, expected.query_id, plan);
            check(actual.query_id == expected.query_id && actual.catalog.str() == expected.catalog.str() &&
                actual.table_id == expected.table_id && actual.storage == expected.storage &&
                actual.s3_prefix == expected.s3_prefix, "identity round trip differs");
            const auto &a = actual.request; const auto &e = expected.request;
            check(a.table == e.table && a.expected_revision == e.expected_revision && a.request_id == e.request_id &&
                a.snapshot_id == e.snapshot_id && a.timestamp_ms == e.timestamp_ms && a.select_sql.empty() &&
                a.output_directory == e.output_directory && a.extension_directory == e.extension_directory,
                "request round trip differs");
            rejects([&] { save_insert_context(job, expected, plan); });
            rejects([&] { read_insert_context(job, "other-query", plan); });
            auto changed = plan; changed.stages[0].table_output->schema[0].id = 99;
            rejects([&] { read_insert_context(job, expected.query_id, changed); });
        }
        {
            BoundPlan query;query.format_version=3;query.native_query=true;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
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
            const auto job=root/"native";fs::create_directory(job);save_insert_context(job,original,writing);
            const auto restored=read_insert_context(job,original.query_id,writing);check(restored.table_id==original.table_id,"native INSERT context identity changed");
            auto wrong_target=target;wrong_target[0].type={TypeKind::Double};auto rejected=native;
            rejects([&]{plan_table_output(rejected,wrong_target);});check(rejected.stages.back().native_fragment->payload==before.payload && !rejected.stages.back().table_output,"rejected native target partially mutated plan");
            wrong_target=target;wrong_target.push_back({502,"extra",{},true});rejects([&]{auto copy=native;plan_table_output(copy,wrong_target);});
            wrong_target=target;wrong_target[0].id=uint32_t(INT32_MAX)+1;rejects([&]{auto copy=native;plan_table_output(copy,wrong_target);});
            auto invalid=writing;invalid.stages.back().native_fragment->output_schema[0].type={TypeKind::Double};rejects([&]{validate_plan(invalid);});
            rejects([&]{read_insert_context(job,original.query_id,invalid);});
            invalid=writing;invalid.stages.back().tasks[0].output_ports[0].layout=OutputLayout::Hash;rejects([&]{validate_plan(invalid);});
        }
        const auto canonical = read(root / "local" / "insert.context");
        auto negative = canonical; negative.replace(negative.find(" 7 "), 3, " -1 ");
        auto overflow = canonical; overflow.replace(overflow.find(" 7 "), 3, " 9223372036854775808 ");
        auto unquoted = canonical; unquoted.replace(unquoted.find("\"orders\""), 8, "orders");
        const auto corrupt = root / "corrupt"; fs::create_directory(corrupt);
        for (const auto &text : {canonical + "garbage", canonical + '\0', canonical.substr(0, canonical.size() / 2),
                                negative, overflow, unquoted, std::string(65537, 'x')}) {
            fs::remove(corrupt / "insert.context");
            { std::ofstream out(corrupt / "insert.context", std::ios::binary); out << text; }
            rejects([&] { read_insert_context(corrupt, original.query_id, plan); });
        }
        const auto invalid = root / "invalid"; fs::create_directory(invalid);
        auto bad = original; bad.storage = "hdfs";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.s3_prefix = "s3://bucket/key";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad.storage = "s3"; bad.s3_prefix += '/';
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.request.output_directory = "relative";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.request.select_sql = "SELECT 1";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        auto query_plan = plan; query_plan.stages[0].operation = TaskOperation::LocalPlan;
        rejects([&] { save_insert_context(invalid, original, query_plan); });
        { std::ofstream out(invalid / "insert.context.tmp"); out << "interrupted"; }
        rejects([&] { save_insert_context(invalid, original, plan); });
        rejects([&] { read_insert_context(invalid, original.query_id, plan); });
        fs::remove_all(root);
        std::cout << "INSERT recovery context checks passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nretained " << root << '\n'; return 1;
    }
}
