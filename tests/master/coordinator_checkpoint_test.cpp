#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/executor/executor.hpp"
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <functional>
#include <iostream>
#include <csignal>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;
namespace fs = std::filesystem;
using namespace cspark;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid recovery accepted");
}
}
int main(int argc, char **argv) {
    if (argc != 2) return 2;
    const auto recover_cli = [&](const fs::path &directory, const std::string &query) {
        std::vector<std::string> args{argv[1], "recover-publication", directory.string(), query};
        std::vector<char *> arguments;
        for (auto &arg : args) arguments.push_back(arg.data());
        arguments.push_back(nullptr); pid_t process = -1;
        check(posix_spawn(&process, args[0].c_str(), nullptr, nullptr, arguments.data(), environ) == 0, "CLI spawn failed");
        int status = 0; check(waitpid(process, &status, 0) == process && WIFEXITED(status), "CLI did not exit normally");
        return WEXITSTATUS(status);
    };
    const auto root = fs::temp_directory_path() / ("cspark-checkpoint-" + std::to_string(getpid()));
    pid_t child = -1;
    try {
        check(fs::create_directory(root), "test directory exists");
        rejects([&] { QueryDirectoryLease missing(root, "q", false); });
        ExecutionPlan plan;
        PlanStage stage; stage.operation = TaskOperation::ScanProject; stage.legacy.input_schema = cspark::raw_schema(); stage.legacy.output_schema = raw_schema();
        stage.legacy.local_sql = "SELECT * FROM input";
        stage.tasks = {{7, {{{}, {}, "s3://bucket/data.parquet", false}}, {0, 0}}};
        plan.stages = {stage};
        RemoteTask request; request.spec.identity = {"q", 0, 7, 2};
        request.spec.operation = stage.operation; request.spec.legacy.local_sql = stage.legacy.local_sql;
        request.spec.legacy.input_schema = stage.legacy.input_schema; request.spec.legacy.output_schema = stage.legacy.output_schema;
        request.spec.output_directory = "/network/output";
        request.spec.inputs = {{{}, 0, "s3://bucket/data.parquet", false}};
        request.files = {{}};
        const auto mirror = root / "mirror" / remote_task_key(request.spec.identity) / "part-0.parquet";
        fs::create_directories(mirror.parent_path());
        {
            DuckDBExecutor executor((root / "spill").string());
            executor.query("COPY (SELECT i AS user_id, i AS amount FROM range(10) t(i)) TO " +
                           sql_string(mirror.string()) + " (FORMAT PARQUET)");
        }
        const auto mirror_hash = fingerprint_local_file(mirror);
        {
            QueryDirectoryLease owner(root, "q", true);
            save_plan(root / "execution.plan", plan, "q");
            auto reservation_proof = reserve_attempt(root / "tasks", request.spec.identity, {"127.0.0.1", 1234}, "worker-v1");
            auto wrong_request=request;++wrong_request.spec.identity.attempt_id;
            rejects([&] { reservation_proof->save_request(wrong_request); });
            auto saved_request = reservation_proof->save_request(request);
            rejects([&] { reservation_proof->save_request(request); });
            ResultManifest selected{request.spec.identity, request.spec.operation,
                {{0, fs::path("/objects") / (remote_task_key(request.spec.identity) + "-part-0"), 10, mirror_hash.bytes}}};
            auto wrong = selected; wrong.outputs[0].path = "/objects/foreign";
            rejects([&] { save_attempt_selection(root / "tasks", wrong); });
            rejects([&] { save_attempt_selection(root / "tasks", selected, std::string(64, 'a')); });
            rejects([&] { saved_request->select(wrong, {}, {mirror_hash.sha256}); });
            auto wrong_attempt=selected; ++wrong_attempt.identity.attempt_id;
            rejects([&] { saved_request->select(wrong_attempt, {}, {mirror_hash.sha256}); });
            rejects([&] { saved_request->select(selected, {}, {}); });
            // Caller mutation cannot alter the independently decoded persisted request.
            auto original_identity=request.spec.identity;request.spec.identity.query_id="caller-mutated";
            saved_request->select(selected, {}, {mirror_hash.sha256});
            request.spec.identity=original_identity;
            rejects([&] { saved_request->select(selected, {}, {mirror_hash.sha256}); });
            rejects([&] { save_attempt_selection(root / "tasks", selected, {}, {mirror_hash.sha256}); });
            auto reserved = request.spec.identity; reserved.attempt_id = 5;
            reserve_attempt(root / "tasks", reserved, {"127.0.0.1", 1234}, "worker-v1");
            rejects([&] { QueryDirectoryLease duplicate(root, "q", true); });
            rejects([&] { load_coordinator_checkpoint(root, "q"); });
        }
        {
            auto restored = load_coordinator_checkpoint(root, "q");
            check(restored.attempts.size() == 2 && restored.next_attempt.at({0, 7}) == 6,
                  "reservation-only attempt not included in high-water mark");
            check(describe_plan(restored.plan) == describe_plan(plan), "saved plan changed");
            check(restored.attempts[0].selected && !restored.attempts[0].invalidated &&
                  restored.attempts[0].selected->outputs[0].rows == 10 && !restored.attempts[1].selected,
                  "selected result not distinguished from reservation");
            const auto intact = check_local_selection(root, restored, request.spec.identity);
            check(intact.result && intact.result->outputs[0].path == mirror, "valid mirror not reusable");
            std::fstream data(mirror, std::ios::binary | std::ios::in | std::ios::out);
            const char original = static_cast<char>(data.get()); data.seekp(0); data.put(original ^ 1); data.flush();
            check(!check_local_selection(root, restored, request.spec.identity).result, "same-size corruption accepted");
            data.seekp(0); data.put(original); data.close();
            fs::rename(mirror, root / "saved-mirror");
            check(!check_local_selection(root, restored, request.spec.identity).result, "missing mirror accepted");
            fs::create_symlink(root / "saved-mirror", mirror);
            check(!check_local_selection(root, restored, request.spec.identity).result, "symlink mirror accepted");
            fs::remove(mirror); fs::rename(root / "saved-mirror", mirror);
            check(check_local_selection(root, restored, request.spec.identity).result.has_value(), "restored mirror rejected");
            auto unselected = request.spec.identity; unselected.attempt_id = 5;
            check(!check_local_selection(root, restored, unselected).result, "unselected attempt reused");
            rejects([&] { load_coordinator_checkpoint(root, "q"); });
        }
        rejects([&] { load_coordinator_checkpoint(root, "wrong-query"); });
        // The kernel releases ownership after an actual abrupt process death.
        int ready[2]; check(::pipe(ready) == 0, "pipe failed");
        child = ::fork(); check(child >= 0, "fork failed");
        if (child == 0) {
            ::close(ready[0]);
            try {
                auto held = load_coordinator_checkpoint(root, "q");
                const char ok = '1'; if (::write(ready[1], &ok, 1) != 1) _exit(3);
                for (;;) ::pause();
            } catch (...) { _exit(2); }
        }
        ::close(ready[1]); char ok = 0;
        check(::read(ready[0], &ok, 1) == 1 && ok == '1', "child did not acquire recovery lease");
        ::close(ready[0]);
        rejects([&] { load_coordinator_checkpoint(root, "q"); });
        check(::kill(child, SIGKILL) == 0, "kill failed"); int status = 0;
        check(::waitpid(child, &status, 0) == child && WIFSIGNALED(status), "child not reaped"); child = -1;
        { auto restored = load_coordinator_checkpoint(root, "q"); check(restored.next_attempt.at({0, 7}) == 6, "crash lost reservations"); }
        invalidate_attempt_selection(root / "tasks", request.spec.identity);
        {
            auto restored = load_coordinator_checkpoint(root, "q");
            check(restored.attempts[0].selected && restored.attempts[0].invalidated, "invalidated attempt revived");
            check(!check_local_selection(root, restored, request.spec.identity).result, "invalidated intact mirror reused");
        }
        const auto selected_path = root / "tasks" / (task_name(request.spec.identity) + ".selected");
        fs::rename(selected_path, root / "saved-selection");
        rejects([&] { load_coordinator_checkpoint(root, "q"); });
        fs::rename(root / "saved-selection", selected_path);
        // Reconstruct exact historical producer versions, even after invalidation.
        const auto lineage_root = root / "lineage"; fs::create_directory(lineage_root);
        auto lineage_plan = plan;
        auto consumer_stage = stage; consumer_stage.id = 1;
        consumer_stage.tasks = {{9, {{{}, ProducerPartition{0, 7, 0}, {}, false}}, {0, 0}}};
        lineage_plan.stages.push_back(consumer_stage); lineage_plan.result_stage = 1;
        auto source_request = request; source_request.spec.identity.query_id = "lineage";
        auto consumer_request = source_request; consumer_request.spec.identity = {"lineage", 1, 9, 0};
        const auto source_key = remote_task_key(source_request.spec.identity) + "-part-0";
        consumer_request.spec.inputs = {{"/network/input-0.parquet", 100}};
        consumer_request.files = {{{"127.0.0.1", 1234}, source_key, 100, {"127.0.0.1", 4321}, "mirror-" + source_key}};
        consumer_request.files[0].origin=InputOrigin::ExchangeOutput;
        consumer_request.input_sha256={{0,std::string(64,'a')}};
        {
            QueryDirectoryLease owner(lineage_root, "lineage", true);
            save_plan(lineage_root / "execution.plan", lineage_plan, "lineage");
            for (const auto &item : {source_request, consumer_request}) {
                reserve_attempt(lineage_root / "tasks", item.spec.identity, {"127.0.0.1", 1234}, "worker-v1");
                save_attempt_request(lineage_root / "tasks", item);
            }
            save_attempt_selection(lineage_root / "tasks", {source_request.spec.identity, source_request.spec.operation,
                {{0, fs::path("/objects") / source_key, 10, 100}}}, {}, {std::string(64, 'a')});
        }
        {
            auto restored = load_coordinator_checkpoint(lineage_root, "lineage");
            const auto &inputs = restored.input_attempts.at(remote_task_key(consumer_request.spec.identity));
            check(inputs.size() == 1 && inputs[0] && *inputs[0] == source_request.spec.identity,
                  "producer attempt binding lost");
        }
        invalidate_attempt_selection(lineage_root / "tasks", source_request.spec.identity);
        { auto restored = load_coordinator_checkpoint(lineage_root, "lineage");
          check(restored.input_attempts.at(remote_task_key(consumer_request.spec.identity))[0]->attempt_id == 2,
                "invalidation rewrote historical consumer lineage"); }
        const auto consumer_path = lineage_root / "tasks" / (task_name(consumer_request.spec.identity) + ".remote");
        const auto corrupt_input = [&](RemoteTask altered) {
            fs::remove(consumer_path); save_attempt_request(lineage_root / "tasks", altered);
            rejects([&] { load_coordinator_checkpoint(lineage_root, "lineage"); });
            fs::remove(consumer_path); save_attempt_request(lineage_root / "tasks", consumer_request);
        };
        auto wrong_digest=consumer_request;wrong_digest.input_sha256[0]=std::string(64,'b');corrupt_input(wrong_digest);
        auto wrong_source = consumer_request; wrong_source.files[0].key = "foreign-producer"; corrupt_input(wrong_source);
        wrong_source = consumer_request; wrong_source.files[0].owner.port = 9999; corrupt_input(wrong_source);
        wrong_source = consumer_request; wrong_source.files[0].bytes = 101; wrong_source.spec.inputs[0].bytes = 101; corrupt_input(wrong_source);
        wrong_source = consumer_request; wrong_source.files[0].fallback_key = "foreign-mirror"; corrupt_input(wrong_source);
        for (auto state : {QueryFence::Cancelled, QueryFence::Failed, QueryFence::Publishing}) {
            const auto fenced_root = root / ("fenced-" + std::to_string(static_cast<int>(state)));
            fs::create_directory(fenced_root);
            {
                QueryDirectoryLease owner(fenced_root, "fenced", true);
                save_plan(fenced_root / "execution.plan", plan, "fenced");
                write_query_fence(fenced_root, "fenced", state);
                write_query_fence(fenced_root, "fenced", state);
                rejects([&] { write_query_fence(fenced_root, "fenced", state == QueryFence::Failed ? QueryFence::Cancelled : QueryFence::Failed); });
                rejects([&] { read_query_fence(fenced_root, "wrong-query"); });
            }
            auto fenced = load_coordinator_checkpoint(fenced_root, "fenced");
            check(fenced.fence == state, "terminal intent lost on recovery");
            check(!check_local_selection(fenced_root, fenced, request.spec.identity).result &&
                  !fetch_remote_selection(fenced_root, fenced, request.spec.identity).result,
                  "fenced query continued task recovery");
        }
        const auto incomplete = root / "incomplete-terminal"; fs::create_directory(incomplete);
        { std::ofstream out(incomplete / "terminal.intent.tmp"); out << "interrupted"; }
        rejects([&] { read_query_fence(incomplete, "q"); });
        size_t publication_index = 0;
        for (const std::string artifact : {"result.parquet", "table-output/selected.txt", "table-output/selected-remote.txt"}) {
            const auto published_root = root / ("publication-" + std::to_string(publication_index++));
            fs::create_directory(published_root);
            {
                QueryDirectoryLease owner(published_root, "publication", true);
                save_plan(published_root / "execution.plan", plan, "publication");
                rejects([&] { save_query_publication(published_root, "publication", artifact, mirror); });
                write_query_fence(published_root, "publication", QueryFence::Publishing);
                rejects([&] { save_query_publication(published_root, "publication", "../foreign", mirror); });
                save_query_publication(published_root, "publication", artifact, mirror);
                rejects([&] { save_query_publication(published_root, "publication", artifact, mirror); });
            }
            auto checkpoint = load_coordinator_checkpoint(published_root, "publication");
            check(!check_query_publication(published_root, checkpoint).artifact, "receipt alone proves publication");
            const auto destination = published_root / artifact;
            fs::create_directories(destination.parent_path());
            const auto staged = published_root / (artifact == "result.parquet" ? "result.tmp.parquet" :
                (artifact == "table-output/selected.txt" ? "table-selected.tmp" : "remote-table-selected.tmp"));
            check(!resume_query_publication(published_root, checkpoint).artifact, "missing staging file accepted");
            { std::ofstream damaged(staged); damaged << "incorrect prepared bytes"; }
            check(!resume_query_publication(published_root, checkpoint).artifact && !fs::exists(destination), "wrong staging published");
            fs::remove(staged); publish_local_file(mirror, staged);
            check(recover_cli(published_root, "publication") != 0, "CLI acquired live recovery lease");
            checkpoint.lease.reset();
            check(recover_cli(published_root, "wrong-query") != 0, "CLI accepted wrong identity");
            check(recover_cli(published_root, "publication") == 0 && recover_cli(published_root, "publication") == 0,
                  "CLI publication recovery or idempotent reconciliation failed");
            checkpoint = load_coordinator_checkpoint(published_root, "publication");
            check(fs::exists(staged), "recovery removed original staged evidence");
            auto confirmed = check_query_publication(published_root, checkpoint);
            check(confirmed.artifact && confirmed.artifact->path == destination &&
                  confirmed.artifact->table_handoff == (artifact != "result.parquet"), "publication outcome/kind lost");
            fs::permissions(destination, fs::perms::owner_write, fs::perm_options::add);
            std::fstream changed(destination, std::ios::binary | std::ios::in | std::ios::out);
            const char original = static_cast<char>(changed.get()); changed.seekp(0); changed.put(original ^ 1); changed.close();
            check(!check_query_publication(published_root, checkpoint).artifact, "same-size changed publication accepted");
            check(!resume_query_publication(published_root, checkpoint).artifact, "recovery overwrote corrupt destination");
            fs::remove(destination); fs::create_symlink(mirror, destination);
            check(!check_query_publication(published_root, checkpoint).artifact, "symlink publication accepted");
            check(!resume_query_publication(published_root, checkpoint).artifact && fs::is_symlink(destination), "recovery replaced symlink");
            fs::remove(destination); publish_local_file(mirror, destination);
            auto &query = checkpoint.query_id; query = "wrong-query";
            check(!check_query_publication(published_root, checkpoint).artifact, "foreign query receipt accepted");
            query = "publication";
            const auto receipt = published_root / "publication.receipt";
            fs::permissions(receipt, fs::perms::owner_write, fs::perm_options::add);
            { std::ofstream corrupt(receipt, std::ios::app); corrupt << "trailing"; }
            check(!check_query_publication(published_root, checkpoint).artifact, "malformed receipt accepted");
        }
        {
            const auto directory=root/"partitioned-publication";fs::create_directories(directory/"result-data");
            const auto payload=directory/"result-data/0.parquet";publish_local_file(mirror,payload);
            const auto hash=fingerprint_local_file(payload);
            const auto staged=directory/"result-files.tmp";
            {std::ofstream out(staged);out<<"CSPARK_RESULT_FILES 1\n\"partitioned\" 1\n\"result-data/0.parquet\" "
                <<hash.bytes<<' '<<std::quoted(hash.sha256)<<'\n';}
            auto owner=std::make_unique<QueryDirectoryLease>(directory,"partitioned",true);
            const auto result_plan=scan_plan({mirror});
            save_execution_context(directory,"partitioned",result_plan,NetworkOptions{},
                QueryExecutionMode::PartitionedQuery,{"127.0.0.1",5432});
            write_query_fence(directory,"partitioned",QueryFence::Publishing);
            save_query_publication(directory,"partitioned","result-files.txt",staged);
            CoordinatorCheckpoint checkpoint;checkpoint.query_id="partitioned";checkpoint.fence=QueryFence::Publishing;
            checkpoint.context=read_execution_context(directory,"partitioned",result_plan);
            checkpoint.lease=std::move(owner);
            check(!check_query_publication(directory,checkpoint).artifact,"unpublished partition marker accepted");
            check(bool(resume_query_publication(directory,checkpoint).artifact),"partitioned publication did not resume");
            const auto confirmed=check_query_publication(directory,checkpoint);
            check(confirmed.artifact && !confirmed.artifact->table_handoff && read_partitioned_result(directory,"partitioned").size()==1,
                "partitioned publication misclassified");
            rejects([&]{read_partitioned_result(directory,"foreign");});
            fs::remove(payload);
            check(!check_query_publication(directory,checkpoint).artifact,"missing partition accepted");
            publish_local_file(mirror,payload);
            fs::permissions(payload,fs::perms::owner_write,fs::perm_options::add);
            {std::fstream changed(payload,std::ios::in|std::ios::out|std::ios::binary);const auto first=static_cast<char>(changed.get());changed.seekp(0);changed.put(first^1);}
            check(!check_query_publication(directory,checkpoint).artifact,"changed partition accepted");
        }
        const auto context_root = root / "context"; fs::create_directory(context_root);
        const auto context_source = context_root / "input.parquet"; fs::copy_file(mirror, context_source);
        const auto context_plan = scan_plan({context_source, context_source});
        NetworkOptions original_options; original_options.max_attempts = 7; original_options.rpc_timeout_ms = 321;
        original_options.task_timeout_ms = 54321; original_options.admission_timeout_ms = 12345;
        rejects([&] { save_execution_context(context_root, "context", context_plan, original_options,
                    QueryExecutionMode::LocalTable, {"127.0.0.1", 5432}); });
        save_execution_context(context_root, "context", context_plan, original_options,
                    QueryExecutionMode::Query, {"127.0.0.1", 5432});
        auto saved_context = read_execution_context(context_root, "context", context_plan);
        check(saved_context.mode == QueryExecutionMode::Query && saved_context.options.max_attempts == 7 &&
              saved_context.options.rpc_timeout_ms == 321 && saved_context.options.task_timeout_ms == 54321 &&
              saved_context.options.admission_timeout_ms == 12345 && saved_context.depot.port == 5432 &&
              saved_context.local_inputs.size() == 1, "execution settings/source dedup lost");
        check(saved_context.options.aqe_enabled, "legacy context must default AQE on");
        const auto off_root = root / "context-off"; fs::create_directory(off_root);
        auto off_options = original_options; off_options.aqe_enabled = false;
        save_execution_context(off_root, "context-off", context_plan, off_options,
                    QueryExecutionMode::Query, {"127.0.0.1",5432});
        check(!read_execution_context(off_root,"context-off",context_plan).options.aqe_enabled,
              "saved AQE off policy lost");
        const auto off_file=off_root/"execution.context";
        std::ifstream off_input(off_file); const std::string off_text((std::istreambuf_iterator<char>(off_input)),{});
        check(off_text.find("CSPARK_EXECUTION_CONTEXT 2\n")==0 && off_text.find("\naqe 0\n")!=std::string::npos,
              "off policy format mismatch");
        fs::permissions(off_file,fs::perms::owner_write,fs::perm_options::add);
        for (const auto &field : {std::string("aqe 2"),std::string("wrong 0"),std::string("aqe")}) {
            auto bad=off_text; bad.replace(bad.find("aqe 0"),5,field);
            {std::ofstream out(off_file);out<<bad;}
            rejects([&]{read_execution_context(off_root,"context-off",context_plan);});
        }
        {std::ofstream out(off_file);out<<off_text<<"trailing";}
        rejects([&]{read_execution_context(off_root,"context-off",context_plan);});
        verify_execution_inputs(saved_context);
        rejects([&] { read_execution_context(context_root, "wrong-query", context_plan); });
        rejects([&] { read_execution_context(context_root, "context", scan_plan({mirror})); });
        rejects([&] { save_execution_context(context_root, "context", context_plan, original_options,
                    QueryExecutionMode::Query, {"127.0.0.1", 5432}); });
        std::fstream source(context_source, std::ios::binary | std::ios::in | std::ios::out);
        const char first = static_cast<char>(source.get()); source.seekp(0); source.put(first ^ 1); source.flush();
        rejects([&] { verify_execution_inputs(saved_context); });
        source.seekp(0); source.put(first); source.close(); verify_execution_inputs(saved_context);
        fs::remove(context_source); rejects([&] { verify_execution_inputs(saved_context); });
        const auto context_file = context_root / "execution.context";
        fs::permissions(context_file, fs::perms::owner_write, fs::perm_options::add);
        { std::ofstream corrupt(context_file, std::ios::app); corrupt << "trailing"; }
        rejects([&] { read_execution_context(context_root, "context", context_plan); });
        auto unrelated = request.spec.identity; unrelated.stage_id = 99;
        reserve_attempt(root / "tasks", unrelated, {"127.0.0.1", 1234}, "worker-v1");
        rejects([&] { load_coordinator_checkpoint(root, "q"); });
        fs::remove(root / "tasks" / (task_name(unrelated) + ".reservation"));
        const auto payload = root / "tasks" / (task_name(request.spec.identity) + ".remote");
        fs::remove(payload); request.spec.legacy.local_sql = "SELECT user_id, 0 AS amount FROM input";
        save_attempt_request(root / "tasks", request);
        rejects([&] { load_coordinator_checkpoint(root, "q"); });
        fs::remove(root / "coordinator.lock");
        fs::create_symlink(root / "execution.plan", root / "coordinator.lock");
        rejects([&] { QueryDirectoryLease symlink(root, "q", false); });
        {
            const auto owned_root=root/"owned-typed";
            Schema owned_schema{{1,"v",{},false}};
            auto mutable_column=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Column,{},false,0,1,{},"v",0,{}});
            LocalPlan local;local.inputs={{0,owned_schema}};
            LocalPlanNode input;input.schema=owned_schema;
            LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema=owned_schema;project.expressions={mutable_column};
            local.nodes={input,project};local.outputs={{0,1,true}};
            RemoteTask owned;owned.spec.identity={"owned",0,0,0};owned.spec.operation=TaskOperation::LocalPlan;
            owned.spec.inputs={{{},0,"s3://bucket/data.parquet",false}};owned.spec.output_directory="/network/output";
            owned.spec.local_plan=local;owned.spec.input_ports={{0,{0}}};owned.spec.output_ports={{0,OutputLayout::Single,1,0,0}};owned.files={{}};
            auto reserved=reserve_attempt(owned_root,owned.spec.identity,{"127.0.0.1",1234},"worker-v1");
            auto saved=reserved->save_request(owned);
            mutable_column->column_id=999;
            rejects([&] { encode_remote_task(owned); });
            ResultManifest result{owned.spec.identity,owned.spec.operation,{{0,fs::path("/objects")/(remote_task_key(owned.spec.identity)+output_suffix(owned.spec.operation,0,0)),0,0}}};
            saved->select(result,{}, {std::string(64,'a')});
            const auto replay=load_attempt_checkpoints(owned_root,"owned");
            check(replay.size()==1 && replay[0].selected && replay[0].request->spec.local_plan->nodes[1].expressions[0]->column_id==1,
                  "caller expression mutation changed the durable request definition");
            invalidate_attempt_selection(owned_root,owned.spec.identity);
            fs::remove(owned_root/(task_name(owned.spec.identity)+".selected"));
            rejects([&] { saved->select(result,{}, {std::string(64,'a')}); });
        }
        {
            const auto owned_root=root/"owned-window";
            Schema fields{{1,"v",{},false}};
            auto value=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Column,{},false,0,1,{},"v",0,{}});
            auto offset=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Integer,{},false,0,0,{},{},1,{}});
            auto index=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},1,{}});
            auto buckets=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},4,{}});
            const auto floating=cast_expression(value,{TypeKind::Double});
            LocalPlan local;local.version=61;local.inputs={{0,fields}};LocalPlanNode input;input.schema=fields;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=fields;
            window.sort_keys={{value,false,false}};
            window.range_frame=LocalRangeFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,offset,integer_expression(2)};
            window.aggregates={{LocalAggregateKind::Count,{},false,{scalar_expression("__cspark_regr_pair",{floating,floating}),floating,floating}}};
            window.window_offsets={{false,value,index,integer_expression(0)}};
            window.window_values={{LocalValueWindowKind::Ntile,buckets,{}},{LocalValueWindowKind::Nth,value,index}};
            window.schema.push_back({2,"n",{},false});window.schema.push_back({3,"lag",{},true});
            window.schema.push_back({4,"tile",{TypeKind::Integer},true});window.schema.push_back({5,"nth",{},true});
            local.nodes={input,window};local.outputs={{0,1,true}};
            RemoteTask request;request.spec.identity={"owned-window",0,0,0};request.spec.operation=TaskOperation::LocalPlan;
            request.spec.inputs={{{},0,"s3://bucket/data.parquet",false}};request.spec.output_directory="/network/output";
            request.spec.local_plan=local;request.spec.input_ports={{0,{0}}};request.spec.output_ports={{0,OutputLayout::Single,1,0,0}};request.files={{}};
            const auto expected=encode_remote_task(request);
            auto reservation=reserve_attempt(owned_root,request.spec.identity,{"127.0.0.1",1234},"worker-v1");
            auto saved=reservation->save_request(request);
            value->column_id=999;offset->integer=91;index->integer=71;buckets->integer=61;
            rejects([&]{encode_remote_task(request);});
            ResultManifest result{request.spec.identity,request.spec.operation,{{0,fs::path("/objects")/(remote_task_key(request.spec.identity)+output_suffix(request.spec.operation,0,0)),0,0}}};
            saved->select(result,{}, {std::string(64,'a')});
            const auto replay=load_attempt_checkpoints(owned_root,"owned-window");
            check(replay.size()==1 && replay[0].selected && encode_remote_task(*replay[0].request)==expected,
                "new SQL window/guard aliases changed the saved request");
        }
        fs::remove_all(root);
        std::cout << "PASS exclusive recovery ownership, SIGKILL release, plan binding and attempt high-water marks\n";
    } catch (const std::exception &error) {
        if (child > 0) { ::kill(child, SIGKILL); ::waitpid(child, nullptr, 0); }
        std::cerr << error.what() << '\n'; return 1;
    }
}
