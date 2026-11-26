#pragma once
#include <chrono>
#include <fstream>
#include <iomanip>
#include <thread>
#include "lemo/master/query_service.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/client/cluster.hpp"

// Included in the native pipeline fixture namespace. Diagnostic comparison:
// assertions cover the experimental conditions and results, never elapsed time.
void audit_join_choices(DuckDBExecutor &db, const fs::path &root,
                        WorkerServer &first, WorkerServer &second, const fs::path &evidence_base) {
    namespace p = physical;
    using Clock = std::chrono::steady_clock;
    const auto ns = [](Clock::duration value) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(value).count();
    };
    fs::create_directories(evidence_base);
    const auto evidence = evidence_base / (std::to_string(getpid()) + "-" +
        std::to_string(Clock::now().time_since_epoch().count()));
    check(fs::create_directory(evidence), "audit evidence directory exists");
    std::cout << "Join choice evidence: " << evidence << std::endl;
    const auto preparation_start = Clock::now();
    TableCatalog tables;
    std::ofstream sources(evidence / "sources.tsv");
    sources << "name\trows\tstored_bytes\trow_model_bytes\tsha256\n";
    for (const auto &entry : std::vector<std::pair<std::string,uint64_t>>{
            {"l",2000000},{"r",2000000},{"s",1024},{"t",2000000},{"compressed",1000000}}) {
        const auto file = root / (entry.first + "-audit.parquet");
        const auto value = entry.first == "compressed" ? "0::BIGINT" :
            "(hash(i," + std::to_string(tables.size()+17) + ")%9223372036854775807)::BIGINT";
        // A wide, injective key domain keeps even the 1024-row filtered
        // range wider than 32 bits. Native type compression must not turn
        // this same-key Hash reuse experiment into a cross-type Hash test.
        db.query("COPY (SELECT (i::BIGINT*4294967297::BIGINT) k," + value + " v FROM range(" +
            std::to_string(entry.second) + ") a(i)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        const auto bounds=rows(db,"SELECT min(k),max(k) FROM read_parquet("+sql_string(file.string())+")");
        check(bounds.size()==1 && bounds[0].size()==2 && bounds[0][0] && bounds[0][1] &&
            std::stoull(*bounds[0][1])-std::stoull(*bounds[0][0])>UINT32_MAX,
            "audit key does not exercise full-width Hash identity");
        auto table = discover_parquet_table({file});
        check(table.statistics && table.statistics->rows_known && table.statistics->data_bytes_known,
            "audit requires actual footer rows and stored bytes");
        const auto fingerprint = fingerprint_local_file(file);
        sources << entry.first << '\t' << table.statistics->rows << '\t' << table.statistics->data_bytes
            << '\t' << table.statistics->rows * 24 << '\t' << fingerprint.sha256 << '\n';
        const auto threshold = p::PhysicalOptimizerOptions{}.auto_broadcast_threshold_bytes;
        check((table.statistics->data_bytes <= uint64_t(threshold)) ==
            (entry.first == "s" || entry.first == "compressed"), "audit source size does not exercise default threshold");
        tables.emplace(entry.first,std::move(table));
    }
    sources.close();
    const auto preparation_ns = ns(Clock::now()-preparation_start);
    NativePlanningOptions options;
    options.exchange_reuse = false; options.adaptive_coalesce = false;
    options.reuse_hash_partitioning = true;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
    const auto build_options = [&](JoinStrategy strategy) {
        p::PhysicalOptimizerOptions policy;
        if (strategy == JoinStrategy::Shuffle) policy.join_policy = p::JoinSelectionPolicy::Shuffle;
        auto result = join_selection_options(policy);
        result.buckets = 3; result.join_strategy = strategy;
        result.optimizer = options.optimizer; return result;
    };
    std::ofstream estimates(evidence / "estimates.tsv");
    estimates << "case\tnode\tkind\trows\trow_upper\tbytes\tstored_bytes\torigin\n";
    std::ofstream decisions(evidence / "decisions.tsv");
    decisions << "case\tnode\tleft_bytes\tright_bytes\tbuild_port\treason\n";
    std::ofstream logical_plans(evidence / "logical-plans.txt");
    std::ofstream layouts(evidence / "layouts.tsv");
    layouts << "case\tnode\tkind\tinputs\tport\tpartitioning\tbuckets\tkeys\n";
    const auto optional = [](const std::optional<uint64_t> &value) {
        return value ? std::to_string(*value) : "unknown";
    };
    struct Inspection { size_t reused_inputs = 0, broadcasts = 0; };
    const auto inspect = [&](const std::string &name, const NativeQuery &query,
                             const TableCatalog &fixed, JoinStrategy strategy) {
        auto built = build_native_physical_query(query,fixed,build_options(strategy));
        auto logical = built.session->copy_logical_plan();
        logical_plans << "CASE " << name << '\n' << logical.root->ToString() << '\n';
        logical_plans.flush();
        for (const auto &node : built.plan.plan().nodes()) for (const auto &output : node.second->outputs()) {
            const p::OutputRef ref{node.first,output.port};
            const auto found = built.plan.plan().estimates().find(ref);
            const p::PhysicalEstimate missing;
            const auto &v = found == built.plan.plan().estimates().end() ? missing : found->second;
            estimates << name << '\t' << node.first.value << '\t' << p::node_descriptor(node.second->kind()).name << '\t'
                << optional(v.rows) << '\t' << optional(v.row_upper) << '\t' << optional(v.bytes)
                << '\t' << optional(v.stored_bytes) << '\t' << (v.origin.empty() ? "missing-output-estimate" : v.origin) << '\n';
        }
        auto selected = std::move(built.plan);
        Inspection result;
        for (const auto &entry : selected.plan().broadcast_candidates()) {
            result.broadcasts += entry.second.build_port.has_value();
            const auto &v = entry.second;
            decisions << name << '\t' << entry.first.value << '\t' << optional(v.input_bytes[0]) << '\t'
                << optional(v.input_bytes[1]) << '\t' << (v.build_port ? std::to_string(*v.build_port) : "none")
                << '\t' << v.reason << '\n';
        }
        p::PhysicalPreparationOptions preparation;
        preparation.hash_reuse = p::select_hash_partitioning_reuse(selected.plan());
        auto prepared = p::prepare_physical_plan(std::move(selected),preparation);
        // The source is unbucketed. Existing layout must come from a preceding
        // real Hash Join, not an estimated size or an invented source property.

        for (const auto &entry : prepared.plan().nodes()) {
            const auto &node = *entry.second;
            for (const auto &output : node.outputs()) {
                const auto &layout = prepared.properties().at({node.id(),output.port}).partitioning;
                layouts << name << '\t' << node.id().value << '\t' << p::node_descriptor(node.kind()).name << '\t';
                for (const auto &input : node.inputs()) layouts << input.port << ':' << input.producer.node.value << ':' << input.producer.port << ',';
                layouts << '\t' << output.port << '\t' << static_cast<unsigned>(layout.kind) << '\t' << (layout.partitions ? std::to_string(*layout.partitions) : "unknown") << '\t';
                for (const auto &key : layout.keys) layouts << key.output.node.value << ':' << key.ordinal << ':' << key.value.value << ',';
                layouts << '\n';
            }
            if (entry.second->kind() != p::PhysicalNodeKind::HashPartitionedJoin) continue;
            for (const auto &input : entry.second->inputs()) {
                const auto kind = prepared.plan().node(input.producer.node).kind();
                result.reused_inputs += kind == p::PhysicalNodeKind::HashPartitionedJoin || kind == p::PhysicalNodeKind::PartitionLocal;
            }
        }
        layouts.flush();
        return result;
    };
    // Same real source, only the availability of the file-size estimate changes.
    // Compile only: this isolates estimate units without timing a different query.
    auto compressed_query = test::join_query_fixture(tables,"l","compressed");
    test::query_outputs(compressed_query,{{"k",test::query_column(compressed_query,1,"k")},
        {"lv",test::query_column(compressed_query,1,"v")},{"rv",test::query_column(compressed_query,2,"v")}});
    const auto footer_choice = inspect("compressed/footer",compressed_query,tables,JoinStrategy::Auto);
    auto rows_only = tables; rows_only.at("compressed").statistics->data_bytes_known = false;
    const auto rows_choice = inspect("compressed/rows-only",compressed_query,rows_only,JoinStrategy::Auto);
    check(footer_choice.broadcasts == 1 && rows_choice.broadcasts == 0,
        "same source did not demonstrate the stored-size versus row-model decision boundary");
    auto query = test::join_query_fixture(tables,"l","r");
    for (uint32_t source : {3,4}) {
        const std::string name = source == 3 ? "s" : "t";
        TableDefinition definition({},tables.at(name).schema);
        definition.snapshot = tables.at(name).snapshot;
        query.relational->relations.push_back({source,name,name,definition});
        auto &block = query.native_blocks.front(); block.inputs.push_back({source,0,name,definition.schema});
        const auto parent = block.join_root;
        block.joins.push_back({source,0,0,NativeJoinKind::Inner,{}});
        const auto leaf = static_cast<uint32_t>(block.joins.size());
        block.joins.push_back({0,parent,leaf,NativeJoinKind::Inner,test::join_key_fixture(
            test::query_column(query,1,"k"),test::query_column(query,source,"k"))});
        block.join_root = static_cast<uint32_t>(block.joins.size());
    }
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},
        {"rv",test::query_column(query,2,"v")},{"sv",test::query_column(query,3,"v")},
        {"tv",test::query_column(query,4,"v")}});
    check(inspect("existing-hash/shuffle",query,tables,JoinStrategy::Shuffle).reused_inputs >= 2,
        "forced Shuffle did not reuse the preceding Join's actual Hash layout");
    inspect("existing-hash/auto",query,tables,JoinStrategy::Auto);
    estimates.close(); decisions.close();
    const auto scan = [&](const std::string &name) {
        return "read_parquet(" + sql_string(tables.at(name).files.front().string()) + ")";
    };
    const auto sql = "SELECT l.k,l.v,r.v,s.v,t.v FROM " + scan("l") + " l JOIN " + scan("r") +
        " r ON l.k=r.k JOIN " + scan("s") + " s ON l.k=s.k JOIN " + scan("t") + " t ON l.k=t.k";
    auto expected = rows(db,sql); std::sort(expected.begin(),expected.end());
    check(expected.size() == 1024,"audit oracle cardinality differs from the fixed dataset");
    std::ofstream(evidence / "oracle.sql") << sql << '\n';
    std::ofstream(evidence / "query.native") << encode_native_query(query);
    struct Plan { ExecutionPlan execution; uint64_t compile_ns; size_t hash = 0, broadcast = 0, tasks = 0; };
    std::array<Plan,2> plans;
    std::ofstream plan_counts(evidence / "plans.tsv");
    plan_counts << "mode\thash_exchanges\tbroadcast_exchanges\tstages\ttasks\tcompile_ns\n";
    for (unsigned mode = 0; mode < 2; ++mode) {
        options.join_strategy = mode ? JoinStrategy::Shuffle : JoinStrategy::Auto;
        const auto start = Clock::now();
        auto &plan = plans[mode]; plan.execution = compile_native_query(query,tables,3,options);
        plan.compile_ns = ns(Clock::now()-start);
        for (const auto &stage : plan.execution.stages) {
            plan.tasks += stage.tasks.size();
            for (const auto &exchange : stage.exchanges) {
                plan.hash += exchange.kind == ExchangeKind::Hash;
                plan.broadcast += exchange.kind == ExchangeKind::Broadcast;
            }
        }
        check(plan.broadcast == (mode ? 0 : 1),"audit did not isolate one small-side automatic broadcast");
        const auto name = mode ? "shuffle" : "auto";
        const auto encoded = encode_plan(plan.execution,"join-choice-audit");
        std::ofstream(evidence / (std::string(name)+".plan")) << encoded;
        plan.execution = decode_plan(encoded,"join-choice-audit");
        plan_counts << name << '\t' << plan.hash << '\t' << plan.broadcast << '\t' << plan.execution.stages.size()
            << '\t' << plan.tasks << '\t' << plan.compile_ns << '\n';
    }
    plan_counts.close();
    // Use the resident production registration path and its default 60s lease,
    // rather than RegisteredCoordinator's 1s fault-oriented membership fixture.
    NetworkOptions execution_options; execution_options.aqe_enabled = false;
    const auto master_root = root / "audit-master";
    ClusterQueryService master({"127.0.0.1",0},"127.0.0.1",master_root,execution_options,60000,
        [&](const NativeQuery &submitted,uint32_t buckets,const std::string &principal,const lemo::PlanningCheck &) {
            check(encode_native_query(submitted)==encode_native_query(query) && buckets==3,
                "resident audit changed its fixed query or bucket count");
            check(principal=="auto" || principal=="shuffle","unknown audit mode");
            return plans[principal=="shuffle"?1:0].execution;
        });
    WorkerRegistration registration_a(master.endpoint(),first), registration_b(master.endpoint(),second);
    ClusterClient client(master.endpoint());
    const auto registration_deadline = Clock::now()+std::chrono::seconds(10);
    while (!first.inventory_value().registration_ready || !second.inventory_value().registration_ready) {
        check(Clock::now()<registration_deadline,"resident audit workers did not register");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    fs::path master_session;
    for (const auto &entry:fs::directory_iterator(master_root))
        if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)master_session=entry.path();
    check(!master_session.empty(),"resident audit session not found");
    const auto wait_idle = [&] {
        const auto deadline = Clock::now()+std::chrono::seconds(5);
        while (!first.inventory_value().active_attempts.empty() || !second.inventory_value().active_attempts.empty()) {
            check(Clock::now()<deadline,"audit workers did not drain between samples");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    std::ofstream measurements(evidence / "measurements.csv");
    measurements << "sample,mode,warmup,execute_wall_ns,coordinator_attempts,fetch_failed,failed,planned_tasks,result_rows,matched\n";
    const std::array<unsigned,8> order{{0,1,0,1,1,0,0,1}};
    for (size_t sample = 0; sample < order.size(); ++sample) {
        const auto mode = order[sample]; const auto name = mode ? "shuffle" : "auto";
        wait_idle();
        const auto start = Clock::now();
        const auto id = client.submit_plan(3,name,query);
        const auto job = master_session / id;
        const auto deadline = Clock::now()+std::chrono::milliseconds(execution_options.task_timeout_ms);
        while (true) {
            const auto status = client.query_status(id);
            check(status.state!="failed" && status.state!="cancelled","resident audit query failed: "+status.message);
            if(status.state=="succeeded")break;
            check(Clock::now()<deadline,"resident audit query deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        const auto artifact = client.query_artifact(id);
        check(artifact.state()=="succeeded","resident audit result is not ready");
        const auto output = root/(id+"-result.parquet");
        client.download(artifact.key(),artifact.bytes(),output);
        const auto duration = ns(Clock::now()-start);
        wait_idle();
        std::set<std::string> attempts, fetch_failed, failed;
        std::ifstream events(job/"events.log"); std::string line;
        while(std::getline(events,line)) {
            std::istringstream fields(line); std::string q,task,worker,state;
            fields >> std::quoted(q) >> task >> worker >> state;
            attempts.insert(task);
            if(state=="fetch_failed")fetch_failed.insert(task);
            if(state=="failed" || state=="lost" || state=="invalidated")failed.insert(task);
        }
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end());
        const bool matched = actual == expected;
        measurements << sample << ',' << name << ',' << (sample<2) << ',' << duration << ','
            << attempts.size() << ',' << fetch_failed.size() << ',' << failed.size() << ',' << plans[mode].tasks << ','
            << actual.size() << ',' << matched << '\n'; measurements.flush();
        check(matched,"Auto/Shuffle audit differs from independent DuckDB oracle");
        for(const std::string file:{"events.log","cleanup.log"})
            if(fs::exists(job/file))fs::copy_file(job/file,evidence/("sample-"+std::to_string(sample)+"-"+file));
        client.release_query(id);
    }
    measurements.close();
    std::ofstream report(evidence / "report.json");
    const auto a = first.inventory_value(), b = second.inventory_value();
    report << "{\"status\":\"passed\",\"physical_hosts\":1,\"workers\":2,\"buckets\":3,\"aqe\":false,"
        "\"exchange_reuse\":false,\"hash_reuse\":true,\"join_order\":false,\"build_side_probe_side\":false,"
        "\"key_stride\":4294967297,\"threshold_bytes\":" << p::PhysicalOptimizerOptions{}.auto_broadcast_threshold_bytes
        << ",\"source_preparation_ns\":" << preparation_ns << ",\"engine\":" << std::quoted(a.duckdb_version)
        << ",\"worker_memory_bytes\":[" << a.memory_bytes << ',' << b.memory_bytes << "],\"worker_threads\":["
        << a.threads << ',' << b.threads << "],\"worker_slots\":[" << a.slots << ',' << b.slots
        << "],\"cpu_count\":" << sysconf(_SC_NPROCESSORS_ONLN)
        << ",\"warmup_samples\":2,\"measured_samples_per_mode\":3,\"matched_all\":true,"
        "\"membership\":\"resident service, default lease and registration loop\",\"cache\":\"no page-cache eviction; first pair excluded, alternating observed runs\","
        "\"bytes\":\"logical input consumption including cache hits, not network traffic\","
        "\"scope\":\"local loopback diagnostic, not a performance acceptance benchmark\"}\n";
    report.close(); check(bool(report),"cannot save audit report");
    std::cout << "PASS join choice audit: " << evidence << std::endl;
}
