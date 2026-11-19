#pragma once
#include "full_join_binding_contracts.hpp"
// The expected side follows Spark 4.0.1 JoinSelection/getSmallerSide;
// the LP's original left/right bindings must survive distribution selection.
void verify_nested_loop_side_selection(const TableCatalog &tables, const NativeQuery &query) {
    namespace p=cspark::physical;
    using Size=std::optional<uint64_t>;
    struct Choice { Size left,right; int side; };
    const std::vector<Choice> choices{{10,1000,0},{1000,10,1},{10,20,0},{20,10,1},
        {10,10,1},{Size{},10,1},{10,Size{},0},{Size{},Size{},-1},{11,12,-1},{10,11,0}};
    for(const auto &choice:choices)for(int policy=0;policy<6;++policy) {
        PhysicalBuildOptions build_options;
        build_options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        build_options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        p::PhysicalOptimizerOptions options;
        build_options.non_equi_join_selector = [&](const auto &node, auto type, const auto &) {
            p::PhysicalEstimate one_row;
            one_row.rows = 1;
            const auto left_width = p::estimate_row_bytes(one_row, node.inputs[0].columns);
            const auto right_width = p::estimate_row_bytes(one_row, node.inputs[1].columns);
            check(left_width && right_width, "side selection fixture requires supported input widths");
            p::PhysicalEstimate left, right;
            left.bytes = policy % 2 ? 1000000 : 1;
            right.bytes = policy % 2 ? 1 : 1000000;
            left.stored_bytes = left.bytes;
            right.stored_bytes = right.bytes;
            if (choice.left) left.rows = *choice.left * *right_width;
            if (choice.right) right.estimated_rows = *choice.right * *left_width;
            options.auto_broadcast_threshold_bytes = 10 * *left_width * *right_width;
            if(policy==1)options.auto_broadcast=false;
            if(policy==2)options.join_policy=p::JoinSelectionPolicy::Shuffle;
            if(policy==3) {options.auto_broadcast=false;options.join_policy=p::JoinSelectionPolicy::BroadcastRight;}
            if(policy==4)options.auto_broadcast_threshold_bytes=-1;
            options.non_equi_broadcast_max_rows = 1000 * std::max(*left_width, *right_width);
            if(policy==5) {
                options.auto_broadcast_threshold_bytes = 1000 * *left_width * *right_width;
                options.non_equi_broadcast_max_rows = 0;
            }
            return p::select_non_equi_join(node, type, {{&left, &right}}, options);
        };
        auto build=build_native_physical_query(query,tables,build_options);
        const p::PartitionedNestedLoopJoinNode *join=nullptr;
        for(const auto &entry:build.plan.plan().nodes())
            if(entry.second->kind()==p::PhysicalNodeKind::PartitionedNestedLoopJoin)
                join=&dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*entry.second);
        check(join,"side selection fixture lost nested-loop Join");
        const auto original=join->description();const auto spec=join->parameters();const auto id=join->id();
        auto optimized = std::move(build.plan);
        const auto &selected=dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(optimized.plan().node(id));
        const int expected=policy==3?1:policy==0?choice.side:-1;
        check(selected.parameters().cartesian==(expected<0),"nested-loop side eligibility differs from size contract");
        if(expected>=0)check(selected.parameters().replicated_port==original.inputs[expected].port &&
            selected.parameters().stream_port==original.inputs[1-expected].port,"nested-loop selected wrong side");
        check(selected.parameters().predicate==spec.predicate &&
            selected.outputs().front().columns.size()==original.outputs.front().columns.size(),"selection changed predicate/output");
        for(size_t i=0;i<original.outputs.front().columns.size();++i)
            check(selected.outputs().front().columns[i].value==original.outputs.front().columns[i].value &&
                selected.outputs().front().columns[i].type==original.outputs.front().columns[i].type,"selection changed output binding/type");
        auto prepared=p::prepare_physical_plan(std::move(optimized));
        auto partitions=p::lower_physical_partitions(prepared);
        auto lowered=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
        validate_plan(lowered.execution);
        auto proof=expand_native_execution_regions_for_validation(lowered.execution);
        for(const auto &stage:proof.stages) {
            const auto &fragment=*stage.native_fragment;
            if(fragment.partitioning.scope!=NativePartitionScope::PartitionedNestedLoopJoin)continue;
            if(expected==0) {
                check(fragment.format_version==64 && native_task_protocol(fragment)==76,"left build lost its capability gate");
                auto task=plan_task_spec(proof,stage,stage.tasks.front(),{"side-proof",stage.id,0,0},"/side-proof");
                check(!task_protocol_compatible(task,75) && task_protocol_compatible(task,76),"left build accepted legacy Worker");
                check(encode_task_spec(decode_task_spec(encode_task_spec(task)))==encode_task_spec(task),"Task76 roundtrip");
                task.result_port=task.output_ports.front().port;
                check(required_task_protocol(task)==76 && encode_task_spec(decode_task_spec(encode_task_spec(task)))==encode_task_spec(task),"result wrapper hid Task76");
                auto wrong=fragment;wrong.format_version=fragment.state_codec?35:fragment.any_join?34:20;
                bool rejected=false;try {
                    duckdb::DuckDB db(nullptr);duckdb::Connection connection(db);
                    (void)restore_native_task_plan(connection,wrong);
                } catch(const std::exception &) {rejected=true;}
                check(rejected,"legacy nested-loop format accepted left build");
                wrong=fragment;std::swap(wrong.partitioning.broadcast->build_port,wrong.partitioning.broadcast->probe_port);
                rejected=false;try {
                    duckdb::DuckDB db(nullptr);duckdb::Connection connection(db);
                    (void)restore_native_task_plan(connection,wrong);
                } catch(const std::exception &) {rejected=true;}
                check(rejected,"Task76 accepted reversed source roles");
                auto malformed=proof;auto &target=*std::find_if(malformed.stages.begin(),malformed.stages.end(),
                    [&](const auto &value){return value.id==stage.id;});
                for(auto &port:target.tasks.front().input_ports)
                    if(port.port==fragment.partitioning.broadcast->build_port)port.inputs.clear();
                rejected=false;try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}
                check(rejected,"left build accepted incomplete replicated input");
            }
        }
    }
}

void verify_nested_loop_side_execution(TableCatalog tables,const fs::path &root,
        WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left,const std::string &right) {
    const auto empty_file=root/"side-empty.parquet";
    db.query("COPY (SELECT NULL::BIGINT k,NULL::BIGINT v WHERE false) TO "+sql_string(empty_file.string())+" (FORMAT PARQUET)");
    const auto original_tables=tables;
    for(int shape=0;shape<5;++shape)for(bool left_build:{false,true}) {
        tables=original_tables;
        const bool cross=shape==1;
        const bool any=shape==2;
        std::string left_sql=left,right_sql=right;
        if(shape==3) {tables.at("l").files={empty_file};left_sql="read_parquet("+sql_string(empty_file.string())+")";}
        if(shape==4) {tables.at("r").files={empty_file};right_sql="read_parquet("+sql_string(empty_file.string())+")";}
        // Synthetic planning statistics exercise both directions against the same oracle.
        tables.at("l").statistics=TableStatistics{left_build?1u:1000u,left_build?1000u:10u};
        tables.at("r").statistics=TableStatistics{left_build?1000u:1u,left_build?10u:1000u};
        auto query=test::join_query_fixture(tables,"l","r");
        if(cross) {query.native_blocks[0].joins.back().condition=comparison_expression("=",integer_expression(1),integer_expression(1));}
        else query.native_blocks[0].joins.back().condition=comparison_expression("<>",test::query_column(query,1,"k"),test::query_column(query,2,"k"));
        if(any)query.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::Or,{
            comparison_expression("<",test::query_column(query,1,"k"),test::query_column(query,2,"k")),
            comparison_expression(">",test::query_column(query,1,"v"),test::query_column(query,2,"v"))});
        // Reordered values from both origins catch accidental LP/output swapping.
        test::query_outputs(query,{{"rv",test::query_column(query,2,"v")},{"lk",test::query_column(query,1,"k")},
            {"lv",test::query_column(query,1,"v")}});
        NativePlanningOptions options;options.auto_broadcast_threshold_bytes=100;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        auto plan=compile_native_query(query,tables,3,options);
        auto proof=expand_native_execution_regions_for_validation(plan);bool found=false;
        for(const auto &stage:proof.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin) {
            found=true;check((stage.native_fragment->format_version==64)==left_build,"execution did not select requested size-based side");
        }
        check(found,"execution fixture lost nested-loop Join");
        const auto name=std::to_string(shape)+(left_build?"-left":"-right");
        test::RegisteredCoordinator coordinator(root/("side-"+name),{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(plan).string())+")");
        auto expected=rows(db,"SELECT r.v,l.k,l.v FROM "+left_sql+" l "+(cross?"CROSS JOIN ":"JOIN ")+right_sql+" r"+(cross?"":any?" ON l.k<r.k OR l.v>r.v":" ON l.k<>r.k"));
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"size-selected nested-loop result differs from independent DuckDB query");
    }
}

// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_joins_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    namespace p=cspark::physical;
    cspark::test::verify_full_join_binding_overlap();
    std::vector<Scenario> scenarios;
    const Schema schema{{1, "k", {}, true}, {2, "v", {}, true}};
    const auto nonnull_file = root / "nonnull.parquet";
    const auto write = [&](const fs::path &file, const std::string &values) {
        db.query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values +
            ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
    };
    for (bool enabled : {false,true}) {
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::ClosedInputPushdown] = enabled;
        for (const auto &rhs : {std::string("nn"),std::string("empty"),std::string("allnull")}) {
            const auto query = scalar_boundary_query(tables,rhs);
            PhysicalBuildOptions proof_options; proof_options.optimizer = options.optimizer;
            auto proof = build_native_physical_query(query,tables,proof_options);
            bool aggregate = false;
            for (const auto &entry : proof.plan.plan().nodes())
                aggregate |= entry.second->kind() == p::PhysicalNodeKind::CompleteAggregate ||
                    entry.second->kind() == p::PhysicalNodeKind::PartialAggregate;
            check(!enabled || aggregate, "scalar boundary failed to expose its ordinary grouping: " +
                proof.session->copy_logical_plan().root->ToString());
            const auto file = rhs == "empty" ? "(SELECT * FROM " + right + " WHERE false)" :
                "read_parquet(" + sql_string(tables.at(rhs).files.front().string()) + ")";
            scenarios.push_back({"scalar_boundary_" + rhs + (enabled ? "_on" : "_off"),query,
                "SELECT k,sum(v::DOUBLE) FROM " + left + " WHERE k=(SELECT v FROM " + file + " WHERE k=1) GROUP BY k",false,options});
        }
    }
    auto join = test::join_query_fixture(tables,"l","r");
    test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
        {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
    scenarios.push_back({"inner_join", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
        " l JOIN " + right + " r ON l.k=r.k"});
    NativePlanningOptions broadcast; broadcast.join_strategy = JoinStrategy::BroadcastRight;
    scenarios.push_back({"broadcast_inner", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
        " l JOIN " + right + " r ON l.k=r.k", false, broadcast});
    for (const auto &kind : {NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
        auto outer = test::join_query_fixture(tables,"l","r",kind);
        test::query_outputs(outer, {{"k", test::query_column(outer,1,"k")},
            {"lv", test::query_column(outer,1,"v")}, {"rv", test::query_column(outer,2,"v")}});
        const std::string label = kind == NativeJoinKind::Left ? "left" : kind == NativeJoinKind::Right ? "right" : "full";
        scenarios.push_back({label + "_join", outer, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l " + label + " JOIN " + right + " r ON l.k=r.k"});
        if (kind == NativeJoinKind::Left) scenarios.push_back({"broadcast_left", outer,
            "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left + " l LEFT JOIN " + right + " r ON l.k=r.k", false, broadcast});
    }
    // Input non-nullness must not cross a selected outer Join adapter.
    // The former child binding identities let local statistics simplify
    // COALESCE/CASE before accounting for the Join's NULL extension.
    const auto nonnull_left = root / "nonnull-left.parquet", nonnull_right = root / "nonnull-right.parquet";
    write(nonnull_left,"(1,10),(3,30)"); write(nonnull_right,"(2,20),(3,300)");
    auto outer_nonnull_schema = schema;
    for (auto &field : outer_nonnull_schema) field.nullable = false;
    tables.emplace("nonnull_left",TableDefinition({nonnull_left},outer_nonnull_schema));
    tables.emplace("nonnull_right",TableDefinition({nonnull_right},outer_nonnull_schema));
    auto full_null_extended = test::join_query_fixture(tables,"nonnull_left","nonnull_right",NativeJoinKind::Full);
    auto left_column = *test::query_column(full_null_extended,1,"k"), right_column = *test::query_column(full_null_extended,2,"k");
    left_column.nullable = true; right_column.nullable = true;
    const auto null_left = std::make_shared<const BoundExpression>(left_column);
    const auto null_right = std::make_shared<const BoundExpression>(right_column);
    full_null_extended.native_blocks[0].joins.back().condition = comparison_expression("=",null_left,null_right);
    auto coalesced = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Coalesce,null_left->type,true,0,0,{},{},0,{null_left,null_right}});
    auto present = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::IsNotNull,{TypeKind::Boolean},false,0,0,{},{},0,{null_left}});
    auto selected = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Case,null_left->type,true,0,0,{},{},0,{present,null_left,null_right}});
    test::query_outputs(full_null_extended,{{"coalesced",coalesced},{"selected",selected}});
    scenarios.push_back({"full_join_nonnull_input_null_extension",full_null_extended,
        "SELECT coalesce(l.k,r.k),CASE WHEN l.k IS NOT NULL THEN l.k ELSE r.k END FROM read_parquet("+
        sql_string(nonnull_left.string())+") l FULL JOIN read_parquet("+sql_string(nonnull_right.string())+") r ON l.k=r.k"});
    NativePlanningOptions pair_options;pair_options.auto_broadcast=false;
    auto non_equi=test::join_query_fixture(tables,"l","r");
    non_equi.native_blocks[0].joins.back().condition=comparison_expression("<>",
        test::query_column(non_equi,1,"k"),test::query_column(non_equi,2,"k"));
    test::query_outputs(non_equi,{{"k",test::query_column(non_equi,1,"k")},
        {"lv",test::query_column(non_equi,1,"v")},{"rv",test::query_column(non_equi,2,"v")}});
    verify_nested_loop_side_selection(tables,non_equi);
    auto cross_side=non_equi;cross_side.native_blocks[0].joins.back().condition=comparison_expression("=",integer_expression(1),integer_expression(1));
    verify_nested_loop_side_selection(tables,cross_side);
    std::cout << "PASS non-equi independent broadcast row and byte limits" << std::endl;
    verify_cartesian_partitions(non_equi,tables);
    uint64_t within_budget = 1;
    while (within_budget + 1 <= max_execution_partitions / (within_budget + 1)) ++within_budget;
    for (const auto side : {within_budget, within_budget + 1}) {
        auto many = tables;
        many.at("l").files.resize(side, many.at("l").files.front());
        many.at("r").files.resize(side, many.at("r").files.front());
        p::PhysicalOptimizerOptions options;
        options.auto_broadcast = false;
        auto candidate = build_native_physical_query(non_equi, many, join_selection_options(options));
        auto prepared = p::prepare_physical_plan(std::move(candidate.plan));
        const auto pairs = side * side;
        const bool over_budget = pairs > max_execution_partitions;
        bool rejected = false;
        try {
            const auto partitioned = p::lower_physical_partitions(prepared);
            check(!over_budget, "Cartesian accepted more partition pairs than the execution limit");
            check(partitioned.output(prepared.plan().result().root).partitions.size() == pairs,
                "Cartesian lost partition pairs below the execution limit");
        } catch (const PlanCapacityExceeded &error) {
            const std::string message = error.what();
            const auto count = std::to_string(pairs);
            const auto width = std::to_string(side);
            check(over_budget &&
                message.find("pair count " + count + " exceeds " + std::to_string(max_execution_partitions)) != std::string::npos &&
                message.find("left_partitions=" + width + " right_partitions=" + width + " pairs=" + count) != std::string::npos,
                "unexpected Cartesian partition limit diagnostic: " + message);
            rejected = true;
        }
        check(rejected == over_budget, "Cartesian partition limit rejected the wrong side of the boundary");
    }

    tables.emplace("pair_right",TableDefinition(std::vector<fs::path>(3,tables.at("r").files.front()),schema));
    auto six_pairs=test::join_query_fixture(tables,"l","pair_right");
    six_pairs.native_blocks[0].joins.back().condition=comparison_expression("<>",test::query_column(six_pairs,1,"k"),test::query_column(six_pairs,2,"k"));
    test::query_outputs(six_pairs,{{"k",test::query_column(six_pairs,1,"k")},{"lv",test::query_column(six_pairs,1,"v")},{"rv",test::query_column(six_pairs,2,"v")}});
    verify_cartesian_partitions(six_pairs,tables);
    scenarios.push_back({"cartesian_six_pairs",six_pairs,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN ("+"SELECT * FROM "+right+" UNION ALL SELECT * FROM "+right+" UNION ALL SELECT * FROM "+right+") r ON l.k<>r.k",false,pair_options});
    verify_partitioned_non_equi(non_equi,tables);
    scenarios.push_back({"partitioned_non_equi_duplicates_nulls",non_equi,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<>r.k"});
    const auto require_fallible_rejection = [&](const NativeQuery &query) {
        bool rejected = false;
        try { (void)build_native_physical_query(query, tables); }
        catch (const p::PhysicalCapabilityUnavailable &error) {
            if (std::string(error.what()).find("FULL JOIN has no safe distributed plan") == std::string::npos) throw;
            rejected = true;
        }
        check(rejected, "fallible FULL Join without a safe distributed plan must fail during planning");
    };
    for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto outer=non_equi;outer.native_blocks[0].joins.back().kind=kind;
        outer.native_blocks[0].joins.back().condition=comparison_expression("<",test::query_column(outer,1,"k"),test::query_column(outer,2,"k"));
        const std::string label=kind==NativeJoinKind::Left?"LEFT":kind==NativeJoinKind::Right?"RIGHT":"FULL";
        auto physical=build_native_physical_query(outer,tables);
        bool distributed=false;
        for(const auto &entry:physical.plan.plan().nodes()) {
            check(entry.second->kind()!=p::PhysicalNodeKind::SingleJoin,"ordinary non-equi outer Join retained a Single implementation");
            distributed=distributed || entry.second->kind()==p::PhysicalNodeKind::PartitionedNestedLoopJoin;
        }
        check(distributed,"outer Join distributed contract not exercised");
        if(kind!=NativeJoinKind::Full) {
            auto prepared=p::prepare_physical_plan(std::move(physical.plan));
            auto partitioned=p::lower_physical_partitions(prepared);
            for (const auto &entry : prepared.plan().nodes()) {
                const auto *join = dynamic_cast<const p::PartitionedNestedLoopJoinNode *>(entry.second.get());
                if (!join) continue;
                const p::OutputRef output{join->id(), join->outputs().front().port};
                const auto &rdd = partitioned.output(output);
                for (const auto &input : rdd.inputs) {
                    const bool replica = input.port == join->parameters().replicated_port;
                    check(input.replicated_input == replica, "Outer Join RDD swapped the preserved and replicated roles");
                    if (!replica)
                        check(rdd.partitions == partitioned.output(input.producer).partitions,
                            "Outer Join RDD changed the preserved side's partition domain");
                    for (const auto partition : rdd.partitions) {
                        const auto reads = partitioned.reads(output, input.port, partition);
                        check(reads.size() == 1 && reads.front().partition == (replica ? 0 : partition) && !reads.front().bucket,
                            "Outer Join RDD did not use the prepared input role");
                    }
                }
            }
            auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                return encode_native_region(*physical.session,request);
            });
            const auto proof=expand_native_execution_regions_for_validation(lowered.execution);
            for(const auto &stage:proof.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin) {
                auto forged=*stage.native_fragment;forged.format_version=64;
                bool rejected=false;try {
                    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
                    (void)restore_native_task_plan(connection,forged);
                } catch(const std::exception &){rejected=true;}
                check(rejected,"Outer Join acquired Task76 Inner/Cross capability");
            }
        }
        scenarios.push_back({"partitioned_"+label,outer,"SELECT l.k,l.v,r.v FROM "+left+" l "+label+" JOIN "+right+" r ON l.k<r.k"});
        auto any=outer;
        any.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::Or,{
            comparison_expression("<",test::query_column(any,1,"k"),test::query_column(any,2,"k")),
            comparison_expression("=",arithmetic_expression(ExpressionKind::Add,test::query_column(any,1,"v"),test::query_column(any,2,"v")),integer_expression(110))});
        if (kind == NativeJoinKind::Full) {
            require_fallible_rejection(any);
            // The second arm matches duplicate left rows and leaves unmatched rows on both sides.
            any.native_blocks[0].joins.back().condition = boolean_expression(ExpressionKind::Or, {
                comparison_expression("<", test::query_column(any,1,"k"), test::query_column(any,2,"k")),
                boolean_expression(ExpressionKind::And, {
                    comparison_expression("=", test::query_column(any,1,"v"), integer_expression(10)),
                    comparison_expression("=", test::query_column(any,2,"v"), integer_expression(100))})});
            scenarios.push_back({"partitioned_any_FULL", any,
                "SELECT l.k,l.v,r.v FROM " + left + " l FULL JOIN " + right +
                " r ON l.k<r.k OR (l.v=10 AND r.v=100)"});
        } else {
            scenarios.push_back({"partitioned_any_"+label,any,"SELECT l.k,l.v,r.v FROM "+left+" l "+label+" JOIN "+right+" r ON l.k<r.k OR l.v+r.v=110"});
        }
    }
    for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        for(unsigned empty_mask=1;empty_mask<4;++empty_mask) {
            auto query=test::join_query_fixture(tables,empty_mask&1?"empty":"l",empty_mask&2?"empty":"r");
            query.native_blocks[0].joins.back().kind=kind;
            query.native_blocks[0].joins.back().condition=comparison_expression("<",test::query_column(query,1,"k"),test::query_column(query,2,"k"));
            test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")}});
            const std::string label=kind==NativeJoinKind::Left?"LEFT":kind==NativeJoinKind::Right?"RIGHT":"FULL";
            const auto l=empty_mask&1?"(SELECT * FROM "+left+" WHERE false)":left;
            const auto r=empty_mask&2?"(SELECT * FROM "+right+" WHERE false)":right;
            scenarios.push_back({"partitioned_"+label+"_empty_"+std::to_string(empty_mask),query,
                "SELECT l.k,l.v,r.v FROM "+l+" l "+label+" JOIN "+r+" r ON l.k<r.k"});
        }
    }
    const auto fallible_empty_file=root/"full-empty-build.parquet";
    db.query("COPY (SELECT NULL::BIGINT k,NULL::BIGINT v WHERE false) TO "+
        sql_string(fallible_empty_file.string())+" (FORMAT PARQUET)");
    tables.emplace("full_empty_build",TableDefinition({fallible_empty_file},schema));
    auto fallible_full=test::join_query_fixture(tables,"l","full_empty_build",NativeJoinKind::Full);
    fallible_full.native_blocks[0].joins.back().condition=comparison_expression("<",
        arithmetic_expression(ExpressionKind::Add,test::query_column(fallible_full,1,"k"),
            integer_expression(std::numeric_limits<int64_t>::max())),test::query_column(fallible_full,2,"k"));
    test::query_outputs(fallible_full,{{"lk",test::query_column(fallible_full,1,"k")},
        {"rk",test::query_column(fallible_full,2,"k")}});
    require_fallible_rejection(fallible_full);
    auto fallible_nonempty=fallible_full;
    fallible_nonempty.relational->relations[1]=test::join_query_fixture(tables,"l","r").relational->relations[1];
    require_fallible_rejection(fallible_nonempty);
    // A right occurrence matched by one left partition must not be emitted as
    // unmatched by another. Repeated files and duplicate rows retain bag identity.
    const auto full_l1=root/"full-l1.parquet",full_l2=root/"full-l2.parquet",full_r=root/"full-r.parquet";
    write(full_l1,"(2,20),(NULL,21)");write(full_l2,"(8,80),(8,80)");
    write(full_r,"(1,10),(5,50),(5,50),(9,90),(NULL,91)");
    tables.emplace("full_stream",TableDefinition({full_l1,full_l2},schema));
    tables.emplace("full_build",TableDefinition({full_r,full_r},schema));
    auto global_full=test::join_query_fixture(tables,"full_stream","full_build",NativeJoinKind::Full);
    global_full.native_blocks[0].joins.back().condition=comparison_expression("<",
        test::query_column(global_full,1,"k"),test::query_column(global_full,2,"k"));
    test::query_outputs(global_full,{{"lk",test::query_column(global_full,1,"k")},
        {"lv",test::query_column(global_full,1,"v")},{"rk",test::query_column(global_full,2,"k")},
        {"rv",test::query_column(global_full,2,"v")}});
    auto full_proof=build_native_physical_query(global_full,tables);
    unsigned nested=0,identity_branches=0;
    std::set<p::OutputRef> numbered_builds;
    for(const auto &entry:full_proof.plan.plan().nodes()) {
        if(entry.second->kind()!=p::PhysicalNodeKind::PartitionedNestedLoopJoin)continue;
        ++nested;
        const auto &node=dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*entry.second);
        check(node.parameters().type==p::JoinType::Left,
            "Full Join retained reverse nested-loop Anti and a second broadcast direction");
        const auto build=std::find_if(node.inputs().begin(),node.inputs().end(),
            [&](const auto &input){return input.port==node.parameters().replicated_port;});
        check(build!=node.inputs().end(),"Full Join lost its declared replicated build");
        auto numbered=build->producer;
        for(;;) {
            const auto &producer=full_proof.plan.plan().node(numbered.node);
            if(producer.kind()!=p::PhysicalNodeKind::PartitionLocal || producer.inputs().size()!=1)break;
            const auto &steps=dynamic_cast<const p::PartitionLocalNode &>(producer).parameters().steps;
            if(!std::all_of(steps.begin(),steps.end(),[](const auto &step){return step.kind==p::LocalStepKind::Project;}))break;
            numbered=producer.inputs().front().producer;
        }
        check(full_proof.plan.plan().node(numbered.node).kind()==p::PhysicalNodeKind::GlobalRank,
            "Full Join build did not originate in the native global numbering phase");
        numbered_builds.insert(numbered);
        // Projection is a separate native local node, so assert its one-column
        // marker output rather than interpreting a Join's internal columns.
        for(const auto &consumer:full_proof.plan.plan().nodes())
            if(consumer.second->outputs().front().columns.size()==1)
                for(const auto &input:consumer.second->inputs())if(input.producer.node==node.id())++identity_branches;
    }
    check(nested==2 && numbered_builds.size()==1 && identity_branches==1,
        "Full Join did not share numbered build input and isolate identity-only match transport");
    const auto full_expected="SELECT l.k,l.v,r.k,r.v FROM read_parquet(["+sql_string(full_l1.string())+","+
        sql_string(full_l2.string())+"]) l FULL JOIN read_parquet(["+sql_string(full_r.string())+","+
        sql_string(full_r.string())+"]) r ON l.k<r.k";
    scenarios.push_back({"full_global_match_ownership",global_full,full_expected});
    scenarios.push_back({"full_global_match_no_auto_broadcast",global_full,full_expected,false,pair_options});
    auto full_any=global_full;
    full_any.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::Or,{
        comparison_expression("<",test::query_column(full_any,1,"k"),test::query_column(full_any,2,"k")),
        comparison_expression("=",test::query_column(full_any,1,"v"),test::query_column(full_any,2,"v"))});
    scenarios.push_back({"full_global_any",full_any,full_expected+" OR l.v=r.v"});
    NativePlanningOptions unpruned_full;
    unpruned_full.optimizer.rules[NativeOptimizerRule::UnusedColumns]=false;
    unpruned_full.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
    scenarios.push_back({"full_global_unpruned",global_full,full_expected,false,unpruned_full});
    auto full_count=global_full;
    full_count.native_blocks[0].aggregation=true;
    full_count.native_blocks[0].aggregates={{"count_star",{TypeKind::BigInt},{}}};
    test::query_outputs(full_count,{{"n",test::aggregate_reference({TypeKind::BigInt},1)}});
    scenarios.push_back({"full_global_count",full_count,"SELECT count(*) FROM ("+full_expected+") t"});
    auto full_nonnull=full_null_extended;
    full_nonnull.native_blocks[0].joins.back().condition=comparison_expression("<",null_left,null_right);
    scenarios.push_back({"full_global_nonnull_null_extension",full_nonnull,
        "SELECT coalesce(l.k,r.k),CASE WHEN l.k IS NOT NULL THEN l.k ELSE r.k END FROM read_parquet("+
        sql_string(nonnull_left.string())+") l FULL JOIN read_parquet("+sql_string(nonnull_right.string())+") r ON l.k<r.k"});
    auto any_inner=non_equi;
    any_inner.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::Or,{
        comparison_expression("<",test::query_column(any_inner,1,"k"),test::query_column(any_inner,2,"k")),
        comparison_expression("=",arithmetic_expression(ExpressionKind::Add,test::query_column(any_inner,1,"v"),test::query_column(any_inner,2,"v")),integer_expression(110))});
    verify_cartesian_partitions(any_inner,tables);
    scenarios.push_back({"cartesian_any_inner",any_inner,"SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<r.k OR l.v+r.v=110",false,pair_options});
    auto computed=non_equi;
    computed.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::And,{
        comparison_expression("<",arithmetic_expression(ExpressionKind::Add,test::query_column(computed,1,"k"),test::query_column(computed,1,"v")),
            arithmetic_expression(ExpressionKind::Add,test::query_column(computed,2,"k"),test::query_column(computed,2,"v"))),
        comparison_expression("<>",test::query_column(computed,1,"v"),test::query_column(computed,2,"v"))});
    verify_cartesian_partitions(computed,tables);
    scenarios.push_back({"cartesian_computed_predicate",computed,"SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k+l.v<r.k+r.v AND l.v<>r.v",false,pair_options});
    auto cross=non_equi;cross.native_blocks[0].joins.back().condition=comparison_expression("=",integer_expression(1),integer_expression(1));
    scenarios.push_back({"partitioned_cross",cross,"SELECT l.k,l.v,r.v FROM "+left+" l CROSS JOIN "+right+" r"});
    verify_cartesian_partitions(cross,tables);
    scenarios.push_back({"cartesian_cross",cross,"SELECT l.k,l.v,r.v FROM "+left+" l CROSS JOIN "+right+" r",false,pair_options});
    auto grouped_non_equi=non_equi;
    auto &non_equi_block=grouped_non_equi.native_blocks[0];non_equi_block.aggregation=true;
    const auto group_key=test::query_column(grouped_non_equi,1,"k");
    non_equi_block.groups={group_key};
    non_equi_block.aggregates={{"sum",{TypeKind::Double},{cast_expression(test::query_column(grouped_non_equi,1,"v"),{TypeKind::Double})}}};
    test::query_outputs(grouped_non_equi,{{"k",group_key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
    scenarios.push_back({"non_equi_direct_shuffle_aggregate",grouped_non_equi,
        "SELECT l.k,sum(CAST(l.v AS DOUBLE)) FROM "+left+" l JOIN "+right+" r ON l.k<>r.k GROUP BY l.k"});
    auto repeated_source=test::join_query_fixture(tables,"l","l");
    repeated_source.native_blocks[0].joins.back().condition=comparison_expression("<>",
        test::query_column(repeated_source,1,"k"),test::query_column(repeated_source,2,"k"));
    test::query_outputs(repeated_source,{{"k",test::query_column(repeated_source,1,"k")},
        {"lv",test::query_column(repeated_source,1,"v")},{"rv",test::query_column(repeated_source,2,"v")}});
    verify_partitioned_non_equi(repeated_source,tables);
    verify_cartesian_partitions(repeated_source,tables);
    NativePlanningOptions cartesian_options;cartesian_options.auto_broadcast=false;
    scenarios.push_back({"cartesian_repeated_source",repeated_source,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+left+" r ON l.k<>r.k",false,cartesian_options});
    scenarios.push_back({"partitioned_non_equi_repeated_source",repeated_source,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+left+" r ON l.k<>r.k"});
    auto null_distinct=non_equi;
    null_distinct.native_blocks[0].joins.back().condition=scalar_expression("distinct_from",
        {test::query_column(null_distinct,1,"k"),test::query_column(null_distinct,2,"k")});
    verify_partitioned_non_equi(null_distinct,tables);
    verify_cartesian_partitions(null_distinct,tables);
    scenarios.push_back({"cartesian_null_distinct",null_distinct,"SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k IS DISTINCT FROM r.k",false,pair_options});
    scenarios.push_back({"partitioned_non_equi_null_distinct",null_distinct,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k IS DISTINCT FROM r.k"});
    for(const auto &side:{std::string("left"),std::string("right")}) {
        auto empty_join=test::join_query_fixture(tables,side=="left"?"empty":"l",side=="right"?"empty":"r");
        empty_join.native_blocks[0].joins.back().condition=comparison_expression("<",
            test::query_column(empty_join,1,"k"),test::query_column(empty_join,2,"k"));
        test::query_outputs(empty_join,{{"k",test::query_column(empty_join,1,"k")},
            {"lv",test::query_column(empty_join,1,"v")},{"rv",test::query_column(empty_join,2,"v")}});
        scenarios.push_back({"partitioned_non_equi_empty_"+side,empty_join,
            "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<r.k WHERE false",false,pair_options});
    }
    auto zero_non_equi=non_equi;zero_non_equi.native_blocks[0].has_slice=true;zero_non_equi.native_blocks[0].limit=0;
    scenarios.push_back({"partitioned_non_equi_zero",zero_non_equi,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<>r.k LIMIT 0"});
    auto fallible_non_equi=non_equi;
    fallible_non_equi.native_blocks[0].joins.back().condition=comparison_expression("<",
        test::query_column(fallible_non_equi,1,"k"),
        cast_expression(cast_expression(test::query_column(fallible_non_equi,2,"v"),{TypeKind::TinyInt}),{TypeKind::BigInt}));
    verify_partitioned_non_equi(fallible_non_equi,tables);
    auto unused_non_equi=fallible_non_equi;unused_non_equi.native_blocks[0].has_slice=true;unused_non_equi.native_blocks[0].limit=0;
    scenarios.push_back({"partitioned_non_equi_unreached_cast",unused_non_equi,
        "SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<CAST(r.v AS TINYINT) LIMIT 0"});
    auto null_extended = test::join_query_fixture(tables,"l","nn",NativeJoinKind::Left);
    auto right_key = *test::query_column(null_extended,2,"k"); right_key.nullable = true;
    null_extended.native_blocks[0].joins.back().condition = comparison_expression("=",
        test::query_column(null_extended,1,"k"),std::make_shared<const BoundExpression>(right_key));
    auto right_value = *test::query_column(null_extended,2,"v"); right_value.nullable = true;
    test::query_outputs(null_extended, {{"k",test::query_column(null_extended,1,"k")},
        {"rv",std::make_shared<const BoundExpression>(right_value)}});
    scenarios.push_back({"nonnull_null_extension",null_extended,"SELECT l.k,r.v AS rv FROM " + left +
        " l LEFT JOIN read_parquet(" + sql_string(nonnull_file.string()) + ") r ON l.k=r.k"});
    auto preserved = test::join_query_fixture(tables,"nn","l",NativeJoinKind::Left);
    test::query_outputs(preserved, {{"k",test::query_column(preserved,1,"k")},
        {"lv",test::query_column(preserved,1,"v")},{"rv",test::query_column(preserved,2,"v")}});
    scenarios.push_back({"nonnull_preserved",preserved,"SELECT l.k,l.v AS lv,r.v AS rv FROM read_parquet(" +
        sql_string(nonnull_file.string()) + ") l LEFT JOIN " + left + " r ON l.k=r.k"});
    return scenarios;
}
