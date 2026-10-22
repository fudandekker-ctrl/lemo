#include "cspark/expression.hpp"
#include "cspark/executor.hpp"
#include "cspark/sql.hpp"
#include "cspark/table.hpp"
#include <functional>
#include <iostream>
#include <unistd.h>

using namespace cspark;
namespace fs = std::filesystem;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid binding accepted");
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-frontend-" + std::to_string(getpid()));
    try {
        const Schema schema{{11, "value\"quoted", {}, true}, {27, "other", {}, false},
                            {49, "text", {TypeKind::Varchar}, true}};
        validate_schema(schema);
        auto left = bind_column(1, "src", schema, "value\"quoted");
        auto right = bind_column(2, "src2", schema, "value\"quoted");
        check(left->column_id == right->column_id && left->relation_id != right->relation_id,
              "self join lost relation identity");
        check(left->nullable && left->type == DataType{}, "column type/nullability lost");
        auto comparison = comparison_expression(">=", left, integer_expression(10));
        check(comparison->nullable && comparison->type == DataType{TypeKind::Boolean}, "comparison typing failed");
        auto test = null_test_expression(left, true);
        check(!test->nullable, "IS NOT NULL can never return NULL");
        rejects([&] { comparison_expression("=", left, bind_column(1, "src", schema, "text")); });
        rejects([&] { boolean_expression(ExpressionKind::And, {left, comparison}); });
        rejects([&] { bind_column(1, "src", schema, "missing"); });
        rejects([&] { auto invalid = schema; invalid[1].id = 11; validate_schema(invalid); });
        rejects([&] { auto invalid = schema; invalid[1].name = invalid[0].name; validate_schema(invalid); });
        rejects([&] { type_sql({TypeKind::Decimal, 39, 0}); });
        rejects([&] { type_sql({TypeKind::Decimal, 10, 11}); });
        check(type_sql({TypeKind::Date}) == "DATE" && type_sql({TypeKind::Integer}) == "INTEGER", "new SQL types");
        rejects([&] { date_expression("1900-02-29"); });
        rejects([&] { date_expression("2024-02-30"); });
        rejects([&] { date_expression("2024-01-01' OR true"); });
        check(expression_sql(date_expression("2000-02-29")) == "DATE '2000-02-29'", "leap date");
        rejects([&] { decimal_expression("1.2e3"); });
        rejects([&] { multiply_expression(decimal_expression("0.00000000000000000001"), decimal_expression("0.00000000000000000001")); });
        const auto product = multiply_expression(decimal_expression("1.25"), decimal_expression("0.06"));
        check(product->type == DataType{TypeKind::Decimal,6,4} && sum_type(product->type) == DataType{TypeKind::Decimal,38,4}, "decimal scale lost");
        DuckDBExecutor executor((root / "spill").string());
        const auto wide_product = multiply_expression(decimal_expression("9999999999999.99"), decimal_expression("99.99"));
        int64_t wide_equal = 0;
        executor.query("SELECT CAST((" + expression_sql(wide_product) + " = 999899999999999.0001::DECIMAL(38,4)) AS BIGINT)",
            [&](duckdb_data_chunk chunk) { wide_equal = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0))); return true; });
        check(wide_equal == 1, "wide multiplication overflowed or rounded a representable result");
        const auto product_overflow = multiply_expression(decimal_expression("12345678901234567890.00"), decimal_expression("12345678901234567890.00"));
        rejects([&] { executor.query("SELECT " + expression_sql(product_overflow)); });
        const auto overflow_add = add_expression(decimal_expression("9999999999999999999999999999999999999.0"), integer_expression(1));
        rejects([&] { executor.query("SELECT " + expression_sql(overflow_add)); });
        rejects([&] { add_expression(date_expression("2000-01-01"), integer_expression(1)); });
        auto expression = boolean_expression(ExpressionKind::Or, {comparison, null_test_expression(left, false)});
        int64_t rows = 0;
        executor.query("SELECT COUNT(*)::BIGINT FROM (VALUES (NULL::BIGINT),(5),(10),(20)) src(\"value\"\"quoted\") WHERE " +
                       expression_sql(expression), [&](duckdb_data_chunk chunk) {
            rows = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
            return true;
        });
        check(rows == 3, "typed expression changed NULL/boolean/quoted identifier semantics");
        TableDefinition typed_empty; typed_empty.empty_source = true;
        typed_empty.schema = {{1,"d",{TypeKind::Date}},{2,"n",{TypeKind::Integer}},{3,"x",{TypeKind::Decimal,15,2}}};
        TableCatalog numeric_catalog{{"numbers",typed_empty}};
        check(compile_sql("SELECT SUM(x*x) FROM numbers WHERE d = DATE '2000-02-29' AND n BETWEEN 1 AND 3", numeric_catalog).stages.size() == 2, "typed aggregation lowering");
        rejects([&] { bind_sql("SELECT SUM(x*x) FROM numbers WHERE d = DATE '1900-02-29'", numeric_catalog); });
        rejects([&] { bind_sql("SELECT SUM(x*x) FROM numbers WHERE d = CAST('2000-01-01' AS date[])", numeric_catalog); });
        rejects([&] { bind_sql("SELECT SUM(d) FROM numbers", numeric_catalog); });
        rejects([&] { bind_sql("SELECT SUM(x/x) FROM numbers", numeric_catalog); });
        const auto charge = bind_sql("SELECT SUM(x*(1-x)*(1+x)) AS charge FROM numbers", numeric_catalog);
        check(charge.output_schema[0].type == DataType{TypeKind::Decimal,38,6}, "Q1 charge scale lost");
        const auto q1_expression = expression_sql(charge.projections[0].expression);
        executor.query("CREATE TABLE arithmetic_values(x DECIMAL(15,2))");
        executor.query("INSERT INTO arithmetic_values VALUES (0.06),(0.06),(NULL),(-1.25),(100.01)");
        int64_t arithmetic_delta = -1;
        executor.query("SELECT COUNT(*)::BIGINT FROM arithmetic_values s WHERE (" + q1_expression +
            ") IS DISTINCT FROM (x*(1-x)*(1+x))", [&](duckdb_data_chunk chunk) {
                arithmetic_delta = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0))); return true;
            });
        check(arithmetic_delta == 0, "nested Q1 arithmetic changed exact values/NULLs");


        TableCatalog catalog{{"t", {root / "source.parquet"}}};
        auto plan = compile_sql("SELECT user_id FROM t WHERE amount > 10 OR amount IS NULL", catalog, 4);
        check(plan.stages[0].input_schema == raw_schema(), "physical plan lost schema");
        auto malformed = plan;
        malformed.stages[0].output_schema[0].id = 0;
        rejects([&] { validate_plan(malformed); });
        check(describe_plan(plan).find("1:") != std::string::npos, "EXPLAIN lost column IDs");
        TableDefinition destination;
        destination.schema = {{17, "destination_id", {}, false}, {29, "destination_value", {}, true}};
        destination.snapshot = SourceSnapshot{"table-target", 3, (root / "target.metadata.json").string(), 42};
        catalog["destination"] = destination;
        const auto inserted = bind_insert_sql("INSERT INTO destination (destination_value,destination_id) SELECT user_id,amount FROM t", catalog);
        check(inserted.input_ordinals == std::vector<size_t>({1, 0}) && inserted.target_schema[0].id == 17 &&
            inserted.target_snapshot.catalog_revision == 3, "INSERT lost target identity or ordinal mapping");
        const auto insert_plan = compile_insert_sql("INSERT INTO destination SELECT user_id,amount FROM t", catalog, 3);
        check(insert_plan.execution.stages.back().operation == TaskOperation::WriteTable &&
            insert_plan.execution.stages.back().output_schema == destination.schema, "INSERT sink not lowered");
        const auto aggregate_insert = compile_insert_sql(
            "INSERT INTO destination SELECT user_id,COUNT(*) FROM t GROUP BY user_id", catalog, 3);
        check(aggregate_insert.execution.stages.size() == 3 &&
            aggregate_insert.execution.stages.back().tasks.size() == 3 &&
            aggregate_insert.execution.stages.back().tasks[0].inputs[0].producer->stage_id == 1,
            "INSERT must follow aggregate reducers");
        const auto join_insert = compile_insert_sql(
            "INSERT INTO destination SELECT l.user_id AS id,r.amount AS value FROM t l INNER JOIN t r ON l.user_id=r.user_id", catalog, 3);
        check(join_insert.execution.stages.size() == 4 &&
            join_insert.execution.stages.back().tasks[0].inputs[0].producer->stage_id == 2,
            "INSERT must follow join output");
        for (const auto &sql : {
            "INSERT INTO destination SELECT user_id FROM t",
            "INSERT INTO destination (destination_id) SELECT user_id FROM t",
            "INSERT INTO destination (destination_id,destination_id) SELECT user_id,amount FROM t",
            "INSERT INTO destination (destination_id,unknown) SELECT user_id,amount FROM t",
            "INSERT INTO destination VALUES (1,2)",
            "INSERT INTO destination DEFAULT VALUES",
            "INSERT INTO destination SELECT user_id,amount FROM t RETURNING *",
            "INSERT INTO destination SELECT user_id,amount FROM t ON CONFLICT DO NOTHING",
            "INSERT INTO destination OVERRIDING SYSTEM VALUE SELECT user_id,amount FROM t",
            "INSERT INTO public.destination SELECT user_id,amount FROM t",
            "INSERT INTO destination SELECT SUM(user_id),amount FROM t GROUP BY amount",
            "INSERT INTO missing SELECT user_id,amount FROM t",
            "INSERT INTO destination SELECT * FROM t; SELECT * FROM t"})
            rejects([&] { bind_insert_sql(sql, catalog); });
        const auto broadcast_sql = "SELECT l.user_id AS id,r.amount AS value FROM t l INNER JOIN t r ON l.user_id=r.user_id";
        auto broadcast = compile_sql(broadcast_sql, catalog, 4, JoinStrategy::BroadcastRight);
        check(broadcast.stages[1].operation == TaskOperation::BroadcastRows && broadcast.stages[2].tasks.size() == 1,
            "broadcast plan creates empty probe tasks");
        auto bad_broadcast = broadcast; bad_broadcast.stages[1].tasks[0].output_partition = 1;
        rejects([&] { validate_plan(bad_broadcast); });
        bad_broadcast = broadcast; bad_broadcast.stages[2].tasks[0].left_input_count = 2;
        rejects([&] { validate_plan(bad_broadcast); });
        rejects([&] { compile_sql("SELECT * FROM t", catalog, 4, JoinStrategy::BroadcastRight); });
        const auto broadcast_insert = compile_insert_sql(
            "INSERT INTO destination SELECT l.user_id AS id,r.amount AS value FROM t l JOIN t r ON l.user_id=r.user_id",
            catalog, 4, JoinStrategy::BroadcastRight);
        check(broadcast_insert.execution.stages.back().operation == TaskOperation::WriteTable &&
            broadcast_insert.execution.stages[1].operation == TaskOperation::BroadcastRows, "INSERT lost broadcast strategy");
        auto unpinned = catalog; unpinned["destination"].snapshot.reset();
        rejects([&] { bind_insert_sql("INSERT INTO destination SELECT * FROM t", unpinned); });
        catalog["destination"].schema[0].id = 88;
        check(inserted.target_schema[0].id == 17, "bound INSERT target aliases catalog state");
        TableCatalog typed{{"items", TableDefinition({root / "items.parquet"},
            {{5, "id", {}, false}, {8, "label", {TypeKind::Varchar}, true}})}};
        const auto logical = bind_sql("SELECT label AS title, id FROM items WHERE id >= 10", typed);
        check(logical.output_schema[0].type == DataType{TypeKind::Varchar} && !logical.output_schema[1].nullable,
              "catalog types/nullability not used by binder");
        check(logical.projections[0].expression->column_id == 8 && logical.projections[1].expression->column_id == 5,
              "catalog field IDs not bound");
        typed["items"].schema[0].name = "changed";
        validate_logical_plan(logical);
        check(logical.relations[0].definition.schema[0].name == "id", "bound plan aliases mutable catalog state");
        const auto typed_plan = lower_logical_plan(logical);
        check(typed_plan.stages[0].operation == TaskOperation::ScanProject &&
              typed_plan.stages[0].output_schema == logical.output_schema, "typed scan not lowered");
        rejects([&] { bind_sql("SELECT SUM(label) FROM items", typed); });
        rejects([&] { bind_sql("SELECT label FROM items WHERE label > 1", typed); });
        const auto count_plan = bind_sql("SELECT COUNT(*) AS n FROM t", catalog);
        check(!count_plan.output_schema[0].nullable && count_plan.output_schema[0].type == DataType{}, "COUNT binding type");
        const auto sum_plan = bind_sql("SELECT SUM(user_id) AS total FROM t", catalog);
        check(sum_plan.output_schema[0].type == DataType{TypeKind::Decimal, 38, 0} && sum_plan.output_schema[0].nullable, "SUM binding type");
        auto stale = bind_sql("SELECT user_id FROM t", catalog);
        stale.relations[0].definition.schema[0].id = 42;
        rejects([&] { validate_logical_plan(stale); });
        check(describe_logical_plan(logical).find("filter") != std::string::npos, "logical EXPLAIN lacks filter");
        const auto data = root / "typed 'input'.parquet", empty = root / "empty.parquet", bad = root / "bad.parquet";
        executor.query("COPY (SELECT 1::BIGINT AS id, 'text'::VARCHAR AS label, TRUE AS enabled, 1.25::DECIMAL(12,2) AS price) TO " + sql_string(data.string()) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT * FROM read_parquet(" + sql_string(data.string()) + ") WHERE false) TO " + sql_string(empty.string()) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT 1::DOUBLE AS id) TO " + sql_string(bad.string()) + " (FORMAT PARQUET)");
        auto discovered = discover_parquet_table({data, empty, data});
        check(discovered.files.size() == 3 && discovered.schema.size() == 4 && discovered.schema[0].nullable &&
              discovered.schema[1].type == DataType{TypeKind::Varchar} &&
              discovered.schema[2].type == DataType{TypeKind::Boolean} &&
              discovered.schema[3].type == DataType{TypeKind::Decimal,12,2}, "schema discovery lost types or duplicate files");
        check(discovered.statistics && discovered.statistics->rows == 2 &&
            discovered.statistics->data_bytes == fs::file_size(data) * 2 + fs::file_size(empty), "statistics lost bag multiplicity or empty file bytes");
        TableStatistics overflow{UINT64_MAX, 0};
        rejects([&] { add_statistics(overflow, {1, 0}); });
        TableCatalog automatic{{"probe", {root / "source.parquet"}}, {"build", {root / "source.parquet"}}};
        const std::string auto_sql = "SELECT l.user_id AS id,r.amount AS value FROM probe l JOIN build r ON l.user_id=r.user_id";
        auto choose = [&] { return compile_sql(auto_sql, automatic, 16, JoinStrategy::Auto); };
        check(choose().stages[1].operation == TaskOperation::HashProject, "missing statistics broadcast");
        automatic["build"].statistics = TableStatistics{100000, 8388608};
        check(choose().stages[1].operation == TaskOperation::BroadcastRows &&
            describe_plan(choose()).find("right_stored_bytes=8388608") != std::string::npos, "auto threshold or EXPLAIN wrong");
        automatic["build"].statistics->rows = 100001;
        check(choose().stages[1].operation == TaskOperation::HashProject, "row cap ignored");
        automatic["build"].statistics = TableStatistics{1, 8388609};
        check(choose().stages[1].operation == TaskOperation::HashProject, "byte cap ignored");
        automatic["build"].statistics = TableStatistics{1, 8388608};
        automatic["probe"].files.assign(9, root / "source.parquet");
        check(choose().stages[1].operation == TaskOperation::HashProject, "broadcast transfer cap ignored");
        automatic["probe"].files.resize(8);
        check(choose().stages[1].operation == TaskOperation::BroadcastRows, "transfer boundary rejected");
        automatic["probe"].files.resize(9, root / "source.parquet");
        auto capped_fanout = compile_sql(auto_sql, automatic, 8, JoinStrategy::Auto);
        check(capped_fanout.stages[1].operation == TaskOperation::BroadcastRows &&
              capped_fanout.stages.back().tasks.size() == 8 &&
              describe_plan(capped_fanout).find("probe_tasks=8") != std::string::npos,
              "Auto counted source files instead of actual probe partitions");
        automatic["build"].statistics = TableStatistics{1, (64ULL * 1024 * 1024) / 9};
        check(choose().stages[1].operation == TaskOperation::BroadcastRows &&
              choose().stages.back().tasks.size() == 9, "rounded transfer boundary rejected");
        ++automatic["build"].statistics->data_bytes;
        check(choose().stages[1].operation == TaskOperation::HashProject,
              "one-byte excess over rounded broadcast transfer budget accepted");
        automatic["build"].statistics = TableStatistics{1, UINT64_MAX};
        check(choose().stages[1].operation == TaskOperation::HashProject,
              "extreme stored bytes overflowed Auto decision");
        check(compile_sql("SELECT * FROM probe", automatic, 2, JoinStrategy::Auto).stages[0].operation == TaskOperation::ScanProject,
            "auto rejects nonjoin query");
        rejects([&] { discover_parquet_table({bad}); });
        rejects([&] { discover_parquet_table({data, root / "missing"}); });
        const auto reordered = root / "reordered.parquet";
        executor.query("COPY (SELECT label,id,enabled,price FROM read_parquet(" + sql_string(data.string()) + ")) TO " + sql_string(reordered.string()) + " (FORMAT PARQUET)");
        rejects([&] { discover_parquet_table({data, reordered}); });
        auto aggregate_physical = compile_sql("SELECT SUM(user_id) AS total FROM t", catalog, 4);
        // Recovery preserves the bound graph, including exact schemas and pinned snapshots.
        const std::string recovery_query = "query-quoted\"\\identity";
        auto pinned = typed_plan;
        pinned.snapshots = {{"table-1", 17, "s3://bucket/metadata/v17.json", INT64_MAX}};
        pinned.strategy_reason = "fixed snapshot\nwith quoted \"reason\"";
        pinned.stages[0].tasks[0].inputs = {{ {}, {}, "s3://bucket/data/part.parquet", false }};
        auto hdfs = pinned; hdfs.stages[0].tasks[0].inputs[0].uri = "hdfs://namenode:9870/warehouse/part.parquet";
        auto empty_plan = pinned; empty_plan.stages[0].tasks[0].inputs = {{{}, {}, {}, true}};
        for (const auto &original : {plan, typed_plan, aggregate_physical, broadcast,
                                    insert_plan.execution, broadcast_insert.execution, pinned, hdfs, empty_plan,
                                    scan_plan({root / "source.parquet"}), aggregate_plan({root / "source.parquet"}),
                                    inner_join_plan({root / "a.parquet"}, {root / "b.parquet"})}) {
            const auto wire = encode_plan(original, recovery_query);
            const auto restored = decode_plan(wire, recovery_query);
            check(encode_plan(restored, recovery_query) == wire && describe_plan(restored) == describe_plan(original),
                  "saved plan lost graph/schema/snapshot information");
        }
        const auto checkpoint = root / "execution.plan";
        save_plan(checkpoint, pinned, recovery_query);
        check(encode_plan(load_plan(checkpoint, recovery_query), recovery_query) == encode_plan(pinned, recovery_query),
              "durable plan differs from bound plan");
        rejects([&] { save_plan(checkpoint, pinned, recovery_query); });
        rejects([&] { load_plan(checkpoint, "another-query"); });
        const auto wire = encode_plan(pinned, recovery_query);
        rejects([&] { decode_plan(wire + "unexpected", recovery_query); });
        rejects([&] { decode_plan(wire.substr(0, wire.size() / 2), recovery_query); });
        rejects([&] { decode_plan(wire + std::string(1, '\0'), recovery_query); });
        rejects([&] { decode_plan(std::string(8 * 1024 * 1024 + 1, ' '), recovery_query); });
        const auto corrupt = [&](std::string value, const std::string &from, const std::string &to) {
            const auto pos = value.find(from); check(pos != std::string::npos, "missing corruption target");
            value.replace(pos, from.size(), to); rejects([&] { decode_plan(value, recovery_query); });
        };
        corrupt(wire, "CSPARK_EXECUTION_PLAN 2", "CSPARK_EXECUTION_PLAN 3");
        corrupt(wire, "partitions ", "partitions -");
        corrupt(wire, "stages 1", "stages 10001");
        corrupt(wire, "scan_project", "unknown_operation");
        corrupt(wire, "result 0", "result 4294967296");
        corrupt(wire, "snapshot ", "snapshot unquoted");
        auto edge_wire = encode_plan(aggregate_physical, recovery_query);
        corrupt(edge_wire, "producer 0", "producer 999");
        auto cycle = aggregate_physical;
        cycle.stages[0].tasks[0].inputs = {{{}, ProducerPartition{0, 0, 0}, {}, false}};
        rejects([&] { encode_plan(cycle, recovery_query); });
        TaskSpec hash_task;
        hash_task.identity = {"hash-protocol", 0, 0, 0};
        hash_task.operation = TaskOperation::HashProject;
        hash_task.inputs = {{root / "source.parquet", 1}};
        hash_task.output_directory = root / "hash-output";
        hash_task.local_sql = aggregate_physical.stages[0].local_sql;
        hash_task.input_schema = aggregate_physical.stages[0].input_schema;
        hash_task.output_schema = aggregate_physical.stages[0].output_schema;
        hash_task.partition_key = aggregate_physical.stages[0].partition_key;
        hash_task.partition_count = 4;
        const auto encoded = encode_task_spec(hash_task);
        const auto decoded = decode_task_spec(encoded);
        check(decoded.partition_key == "__key" && decoded.output_schema == hash_task.output_schema,
              "hash partition contract lost on wire");
        hash_task.partition_key = "missing";
        rejects([&] { encode_task_spec(hash_task); });
        auto wrong_rule = encoded;
        const auto rule_pos = wrong_rule.find("duckdb_hash_1_4_3");
        check(rule_pos != std::string::npos, "missing pinned hash rule");
        wrong_rule.replace(rule_pos, 17, "unrecognized_hash");
        rejects([&] { decode_task_spec(wrong_rule); });
        std::cout << "PASS column identity, type checks, nullable expressions, SQL lowering and physical schema validation\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
    fs::remove_all(root);
}
