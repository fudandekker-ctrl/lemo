#pragma once
#include "../../../frontend/duckdb/src/adapter.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/table/scan.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>

namespace {
namespace handoff {
namespace d = duckdb;

// Trusted, fixed-build test input only. A returns no catalog object, Binder,
// expression, connection or SQL text to B. The request contract is independent.
struct BoundRead {
    std::string bytes, environment;
    std::vector<std::string> names;
    d::vector<d::LogicalType> types;
};

BoundRead bind(const std::string &sql, const NativeFragmentSource &source, bool temporary = false) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    register_native_fragment_source(connection, source);
    auto ddl = connection.Query(temporary ? "CREATE TEMP TABLE orders(k BIGINT, v BIGINT)" :
        "CREATE TEMP VIEW orders AS SELECT * FROM lemo_fragment_input_1()");
    if (ddl->HasError()) throw std::runtime_error(ddl->GetError());
    d::Parser parser(*connection.context);
    parser.ParseQuery(sql);
    auto plan = test::bind_fragment(connection, std::move(parser.statements.at(0)), false);
    BoundRead result;
    result.environment = plan.binding_environment;
    result.types = plan.types;
    for (const auto &name : plan.names) result.names.push_back(name.GetIdentifierName());
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*plan.root, stream);
        result.bytes.assign(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
    });
    return result;
}

std::optional<native_query_detail::fragment::OptimizedRead> optimize(d::Connection &connection, const BoundRead &input,
        const NativeTaskSource &source, const TableDefinition &table, const StorageSchema &output,
        std::optional<uint64_t> expected_estimate = {}) {
    validate_native_binding_environment(connection, input.environment);
    if (input.names.size() != output.size() || input.types.size() != output.size())
        throw std::invalid_argument("output width");
    NativeLogicalPlan plan;
    plan.binding_environment = input.environment;
    plan.types = input.types;
    for (size_t i = 0; i < output.size(); ++i) {
        if (input.names[i] != output[i].name) throw std::invalid_argument("output position");
        if (!input.types[i].EqualsIncludingCollation(decode_duckdb_type(output[i].type)))
            throw std::invalid_argument("output type");
        plan.names.emplace_back(input.names[i]);
    }
    const auto proxy = native_source_definition(source);
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(input.bytes.data())),
            input.bytes.size());
        d::bound_parameter_map_t parameters;
        plan.root = d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream, *connection.context, parameters);
        if (stream.GetPosition() != input.bytes.size()) throw std::invalid_argument("trailing plan data");
        plan.root->ResolveOperatorTypes();
    });
    validate_native_fragment_inputs(connection, plan, {proxy});
    std::optional<native_query_detail::fragment::OptimizedRead> read;
    connection.context->RunFunctionInTransaction([&] {
        // Allocate every imported table index through B before the optimizer
        // generates more. No query reconstruction or statement binding in B.
        d::Planner planner(*connection.context);
        auto local = copy_native_logical_plan(*planner.binder, plan);
        planner.plan = std::move(local.root);
        planner.names = std::move(local.names);
        planner.types = std::move(local.types);
        const auto schema = logical_scalar_schema(output);
        read = native_query_detail::fragment::try_optimize_bound_read(planner, input.environment,
            native_query_detail::fragment::ProjectionRequest{table, schema});
        if (!read) return;
        if (expected_estimate) {
            // Inspect the optimizer's actual annotation before any call to
            // EstimateCardinality could recompute it from the live registry.
            const auto *scan = read->logical.root.get();
            while (scan->children.size() == 1) scan = scan->children.front().get();
            EXPECT_EQ(scan->type, d::LogicalOperatorType::LOGICAL_GET);
            EXPECT_TRUE(scan->has_estimated_cardinality);
            if (scan->has_estimated_cardinality) EXPECT_EQ(scan->estimated_cardinality, *expected_estimate);
        }
    });
    return read;
}

// The receiver decides eligibility from the LP. No graph, tasks,
// NativeQuery or SQL enter B. The catalog and public result are independent
// of the deserialized tree, even if the optimizer removes the scan.
std::optional<ExecutionPlan> expand(const BoundRead &input, const BoundRelation &relation,
        const TableCatalog &fixed, const StorageSchema &output, uint32_t partitions,
        const physical::SourceDomainSplitProvider &split, std::optional<uint64_t> estimate = {}) {
    const auto schema = logical_scalar_schema(output);
    const fragment_job_detail::ReadContract contract(relation, schema);
    d::DuckDB database(nullptr);
    d::Connection receiver(database);
    auto source = native_query_detail::bind_fixed_source(receiver, relation, fixed, false, {});
    auto read = optimize(receiver, input, source, fixed.at(relation.table), output, estimate);
    if (!read) return std::nullopt;
    FragmentReadProof proof;
    auto graph = native_query_detail::fragment::try_expand(receiver, *read, {std::move(source)}, fixed, schema,
        {partitions}, split, {}, contract.row_local(), &proof);
    if (graph) {
        validate_plan(*graph);
        contract.validate(*graph, partitions, proof.eliminated_scan);
    }
    return graph;
}
} // namespace handoff

class PlanHandoff : public DuckDBFragmentRead {
protected:
    static constexpr const char *projection_sql = "SELECT k, v AS a, v AS b FROM orders";

    static BoundRelation pinned_orders() {
        return {1, "orders", "orders", orders_definition()};
    }

    static NativeFragmentSource orders_proxy() {
        const auto source = pinned_orders();
        return native_source_definition({source.id, source.table, scalar_storage_schema(source.definition.schema)});
    }

    static NativeQuery frontend(const TableDefinition &table, const std::string &sql) {
        return duckdb_frontend::prepare_read(sql, [&](const auto &names) {
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }).query;
    }

    // Fixed, pre-authorized projection only. Delay the handoff until the
    // receiver's planning policy is known, without building a NativeQuery.
    std::optional<ExecutionPlan> try_projection(const TableCatalog &fixed, uint32_t partitions,
            const NativePlanningOptions &options, const PartitionFileSelectors &selectors,
            const std::function<handoff::BoundRead()> &transfer, unsigned &split_calls) {
        if (!application->fragment_policy_allows(partitions, options, selectors)) return std::nullopt;
        const auto provider = native_preparation_detail::fragment_split_provider(options, partitions);
        return handoff::expand(transfer(), pinned_orders(), fixed, expected, partitions,
            [&](physical::SourcePartitionDomain domain) {
                ++split_calls;
                return provider(domain);
            });
    }

    void compare(bool groups, const std::string &predicate, const std::string &expected_rows) {
        auto table = groups ? orders(true) : orders_definition();
        if (!groups) {
            table.files = {root / "left.parquet", root / "right.parquet"};
            const std::string rows[] = {"(1,4),(1,6),(2,10),(2,NULL),(3,NULL)",
                                        "(3,NULL),(4,12),(4,-1),(NULL,7),(0,50)"};
            for (size_t i = 0; i < table.files.size(); ++i) {
                const auto &file = table.files[i];
                oracle->query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + rows[i] +
                    ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET, FIELD_IDS {k:11, v:29})");
                auto &stats = table.file_statistics[file.string()];
                stats.data_bytes = fs::file_size(file);
                stats.rows = 5;
            }
        } else {
            // Only size is supplied by the manifest. Read row counts from
            // the real footer instead of asserting a known zero.
            table.file_statistics.at(table.files.front().string()).rows_known = false;
        }
        TableCatalog fixed{{"orders", table}};
        const auto partitions = groups ? 4u : 1u;
        NativePlanningOptions options;
        if (groups) {
            options.source_partition_bytes = 1;
            collect_managed_row_groups(fixed, 1, {});
            const auto &file = table.files.front().string();
            ASSERT_EQ(fixed.at("orders").file_row_groups.at(file).size(), 2u);
            ASSERT_EQ(fixed.at("orders").file_statistics.at(file).rows, 4096u);
        }
        const auto sql = std::string(projection_sql) + " WHERE " + predicate;
        fixed.at("orders").statistics.emplace().rows = groups ? 4096 : 10;
        unsigned calls = 0;
        const auto graph = try_projection(fixed, partitions, options, {},
            [&] { return handoff::bind(sql, orders_proxy()); }, calls);
        ASSERT_EQ(calls, 1u);
        ASSERT_TRUE(graph);
        ASSERT_NO_FATAL_FAILURE(check_splits(*graph, table, groups));
        // Neither the source proxy nor a valid DAG proves the request's
        // snapshot and field IDs. Cross-check both independently.
        auto changed = pinned_orders();
        ++changed.definition.snapshot->snapshot_id;
        const fragment_job_detail::ReadContract stale(changed, logical_scalar_schema(expected));
        EXPECT_THROW(stale.validate(*graph, partitions), std::invalid_argument);
        changed = pinned_orders();
        changed.definition.schema.at(1).id = 99;
        const fragment_job_detail::ReadContract other_field(changed, logical_scalar_schema(expected));
        EXPECT_THROW(other_field.validate(*graph, partitions), std::invalid_argument);
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("restored", *graph, expected_rows));

        // Compile the independent frontend control only after worker delivery.
        const auto query = frontend(table, sql);
        ASSERT_NO_FATAL_FAILURE(check_binding(query));
        const auto control = application->compile_fragment_job(query, fixed, partitions, [] {}, false, options);
        ASSERT_NO_FATAL_FAILURE(check_splits(control, table, groups));
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("control", control, expected_rows));
    }
};

TEST_F(PlanHandoff, BoundPlansAndSubmittedQueriesAgreeBeforeExpansion) {
    const auto table = orders(false);
    const TableCatalog fixed{{"orders", table}};
    const auto compare = [&](const std::string &sql, bool admitted, bool eliminated = false) {
        SCOPED_TRACE(sql);
        unsigned calls = 0;
        const auto split = [&](physical::SourcePartitionDomain domain) {
            ++calls;
            return physical::fixed_source_domain_partitions(domain);
        };
        // The in-process decision must precede wire conversion and agree
        // with the two independently bound controls below.
        for (const bool explain : {false, true}) {
            unsigned resolutions = 0, accepted = 0;
            const auto wire = duckdb_frontend::bind_read((explain ? "EXPLAIN " : "") + sql,
                [&](const auto &names) {
                    ++resolutions;
                    EXPECT_EQ(names, std::vector<std::string>{"orders"});
                    return std::vector<SourceBinding>{source_binding("orders", table)};
                }, [&](const duckdb_frontend::ProjectionBinding &binding) {
                    EXPECT_EQ(binding.plan.type, duckdb::LogicalOperatorType::LOGICAL_PROJECTION);
                    EXPECT_EQ(binding.explain, explain);
                    EXPECT_EQ(binding.output, logical_scalar_schema(expected));
                    if (!application->admits_bound_projection(binding.projection, binding.source, binding.output,
                            fixed, 1, {}, {})) return false;
                    ++accepted;
                    return true;
                });
            EXPECT_EQ(resolutions, 1u);
            EXPECT_EQ(accepted, unsigned(admitted));
            ASSERT_EQ(bool(wire), !admitted);
            if (wire) {
                EXPECT_EQ(wire->explain, explain);
                EXPECT_EQ(wire->output, wire->query.native_blocks.at(wire->query.native_root - 1).output_schema);
                EXPECT_EQ(encode_native_query(wire->query), encode_native_query(frontend(table, sql)));
            }
        }
        const auto input = handoff::bind(sql, orders_proxy());
        const auto graph = handoff::expand(input, pinned_orders(), fixed, expected, 1, split);
        EXPECT_EQ(bool(graph), admitted);
        EXPECT_EQ(calls, unsigned(admitted && !eliminated));

        calls = 0;
        const auto query = frontend(table, sql);
        FragmentReadProof proof;
        const bool candidate = application->is_fragment_candidate(query, fixed, 1, {}, {});
        const bool submitted = candidate && bool(try_compile_fragment_read(query, fixed, *runtime, 1, proof, split));
        EXPECT_EQ(submitted, admitted);
        EXPECT_EQ(bool(proof.validation), admitted);
        EXPECT_EQ(bool(proof.eliminated_scan), eliminated);
        EXPECT_EQ(calls, unsigned(admitted && !eliminated));
    };
    const std::string sql = projection_sql;
    compare(sql, true);
    compare("SELECT v AS k, k AS a, k AS b FROM orders", true);
    compare(sql + " WHERE (k < v OR k IS NULL) AND v IS NOT NULL", true);
    compare(sql + " WHERE 1 = 1", true);
    compare(sql + " WHERE v < 2147483648", true); // BIGINT literal against BIGINT
    compare(sql + " WHERE CAST(NULL AS BIGINT) IS NULL", true);
    compare(sql + " WHERE v = 2", false); // implicit cast before folding
    compare(sql + " WHERE CAST(v AS INTEGER) > 1", false);
    compare(sql + " WHERE abs(v) > k", false);
    compare("SELECT k, v AS a, v + k AS b FROM orders", false);
    compare(sql + " ORDER BY k LIMIT 1", false);
    compare(sql + " WHERE 1 = 0", true, true);
}

TEST_F(PlanHandoff, PreSubmissionChecksPolicyMappingAndPinnedIdentityWithoutDispatch) {
    auto table = orders(false);
    table.schema.back().nullable = false;
    TableCatalog fixed{{"orders", table}};
    unsigned offers = 0, callbacks = 0;
    const auto choose = [&](const NativePlanningOptions &options, const PartitionFileSelectors &selectors) {
        return duckdb_frontend::bind_read("SELECT v, k, v AS again FROM orders WHERE 1=0",
            [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
            [&](const duckdb_frontend::ProjectionBinding &binding) {
                ++offers;
                EXPECT_FALSE(binding.output.at(0).nullable);
                EXPECT_TRUE(binding.output.at(1).nullable);
                EXPECT_FALSE(binding.output.at(2).nullable);
                return application->admits_bound_projection(binding.projection, binding.source, binding.output,
                    fixed, 1, options, selectors);
            });
    };
    EXPECT_FALSE(choose({}, {}));
    for (const auto rule : {NativeOptimizerRule::FilterPushdown, NativeOptimizerRule::UnusedColumns}) {
        NativePlanningOptions disabled;
        disabled.optimizer.rules[rule] = false;
        EXPECT_TRUE(choose(disabled, {}));
    }
    PartitionFileSelectors pending;
    pending[{"orders", "k"}] = PartitionFileSelector{11, [&](const auto &) {
        ++callbacks;
        return std::set<std::string>{};
    }, table.snapshot};
    EXPECT_TRUE(choose({}, pending));
    EXPECT_EQ(callbacks, 0u);
    auto &receiver = fixed.at("orders");
    receiver.parquet_read_schema = scalar_storage_schema(receiver.schema);
    const auto mapped = choose({}, {});
    ASSERT_TRUE(mapped);
    EXPECT_FALSE(mapped->output.at(0).nullable);
    receiver.parquet_read_schema.clear();
    ++receiver.snapshot->snapshot_id;
    EXPECT_THROW(choose({}, {}), NativeQueryPlanningError);
    EXPECT_EQ(offers, 6u);
}

TEST_F(PlanHandoff, ReorderedAliasesUseTheOriginalFieldForNullability) {
    auto relation = pinned_orders();
    relation.definition.schema.back().nullable = false;
    auto table = relation.definition;
    table.files.push_back(root / "never-opened.parquet");
    const auto proxy = native_source_definition({relation.id, relation.table, scalar_storage_schema(table.schema)});
    const auto input = handoff::bind("SELECT v AS k, k AS a, v AS b FROM orders", proxy);
    auto output = expected;
    output.front().nullable = output.back().nullable = false;
    unsigned calls = 0;
    const auto expand = [&] {
        return handoff::expand(input, relation, {{"orders", table}}, output, 1,
            [&](physical::SourcePartitionDomain domain) {
                ++calls;
                return physical::fixed_source_domain_partitions(domain);
            });
    };
    ASSERT_TRUE(expand());
    output[1].nullable = false;
    EXPECT_FALSE(expand());
    output[1].nullable = true;
    table.parquet_read_schema = scalar_storage_schema(table.schema);
    EXPECT_FALSE(expand());
    EXPECT_EQ(calls, 1u);
}

TEST_F(PlanHandoff, PackedFilesKeepNonNullRows) {
    compare(false, "v IS NOT NULL",
        "SELECT * FROM (VALUES (1,4,4),(1,6,6),(2,10,10),(4,12,12),(4,-1,-1),(NULL,7,7),(0,50,50)) t(k,a,b)");
}

TEST_F(PlanHandoff, SameLayoutKeepsOppositePredicateAndDuplicates) {
    compare(false, "v IS NULL", "SELECT * FROM (VALUES (2,NULL,NULL),(3,NULL,NULL),(3,NULL,NULL)) t(k,a,b)");
}

TEST_F(PlanHandoff, NoMatchingRowsStillDeliverAnEmptyFile) {
    // Both columns contain NULL, never in the same row. Neither predicate
    // alone is empty, and the scan must still run with its original inputs.
    compare(false, "k IS NULL AND v IS NULL", "SELECT 1::BIGINT k, 2::BIGINT a, 2::BIGINT b WHERE FALSE");
}

TEST_F(PlanHandoff, SplitRowGroupsUseOneRestoredComputation) {
    compare(true, "v IS NOT NULL", "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(PlanHandoff, IdenticalPlanUsesEachReceiversScanEstimate) {
    const auto input = handoff::bind(projection_sql, orders_proxy());
    TableCatalog fixed{{"orders", orders(false)}};
    const auto split = native_preparation_detail::fragment_split_provider({}, 1);
    for (uint64_t rows : {10u, 4096u}) {
        SCOPED_TRACE(rows);
        fixed.at("orders").statistics.emplace().rows = rows;
        EXPECT_TRUE(handoff::expand(input, pinned_orders(), fixed, expected, 1, split, rows));
    }
}

TEST_F(PlanHandoff, OnlyExactReceiverBoundsEliminateTheScan) {
    // The same serialized predicate has no statistics from the sender.
    const std::string sql = std::string(projection_sql) + " WHERE v > 2147483648";
    const auto input = handoff::bind(sql, orders_proxy());
    TableCatalog fixed{{"orders", orders(false)}};
    auto &statistics = fixed.at("orders").statistics.emplace();
    statistics.rows = 4;
    auto &column = statistics.columns[29]; // v contains 2, 3, 3, NULL
    column.type = {LogicalTypeId::BigInt};
    column.minimum = 2;
    column.maximum = 3;
    column.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
    const auto query = frontend(orders_definition(), sql);
    for (const bool exact : {false, true}) {
        SCOPED_TRACE(exact);
        column.range_exact = exact;
        unsigned calls = 0;
        const auto split = [&](physical::SourcePartitionDomain domain) {
            ++calls;
            return physical::fixed_source_domain_partitions(domain);
        };
        const auto restored = handoff::expand(input, pinned_orders(), fixed, expected, 1, split);
        ASSERT_TRUE(restored);
        EXPECT_EQ(restored->stages.at(0).tasks.empty(), exact);
        EXPECT_EQ(calls, exact ? 0u : 1u);
        calls = 0;
        FragmentReadProof proof;
        const auto submitted = try_compile_fragment_read(query, fixed, *runtime, 1, proof, split);
        ASSERT_TRUE(submitted && proof.validation);
        EXPECT_EQ(submitted->stages.at(0).tasks.empty(), exact);
        EXPECT_EQ(bool(proof.eliminated_scan), exact);
        EXPECT_EQ(calls, exact ? 0u : 1u);
    }
}

TEST_F(PlanHandoff, PolicyDeclinesBeforeTransferAndLeavesPendingPruningUntouched) {
    const TableCatalog fixed{{"orders", orders(false)}};
    unsigned transfers = 0, splits = 0, callbacks = 0;
    const auto transfer = [&] {
        ++transfers;
        return handoff::bind(projection_sql, orders_proxy());
    };
    PartitionFileSelectors selectors;
    selectors[{"orders", "k"}] = PartitionFileSelector{11, [&](const std::set<int64_t> &) {
        ++callbacks;
        return std::set<std::string>{};
    }, fixed.at("orders").snapshot};
    EXPECT_THROW(try_projection(fixed, 0, {}, selectors, transfer, splits), std::invalid_argument);
    EXPECT_FALSE(try_projection(fixed, 1, {}, selectors, transfer, splits));
    NativePlanningOptions pending;
    pending.partition_files = selectors;
    EXPECT_FALSE(try_projection(fixed, 1, pending, {}, transfer, splits));
    for (const auto rule : {NativeOptimizerRule::FilterPushdown, NativeOptimizerRule::UnusedColumns}) {
        SCOPED_TRACE(static_cast<int>(rule));
        NativePlanningOptions disabled;
        disabled.optimizer.rules[rule] = false;
        EXPECT_FALSE(try_projection(fixed, 1, disabled, {}, transfer, splits));
    }
    NativePlanningOptions layout;
    layout.source_layout = [&](const std::string &, const TableDefinition &) {
        ++callbacks;
        return std::optional<NativeSourceLayout>{};
    };
    EXPECT_FALSE(try_projection(fixed, 1, layout, {}, transfer, splits));
    NativePlanningOptions single;
    single.single_source_partition = true;
    EXPECT_FALSE(try_projection(fixed, 1, single, {}, transfer, splits));
    EXPECT_EQ(callbacks, 0u);
    ASSERT_EQ(transfers, 0u);
    ASSERT_EQ(splits, 0u);

    // Join order does not constrain a single-table projection.
    NativePlanningOptions allowed;
    allowed.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    const auto graph = try_projection(fixed, 1, allowed, {}, transfer, splits);
    ASSERT_TRUE(graph);
    EXPECT_EQ(transfers, 1u);
    EXPECT_EQ(splits, 1u);
    ASSERT_NO_FATAL_FAILURE(check_splits(*graph, fixed.at("orders"), false));
}

TEST_F(PlanHandoff, OptimizedEmptyKeepsTypedResultWithoutRequestingSplits) {
    const auto input = handoff::bind(std::string(projection_sql) + " WHERE 1 = 0", orders_proxy());
    TableCatalog fixed{{"orders", orders(false)}};
    unsigned transfers = 0, calls = 0;
    const auto graph = try_projection(fixed, 1, {}, {}, [&] {
        ++transfers;
        return input;
    }, calls);
    ASSERT_TRUE(graph);
    ASSERT_EQ(graph->stages.size(), 1u);
    EXPECT_TRUE(graph->stages.front().tasks.empty());
    EXPECT_EQ(result_schema(*graph), expected);
    EXPECT_EQ(transfers, 1u);
    EXPECT_EQ(calls, 0u);

    // A constant predicate cannot hide a stale request or wrong output.
    const auto provider = native_preparation_detail::fragment_split_provider({}, 1);
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return provider(domain);
    };
    auto wrong = expected;
    wrong.back().type = {StorageTypeId::Integer};
    EXPECT_THROW(handoff::expand(input, pinned_orders(), fixed, wrong, 1, split), std::invalid_argument);
    for (const bool snapshot : {true, false}) {
        auto stale = pinned_orders();
        if (snapshot) ++stale.definition.snapshot->snapshot_id;
        else ++stale.definition.schema.back().id;
        try {
            handoff::expand(input, stale, fixed, expected, 1, split);
            FAIL() << "stale binding accepted";
        } catch (const NativeQueryPlanningError &error) {
            EXPECT_EQ(error.phase, "source_binding");
            EXPECT_EQ(error.code, snapshot ? "stale_source_snapshot" : "stale_source_signature");
        }
    }
    EXPECT_EQ(calls, 0u);
}

TEST_F(PlanHandoff, MissingSplitFailsAndFreshExpansionKeepsProviderTaskIds) {
    const auto input = handoff::bind(projection_sql, orders_proxy());
    const TableCatalog fixed{{"orders", orders(false)}};
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    const auto provider = native_preparation_detail::fragment_split_provider(options, 2);
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        auto tasks = provider(domain);
        if (tasks.size() != 2) throw std::logic_error("expected unpacked inputs");
        tasks[0].id = 19;
        tasks[1].id = 7;
        if (calls == 1) tasks.pop_back();
        return tasks;
    };
    EXPECT_THROW(handoff::expand(input, pinned_orders(), fixed, expected, 2, split), physical::InvalidPhysicalPlan);
    ASSERT_EQ(calls, 1u);
    const auto graph = handoff::expand(input, pinned_orders(), fixed, expected, 2, split);
    ASSERT_EQ(calls, 2u);
    ASSERT_TRUE(graph);
    const auto &tasks = graph->stages.at(0).tasks;
    ASSERT_EQ(tasks.size(), 2u);
    EXPECT_EQ(tasks[0].id, 19u);
    EXPECT_EQ(tasks[1].id, 7u);
    ASSERT_NO_FATAL_FAILURE(expect_local_delivery("unpacked", *graph,
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3),(2,NULL,NULL)) t(k,a,b)"));
}

TEST_F(PlanHandoff, ReceiverRequiresLocalSourceAndMatchingOutput) {
    const NativeTaskSource source{1, "orders", scalar_storage_schema(orders_definition().schema)};
    const auto proxy = native_source_definition(source);
    const auto temporary = handoff::bind(projection_sql, proxy, true);
    const auto good = handoff::bind(projection_sql, proxy);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    register_native_fragment_source(receiver, proxy);
    try {
        handoff::optimize(receiver, temporary, source, orders_definition(), expected);
        FAIL() << "A's temporary table unexpectedly resolved in B";
    } catch (const duckdb::Exception &error) {
        const duckdb::ErrorData data(error);
        ASSERT_EQ(data.Type(), duckdb::ExceptionType::CATALOG) << error.what();
        EXPECT_EQ(data.ExtraInfo().at("error_subtype"), "MISSING_ENTRY");
        EXPECT_EQ(data.ExtraInfo().at("name"), "orders");
    }
    auto wrong = good;
    std::swap(wrong.names[1], wrong.names[2]);
    EXPECT_THROW(handoff::optimize(receiver, wrong, source, orders_definition(), expected), std::invalid_argument);
    auto port = source;
    ++port.port;
    EXPECT_THROW(handoff::optimize(receiver, good, port, orders_definition(), expected), std::invalid_argument);
    ASSERT_TRUE(handoff::optimize(receiver, good, source, orders_definition(), expected).has_value());
}

TEST_F(PlanHandoff, SemanticEnvironmentMismatchPrecedesOptimization) {
    const NativeTaskSource source{1, "orders", scalar_storage_schema(orders_definition().schema)};
    const auto proxy = native_source_definition(source);
    const auto input = handoff::bind(projection_sql, proxy);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    register_native_fragment_source(receiver, proxy);
    ASSERT_FALSE(receiver.Query("SET default_order = 'DESC'")->HasError());
    EXPECT_THROW(handoff::optimize(receiver, input, source, orders_definition(), expected), std::invalid_argument);
    ASSERT_FALSE(receiver.Query("RESET default_order")->HasError());
    ASSERT_TRUE(handoff::optimize(receiver, input, source, orders_definition(), expected).has_value());
}
} // namespace
