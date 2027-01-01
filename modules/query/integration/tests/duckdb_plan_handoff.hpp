#pragma once
#include "../../../frontend/duckdb/src/adapter.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/table/scan.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>

namespace {
class PlanHandoff : public DuckDBFragmentRead {
protected:
    static constexpr const char *projection_sql = "SELECT k, v AS a, v AS b FROM orders";

    static NativeQuery frontend(const TableDefinition &table, const std::string &sql) {
        return duckdb_frontend::prepare_read(sql, [&](const auto &names) {
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }).query;
    }

    // Only the owned projection survives frontend connection destruction.
    // Capture and compatibility encoding are mutually exclusive.
    std::shared_ptr<const BoundProjectionRead> capture(const std::string &sql, const TableCatalog &fixed,
            uint32_t partitions = 1, const NativePlanningOptions &options = {},
            const PartitionFileSelectors &selectors = {}) {
        std::shared_ptr<const BoundProjectionRead> result;
        unsigned resolutions = 0;
        const auto wire = duckdb_frontend::bind_read(sql, [&](const auto &names) {
            ++resolutions;
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{source_binding("orders", fixed.at("orders"))};
        }, [&](const duckdb_frontend::ProjectionBinding &binding) {
            EXPECT_FALSE(result);
            result = application->try_capture_projection(binding.plan, binding.environment, binding.projection,
                binding.source, binding.output, fixed, partitions, options, selectors);
            return bool(result);
        });
        EXPECT_EQ(resolutions, 1u);
        EXPECT_NE(bool(result), bool(wire));
        return result;
    }

    enum class ScopedCase { Packed, ExplainGroups, Denied, Stale, Disabled, Mapped, Cancel, Abandon };

    void scoped_projection(ScopedCase scenario) {
        const bool groups = scenario == ScopedCase::ExplainGroups;
        auto table = orders(groups);
        if (scenario == ScopedCase::Mapped) table.schema.front().nullable = false;
        const auto binding = source_binding("orders", table);
        if (scenario == ScopedCase::Stale) ++table.snapshot->snapshot_id;
        FixedReadPeer peer(root / "projection-journal", {{"orders", table}});
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        manager->activate([](const auto &, const auto &, auto) {
            throw std::logic_error("planning must not register a Worker");
        }, peer.endpoint.str());
        ReadTrace reads;
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, {},
            scenario == ScopedCase::Disabled, JoinStrategy::Auto, peer.catalog(), false,
            {true, true, groups ? 1ULL : 128ULL << 20, 4ULL << 20});
        std::unique_ptr<ScopedProjectionRead> pending;
        unsigned resolutions = 0, offers = 0;
        const auto prepare = [&] {
            auto sql = std::string(groups ? "EXPLAIN " : "") + projection_sql + " WHERE v IS NOT NULL";
            return duckdb_frontend::bind_read(sql, [&](const auto &names) {
                ++resolutions;
                EXPECT_EQ(names, std::vector<std::string>{"orders"});
                return std::vector<SourceBinding>{binding};
            }, [&](const duckdb_frontend::ProjectionBinding &offer) {
                ++offers;
                EXPECT_EQ(offer.explain, groups);
                pending = compiler.try_prepare_master_projection(offer.plan, offer.environment, offer.projection,
                    offer.source, offer.output, groups ? 4 : 1,
                    scenario == ScopedCase::Denied ? "other" : "reader", {}, false, offer.explain);
                return bool(pending);
            });
        };
        if (scenario == ScopedCase::Denied) {
            EXPECT_THROW(prepare(), ClusterQueryError);
            peer.expect_no_read();
        } else if (scenario == ScopedCase::Stale) {
            EXPECT_THROW(prepare(), std::invalid_argument);
            peer.expect_released();
        } else if (scenario == ScopedCase::Disabled || scenario == ScopedCase::Mapped) {
            const auto wire = prepare();
            ASSERT_TRUE(wire);
            ASSERT_FALSE(pending);
            EXPECT_EQ(wire->output.front().nullable, scenario != ScopedCase::Mapped);
            if (scenario == ScopedCase::Disabled) peer.expect_no_read();
            else peer.expect_released();
        } else {
            ASSERT_FALSE(prepare());
            ASSERT_TRUE(pending);
            peer.expect_held();
            if (scenario == ScopedCase::Abandon) {
                pending.reset();
            } else if (scenario == ScopedCase::Cancel) {
                CancellationSource cancelled;
                cancelled.cancel();
                EXPECT_THROW(pending->compile(CancellationContext{}.with(cancelled.token())), Cancelled);
                EXPECT_THROW(pending->compile({}), std::logic_error);
            } else {
                auto job = pending->compile({});
                ASSERT_TRUE(job.lifecycle);
                EXPECT_THROW(pending->compile({}), std::logic_error);
                pending.reset();
                peer.expect_held();
                // This fixture stops before dispatch, including for EXPLAIN.
                job.lifecycle->finish(false);
                ASSERT_TRUE(job.native_job && job.native_job->fragment && job.result_action_factory);
                ASSERT_NO_FATAL_FAILURE(check_splits(job, table, groups));
            }
            peer.expect_released();
        }
        EXPECT_EQ(offers, 1u);
        EXPECT_EQ(resolutions, 1u);
        EXPECT_EQ(reads.authorizations.load(), scenario == ScopedCase::Disabled ? 0u : 1u);
        EXPECT_EQ(reads.observations.load(), 0u);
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
        const auto input = capture(sql, fixed, partitions, options);
        ASSERT_TRUE(input);
        EXPECT_TRUE(input->source().definition.files.empty());
        EXPECT_TRUE(input->source().definition.object_uris.empty());
        EXPECT_EQ(input->plan().output(), logical_scalar_schema(expected));
        // A is closed. Only now open the Master connection and issue the
        // real Job, including the normal action and provenance checks.
        const auto graph = application->compile_projection_job(*input, fixed, partitions, [] {}, options);
        ASSERT_TRUE(graph.validation && graph.native_job && graph.result_action_factory);
        ASSERT_NO_FATAL_FAILURE(check_splits(graph, table, groups));
        auto changed = input->source();
        ++changed.definition.snapshot->snapshot_id;
        const fragment_job_detail::ReadContract stale(changed, logical_scalar_schema(expected));
        EXPECT_THROW(stale.validate(graph, partitions), std::invalid_argument);
        changed = input->source();
        changed.definition.schema.at(1).id = 99;
        const fragment_job_detail::ReadContract other_field(changed, logical_scalar_schema(expected));
        EXPECT_THROW(other_field.validate(graph, partitions), std::invalid_argument);
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("restored", graph, expected_rows));

        // Compile the independent frontend control only after worker delivery.
        const auto query = frontend(table, sql);
        ASSERT_NO_FATAL_FAILURE(check_binding(query));
        const auto control = application->compile_fragment_job(query, fixed, partitions, [] {}, false, options);
        ASSERT_NO_FATAL_FAILURE(check_splits(control, table, groups));
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("control", control, expected_rows));
    }
};

TEST_F(PlanHandoff, StaticPruningKeepsBoundPredicatesBeforeFileEnumeration) {
    const auto table = orders_definition();
    FixedReadPeer peer(root / "pruning-journal", {{"orders", table}});
    auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
    ReadTrace reads;
    // Static pruning is independent of the dynamic selector and AQE.
    FixedQuerySources sources(FixedSourceResolver({}, peer.catalog(), peer.endpoint, {}, true,
        [](const std::string &) { return std::optional<std::string>{}; }),
        [&](const auto &) { ++reads.authorizations; }, true, false);
    const auto compiler = scoped_compiler(manager, sources, reads, {}, false, JoinStrategy::Auto, peer.catalog());
    EXPECT_FALSE(compiler.can_receive_projection(1, true));
    EXPECT_TRUE(compiler.can_receive_projection(1, false));
    const auto unpruned = scoped_compiler(manager, scoped_sources(peer, reads), reads, {},
        false, JoinStrategy::Auto, peer.catalog());
    EXPECT_TRUE(unpruned.can_receive_projection(1, true));
    const auto domains = scan_partition_domains(frontend(table, "SELECT k FROM orders WHERE k IS NULL"), false);
    ASSERT_EQ(domains.count("orders"), 1u);
    ASSERT_EQ(domains.at("orders").count(11), 1u);
    EXPECT_TRUE(domains.at("orders").at(11).includes_null);
    for (const auto *predicate : {"k = 2147483648", "2147483648 = k"}) {
        SCOPED_TRACE(predicate);
        const auto wire = duckdb_frontend::bind_read(std::string(projection_sql) + " WHERE " + predicate,
            [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
            [](const auto &) { return true; });
        ASSERT_TRUE(wire);
        const auto equality = fixed_source_integer_equality(wire->query);
        ASSERT_TRUE(equality);
        EXPECT_EQ(equality->field_id, 11u);
        EXPECT_EQ(equality->value, 2147483648LL);
    }
    EXPECT_EQ(reads.authorizations.load(), 0u);
    peer.expect_no_read();
}

TEST_F(PlanHandoff, StatisticsUsePinnedPredicateAndOutputColumnsBeforeOptimization) {
    const auto table = orders(false);
    FixedReadPeer peer(root / "lookup-journal", {{"orders", table}});
    auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
    manager->activate([](const auto &, const auto &, auto) {
        throw std::logic_error("planning must not register a Worker");
    }, peer.endpoint.str());
    ReadTrace reads;
    unsigned lookups = 0, publications = 0;
    ScopedQueryCompilerOptions options{};
    options.source = {false, true, 128ULL << 20, 4ULL << 20};
    options.native_optimizer.cbo_enabled = true;
    options.source_aqe_enabled = true;
    const auto check_input = [&](const ReadStatisticsInput &input) {
        const auto *columns = std::get_if<ProjectionColumns>(&input);
        ASSERT_NE(columns, nullptr);
        EXPECT_EQ(columns->table, "orders");
        EXPECT_EQ(columns->ordinals, (std::vector<size_t>{0, 1, 1, 1}));
    };
    options.lookup_stats = [&](const auto &input, const auto &, const auto &pins, const auto &, auto *costs)
            -> std::map<std::string, FileGroupObservation> {
        ++lookups;
        check_input(input);
        EXPECT_EQ(costs, nullptr);
        EXPECT_EQ(pins.size(), 1u);
        EXPECT_FALSE(pins.at("orders").transaction_id.empty());
        throw std::runtime_error("optional observation unavailable");
    };
    options.observe = [&](const auto &input, const auto &, const auto &principal) {
        check_input(input);
        EXPECT_EQ(principal, "reader");
        ++reads.observations;
        return [&] { ++publications; };
    };
    ScopedQueryCompiler compiler(manager, peer.catalog(),
        [](const std::string &) { return std::optional<std::string>{}; },
        runtime, application, scoped_sources(peer, reads, true), options);
    EXPECT_FALSE(compiler.can_receive_projection(1, true));
    ASSERT_TRUE(compiler.can_receive_projection(1, false));
    peer.expect_no_read();
    std::unique_ptr<ScopedProjectionRead> pending;
    const auto wire = duckdb_frontend::bind_read("SELECT v AS k, v AS a, v AS b FROM orders WHERE k IS NOT NULL",
        [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
        [&](const duckdb_frontend::ProjectionBinding &offer) {
            pending = compiler.try_prepare_master_projection(offer.plan, offer.environment, offer.projection,
                offer.source, offer.output, 1, "reader", {}, false, offer.explain);
            return bool(pending);
        });
    ASSERT_FALSE(wire);
    ASSERT_TRUE(pending);
    EXPECT_EQ(lookups, 0u);
    auto job = pending->compile({});
    EXPECT_EQ(lookups, 1u);
    EXPECT_EQ(reads.observations.load(), 1u);
    EXPECT_TRUE(job.read_published);
    EXPECT_EQ(publications, 0u);
    ASSERT_NO_FATAL_FAILURE(check_splits(job, table, false));
    job.lifecycle->finish(false);
    peer.expect_released();
    EXPECT_EQ(publications, 0u);
}

TEST_F(PlanHandoff, AuthenticatedExplainUsesTheOriginalBindingAndReleasesWithoutWorkers) {
    auto table = orders(false);
    table.schema.back().nullable = false;
    FixedReadPeer peer(root / "explain-journal", {{"orders", table}});
    auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
    ReadTrace reads;
    const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads,
        std::make_shared<PublicationTrace>(), false, JoinStrategy::Auto, peer.catalog());
    const auto key = projection_key();
    std::atomic<unsigned> contexts{0}, imports{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        unexpected_read, {}, [&](const auto &names, const auto &principal, const PlanningCheck &check) {
            check();
            ++contexts;
            EXPECT_EQ(principal, "reader");
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {}, {}, {}, {}, {}, {}, {key,
            [&](uint32_t partitions) { return compiler.can_receive_projection(partitions, false); },
            [&](const VerifiedProjection &input, uint32_t partitions, const std::string &principal,
                    const PlanningCheck &check) {
                ++imports;
                EXPECT_TRUE(input.explain());
                return compiler.compile_master_projection(input, partitions, principal, check, false);
            }});
    manager->activate([](const auto &, const auto &, auto) {
        throw std::logic_error("EXPLAIN must not register a Worker");
    }, master.endpoint().str());
    duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
        "reader", {"orders"}, {}, 1, export_bound_projection, key});
    std::ostringstream result;
    duckdb_frontend::run_query(frontend.endpoint().str(), "EXPLAIN " + std::string(projection_sql) +
        " WHERE v IS NOT NULL", result);
    EXPECT_NE(result.str().find("input duckdb_projection_v2"), std::string::npos);
    EXPECT_NE(result.str().find("read_path fragment"), std::string::npos);
    EXPECT_EQ(contexts.load(), 1u);
    EXPECT_EQ(imports.load(), 1u);
    EXPECT_EQ(reads.authorizations.load(), 1u);
    EXPECT_EQ(reads.observations.load(), 0u);
    peer.expect_released();
}

TEST_F(PlanHandoff, MissingProofDeclinesBeforeExportAndFailsAfterAuthenticatedSubmission) {
    auto table = orders(false);
    table.schema.back().nullable = false;
    const TableCatalog fixed{{"orders", table}};
    const auto key = projection_key();
    std::atomic<unsigned> contexts{0}, conversions{0}, imports{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        [&](const NativeQuery &query, uint32_t count, const std::string &, const PlanningCheck &check) {
            ++conversions;
            return application->compile_fragment_job(query, fixed, count, check);
        }, {}, [&](const auto &, const auto &, const PlanningCheck &) {
            ++contexts;
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {}, {}, {}, {}, {}, {}, {key, [](uint32_t) { return true; },
            [&](const VerifiedProjection &input, uint32_t count, const std::string &, const PlanningCheck &check) {
                ++imports;
                return application->compile_projection_job(*application->import_projection(input), fixed, count, check);
            }});
    duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
        "reader", {"orders"}, {}, 1, export_bound_projection, key});
    const auto sql = std::string(projection_sql) + " WHERE k IS NOT NULL";
    std::ostringstream result;
    duckdb_frontend::run_query(frontend.endpoint().str(), "EXPLAIN " + sql, result);
    EXPECT_EQ(result.str().find("input duckdb_projection"), std::string::npos);
    EXPECT_EQ(contexts.load(), 1u);
    EXPECT_EQ(conversions.load(), 1u);
    EXPECT_EQ(imports.load(), 0u);

    // Bypass the frontend proof check with a genuine grant and genuine
    // serialized LP. Even an unmapped receiver must enforce the v2 contract.
    ClusterClient client(master.endpoint(), 3000);
    const auto hello = projection_wire::hello(*key, "reader", "orders", 1);
    wire::ProjectionGrant grant;
    const auto bindings = client.read_context("reader", {"orders"}, &hello, &grant);
    ASSERT_EQ(bindings.size(), 1u);
    projection_wire::verify_grant(*key, hello, bindings.front(), grant);
    wire::ProjectionPayload payload;
    ASSERT_FALSE(duckdb_frontend::bind_read(sql, [&](const auto &) { return bindings; },
        [&](const duckdb_frontend::ProjectionBinding &offer) {
            payload.set_environment(offer.environment);
            payload.set_alias(offer.source.alias);
            for (const auto &field : offer.output) *payload.add_output() = protobuf::to_wire(field);
            payload.set_logical_plan(export_bound_projection(offer));
            return true;
        }));
    const auto sealed = projection_wire::seal(*key, grant, payload, true);
    EXPECT_THROW(client.explain_projection(1, "reader", sealed), std::exception);
    EXPECT_EQ(imports.load(), 1u);
    EXPECT_EQ(conversions.load(), 1u);
}

TEST_F(PlanHandoff, AuthenticatedRpcRejectsMixedAndReplayedPlansBeforePlanning) {
    const auto table = orders_definition();
    const auto key = projection_key();
    std::atomic<unsigned> imports{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        unexpected_read, {}, [&](const auto &, const auto &, const PlanningCheck &) {
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {}, {}, {}, {}, {}, {}, {key, [](uint32_t) { return true; },
            [&](const VerifiedProjection &, uint32_t, const std::string &, const PlanningCheck &) -> CompiledQuery {
                ++imports;
                throw ClusterQueryError("42501", "denied after authentication");
            }});
    ClusterClient client(master.endpoint(), 3000);
    const auto hello = projection_wire::hello(*key, "reader", "orders", 1);
    wire::ProjectionGrant grant;
    const auto bindings = client.read_context("reader", {"orders"}, &hello, &grant);
    ASSERT_EQ(bindings.size(), 1u);
    projection_wire::verify_grant(*key, hello, bindings.front(), grant);
    auto stale = bindings.front();
    ++stale.snapshot->snapshot_id;
    EXPECT_THROW(projection_wire::verify_grant(*key, hello, stale, grant), std::invalid_argument);
    wire::ProjectionPayload payload;
    payload.set_environment("fixture");
    payload.set_logical_plan("opaque to the transport");
    for (const auto &field : logical_scalar_schema(expected)) *payload.add_output() = protobuf::to_wire(field);
    const auto sealed = projection_wire::seal(*key, grant, payload, true);
    auto changed = sealed;
    changed.mutable_payload()->back() ^= 1;
    EXPECT_THROW(client.explain_projection(1, "reader", changed), std::exception);
    EXPECT_THROW(client.explain_projection(1, "other", sealed), std::exception);
    EXPECT_THROW(client.explain_projection(2, "reader", sealed), std::exception);
    EXPECT_THROW(client.submit_projection(1, "reader", sealed), std::exception);
    wire::SubmitPlanRequest mixed;
    mixed.set_principal("reader");
    mixed.set_partitions(1);
    mixed.set_submission_version(2);
    *mixed.mutable_plan() = protobuf::to_wire(frontend(table, projection_sql));
    *mixed.mutable_projection() = projection_wire::seal(*key, grant, payload, false);
    EXPECT_THROW(client.call<wire::QuerySubmission>(mixed, &wire::Cluster::Stub::SubmitCursorPlan), std::exception);
    EXPECT_EQ(imports.load(), 0u);
    EXPECT_THROW(client.explain_projection(1, "reader", sealed), ResultFetchError);
    EXPECT_EQ(imports.load(), 1u);
    EXPECT_THROW(client.explain_projection(1, "reader", sealed), std::exception);
    EXPECT_EQ(imports.load(), 1u);
}

TEST_F(PlanHandoff, ScopedReadPinsOnceAndPacksBothFiles) {
    scoped_projection(ScopedCase::Packed);
}

TEST_F(PlanHandoff, ScopedExplainRestoresAfterBindingAndSplitsRowGroups) {
    scoped_projection(ScopedCase::ExplainGroups);
}

TEST_F(PlanHandoff, ScopedDenialDoesNotAcquireOrRetry) {
    scoped_projection(ScopedCase::Denied);
}

TEST_F(PlanHandoff, ScopedStaleSnapshotAbortsWithoutRetry) {
    scoped_projection(ScopedCase::Stale);
}

TEST_F(PlanHandoff, DisabledRuleDeclinesBeforeAcquisition) {
    scoped_projection(ScopedCase::Disabled);
}

TEST_F(PlanHandoff, MappedRequiredFieldDeclinesAndReleases) {
    scoped_projection(ScopedCase::Mapped);
}

TEST_F(PlanHandoff, CancellationConsumesAndReleasesCapturedRead) {
    scoped_projection(ScopedCase::Cancel);
}

TEST_F(PlanHandoff, AbandonedCaptureReleasesWithoutCompilation) {
    scoped_projection(ScopedCase::Abandon);
}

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
        // Restore the exact tree offered for SQL and EXPLAIN. Only the
        // structured control below performs an independent SQL binding.
        for (const bool explain : {false, true}) {
            unsigned resolutions = 0;
            std::shared_ptr<const BoundProjectionRead> input;
            const auto wire = duckdb_frontend::bind_read((explain ? "EXPLAIN " : "") + sql,
                [&](const auto &names) {
                    ++resolutions;
                    EXPECT_EQ(names, std::vector<std::string>{"orders"});
                    return std::vector<SourceBinding>{source_binding("orders", table)};
                }, [&](const duckdb_frontend::ProjectionBinding &binding) {
                    EXPECT_EQ(binding.plan.type, duckdb::LogicalOperatorType::LOGICAL_PROJECTION);
                    EXPECT_EQ(binding.explain, explain);
                    EXPECT_EQ(binding.output, logical_scalar_schema(expected));
                    EXPECT_FALSE(input);
                    input = application->try_capture_projection(binding.plan, binding.environment, binding.projection,
                        binding.source, binding.output, fixed, 1, {}, {});
                    return bool(input);
                });
            EXPECT_EQ(resolutions, 1u);
            ASSERT_EQ(bool(input), admitted);
            ASSERT_EQ(bool(wire), !admitted);
            if (wire) {
                EXPECT_EQ(wire->explain, explain);
                EXPECT_EQ(wire->output, wire->query.native_blocks.at(wire->query.native_root - 1).output_schema);
                EXPECT_EQ(encode_native_query(wire->query), encode_native_query(frontend(table, sql)));
                continue;
            }
            calls = 0;
            FragmentReadProof restored;
            const auto graph = compile_bound_projection(*input, fixed, *runtime, 1, restored, split);
            EXPECT_TRUE(execution_plan_matches_validation(graph, restored.validation));
            EXPECT_EQ(bool(restored.eliminated_scan), eliminated);
            EXPECT_EQ(calls, unsigned(!eliminated));
        }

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
                return bool(application->try_capture_projection(binding.plan, binding.environment, binding.projection,
                    binding.source, binding.output, fixed, 1, options, selectors));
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
    TableCatalog fixed{{"orders", orders(false)}};
    auto &table = fixed.at("orders");
    table.schema.back().nullable = false;
    const auto input = capture("SELECT v AS k, k AS a, v AS b FROM orders", fixed);
    ASSERT_TRUE(input);
    auto output = expected;
    output.front().nullable = output.back().nullable = false;
    unsigned calls = 0;
    FragmentReadProof proof;
    const auto expand = [&] {
        return compile_bound_projection(*input, fixed, *runtime, 1, proof, [&](physical::SourcePartitionDomain domain) {
            ++calls;
            return physical::fixed_source_domain_partitions(domain);
        });
    };
    EXPECT_EQ(result_schema(expand()), output);
    ASSERT_TRUE(proof.validation);
    table.parquet_read_schema = scalar_storage_schema(table.schema);
    EXPECT_THROW(expand(), std::invalid_argument);
    EXPECT_FALSE(proof.validation);
    EXPECT_EQ(calls, 1u);
}

TEST_F(PlanHandoff, MappedRequiredAliasesNeedProofOnEveryPassingBranch) {
    auto table = orders(false);
    table.schema.back().nullable = false;
    table.parquet_read_schema = scalar_storage_schema(table.schema);
    const TableCatalog fixed{{"orders", table}};
    const std::string sql = "SELECT v AS k, k AS a, v AS b FROM orders WHERE ";
    auto output = expected;
    output.front().nullable = output.back().nullable = false;
    for (const auto *predicate : {"v IS NOT NULL", "k < v", "k IS NULL AND v IS NOT NULL",
                                  "v IS NOT NULL OR k > v"}) {
        SCOPED_TRACE(predicate);
        const auto input = capture(sql + predicate, fixed);
        ASSERT_TRUE(input);
        const auto job = application->compile_projection_job(*input, fixed, 1, [] {});
        EXPECT_EQ(result_schema(job), output);
    }
    for (const auto *predicate : {"k IS NOT NULL", "v IS NULL", "v IS NOT NULL OR k IS NULL",
                                  "(v IS NULL) IS NOT NULL"}) {
        SCOPED_TRACE(predicate);
        EXPECT_FALSE(capture(sql + predicate, fixed));
    }
}

TEST_F(PlanHandoff, PackedFilesKeepNonNullRows) {
    compare(false, "v IS NOT NULL",
        "SELECT * FROM (VALUES (1,4,4),(1,6,6),(2,10,10),(4,12,12),(4,-1,-1),(NULL,7,7),(0,50,50)) t(k,a,b)");
}

TEST_F(PlanHandoff, FilterOnlyColumnSurvivesRepeatedAndRenamedProjection) {
    const TableCatalog fixed{{"orders", orders(false)}};
    // k is bound by WHERE but does not appear in any output position.
    const auto read = capture("SELECT o.v AS k, o.v AS a, o.v AS b FROM orders AS o WHERE o.k IS NULL", fixed);
    ASSERT_TRUE(read);
    EXPECT_EQ(read->source().alias, "o");
    EXPECT_EQ(read->source().table, "orders");
    const auto job = application->compile_projection_job(*read, fixed, 1, [] {});
    ASSERT_NO_FATAL_FAILURE(check_splits(job, fixed.at("orders"), false));
    expect_local_delivery("filter-only", job, "SELECT 2::BIGINT k, 2::BIGINT a, 2::BIGINT b");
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
    TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(projection_sql, fixed);
    ASSERT_TRUE(input);
    for (uint64_t rows : {10u, 4096u}) {
        SCOPED_TRACE(rows);
        auto &table = fixed.at("orders");
        table.statistics.emplace().rows = rows;
        duckdb::DuckDB database(nullptr);
        duckdb::Connection receiver(database);
        const auto source = native_query_detail::bind_fixed_source(receiver, input->source(), fixed, false, {});
        const auto read = native_query_detail::fragment::restore_projection(receiver, *input, source, table,
            logical_scalar_schema(expected));
        ASSERT_TRUE(read);
        const auto *scan = read->logical.root.get();
        while (scan->children.size() == 1) scan = scan->children.front().get();
        ASSERT_EQ(scan->type, duckdb::LogicalOperatorType::LOGICAL_GET);
        ASSERT_TRUE(scan->has_estimated_cardinality);
        EXPECT_EQ(scan->estimated_cardinality, rows);
    }
}

TEST_F(PlanHandoff, OnlyExactReceiverBoundsEliminateTheScan) {
    // The same serialized predicate has no statistics from the sender.
    const std::string sql = std::string(projection_sql) + " WHERE v > 2147483648";
    TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(sql, fixed);
    ASSERT_TRUE(input);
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
        FragmentReadProof restored_proof;
        const auto restored = compile_bound_projection(*input, fixed, *runtime, 1, restored_proof, split);
        EXPECT_EQ(restored.stages.at(0).tasks.empty(), exact);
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
    unsigned callbacks = 0;
    PartitionFileSelectors selectors;
    selectors[{"orders", "k"}] = PartitionFileSelector{11, [&](const std::set<int64_t> &) {
        ++callbacks;
        return std::set<std::string>{};
    }, fixed.at("orders").snapshot};
    EXPECT_THROW(capture(projection_sql, fixed, 0, {}, selectors), std::invalid_argument);
    EXPECT_FALSE(capture(projection_sql, fixed, 1, {}, selectors));
    NativePlanningOptions pending;
    pending.partition_files = selectors;
    EXPECT_FALSE(capture(projection_sql, fixed, 1, pending, {}));
    for (const auto rule : {NativeOptimizerRule::FilterPushdown, NativeOptimizerRule::UnusedColumns}) {
        SCOPED_TRACE(static_cast<int>(rule));
        NativePlanningOptions disabled;
        disabled.optimizer.rules[rule] = false;
        EXPECT_FALSE(capture(projection_sql, fixed, 1, disabled, {}));
    }
    NativePlanningOptions layout;
    layout.source_layout = [&](const std::string &, const TableDefinition &) {
        ++callbacks;
        return std::optional<NativeSourceLayout>{};
    };
    EXPECT_FALSE(capture(projection_sql, fixed, 1, layout, {}));
    NativePlanningOptions single;
    single.single_source_partition = true;
    EXPECT_FALSE(capture(projection_sql, fixed, 1, single, {}));
    EXPECT_EQ(callbacks, 0u);

    // Join order does not constrain a single-table projection.
    NativePlanningOptions allowed;
    allowed.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    const auto input = capture(projection_sql, fixed, 1, allowed);
    ASSERT_TRUE(input);
    EXPECT_THROW(application->compile_projection_job(*input, fixed, 1, [] {}, allowed, selectors),
        std::invalid_argument);
    EXPECT_EQ(callbacks, 0u);
    const auto graph = application->compile_projection_job(*input, fixed, 1, [] {}, allowed);
    ASSERT_NO_FATAL_FAILURE(check_splits(graph, fixed.at("orders"), false));
}

TEST_F(PlanHandoff, OptimizedEmptyKeepsTypedResultWithoutRequestingSplits) {
    TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(std::string(projection_sql) + " WHERE 1 = 0", fixed);
    ASSERT_TRUE(input);
    unsigned calls = 0;
    const auto provider = native_preparation_detail::fragment_split_provider({}, 1);
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return provider(domain);
    };
    FragmentReadProof proof;
    const auto graph = compile_bound_projection(*input, fixed, *runtime, 1, proof, split);
    ASSERT_EQ(graph.stages.size(), 1u);
    EXPECT_TRUE(graph.stages.front().tasks.empty());
    EXPECT_EQ(result_schema(graph), expected);
    EXPECT_TRUE(proof.eliminated_scan);
    const auto job = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_TRUE(job.native_job && job.result_action_factory && job.validation);
    EXPECT_TRUE(job.stages.at(0).tasks.empty());
    ASSERT_NO_FATAL_FAILURE(expect_empty_delivery(job));

    // A constant predicate cannot hide a stale snapshot or a changed ID.
    for (const bool snapshot : {true, false}) {
        auto stale = fixed;
        if (snapshot) ++stale.at("orders").snapshot->snapshot_id;
        else ++stale.at("orders").schema.back().id;
        try {
            compile_bound_projection(*input, stale, *runtime, 1, proof, split);
            FAIL() << "stale binding accepted";
        } catch (const NativeQueryPlanningError &error) {
            EXPECT_EQ(error.phase, "source_binding");
            EXPECT_EQ(error.code, snapshot ? "stale_source_snapshot" : "stale_source_signature");
        }
        EXPECT_FALSE(proof.eliminated_scan);
        EXPECT_FALSE(proof.validation);
    }
    EXPECT_EQ(calls, 0u);
}

TEST_F(PlanHandoff, MissingSplitFailsAndFreshExpansionKeepsProviderTaskIds) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(projection_sql, fixed, 2);
    ASSERT_TRUE(input);
    FragmentReadProof proof;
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
    EXPECT_THROW(compile_bound_projection(*input, fixed, *runtime, 2, proof, split), physical::InvalidPhysicalPlan);
    ASSERT_EQ(calls, 1u);
    const auto graph = compile_bound_projection(*input, fixed, *runtime, 2, proof, split);
    ASSERT_EQ(calls, 2u);
    ASSERT_TRUE(proof.validation);
    const auto &tasks = graph.stages.at(0).tasks;
    ASSERT_EQ(tasks.size(), 2u);
    EXPECT_EQ(tasks[0].id, 19u);
    EXPECT_EQ(tasks[1].id, 7u);
    ASSERT_NO_FATAL_FAILURE(expect_local_delivery("unpacked", graph,
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3),(2,NULL,NULL)) t(k,a,b)"));
}

TEST_F(PlanHandoff, ReceiverRequiresLocalSourceAndMatchingOutput) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(projection_sql, fixed);
    ASSERT_TRUE(input);
    const auto proxy = native_source_definition({1, "orders", scalar_storage_schema(orders_definition().schema)});
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    const auto output = logical_scalar_schema(expected);
    EXPECT_THROW(input->plan().restore(receiver, proxy, output), std::invalid_argument);
    register_native_fragment_source(receiver, proxy);
    auto wrong = output;
    std::swap(wrong[1].name, wrong[2].name);
    EXPECT_THROW(input->plan().restore(receiver, proxy, wrong), std::invalid_argument);
    wrong = output;
    wrong.back().type = {LogicalTypeId::Integer};
    EXPECT_THROW(input->plan().restore(receiver, proxy, wrong), std::invalid_argument);
    wrong = output;
    wrong.front().nullable = false;
    EXPECT_THROW(input->plan().restore(receiver, proxy, wrong), std::invalid_argument);
    auto port = proxy;
    ++port.port;
    register_native_fragment_source(receiver, port);
    EXPECT_THROW(input->plan().restore(receiver, port, output), std::invalid_argument);
    EXPECT_TRUE(input->plan().restore(receiver, proxy, output).root);
}

TEST_F(PlanHandoff, SemanticEnvironmentMismatchPrecedesOptimization) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(projection_sql, fixed);
    ASSERT_TRUE(input);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    const auto source = native_query_detail::bind_fixed_source(receiver, input->source(), fixed, false, {});
    const auto optimize = [&] {
        return native_query_detail::fragment::restore_projection(receiver, *input, source,
            fixed.at("orders"), logical_scalar_schema(expected));
    };
    ASSERT_FALSE(receiver.Query("SET default_order = 'DESC'")->HasError());
    EXPECT_THROW(optimize(), std::invalid_argument);
    ASSERT_FALSE(receiver.Query("RESET default_order")->HasError());
    ASSERT_TRUE(optimize());
}
} // namespace
