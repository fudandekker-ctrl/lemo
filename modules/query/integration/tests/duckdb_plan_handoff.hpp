#pragma once
#include "../../../frontend/duckdb/src/adapter.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/table/scan.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include "lemo/duckdb/projection.hpp"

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
            EXPECT_EQ(wire->output().front().nullable, scenario != ScopedCase::Mapped);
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

    void check_statistics(const std::string &sql, const std::vector<size_t> &expected_ordinals,
            std::optional<size_t> expected_group) {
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
            EXPECT_EQ(columns->group_ordinal, expected_group);
            EXPECT_EQ(columns->ordinals, expected_ordinals);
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
        ASSERT_TRUE(compiler.can_receive_projection(1));
        peer.expect_no_read();
        std::unique_ptr<ScopedProjectionRead> pending;
        const auto wire = duckdb_frontend::bind_read(sql,
            [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
            [&](const duckdb_frontend::ProjectionBinding &offer) {
                pending = compiler.try_prepare_master_projection(offer.plan, offer.environment, offer.projection,
                    offer.source, offer.output, 1, "reader", {}, false, offer.explain);
                return bool(pending);
            });
        ASSERT_FALSE(wire);
        ASSERT_TRUE(pending);
        EXPECT_EQ(lookups, 0u);
        peer.expect_held();
        auto job = pending->compile({});
        EXPECT_EQ(lookups, 1u);
        EXPECT_EQ(reads.observations.load(), 1u);
        EXPECT_TRUE(job.read_published);
        EXPECT_EQ(publications, 0u);
        if (expected_group) {
            ASSERT_EQ(job.stages.size(), 1u);
            ASSERT_TRUE(job.stages.front().native_fragment);
            EXPECT_EQ(job.stages.front().native_fragment->partitioning.scope, NativePartitionScope::HashAggregate);
        } else {
            ASSERT_NO_FATAL_FAILURE(check_splits(job, table, false));
        }
        job.lifecycle->finish(false);
        peer.expect_released();
        EXPECT_EQ(publications, 0u);
    }

    void check_rejected_transfer(const std::string &sql, bool grant_available = true) {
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
            }, {}, {}, {}, {}, {}, {}, {key, [grant_available](uint32_t, size_t) { return grant_available; },
                [&](const VerifiedProjection &input, uint32_t count, const std::string &, const PlanningCheck &check) {
                    ++imports;
                    return application->compile_projection_job(*application->import_projection(input), fixed, count, check);
                }});
        duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
            "reader", {"orders"}, {}, 1, export_bound_projection, key});
        std::ostringstream result;
        duckdb_frontend::run_query(frontend.endpoint().str(), "EXPLAIN " + sql, result);
        EXPECT_EQ(result.str().find("input duckdb_projection"), std::string::npos);
        EXPECT_EQ(contexts.load(), 1u);
        EXPECT_EQ(conversions.load(), 1u);
        EXPECT_EQ(imports.load(), 0u);

        if (!grant_available) return;
        // Bypass the frontend eligibility check with a genuine grant and genuine
        // serialized LP. Even an unmapped receiver must enforce the output contract.
        ClusterClient client(master.endpoint(), 3000);
        const auto hello = projection_wire::hello(*key, "reader", {"orders"}, 1);
        wire::ProjectionGrant grant;
        const auto bindings = client.read_context("reader", {"orders"}, &hello, &grant);
        ASSERT_EQ(bindings.size(), 1u);
        projection_wire::verify_grant(*key, hello, bindings, grant);
        wire::ProjectionPayload payload;
        ASSERT_FALSE(duckdb_frontend::bind_read(sql, [&](const auto &) { return bindings; },
            [&](const duckdb_frontend::ProjectionBinding &offer) {
                payload.set_environment(offer.environment);
                payload.add_aliases(offer.source.alias);
                for (const auto &field : offer.output) *payload.add_output() = protobuf::to_wire(field);
                payload.set_logical_plan(export_bound_projection(offer));
                return true;
            }));
        const auto sealed = projection_wire::seal(*key, grant, payload, true);
        EXPECT_THROW(client.explain_projection(1, "reader", sealed), std::exception);
        EXPECT_EQ(imports.load(), 1u);
        EXPECT_EQ(conversions.load(), 1u);
    }

    void receive_join(const TableCatalog &fixed, const std::string &sql, bool stale, size_t stages,
            std::shared_ptr<const BoundProjectionRead> &received) {
        const auto &left = fixed.at("orders");
        auto right = fixed.at("items");
        if (stale) ++right.snapshot->snapshot_id;
        FixedReadPeer peer(root / "join-journal", fixed);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads, true), reads, {},
            false, JoinStrategy::Shuffle, peer.catalog(), false, {true, false, 128ULL << 20, 4ULL << 20},
            /*reuse_hash_partitioning=*/true);
        const auto key = projection_key();
        std::atomic<unsigned> contexts{0}, imports{0};
        std::shared_ptr<const BoundProjectionRead> imported;
        std::mutex mutex;
        ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
            unexpected_read, {}, [&](const auto &names, const auto &principal, const PlanningCheck &check) {
                check();
                ++contexts;
                EXPECT_EQ(principal, "reader");
                EXPECT_EQ(names, (std::vector<std::string>{"orders", "items"}));
                return std::vector<SourceBinding>{source_binding("orders", left), source_binding("items", right)};
            }, {}, {}, {}, {}, {}, {}, {key,
                [&](uint32_t partitions, size_t count) { return compiler.can_receive_projection(partitions, count); },
                [&](const VerifiedProjection &input, uint32_t partitions, const std::string &principal,
                        const PlanningCheck &check) {
                    ++imports;
                    EXPECT_TRUE(input.explain());
                    EXPECT_EQ(input.source().table, "orders");
                    if (!input.right()) throw std::logic_error("missing right side");
                    EXPECT_EQ(input.right()->table, "items");
                    EXPECT_EQ(input.right()->definition.snapshot->snapshot_id, stale ? 45 : 44);
                    auto job = compiler.compile_master_projection(input, partitions, principal, check, false);
                    EXPECT_EQ(job.snapshots.size(), 2u);
                    EXPECT_EQ(job.stages.size(), stages);
                    EXPECT_EQ(job.stages.back().tasks.size(), stages == 1 ? 0u : 4u);
                    peer.expect_held();
                    std::lock_guard<std::mutex> lock(mutex);
                    imported = application->import_projection(input);
                    return job;
                }});
        manager->activate([](const auto &, const auto &, auto) {
            throw std::logic_error("EXPLAIN must not register a Worker");
        }, master.endpoint().str());
        duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
            "reader", {"orders", "items"}, {}, 4, export_bound_projection, key});
        std::ostringstream result;
        const auto explain = [&] {
            duckdb_frontend::run_query(frontend.endpoint().str(), "EXPLAIN " + sql, result);
        };
        if (stale) {
            EXPECT_THROW(explain(), std::exception);
        } else {
            explain();
            EXPECT_NE(result.str().find("input duckdb_projection"), std::string::npos);
            EXPECT_NE(result.str().find("read_path fragment"), std::string::npos);
        }
        EXPECT_EQ(contexts.load(), 1u);
        EXPECT_EQ(imports.load(), 1u);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        peer.expect_released();
        std::lock_guard<std::mutex> lock(mutex);
        received = std::move(imported);
        EXPECT_EQ(bool(received), !stale);
    }

    TableCatalog paired_orders() {
        auto left = orders(false);
        auto right = left;
        right.snapshot = SourceSnapshot{"items-id", 8, "file:///items.metadata.json", 44};
        return {{"orders", left}, {"items", right}};
    }

    void authenticated_join(bool stale) {
        const auto fixed = paired_orders();
        std::shared_ptr<const BoundProjectionRead> input;
        ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
            "SELECT b.v, a.k, a.v FROM orders a JOIN items b ON b.k = a.k", stale, 3, input));
        if (stale) return;
        // Reuse the authenticated tree under different split policies.
        ASSERT_TRUE(input);
        const std::string expected = "SELECT * FROM (VALUES (3,1,3),(3,1,3),(3,1,3),(3,1,3),(NULL,2,NULL)) t(v,k,v2)";
        const auto packed = application->compile_projection_job(*input, fixed, 1, [] {});
        ASSERT_EQ(packed.stages.size(), 1u);
        ASSERT_NO_FATAL_FAILURE(expect_execution("bound-local", packed, {}, expected, {}));
        NativePlanningOptions options;
        options.source_small_file_packing = false;
        options.join_strategy = JoinStrategy::Shuffle;
        ProjectionColumns columns;
        options.reuse_hash_partitioning = true;
        const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
        ASSERT_TRUE(columns.join);
        EXPECT_EQ(columns.table, "orders");
        EXPECT_EQ(columns.join->table, "items");
        EXPECT_EQ(columns.ordinals, (std::vector<size_t>{0, 1}));
        EXPECT_EQ(columns.join->ordinals, (std::vector<size_t>{1}));
        ASSERT_NO_FATAL_FAILURE(expect_execution("bound-hash", hash, {ExchangeKind::Hash, ExchangeKind::Hash},
            expected, {}));
        options.join_strategy = JoinStrategy::BroadcastRight;
        const auto broadcast = application->compile_projection_job(*input, fixed, 4, [] {}, options);
        ASSERT_NO_FATAL_FAILURE(expect_execution("bound-broadcast", broadcast, {ExchangeKind::Broadcast},
            expected, {}));
    }

    enum class JoinGroup { LeftKey, RightKey, RightValue, Hidden };

    void authenticated_grouped_join(JoinGroup group) {
        auto left = orders(false);
        auto right = orders_definition();
        right.snapshot = SourceSnapshot{"items-id", 8, "file:///items.metadata.json", 44};
        // The right key is v (ordinal 1), while the left key is k (ordinal 0).
        // Region 10 must combine contributions from both customer IDs.
        const auto write = [&](const std::string &name, const std::string &rows) {
            auto file = root / (name + ".parquet");
            oracle->query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + rows +
                ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET, FIELD_IDS {k:11, v:29})");
            right.files.push_back(file);
            right.file_statistics[file.string()].data_bytes = fs::file_size(file);
        };
        write("items-first", "(10,1),(NULL,2),(8,NULL)");
        write("items-last", "(20,1),(10,2)");
        const bool rekey = group == JoinGroup::RightValue || group == JoinGroup::Hidden;
        const std::string by = rekey ? "b.k" : group == JoinGroup::LeftKey ? "a.k" : "b.v";
        const auto sql = "SELECT SUM(a.v) AS total, COUNT(*) AS n, SUM(a.v) AS again" +
            (group == JoinGroup::Hidden ? std::string{} : ", " + by + " AS g") +
            " FROM orders a JOIN items b ON b.v = a.k GROUP BY " + by;
        TableCatalog fixed{{"orders", left}, {"items", right}};
        std::shared_ptr<const BoundProjectionRead> input;
        ASSERT_NO_FATAL_FAILURE(receive_join(fixed, sql, false, rekey ? 4 : 3, input));
        ASSERT_TRUE(input);
        // Exact narrow bounds must not turn a routing column into a cast.
        auto &stats = fixed.at("items").statistics.emplace();
        stats.rows = 5;
        for (const auto id : {11u, 29u}) {
            auto &column = stats.columns[id];
            column.type = {LogicalTypeId::BigInt};
            column.minimum = id == 11 ? 8 : 1;
            column.maximum = id == 11 ? 20 : 2;
            column.range_exact = true;
            column.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
        }
        const std::string expected = group == JoinGroup::Hidden ?
            "SELECT * FROM (VALUES (6,3,6),(6,2,6),(NULL,1,NULL)) t(total,n,again)" : rekey ?
            "SELECT * FROM (VALUES (6,3,6,10),(6,2,6,20),(NULL,1,NULL,NULL)) t(total,n,again,g)" :
            "SELECT * FROM (VALUES (12,4,12,1),(NULL,2,NULL,2)) t(total,n,again,g)";
        NativePlanningOptions options;
        options.source_small_file_packing = false;
        options.join_strategy = JoinStrategy::Shuffle;
        ProjectionColumns columns;
        options.reuse_hash_partitioning = true;
        const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
        ASSERT_TRUE(columns.join);
        EXPECT_EQ(columns.join->left_key, 0u);
        EXPECT_EQ(columns.join->right_key, 1u);
        if (group == JoinGroup::LeftKey) {
            EXPECT_EQ(columns.group_ordinal, 0u);
            EXPECT_FALSE(columns.join->right_group_ordinal);
        } else {
            EXPECT_FALSE(columns.group_ordinal);
            EXPECT_EQ(columns.join->right_group_ordinal, rekey ? 0u : 1u);
        }
        const Exchanges fused{ExchangeKind::Hash, ExchangeKind::Hash};
        const Exchanges regroup{ExchangeKind::Hash, ExchangeKind::Hash, ExchangeKind::Hash};
        ASSERT_NO_FATAL_FAILURE(expect_execution("join-group", hash, rekey ? regroup : fused, expected, {}));
        if (group == JoinGroup::LeftKey) {
            options.reuse_hash_partitioning = false;
            const auto fresh = application->compile_projection_job(*input, fixed, 4, [] {}, options);
            ASSERT_NO_FATAL_FAILURE(expect_execution("no-reuse", fresh, regroup, expected, {}));
        }
        if (group == JoinGroup::RightValue) {
            const auto local = application->compile_projection_job(*input, fixed, 1, [] {});
            ASSERT_NO_FATAL_FAILURE(expect_execution("local-group", local, {}, expected, {}));
            options.join_strategy = JoinStrategy::BroadcastRight;
            const auto broadcast = application->compile_projection_job(*input, fixed, 4, [] {}, options);
            ASSERT_NO_FATAL_FAILURE(expect_execution("broadcast-group", broadcast,
                {ExchangeKind::Broadcast, ExchangeKind::Hash}, expected, {}));
        }
    }

    void authenticated_explain(bool master_scan, bool grouped = false) {
        auto table = orders(false);
        table.schema.back().nullable = false;
        FixedReadPeer peer(root / "explain-journal", {{"orders", table}});
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads, true), reads,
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
                [&](uint32_t partitions, size_t count) { return compiler.can_receive_projection(partitions, count); },
                [&](const VerifiedProjection &input, uint32_t partitions, const std::string &principal,
                        const PlanningCheck &check) {
                    ++imports;
                    EXPECT_TRUE(input.explain());
                    auto job = compiler.compile_master_projection(input, partitions, principal, check, master_scan);
                    if (grouped) {
                        const LogicalSchema signature{{1, "n", {LogicalTypeId::BigInt}, false},
                                                      {2, "total", {LogicalTypeId::Decimal, 38, 0}, true}};
                        EXPECT_EQ(input.output(), signature);
                        EXPECT_EQ(result_schema(job), scalar_storage_schema(signature));
                        EXPECT_EQ(job.stages.size(), 1u);
                        const auto &fragment = job.stages.at(0).native_fragment;
                        EXPECT_TRUE(fragment);
                        if (fragment) EXPECT_EQ(fragment->partitioning.scope, NativePartitionScope::HashAggregate);
                    }
                    return job;
                }});
        manager->activate([](const auto &, const auto &, auto) {
            throw std::logic_error("EXPLAIN must not register a Worker");
        }, master.endpoint().str());
        duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
            "reader", {"orders"}, {}, 1, export_bound_projection, key});
        std::ostringstream result;
        const auto sql = grouped ? "SELECT COUNT(*) AS n, SUM(v) AS total FROM orders GROUP BY k" :
            std::string(projection_sql) + (master_scan ? " WHERE v IS NOT NULL" : " WHERE 2147483648 = v");
        duckdb_frontend::run_query(frontend.endpoint().str(), "EXPLAIN " + sql, result);
        EXPECT_NE(result.str().find("input duckdb_projection"), std::string::npos);
        EXPECT_NE(result.str().find("read_path fragment"), std::string::npos);
        EXPECT_EQ(contexts.load(), 1u);
        EXPECT_EQ(imports.load(), 1u);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), 0u);
        peer.expect_released();
        const auto request = peer.acquisition("orders");
        EXPECT_EQ(request.snapshot_only(), master_scan);
        ASSERT_EQ(request.has_integer_equality(), !master_scan && !grouped);
        if (request.has_integer_equality()) {
            EXPECT_EQ(request.integer_equality().field_id(), 29u);
            EXPECT_EQ(request.integer_equality().value(), 2147483648LL);
        }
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
        EXPECT_THROW(stale.compile_stages(graph, partitions), std::invalid_argument);
        changed = input->source();
        changed.definition.schema.at(1).id = 99;
        const fragment_job_detail::ReadContract other_field(changed, logical_scalar_schema(expected));
        EXPECT_THROW(other_field.compile_stages(graph, partitions), std::invalid_argument);
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("restored", graph, expected_rows));

        // Compile the independent frontend control only after worker delivery.
        const auto query = frontend(table, sql);
        ASSERT_NO_FATAL_FAILURE(check_binding(query));
        const auto control = application->compile_fragment_job(query, fixed, partitions, [] {}, false, options);
        ASSERT_NO_FATAL_FAILURE(check_splits(control, table, groups));
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("control", control, expected_rows));
    }
};

TEST_F(PlanHandoff, JoinGroupReusesLeftEqualityOnlyWhenEnabled) {
    authenticated_grouped_join(JoinGroup::LeftKey);
}

TEST_F(PlanHandoff, JoinGroupReusesRightEqualityAtAnotherOrdinal) {
    authenticated_grouped_join(JoinGroup::RightKey);
}

TEST_F(PlanHandoff, JoinGroupRepartitionsRightValueAfterHashOrBroadcast) {
    authenticated_grouped_join(JoinGroup::RightValue);
}

TEST_F(PlanHandoff, JoinGroupKeepsHiddenRightKeyAndAllNullSum) {
    authenticated_grouped_join(JoinGroup::Hidden);
}

TEST_F(PlanHandoff, AuthenticatedJoinUsesPinnedScansForLocalHashAndBroadcast) {
    authenticated_join(false);
}

TEST_F(PlanHandoff, FilteredJoinCountsOnlySurvivingPairsAndKeepsFilterColumns) {
    const auto fixed = paired_orders();
    std::shared_ptr<const BoundProjectionRead> input;
    ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
        "SELECT b.k, COUNT(*) AS n, SUM(a.v) AS total FROM orders a JOIN items b ON a.k = b.k "
        "WHERE a.k IS NOT NULL AND b.v IS NOT NULL GROUP BY b.k", false, 3, input));
    ASSERT_TRUE(input);
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    options.join_strategy = JoinStrategy::Shuffle;
    options.reuse_hash_partitioning = true;
    unsigned pins = 0;
    ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &projection) -> const TableCatalog & {
        ++pins;
        // Metadata cannot consume a conjunction. Master can use both sides,
        // including the column that is absent from the grouped SELECT list.
        EXPECT_TRUE(projection_prunings(projection, input->source(), input->right(), false, true).empty());
        const auto direct = projection_prunings(projection, input->source(), input->right(), true, false);
        EXPECT_EQ(direct.at("orders").partitions.size(), 1u);
        EXPECT_FALSE(direct.at("orders").partitions.at(11).includes_null);
        EXPECT_EQ(direct.at("items").partitions.size(), 1u);
        EXPECT_FALSE(direct.at("items").partitions.at(29).includes_null);
        const auto inferred = projection_prunings(projection, input->source(), input->right(), true, true);
        EXPECT_EQ(inferred.at("items").partitions.size(), 2u);
        EXPECT_FALSE(inferred.at("items").partitions.at(11).includes_null);
        return fixed;
    };
    ProjectionColumns columns;
    const auto job = application->compile_projection_job(*input, pin, 4, [] {}, options, {}, &columns);
    EXPECT_EQ(pins, 1u);
    ASSERT_TRUE(columns.join);
    EXPECT_TRUE(columns.filtered);
    EXPECT_EQ(columns.join->right_group_ordinal, 0u);
    EXPECT_EQ(columns.join->ordinals, (std::vector<size_t>{0, 0, 1}));
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{1, 0}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("filtered-join-group", job, {ExchangeKind::Hash, ExchangeKind::Hash},
        "SELECT 1::BIGINT k, 4::BIGINT n, 12::DECIMAL(38,0) total", {}));
}

TEST_F(PlanHandoff, ReorderedSameTypeJoinColumnsAfterPinCannotReachSplitting) {
    const auto fixed = paired_orders();
    std::shared_ptr<const BoundProjectionRead> input;
    ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
        "SELECT a.v AS x, b.v AS y FROM orders a JOIN items b ON a.k = b.k", false, 3, input));
    ASSERT_TRUE(input);
    unsigned pins = 0, splits = 0;
    ProjectionPin changed = [&](duckdb::LogicalOperator &root, const DuckDBProjection &) -> const TableCatalog & {
        ++pins;
        std::swap(root.expressions.at(0), root.expressions.at(1));
        return fixed;
    };
    FragmentReadProof proof;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++splits;
        return physical::fixed_source_domain_partitions(domain);
    };
    EXPECT_THROW(compile_bound_projection(*input, changed, *runtime, 4, proof, split), std::invalid_argument);
    EXPECT_EQ(pins, 1u);
    EXPECT_EQ(splits, 0u);
    EXPECT_FALSE(proof.validation);
    // The pin saw a temporary restored tree, never the owned submission.
    const auto original = compile_bound_projection(*input, fixed, *runtime, 4, proof, split);
    EXPECT_TRUE(execution_plan_matches_validation(original, proof.validation));
    EXPECT_EQ(splits, 2u);
}

TEST_F(PlanHandoff, JoinGroupingWithoutCallsRepartitionsOnTheProjectedValue) {
    const auto fixed = paired_orders();
    std::shared_ptr<const BoundProjectionRead> input;
    ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
        "SELECT b.v AS g FROM orders a JOIN items b ON a.k = b.k GROUP BY b.v", false, 4, input));
    ASSERT_TRUE(input);
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    options.join_strategy = JoinStrategy::Shuffle;
    options.reuse_hash_partitioning = true;
    ProjectionColumns columns;
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    ASSERT_TRUE(columns.join);
    EXPECT_EQ(columns.join->right_group_ordinal, 1u);
    EXPECT_EQ(columns.join->ordinals, (std::vector<size_t>{1, 1}));
    // k = 1 produces four matching pairs. k = 2 contributes one NULL value.
    ASSERT_NO_FATAL_FAILURE(expect_execution("regroup-keys-only", job,
        {ExchangeKind::Hash, ExchangeKind::Hash, ExchangeKind::Hash},
        "SELECT * FROM (VALUES (3::BIGINT), (NULL::BIGINT)) t(g)", {}));
}

TEST_F(PlanHandoff, JoinColumnAggregatesKeepAllNullGroupsAfterRepartitioning) {
    const auto fixed = paired_orders();
    std::shared_ptr<const BoundProjectionRead> input;
    ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
        "SELECT b.v AS g, COUNT(*) AS n, COUNT(a.v) AS present, MIN(a.v) AS lo, MAX(a.v) AS hi "
        "FROM orders a JOIN items b ON a.k = b.k WHERE a.k >= 1 GROUP BY b.v", false, 4, input));
    ASSERT_TRUE(input);
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    options.join_strategy = JoinStrategy::Shuffle;
    options.reuse_hash_partitioning = true;
    ProjectionColumns columns;
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    ASSERT_TRUE(columns.join);
    EXPECT_EQ(columns.join->right_group_ordinal, 1u);
    EXPECT_EQ(columns.join->ordinals, (std::vector<size_t>{1, 1}));
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{1, 1, 1, 0}));
    const auto rows = "SELECT * FROM (VALUES (3,4,4,3,3),(NULL,1,0,NULL,NULL)) t(g,n,present,lo,hi)";
    ASSERT_NO_FATAL_FAILURE(expect_execution("regroup-column-aggregates", job,
        {ExchangeKind::Hash, ExchangeKind::Hash, ExchangeKind::Hash}, rows, {}));
    options.join_strategy = JoinStrategy::BroadcastRight;
    const auto broadcast = application->compile_projection_job(*input, fixed, 4, [] {}, options);
    ASSERT_NO_FATAL_FAILURE(expect_execution("broadcast-column-aggregates", broadcast,
        {ExchangeKind::Broadcast, ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, EliminatedGroupedJoinChecksBothSnapshotsBeforeZeroTaskDelivery) {
    const auto fixed = paired_orders();
    std::shared_ptr<const BoundProjectionRead> input;
    ASSERT_NO_FATAL_FAILURE(receive_join(fixed,
        "SELECT COUNT(*) AS n FROM orders a JOIN items b ON a.k = b.k WHERE 1 = 0 GROUP BY b.v",
        false, 1, input));
    ASSERT_TRUE(input && input->right());
    FragmentReadProof proof;
    const auto graph = compile_bound_projection(*input, fixed, *runtime, 4, proof,
        [](physical::SourcePartitionDomain domain) {
            ADD_FAILURE() << "optimized empty requested splits";
            return physical::fixed_source_domain_partitions(domain);
        });
    ASSERT_EQ(proof.eliminated_scans.size(), 2u);
    ASSERT_EQ(graph.snapshots.size(), 2u);
    EXPECT_EQ(proof.group_ordinal, 3u);
    const fragment_job_detail::ReadContract contract(input->source(), input->plan().output(), 3,
        input->right(), JoinStrategy::Auto, std::make_pair(0u, 0u));
    const auto stages = contract.compile_stages(graph, 4, proof.eliminated_scans);
    ASSERT_EQ(stages.size(), 1u);
    EXPECT_TRUE(stages.front().parents.empty());
    EXPECT_FALSE(stages.front().exchange);
    auto swapped = proof.eliminated_scans;
    std::swap(swapped.front(), swapped.back());
    EXPECT_THROW(contract.compile_stages(graph, 4, swapped), std::invalid_argument);
    auto stale = graph;
    ++stale.snapshots.back().snapshot_id;
    EXPECT_THROW(contract.compile_stages(stale, 4, proof.eliminated_scans), std::invalid_argument);
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {});
    const StorageSchema count{{1, "n", {StorageTypeId::BigInt}, false}};
    EXPECT_EQ(result_schema(job), count);
    ASSERT_NO_FATAL_FAILURE(expect_empty_delivery(job, count));
}

TEST_F(PlanHandoff, StaleRightSnapshotAbortsBothReadsWithoutResubmission) {
    authenticated_join(true);
}

TEST_F(PlanHandoff, GroupedJoinRequiresOrderedPortsAndPreservesTheBinderAfterExportFailure) {
    const auto fixed = paired_orders();
    const auto resolve = [&](const auto &) {
        return std::vector<SourceBinding>{source_binding("orders", fixed.at("orders")),
                                          source_binding("items", fixed.at("items"))};
    };
    const auto sql = "SELECT SUM(a.v) AS total, b.k AS g, SUM(a.v) AS again "
                     "FROM orders a JOIN items b ON b.k = a.k WHERE a.v IS NOT NULL GROUP BY b.k";
    const auto left = native_source_definition({1, "orders", scalar_storage_schema(fixed.at("orders").schema)});
    const auto right = native_source_definition({2, "items", scalar_storage_schema(fixed.at("items").schema)});
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    register_native_fragment_source(receiver, left);
    register_native_fragment_source(receiver, right);
    unsigned calls = 0;
    const auto read = duckdb_frontend::bind_read(sql, resolve, [&](const auto &offer) {
        ++calls;
        const auto &outputs = offer.plan.expressions;
        const auto *first = outputs.at(0).get();
        const auto *again = outputs.at(2).get();
        // An equal wire request alone can hide a leftover cast to the
        // public DECIMAL type. Inspect both original SUM references here.
        const auto check_sums = [&] {
            ASSERT_EQ(outputs.at(0).get(), first);
            ASSERT_EQ(outputs.at(2).get(), again);
            EXPECT_EQ(first->GetReturnType(), duckdb::LogicalType::HUGEINT);
            EXPECT_EQ(again->GetReturnType(), duckdb::LogicalType::HUGEINT);
        };
        check_sums();
        auto wrong = right;
        std::swap(wrong.names.at(0), wrong.names.at(1));
        EXPECT_THROW((void)NativeProjectionPlan(offer.plan, left, offer.output, offer.environment, &wrong),
                     std::invalid_argument);
        // Fail after substituting the scans and casting the first SUM.
        auto output = offer.output;
        output.back().type = {LogicalTypeId::BigInt};
        EXPECT_THROW((void)NativeProjectionPlan(offer.plan, left, output, offer.environment, &right),
                     std::invalid_argument);
        check_sums();
        const NativeProjectionPlan plan(offer.plan, left, offer.output, offer.environment, &right);
        check_sums();
        // The same two registered ports and identical schemas are insufficient.
        EXPECT_THROW(plan.restore(receiver, right, offer.output, &left), std::invalid_argument);
        EXPECT_TRUE(plan.restore(receiver, left, offer.output, &right).root);
        return false;
    });
    ASSERT_EQ(calls, 1u);
    ASSERT_TRUE(read);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(duckdb_frontend::prepare_read(sql, resolve).query));
}

TEST_F(PlanHandoff, DecliningJoinExportRestoresBothScansAndOriginalCondition) {
    auto left = orders_definition(), right = left;
    right.snapshot = SourceSnapshot{"items-id", 8, "file:///items.metadata.json", 44};
    const auto resolve = [&](const auto &) {
        return std::vector<SourceBinding>{source_binding("orders", left), source_binding("items", right)};
    };
    const auto decline = [&](const std::string &sql) {
        const auto control = duckdb_frontend::prepare_read(sql, resolve);
        unsigned exports = 0;
        const auto read = duckdb_frontend::bind_read(sql, resolve, [&](const auto &offer) {
            ++exports;
            EXPECT_FALSE(export_bound_projection(offer).empty());
            return false;
        });
        EXPECT_EQ(exports, 1u);
        ASSERT_TRUE(read);
        EXPECT_EQ(read->output(), control.output());
        EXPECT_EQ(encode_native_query(read->query), encode_native_query(control.query));
    };
    ASSERT_NO_FATAL_FAILURE(decline("SELECT b.v, a.k, a.v FROM orders a JOIN items b ON b.v = a.k"));
    ASSERT_NO_FATAL_FAILURE(decline("SELECT a.v FROM orders a JOIN items b ON a.k = b.k WHERE b.v IS NOT NULL"));
    ASSERT_NO_FATAL_FAILURE(decline("SELECT SUM(a.v) AS total, b.k, SUM(a.v) AS again "
        "FROM orders a JOIN items b ON b.v = a.k WHERE b.k IS NOT NULL GROUP BY b.k"));
    ASSERT_NO_FATAL_FAILURE(decline("SELECT SUM(a.v) AS total, b.k, SUM(a.v) AS again "
        "FROM orders a JOIN items b ON b.v = a.k GROUP BY b.k"));
    for (const auto *other : {
            "SELECT a.k, COUNT(*) FROM orders a JOIN items b ON a.k = b.k GROUP BY a.k HAVING COUNT(*) > 1",
            "SELECT a.k, b.v, COUNT(*) FROM orders a JOIN items b ON a.k = b.k GROUP BY a.k, b.v",
            "SELECT a.k FROM orders a LEFT JOIN items b ON a.k = b.k",
            "SELECT a.k FROM orders a JOIN items b ON a.k < b.k",
            "SELECT a.k FROM orders a JOIN items b ON a.k = b.k AND a.v = b.v",
            "SELECT a.v FROM orders a JOIN items b ON a.k = b.k WHERE a.v = b.v"}) {
        EXPECT_TRUE(duckdb_frontend::bind_read(other, resolve, [](const auto &) {
            ADD_FAILURE() << "unexpected Join offer";
            return true;
        }));
    }
}

TEST_F(PlanHandoff, DecliningAfterGroupExportKeepsTheOriginalBoundSumAndScan) {
    const auto table = orders_definition();
    const std::string sql = "SELECT SUM(v) AS s, COUNT(*) AS n, k, SUM(v) AS again FROM orders GROUP BY k";
    const auto control = frontend(table, sql);
    unsigned exports = 0, bindings = 0;
    const auto read = duckdb_frontend::bind_read(sql, [&](const auto &) {
        ++bindings;
        return std::vector<SourceBinding>{source_binding("orders", table)};
    }, [&](const duckdb_frontend::ProjectionBinding &offer) {
        ++exports;
        // Like a payload exceeding the negotiated size, decline only after
        // the exporter has temporarily adapted both SUM slots and the scan.
        EXPECT_FALSE(export_bound_projection(offer).empty());
        return false;
    });
    EXPECT_EQ(bindings, 1u);
    EXPECT_EQ(exports, 1u);
    ASSERT_TRUE(read);
    EXPECT_EQ(read->output(), control.native_blocks.front().output_schema);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(control));
}

TEST_F(PlanHandoff, SharedJoinBindsOneScanAndRetainsBothValueOccurrences) {
    auto table = pinned_file(input("first", "(1,5),(2,NULL),(NULL,7)"));
    table.files.push_back(input("last", "(1,6),(NULL,8)"));
    for (const auto &file : table.files) table.file_statistics[file.string()].data_bytes = fs::file_size(file);
    const TableCatalog fixed{{"orders", table}};
    const auto sql = "WITH q(x,y) AS (SELECT v,k FROM orders) "
                     "SELECT b.x AS r, a.y AS k, a.x AS l FROM q a JOIN q b ON b.y=a.y";
    const auto read = capture(sql, fixed);
    ASSERT_TRUE(read);
    ASSERT_FALSE(read->right());
    const auto rows = "SELECT * FROM (VALUES (5,1,5),(5,1,6),(6,1,5),(6,1,6),(NULL,2,NULL)) t(r,k,l)";
    const auto local = application->compile_projection_job(*read, fixed, 1, [] {});
    ASSERT_EQ(local.stages.size(), 1u);
    ASSERT_NO_FATAL_FAILURE(expect_execution("local-cte-join", local, {}, rows, {}));
    NativePlanningOptions options;
    options.join_strategy = JoinStrategy::Shuffle;
    const auto forced = application->compile_projection_job(*read, fixed, 1, [] {}, options);
    ASSERT_EQ(forced.stages.size(), 2u);
    EXPECT_EQ(forced.stages.front().tasks.size(), 1u);
    ASSERT_NO_FATAL_FAILURE(expect_execution("forced-cte-join", forced, {ExchangeKind::Hash}, rows, {}, 1));
    options.join_strategy = JoinStrategy::Auto;
    options.source_small_file_packing = false;
    ProjectionColumns stats;
    const auto hash = application->compile_projection_job(*read, fixed, 4, [] {}, options, {}, &stats);
    ASSERT_EQ(hash.snapshots.size(), 1u);
    ASSERT_TRUE(stats.join);
    EXPECT_EQ(stats.join->table, stats.table);
    EXPECT_EQ(stats.join->left_key, 0u);
    EXPECT_EQ(stats.join->right_key, 0u);
    EXPECT_EQ(stats.ordinals, (std::vector<size_t>{0, 1}));
    EXPECT_EQ(stats.join->ordinals, (std::vector<size_t>{1}));
    ASSERT_TRUE(hash.native_job && hash.native_job->fragment);
    ASSERT_EQ(hash.native_job->fragment->writers.size(), 1u);
    ASSERT_EQ(hash.native_job->stages.size(), 2u);
    EXPECT_EQ(hash.native_job->stages.back().parents, (std::vector<int32_t>{hash.native_job->stages.front().id}));
    ASSERT_EQ(hash.stages.size(), 2u);
    EXPECT_EQ(hash.stages.front().tasks.size(), 2u);
    EXPECT_EQ(hash.stages.back().tasks.size(), 4u);
    ASSERT_NO_FATAL_FAILURE(expect_shared_join(hash, ExchangeKind::Hash));
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash-cte-join", hash, {ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, SharedJoinPolicyNeverDisablesAnOrdinarySingleScan) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto sql = "WITH q AS (SELECT k,v FROM orders) SELECT a.v,b.v FROM q a JOIN q b ON a.k=b.k";
    const auto read = capture(sql, fixed);
    ASSERT_TRUE(read);
    FixedReadPeer peer(root / "shared-join-policy", fixed);
    auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
    manager->activate([](const auto &, const auto &, auto) {
        throw std::logic_error("planning must not register a Worker");
    }, peer.endpoint.str());
    ReadTrace reads;
    for (bool broadcast : {false, true}) {
        NativePlanningOptions options;
        if (broadcast) options.join_strategy = JoinStrategy::BroadcastRight;
        else options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        EXPECT_FALSE(capture(sql, fixed, 1, options));
        EXPECT_TRUE(capture(projection_sql, fixed, 1, options));

        ScopedQueryCompilerOptions scoped{};
        scoped.strategy = options.join_strategy;
        scoped.native_optimizer = options.optimizer;
        scoped.source = {false, true, 128ULL << 20, 4ULL << 20};
        ScopedQueryCompiler compiler(manager, peer.catalog(),
            [](const std::string &) { return std::optional<std::string>{}; },
            runtime, application, scoped_sources(peer, reads, true), scoped);
        ASSERT_TRUE(compiler.can_receive_projection(1));
        EXPECT_FALSE(compiler.allows_shared_join());
        unsigned offers = 0;
        const auto ordinary = duckdb_frontend::bind_read(sql, [&](const auto &) {
            return std::vector<SourceBinding>{source_binding("orders", fixed.at("orders"))};
        }, [&](const duckdb_frontend::ProjectionBinding &offer) {
            ++offers;
            return bool(compiler.try_prepare_master_projection(offer.plan, offer.environment, offer.projection,
                offer.source, offer.output, 1, "reader", {}, false, offer.explain));
        });
        EXPECT_EQ(offers, 1u);
        EXPECT_TRUE(ordinary);
        peer.expect_no_read();

        unsigned pins = 0;
        ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & {
            ++pins;
            return fixed;
        };
        EXPECT_THROW(application->compile_projection_job(*read, pin, 1, [] {}, options), std::invalid_argument);
        EXPECT_EQ(pins, 0u);
    }
}

TEST_F(PlanHandoff, SingleSourceGrantWithoutSharedJoinCannotAcquireFilesOrReplay) {
    const auto table = orders_definition();
    const auto key = projection_key();
    std::atomic<unsigned> imports{0}, pins{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        unexpected_read, {}, [&](const auto &, const auto &, const PlanningCheck &) {
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {}, {}, {}, {}, {}, {}, {key, [](uint32_t, size_t) { return true; },
            [&](const VerifiedProjection &input, uint32_t partitions, const std::string &, const PlanningCheck &check) {
                ++imports;
                EXPECT_FALSE(input.shared_join_allowed());
                ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & {
                    ++pins;
                    throw std::logic_error("shared join reached file selection");
                };
                // Current policy permits the join. Only the grant forbids it.
                return application->compile_projection_job(*application->import_projection(input), pin, partitions, check);
            }, false});
    ClusterClient client(master.endpoint(), 3000);
    const auto hello = projection_wire::hello(*key, "reader", {"orders"}, 4);
    wire::ProjectionGrant grant;
    const auto bindings = client.read_context("reader", {"orders"}, &hello, &grant);
    projection_wire::verify_grant(*key, hello, bindings, grant);
    ASSERT_FALSE(grant.shared_join_allowed());
    wire::ProjectionPayload payload;
    const auto sql = "WITH q AS (SELECT k,v FROM orders) SELECT a.v,b.v FROM q a JOIN q b ON b.k=a.k";
    ASSERT_FALSE(duckdb_frontend::bind_read(sql, [&](const auto &) { return bindings; },
        [&](const duckdb_frontend::ProjectionBinding &offer) {
            payload.set_environment(offer.environment);
            payload.add_aliases(offer.source.alias);
            for (const auto &field : offer.output) *payload.add_output() = protobuf::to_wire(field);
            payload.set_logical_plan(export_bound_projection(offer));
            return true;
        }));
    const auto sealed = projection_wire::seal(*key, grant, payload, true);
    EXPECT_THROW(client.explain_projection(4, "reader", sealed), std::exception);
    EXPECT_THROW(client.explain_projection(4, "reader", sealed), std::exception);
    EXPECT_EQ(imports.load(), 1u);
    EXPECT_EQ(pins.load(), 0u);
}

TEST_F(PlanHandoff, SharedGroupingRestoresOneScanAndTwoBranchesAcrossTasks) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const std::string sql = "WITH q(x,y) AS (SELECT v,k FROM orders) "
        "SELECT a.x AS g, COUNT(a.y) AS n, MIN(a.y) AS m FROM q a GROUP BY a.x "
        "UNION ALL SELECT b.x, COUNT(*), MAX(b.y) FROM q b GROUP BY b.x";
    const auto input = capture(sql, fixed);
    ASSERT_TRUE(input);
    EXPECT_FALSE(input->right());
    const auto control = frontend(fixed.at("orders"), sql);
    EXPECT_EQ(input->plan().output(), control.native_blocks.back().output_schema);
    // k is NULL at v=2. At v=3 and v=NULL the two branches coincide.
    const auto rows = "SELECT * FROM (VALUES (2,0,NULL),(2,1,NULL),(3,2,1),(3,2,1),"
                      "(NULL,1,2),(NULL,1,2)) t(g,n,m)";
    const auto local = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_EQ(local.stages.size(), 1u);
    ASSERT_NO_FATAL_FAILURE(expect_execution("shared-local", local, {}, rows, {}));

    NativePlanningOptions options;
    options.source_small_file_packing = false;
    ProjectionColumns columns;
    const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    EXPECT_EQ(columns.group_ordinal, 1u);
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{1, 1, 0, 0, 1, 1, 0}));
    ASSERT_EQ(hash.snapshots.size(), 1u);
    ASSERT_EQ(hash.stages.size(), 4u);
    ASSERT_TRUE(hash.native_job && hash.native_job->fragment);
    ASSERT_EQ(hash.native_job->fragment->writers.size(), 1u);
    ASSERT_EQ(hash.native_job->stages.size(), 2u);
    EXPECT_EQ(hash.native_job->stages.back().parents,
        (std::vector<int32_t>{hash.native_job->stages.front().id}));
    EXPECT_EQ(hash.stages.front().tasks.size(), 2u);
    for (size_t i = 1; i <= 2; ++i) {
        ASSERT_EQ(hash.stages[i].tasks.size(), 4u);
        for (const auto &task : hash.stages[i].tasks) {
            ASSERT_EQ(task.inputs.size(), 1u);
            ASSERT_TRUE(task.inputs[0].producer);
            EXPECT_EQ(task.inputs[0].producer->stage_id, hash.stages.front().id);
            EXPECT_EQ(task.inputs[0].producer->partition, task.id);
        }
    }
    ASSERT_NO_FATAL_FAILURE(expect_execution("shared-hash", hash, {ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, SharedReaderIdentityIsCheckedIndependentlyOfItsColumnTypes) {
    const auto table = orders_definition();
    unsigned offers = 0;
    const auto read = duckdb_frontend::bind_read(
        "WITH q AS (SELECT k,v FROM orders) SELECT COUNT(*) FROM q GROUP BY k "
        "UNION ALL SELECT COUNT(v) FROM q GROUP BY k",
        [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
        [&](const duckdb_frontend::ProjectionBinding &offer) {
            ++offers;
            const auto inspect = [&] { return inspect_duckdb_projection(offer.plan, table.schema.size()); };
            auto &branches = offer.plan.children.at(1)->children;
            auto &a = branches.at(0)->children.at(0)->children.at(0)->Cast<duckdb::LogicalCTERef>();
            auto &b = branches.at(1)->children.at(0)->children.at(0)->Cast<duckdb::LogicalCTERef>();
            const auto owner = b.cte_index;
            const auto reader = b.table_index;
            EXPECT_TRUE(inspect());
            b.cte_index = a.table_index;
            EXPECT_FALSE(inspect());
            b.cte_index = owner;
            b.table_index = a.table_index;
            EXPECT_FALSE(inspect());
            b.table_index = reader;
            EXPECT_TRUE(inspect());
            return true;
        });
    EXPECT_FALSE(read);
    EXPECT_EQ(offers, 1u);
}

TEST_F(PlanHandoff, DeclinedSharedExportPreservesTheOrdinaryCteAndBothAliases) {
    const auto table = orders_definition();
    const std::string sql = "WITH q(x,y) AS (SELECT v,k FROM orders) "
        "SELECT COUNT(a.y) AS n FROM q a GROUP BY a.x UNION ALL SELECT MAX(b.y) AS m FROM q b GROUP BY b.x";
    unsigned offers = 0;
    const auto read = duckdb_frontend::bind_read(sql, [&](const auto &) {
        return std::vector<SourceBinding>{source_binding("orders", table)};
    }, [&](const duckdb_frontend::ProjectionBinding &offer) {
        ++offers;
        EXPECT_FALSE(export_bound_projection(offer).empty());
        EXPECT_TRUE(offer.output.at(0).nullable);
        return false;
    });
    ASSERT_EQ(offers, 1u);
    ASSERT_TRUE(read);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(frontend(table, sql)));
}

TEST_F(PlanHandoff, GroupByUsesOneBoundTreeForPackedFilesAndHashExchange) {
    TableCatalog fixed{{"orders", orders(false)}};
    const std::string sql = "SELECT SUM(k) AS s, v AS g, COUNT(*) AS n, SUM(k) AS s FROM orders GROUP BY v";
    const auto input = capture(sql, fixed);
    ASSERT_TRUE(input);
    const auto control = frontend(fixed.at("orders"), sql);
    EXPECT_EQ(input->plan().output(), control.native_blocks.front().output_schema);
    const std::string rows = "SELECT * FROM (VALUES (NULL,2,1,NULL),(2,3,2,2),(2,NULL,1,2)) t(s,g,n,s_1)";
    const auto local = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_EQ(local.stages.size(), 1u);
    ASSERT_EQ(local.stages.front().tasks.size(), 1u);
    EXPECT_EQ(local.stages.front().tasks.front().inputs.size(), 2u);
    ASSERT_NO_FATAL_FAILURE(expect_execution("packed-group", local, {}, rows, {}));

    // A tight range can trigger DuckDB compression below GROUP BY.
    // The receiver must still hash the original v column (ordinal 1).
    auto &stats = fixed.at("orders").statistics.emplace();
    stats.rows = 4;
    auto &key = stats.columns[29];
    key.type = {LogicalTypeId::BigInt};
    key.minimum = 2;
    key.maximum = 3;
    key.range_exact = true;
    key.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    ProjectionColumns columns;
    const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    ASSERT_TRUE(hash.native_job && hash.native_job->fragment && hash.validation);
    ASSERT_EQ(hash.stages.size(), 2u);
    EXPECT_EQ(hash.stages.front().tasks.size(), 2u);
    EXPECT_EQ(hash.stages.back().tasks.size(), 4u);
    EXPECT_EQ(result_schema(hash), result_schema(local));
    EXPECT_EQ(columns.table, "orders");
    EXPECT_EQ(columns.group_ordinal, 1u);
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{1, 1, 0}));
    const fragment_job_detail::ReadContract correct(input->source(), input->plan().output(), 1);
    const fragment_job_detail::ReadContract wrong(input->source(), input->plan().output(), 0);
    const auto stages = correct.compile_stages(hash, 4);
    ASSERT_EQ(stages.size(), 2u);
    EXPECT_TRUE(stages.front().parents.empty());
    EXPECT_EQ(stages.back().parents, (std::vector<int32_t>{stages.front().id}));
    EXPECT_THROW(wrong.compile_stages(hash, 4), std::invalid_argument);
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash-group", hash, {ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, GroupKeyAloneCombinesDuplicatesAcrossTasksAndRetainsBothOutputSlots) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture("SELECT v AS g, v AS g FROM orders GROUP BY v", fixed);
    ASSERT_TRUE(input);
    const LogicalSchema output{{1, "g", {LogicalTypeId::BigInt}, true},
                               {2, "g_1", {LogicalTypeId::BigInt}, true}};
    EXPECT_EQ(input->plan().output(), output);
    const auto rows = "SELECT * FROM (VALUES (2,2), (3,3), (NULL,NULL)) t(g,g_1)";
    const auto local = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_NO_FATAL_FAILURE(expect_execution("local-keys-only", local, {}, rows, {}));
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    ProjectionColumns columns;
    const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    ASSERT_EQ(hash.stages.size(), 2u);
    EXPECT_EQ(hash.stages.front().tasks.size(), 2u);
    EXPECT_EQ(hash.stages.back().tasks.size(), 4u);
    EXPECT_EQ(columns.group_ordinal, 1u);
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{1, 1, 1}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash-keys-only", hash, {ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, ColumnCountsAndExtremaPreserveNullGroupsOnLocalAndHashReads) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const std::string sql = "SELECT k, COUNT(v) AS present, MIN(v) AS lo, COUNT(*) AS n, MAX(v) AS hi, "
                            "SUM(v) AS total FROM orders GROUP BY k";
    const auto input = capture(sql, fixed);
    ASSERT_TRUE(input);
    const LogicalSchema expected_output{{1, "k", {LogicalTypeId::BigInt}, true},
        {2, "present", {LogicalTypeId::BigInt}, false}, {3, "lo", {LogicalTypeId::BigInt}, true},
        {4, "n", {LogicalTypeId::BigInt}, false}, {5, "hi", {LogicalTypeId::BigInt}, true},
        {6, "total", {LogicalTypeId::Decimal, 38, 0}, true}};
    EXPECT_EQ(input->plan().output(), expected_output);
    EXPECT_EQ(frontend(fixed.at("orders"), sql).native_blocks.front().output_schema, expected_output);
    const auto rows = "SELECT * FROM (VALUES (NULL,1,2,1,2,2),(1,2,3,2,3,6),(2,0,NULL,1,NULL,NULL)) "
                      "t(k,present,lo,n,hi,total)";
    const auto local = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_NO_FATAL_FAILURE(expect_execution("packed-column-aggregates", local, {}, rows, {}));
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    const auto hash = application->compile_projection_job(*input, fixed, 4, [] {}, options);
    EXPECT_EQ(result_schema(hash), scalar_storage_schema(expected_output));
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash-column-aggregates", hash, {ExchangeKind::Hash}, rows, {}));
}

TEST_F(PlanHandoff, HiddenGroupKeyCombinesDuplicatesAcrossRowGroups) {
    TableCatalog fixed{{"orders", orders(true)}};
    auto &table = fixed.at("orders");
    table.file_statistics.at(table.files.front().string()).rows_known = false;
    collect_managed_row_groups(fixed, 1, {});
    NativePlanningOptions options;
    options.source_partition_bytes = 1;
    const auto input = capture("SELECT COUNT(*) AS n, SUM(v) AS total FROM orders GROUP BY k", fixed, 4, options);
    ASSERT_TRUE(input);
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {}, options);
    ASSERT_EQ(job.stages.size(), 2u);
    EXPECT_EQ(job.stages.front().tasks.size(), 2u);
    ASSERT_NO_FATAL_FAILURE(expect_execution("hidden-key", job, {ExchangeKind::Hash},
        "SELECT * FROM (VALUES (1,2),(4095,6)) t(n,total)", {}));
}

TEST_F(PlanHandoff, GroupedSumKeepsExactResultsBeyondBigInt) {
    auto table = orders_definition();
    const auto path = root / "wide.parquet";
    oracle->query("COPY (SELECT 1::BIGINT k, 9223372036854775807::BIGINT v FROM range(2)) TO " +
        sql_string(path.string()) + " (FORMAT PARQUET, FIELD_IDS {k:11, v:29})");
    table.files.push_back(path);
    table.file_statistics[path.string()].data_bytes = fs::file_size(path);
    const TableCatalog fixed{{"orders", table}};
    const auto input = capture("SELECT SUM(v) AS total FROM orders GROUP BY k", fixed);
    ASSERT_TRUE(input);
    const auto job = application->compile_projection_job(*input, fixed, 1, [] {});
    const StorageSchema expected_sum{{1, "total", {StorageTypeId::Decimal, 38, 0}, true}};
    EXPECT_EQ(result_schema(job), expected_sum);
    ASSERT_NO_FATAL_FAILURE(expect_execution("wide-group", job, {},
        "SELECT 18446744073709551614::DECIMAL(38,0) AS total", {}));
}

TEST_F(PlanHandoff, FilterOnlyColumnSurvivesGroupedBindingAndCannotDriveSampling) {
    const TableCatalog fixed{{"orders", orders(false)}};
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    const auto input = capture("SELECT k, COUNT(*) AS n FROM orders WHERE v IS NOT NULL GROUP BY k", fixed, 4, options);
    ASSERT_TRUE(input);
    ProjectionColumns columns;
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {}, options, {}, &columns);
    EXPECT_TRUE(columns.filtered);
    EXPECT_EQ(columns.group_ordinal, 0u);
    EXPECT_EQ(columns.ordinals, (std::vector<size_t>{0, 0, 1}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("filtered-group", job, {ExchangeKind::Hash},
        "SELECT * FROM (VALUES (NULL,1),(1,2)) t(k,n)", {}));
}

TEST_F(PlanHandoff, ContradictionWithHiddenGroupKeySealsAnEmptyCountWithoutSplitting) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture("SELECT COUNT(*) AS n FROM orders WHERE 1 = 0 GROUP BY k", fixed, 4);
    ASSERT_TRUE(input);
    FragmentReadProof proof;
    const auto graph = compile_bound_projection(*input, fixed, *runtime, 4, proof,
        [](physical::SourcePartitionDomain domain) {
            ADD_FAILURE() << "eliminated group requested splits";
            return physical::fixed_source_domain_partitions(domain);
        });
    EXPECT_EQ(proof.group_ordinal, 0u);
    EXPECT_EQ(proof.eliminated_scans.size(), 1u);
    EXPECT_EQ(graph.partition_count, 0u);
    ASSERT_EQ(graph.snapshots.size(), 1u);
    EXPECT_EQ(graph.snapshots.front().snapshot_id, 31u);
    const auto job = application->compile_projection_job(*input, fixed, 4, [] {});
    const StorageSchema count{{1, "n", {StorageTypeId::BigInt}, false}};
    EXPECT_EQ(result_schema(job), count);
    ASSERT_NO_FATAL_FAILURE(expect_empty_delivery(job, count));
}

TEST_F(PlanHandoff, GroupedEmptyInputProducesNoGlobalCount) {
    auto table = orders_definition();
    table.empty_source = true;
    const TableCatalog fixed{{"orders", table}};
    const auto input = capture("SELECT COUNT(*) AS n FROM orders GROUP BY k", fixed);
    ASSERT_TRUE(input);
    const auto job = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_NO_FATAL_FAILURE(expect_execution("empty-group", job, {}, "SELECT 0::BIGINT AS n WHERE FALSE", {}));
}

TEST_F(PlanHandoff, PruningUsesJoinBindingsAndOnlyPropagatesEnabledEquiKeys) {
    const auto fixed = paired_orders();
    const auto resolve = [&](const auto &) {
        return std::vector<SourceBinding>{source_binding("orders", fixed.at("orders")),
            source_binding("items", fixed.at("items"))};
    };
    for (const bool key : {true, false}) {
        const std::string sql = "SELECT a.v AS k FROM orders a JOIN items b ON b.v = a.k WHERE ";
        const auto wire = duckdb_frontend::bind_read(sql + (key ? "3 = b.v" : "b.k IS NULL"), resolve,
            [&](const duckdb_frontend::ProjectionBinding &offer) {
                const auto prune = [&](bool master, bool propagate) {
                    return projection_prunings(offer.projection, offer.source, offer.right, master, propagate);
                };
                const auto metadata = prune(false, true);
                EXPECT_EQ(metadata.count("orders"), 0u);
                if (key) {
                    const auto &eq = metadata.at("items").equality.value();
                    EXPECT_EQ(eq.field_id, 29u);
                    EXPECT_EQ(eq.value, 3);
                } else EXPECT_TRUE(metadata.empty());
                const auto local = prune(true, false);
                EXPECT_EQ(local.size(), 1u);
                const auto &domain = local.at("items").partitions.at(key ? 29 : 11);
                EXPECT_EQ(domain.includes_null, !key);
                const auto shared = prune(true, true);
                EXPECT_EQ(shared.size(), key ? 2u : 1u);
                if (key) {
                    const auto &peer = shared.at("orders").partitions.at(11);
                    EXPECT_FALSE(peer.includes_null);
                    EXPECT_EQ(peer.intervals, domain.intervals);
                    EXPECT_TRUE(peer.overlaps(3, 3));
                    EXPECT_FALSE(peer.overlaps(0, 1));
                } else EXPECT_EQ(shared.count("orders"), 0u);
                return true;
            });
        EXPECT_FALSE(wire);
    }
}

TEST_F(PlanHandoff, OriginalAndRestoredFiltersAgreeWithStaticFilePruning) {
    const auto table = orders(false);
    const TableCatalog fixed{{"orders", table}};
    for (const auto *predicate : {"k = 1", "2 = k", "k = -7", "k = 2147483647",
            "1 <= k AND k < 3", "k = 1 OR k IS NULL", "k = 2147483648", "2147483648 = k", "k IS NULL", "v IS NOT NULL",
            "2147483648 < k AND k <= 2147483650", "k IS NULL OR k > 2147483648",
            "k > 9223372036854775807", "k = 2147483648 AND v IS NULL",
            "k IS NULL OR v IS NULL", "k IS NULL OR k < v", "k IS NULL AND k IS NOT NULL",
            "(k IS NOT NULL AND v IS NULL) OR (k > 2147483648 AND v IS NOT NULL)"}) {
        SCOPED_TRACE(predicate);
        // Deliberately hide the filter column behind another column's alias.
        const auto sql = std::string("SELECT v AS k, v AS a, v AS b FROM orders WHERE ") + predicate;
        const auto control = frontend(table, sql);
        const auto domains = scan_partition_domains(control, false);
        const auto equality = fixed_source_integer_equality(control);
        const auto check = [&](const DuckDBProjection &projection, const BoundRelation &source) {
            const auto metadata = projection_prunings(projection, source, nullptr, false, false)[source.table];
            EXPECT_TRUE(metadata.partitions.empty());
            ASSERT_EQ(bool(metadata.equality), bool(equality));
            if (equality) {
                EXPECT_EQ(metadata.equality->field_id, equality->field_id);
                EXPECT_EQ(metadata.equality->value, equality->value);
            }
            const auto master = projection_prunings(projection, source, nullptr, true, false)[source.table];
            EXPECT_FALSE(master.equality);
            const auto &actual = master.partitions;
            if (domains.empty()) {
                EXPECT_TRUE(actual.empty());
                return;
            }
            const auto &expected_domains = domains.at("orders");
            ASSERT_EQ(actual.size(), expected_domains.size());
            for (const auto &[id, expected_domain] : expected_domains) {
                ASSERT_EQ(actual.count(id), 1u);
                EXPECT_EQ(actual.at(id).includes_null, expected_domain.includes_null);
                EXPECT_TRUE(actual.at(id).intervals == expected_domain.intervals);
            }
        };
        std::shared_ptr<const BoundProjectionRead> input;
        const auto wire = duckdb_frontend::bind_read(sql,
            [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
            [&](const duckdb_frontend::ProjectionBinding &offer) {
                check(offer.projection, offer.source);
                input = application->try_capture_projection(offer.plan, offer.environment, offer.projection,
                    offer.source, offer.output, fixed, 1, {}, {});
                return bool(input);
            });
        ASSERT_FALSE(wire);
        ASSERT_TRUE(input);
        unsigned pins = 0;
        ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &projection) -> const TableCatalog & {
            ++pins;
            check(projection, input->source());
            return fixed;
        };
        const auto job = application->compile_projection_job(*input, pin, 1, [] {});
        EXPECT_TRUE(job.validation);
        EXPECT_EQ(pins, 1u);
    }
}

TEST_F(PlanHandoff, TextDisjunctionKeepsNullAndBothExactValues) {
    auto table = orders_definition();
    table.schema.front().type = {LogicalTypeId::Varchar};
    const auto wire = duckdb_frontend::bind_read(
        "SELECT v FROM orders WHERE k = 'alpha' OR 'beta' = k OR k IS NULL",
        [&](const auto &) { return std::vector<SourceBinding>{source_binding("orders", table)}; },
        [&](const duckdb_frontend::ProjectionBinding &offer) {
            const auto pruning = projection_prunings(offer.projection, offer.source, nullptr, true, false)[offer.source.table];
            const auto &domain = pruning.partitions.at(11);
            EXPECT_TRUE(domain.includes_null);
            EXPECT_TRUE(domain.text_values && domain.text_values->size() == 2 &&
                domain.text_values->count("alpha") && domain.text_values->count("beta"));
            EXPECT_FALSE(projection_prunings(offer.projection, offer.source, nullptr, false, false)[offer.source.table].equality);
            return true;
        });
    EXPECT_FALSE(wire);
}

TEST_F(PlanHandoff, RestoredNullDomainNarrowsFilesAndKeepsTheRowFilter) {
    const TableCatalog all{{"orders", orders(false)}};
    const auto input = capture("SELECT v AS k, v AS a, v AS b FROM orders WHERE k IS NULL", all);
    ASSERT_TRUE(input);
    TableCatalog selected = all;
    ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &projection) -> const TableCatalog & {
        const auto pruning = projection_prunings(projection, input->source(), nullptr, true, false)[input->source().table];
        const auto &domain = pruning.partitions.at(11);
        EXPECT_TRUE(domain.includes_null);
        EXPECT_TRUE(domain.intervals.empty());
        // The first file contains NULL and 1. The second covers [1,2].
        auto &table = selected.at("orders");
        if (!domain.overlaps(1, 2)) {
            table.file_statistics.erase(table.files.back().string());
            table.files.pop_back();
        }
        return selected;
    };
    const auto job = application->compile_projection_job(*input, pin, 1, [] {});
    ASSERT_EQ(job.stages.size(), 1u);
    const auto &tasks = job.stages.front().tasks;
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks.front().inputs.size(), 1u);
    EXPECT_EQ(tasks.front().inputs.front().uri, "file://" + all.at("orders").files.front().string());
    expect_local_delivery("pruned", job, "SELECT 2::BIGINT k, 2::BIGINT a, 2::BIGINT b");
}

TEST_F(PlanHandoff, CancelledOrStalePinCannotReachSplitting) {
    const TableCatalog fixed{{"orders", orders(false)}};
    const auto input = capture(projection_sql, fixed);
    ASSERT_TRUE(input);
    TableCatalog stale = fixed;
    ++stale.at("orders").snapshot->snapshot_id;
    unsigned splits = 0, pins = 0;
    FragmentReadProof proof;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++splits;
        return physical::fixed_source_domain_partitions(domain);
    };
    ProjectionPin stale_pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & {
        ++pins;
        return stale;
    };
    EXPECT_THROW(compile_bound_projection(*input, stale_pin, *runtime, 1, proof, split), NativeQueryPlanningError);
    EXPECT_FALSE(proof.validation);
    // Both mutations leave the registered proxy names and types unchanged.
    for (bool change_id : {false, true}) {
        stale = fixed;
        auto &field = stale.at("orders").schema.back();
        if (change_id) field.id += 100;
        else field.nullable = !field.nullable;
        EXPECT_THROW(compile_bound_projection(*input, stale_pin, *runtime, 1, proof, split), NativeQueryPlanningError);
        EXPECT_FALSE(proof.validation);
    }
    CancellationSource cancel;
    NativePlanningCancellationScope scope(CancellationContext{}.with(cancel.token()));
    ProjectionPin cancelled_pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & {
        ++pins;
        cancel.cancel();
        return fixed;
    };
    EXPECT_THROW(compile_bound_projection(*input, cancelled_pin, *runtime, 1, proof, split, scope.cancellation()),
        Cancelled);
    EXPECT_FALSE(proof.validation);
    EXPECT_EQ(pins, 4u);
    EXPECT_EQ(splits, 0u);
}

TEST_F(PlanHandoff, StatisticsUsePinnedPredicateAndOutputColumnsBeforeOptimization) {
    check_statistics("SELECT v AS k, v AS a, v AS b FROM orders WHERE k IS NOT NULL", {0, 1, 1, 1}, {});
}

TEST_F(PlanHandoff, ScopedHiddenKeyReachesLookupAndPublicationWithOneReadLease) {
    check_statistics("SELECT SUM(v) AS total FROM orders GROUP BY k", {0, 1}, 0);
}

TEST_F(PlanHandoff, AuthenticatedExplainUsesMasterPruningWithoutWorkers) {
    authenticated_explain(true);
}

TEST_F(PlanHandoff, AuthenticatedExplainPushesBigIntEqualityToMetadataOnce) {
    authenticated_explain(false);
}

TEST_F(PlanHandoff, MissingProofDeclinesBeforeExportAndFailsAfterAuthenticatedSubmission) {
    check_rejected_transfer(std::string(projection_sql) + " WHERE k IS NOT NULL");
}

TEST_F(PlanHandoff, RequiredGroupKeyCannotUseCountsNonNullProof) {
    check_rejected_transfer("SELECT COUNT(*) AS n, v AS g, SUM(k) AS total FROM orders GROUP BY v");
}

TEST_F(PlanHandoff, GroupWithoutGrantUsesTheOrdinaryBindingOnce) {
    check_rejected_transfer("SELECT k, COUNT(*) AS n, SUM(v) AS total FROM orders GROUP BY k", false);
}

TEST_F(PlanHandoff, AuthenticatedGroupRestoresHiddenKeyForExplainWithoutWorkers) {
    authenticated_explain(false, true);
}

TEST_F(PlanHandoff, SignedGroupCannotSwapCountAndKeyNullabilityBeforeAcquisition) {
    const auto table = orders_definition();
    auto items = table;
    items.snapshot = SourceSnapshot{"items-id", 8, "file:///items.metadata.json", 44};
    const auto key = projection_key();
    std::atomic<unsigned> imports{0}, pins{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        unexpected_read, {}, [&](const auto &names, const auto &, const PlanningCheck &) {
            std::vector<SourceBinding> bindings{source_binding("orders", table)};
            if (names.size() == 2) bindings.push_back(source_binding("items", items));
            return bindings;
        }, {}, {}, {}, {}, {}, {}, {key, [](uint32_t, size_t) { return true; },
            [&](const VerifiedProjection &input, uint32_t count, const std::string &, const PlanningCheck &check) {
                ++imports;
                ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & {
                    ++pins;
                    throw std::logic_error("invalid grouped signature reached acquisition");
                };
                return application->compile_projection_job(*application->import_projection(input), pin, count, check);
            }});
    ClusterClient client(master.endpoint(), 3000);
    const auto reject = [&](const std::vector<std::string> &names, const std::string &sql) {
        const auto hello = projection_wire::hello(*key, "reader", names, 1);
        wire::ProjectionGrant grant;
        const auto bindings = client.read_context("reader", names, &hello, &grant);
        ASSERT_EQ(bindings.size(), names.size());
        projection_wire::verify_grant(*key, hello, bindings, grant);
        wire::ProjectionPayload payload;
        ASSERT_FALSE(duckdb_frontend::bind_read(sql,
            [&](const auto &resolved) {
                EXPECT_EQ(resolved, names);
                return bindings;
            }, [&](const duckdb_frontend::ProjectionBinding &offer) {
                payload.set_environment(offer.environment);
                payload.add_aliases(offer.source.alias);
                if (offer.right) payload.add_aliases(offer.right->alias);
                for (const auto &field : offer.output) *payload.add_output() = protobuf::to_wire(field);
                payload.set_logical_plan(export_bound_projection(offer));
                return true;
            }));
        ASSERT_EQ(payload.output_size(), 2);
        ASSERT_FALSE(payload.output(0).nullable());
        ASSERT_TRUE(payload.output(1).nullable());
        payload.mutable_output(0)->set_nullable(true);
        payload.mutable_output(1)->set_nullable(false);
        const auto sealed = projection_wire::seal(*key, grant, payload, true);
        const auto before = imports.load();
        EXPECT_THROW(client.explain_projection(1, "reader", sealed), std::exception);
        EXPECT_THROW(client.explain_projection(1, "reader", sealed), std::exception);
        EXPECT_EQ(imports.load(), before + 1);
    };
    ASSERT_NO_FATAL_FAILURE(reject({"orders"}, "SELECT COUNT(*) AS n, k FROM orders GROUP BY k"));
    ASSERT_NO_FATAL_FAILURE(reject({"orders", "items"},
        "SELECT COUNT(*) AS n, b.k FROM orders a JOIN items b ON a.k = b.v GROUP BY b.k"));
    ASSERT_NO_FATAL_FAILURE(reject({"orders", "items"},
        "SELECT COUNT(*) AS n, SUM(a.v) AS total FROM orders a JOIN items b ON a.k = b.v GROUP BY b.v"));
    ASSERT_NO_FATAL_FAILURE(reject({"orders"},
        "SELECT COUNT(v) AS n, MIN(v) AS lo FROM orders GROUP BY k"));
    ASSERT_NO_FATAL_FAILURE(reject({"orders", "items"},
        "SELECT COUNT(a.v) AS n, MAX(b.v) AS hi FROM orders a JOIN items b ON a.k = b.k GROUP BY b.k"));
    ASSERT_NO_FATAL_FAILURE(reject({"orders"},
        "WITH q AS (SELECT v,k FROM orders) SELECT COUNT(*), v FROM q GROUP BY v "
        "UNION ALL SELECT COUNT(k), v FROM q GROUP BY v"));
    EXPECT_EQ(imports.load(), 6u);
    EXPECT_EQ(pins.load(), 0u);
}

TEST_F(PlanHandoff, AuthenticatedRpcRejectsMixedAndReplayedPlansBeforePlanning) {
    const auto table = orders_definition();
    const auto key = projection_key();
    std::atomic<unsigned> imports{0};
    ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000,
        unexpected_read, {}, [&](const auto &, const auto &, const PlanningCheck &) {
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {}, {}, {}, {}, {}, {}, {key, [](uint32_t, size_t) { return true; },
            [&](const VerifiedProjection &, uint32_t, const std::string &, const PlanningCheck &) -> CompiledQuery {
                ++imports;
                throw ClusterQueryError("42501", "denied after authentication");
            }});
    ClusterClient client(master.endpoint(), 3000);
    const auto hello = projection_wire::hello(*key, "reader", {"orders"}, 1);
    wire::ProjectionGrant grant;
    const auto bindings = client.read_context("reader", {"orders"}, &hello, &grant);
    ASSERT_EQ(bindings.size(), 1u);
    projection_wire::verify_grant(*key, hello, bindings, grant);
    auto stale = bindings.front();
    ++stale.snapshot->snapshot_id;
    EXPECT_THROW(projection_wire::verify_grant(*key, hello, {stale}, grant), std::invalid_argument);
    wire::ProjectionPayload payload;
    payload.add_aliases("orders");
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
                EXPECT_EQ(wire->output(), logical_scalar_schema(expected));
                EXPECT_EQ(encode_native_query(wire->query), encode_native_query(frontend(table, sql)));
                continue;
            }
            calls = 0;
            FragmentReadProof restored;
            const auto graph = compile_bound_projection(*input, fixed, *runtime, 1, restored, split);
            EXPECT_TRUE(execution_plan_matches_validation(graph, restored.validation));
            EXPECT_EQ(!restored.eliminated_scans.empty(), eliminated);
            EXPECT_EQ(calls, unsigned(!eliminated));
        }

        calls = 0;
        const auto query = frontend(table, sql);
        FragmentReadProof proof;
        const bool candidate = application->is_fragment_candidate(query, fixed, 1, {}, {});
        std::optional<ExecutionPlan> submitted;
        if (candidate) submitted = try_compile_fragment_read(query, fixed, *runtime, 1, proof, split);
        EXPECT_EQ(submitted.has_value(), admitted);
        if (submitted) EXPECT_TRUE(execution_plan_matches_validation(*submitted, proof.validation));
        EXPECT_EQ(bool(proof.validation), admitted);
        EXPECT_EQ(!proof.eliminated_scans.empty(), eliminated);
        EXPECT_EQ(calls, unsigned(admitted && !eliminated));
    };
    const std::string sql = projection_sql;
    compare(sql, true);
    compare("SELECT v AS k, k AS a, k AS b FROM orders", true);
    compare(sql + " WHERE (k < v OR k IS NULL) AND v IS NOT NULL", true);
    compare(sql + " WHERE 1 = 1", true);
    compare(sql + " WHERE v < 2147483648", true); // BIGINT literal against BIGINT
    compare(sql + " WHERE CAST(NULL AS BIGINT) IS NULL", true);
    compare(sql + " WHERE v = 2", true);
    compare(sql + " WHERE 2 <= v AND v < 4", true);
    compare(sql + " WHERE v = 2 AND v = 3", true, true);
    compare(sql + " WHERE v = CAST(2.5 AS BIGINT)", false);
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
    EXPECT_FALSE(mapped->output().at(0).nullable);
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
        native_query_detail::RestoredScan source(receiver, input->source());
        auto restored = input->plan().restore(receiver, source.proxy(), logical_scalar_schema(expected));
        const auto shape = inspect_duckdb_projection(*restored.root, table.schema.size());
        ASSERT_TRUE(shape);
        // As in compile_bound_projection, estimates arrive only after the
        // LP is restored and inspected, on the same connection and port.
        const auto task = std::move(source).bind(fixed);
        EXPECT_EQ(task.port, 1u);
        EXPECT_EQ(task.identity, "orders");
        EXPECT_EQ(task.schema, scalar_storage_schema(table.schema));
        const auto read = native_query_detail::fragment::optimize_restored_projection(
            receiver, restored, *input, *shape, fixed);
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
        ProjectionPin pin = [&](duckdb::LogicalOperator &, const DuckDBProjection &) -> const TableCatalog & { return fixed; };
        const auto restored = compile_bound_projection(*input, pin, *runtime, 1, restored_proof, split);
        EXPECT_EQ(restored.stages.at(0).tasks.empty(), exact);
        EXPECT_EQ(calls, exact ? 0u : 1u);
        calls = 0;
        FragmentReadProof proof;
        const auto submitted = try_compile_fragment_read(query, fixed, *runtime, 1, proof, split);
        ASSERT_TRUE(submitted && proof.validation);
        EXPECT_EQ(submitted->stages.at(0).tasks.empty(), exact);
        EXPECT_EQ(!proof.eliminated_scans.empty(), exact);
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
    EXPECT_EQ(proof.eliminated_scans.size(), 1u);
    const auto job = application->compile_projection_job(*input, fixed, 1, [] {});
    ASSERT_TRUE(job.native_job && job.result_action_factory && job.validation);
    EXPECT_TRUE(job.stages.at(0).tasks.empty());
    ASSERT_NO_FATAL_FAILURE(expect_empty_delivery(job, expected));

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
        EXPECT_TRUE(proof.eliminated_scans.empty());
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
    std::vector<size_t> references{42};
    EXPECT_THROW(compile_bound_projection(*input, fixed, *runtime, 2, proof, split, {}, &references),
        physical::InvalidPhysicalPlan);
    ASSERT_EQ(calls, 1u);
    EXPECT_FALSE(proof.validation);
    EXPECT_EQ(references, (std::vector<size_t>{42}));
    const auto graph = compile_bound_projection(*input, fixed, *runtime, 2, proof, split, {}, &references);
    EXPECT_EQ(references, (std::vector<size_t>{0, 1, 1}));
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
    const auto restore = [&] {
        return input->plan().restore(receiver, native_source_definition(source), logical_scalar_schema(expected));
    };
    ASSERT_FALSE(receiver.Query("SET default_order = 'DESC'")->HasError());
    EXPECT_THROW(restore(), std::invalid_argument);
    ASSERT_FALSE(receiver.Query("RESET default_order")->HasError());
    auto restored = restore();
    const auto shape = inspect_duckdb_projection(*restored.root, fixed.at("orders").schema.size());
    ASSERT_TRUE(shape);
    ASSERT_TRUE(native_query_detail::fragment::optimize_restored_projection(receiver, restored, *input, *shape, fixed));
}
} // namespace
