#pragma once
#include "lemo/plan/projection_wire.hpp"
#include "lemo/plan/projection_transfer.hpp"
#include "lemo/transport/grpc.hpp"
#include <duckdb_frontend.grpc.pb.h>
#include "../../../frontend/duckdb/src/client.hpp"
#include "../../../frontend/duckdb/src/service.hpp"

namespace {
// The real SQL client and frontend talk to an isolated Master over gRPC.
// Only the Master fixture chooses the route. No SQL or dialect dispatch.
class DuckDBFragmentRead : public NativeFragmentArchive {
protected:
    enum class Case { Standard, StandardGroups, Packed, Groups, Ordered, Disabled, CastFilter, Empty, Denied, Stale, CancelSelected, DeliveryFailure };

    static TableDefinition orders_definition() {
        TableDefinition table({}, {{11, "k", {LogicalTypeId::BigInt}, true},
                                   {29, "v", {LogicalTypeId::BigInt}, true}});
        table.snapshot = SourceSnapshot{"orders-id", 7, "file:///orders.metadata.json", 31};
        return table;
    }

    TableDefinition orders(bool groups) {
        auto table = orders_definition();
        const auto write = [&](const std::string &name, const std::string &select) {
            auto path = root / (name + ".parquet");
            oracle->query("COPY (" + select + ") TO " + sql_string(path.string()) +
                " (FORMAT PARQUET, FIELD_IDS {k:11, v:29}, ROW_GROUP_SIZE 2048)");
            table.files.push_back(path);
            table.file_statistics[path.string()].data_bytes = fs::file_size(path);
        };
        if (groups) {
            // Both groups contribute, including a duplicate across the boundary.
            write("groups", "SELECT CASE WHEN i <> 0 THEN 1::BIGINT END k, "
                "CASE WHEN i = 0 THEN 2::BIGINT WHEN i IN (1,2048) THEN 3::BIGINT END v "
                "FROM range(4096) t(i)");
        } else {
            write("first", "SELECT k::BIGINT k, v::BIGINT v FROM (VALUES (NULL,2),(1,3)) t(k,v)");
            write("last", "SELECT k::BIGINT k, v::BIGINT v FROM (VALUES (1,3),(2,NULL)) t(k,v)");
        }
        return table;
    }

    static void check_binding(const NativeQuery &plan) {
        ASSERT_TRUE(plan.relational);
        ASSERT_EQ(plan.relational->relations.size(), 1u);
        const auto &relation = plan.relational->relations.front();
        EXPECT_EQ(relation.table, "orders");
        ASSERT_TRUE(relation.definition.snapshot);
        EXPECT_EQ(relation.definition.snapshot->snapshot_id, 31);
        const auto &block = plan.native_blocks.at(plan.native_root - 1);
        ASSERT_EQ(block.output_schema.size(), 3u);
        ASSERT_EQ(block.projections.size(), 3u);
        for (size_t i = 0; i < 3; ++i) {
            const auto &field = block.output_schema[i];
            EXPECT_EQ(field.name, std::string(1, "kab"[i]));
            EXPECT_EQ(field.id, i + 1);
            EXPECT_EQ(field.type, LogicalType{LogicalTypeId::BigInt});
            EXPECT_TRUE(field.nullable);
            const auto &expression = block.projections[i].expression;
            ASSERT_TRUE(expression);
            EXPECT_EQ(expression->kind, ExpressionKind::Column);
            EXPECT_EQ(expression->column_id, i ? 29u : 11u);
        }
    }

    void check_splits(const ExecutionPlan &job, const TableDefinition &table, bool groups) {
        ASSERT_EQ(job.stages.size(), 1u);
        const auto &result = job.stages.front();
        EXPECT_EQ(result.id, job.result_stage);
        EXPECT_TRUE(result.exchanges.empty());
        EXPECT_EQ(result_schema(job), expected);
        if (groups) {
            ASSERT_EQ(result.tasks.size(), 2u);
            for (size_t i = 0; i < 2; ++i) {
                const auto &inputs = result.tasks[i].inputs;
                ASSERT_EQ(inputs.size(), 1u);
                EXPECT_EQ(inputs.front().uri, "file://" + table.files.front().string());
                ASSERT_TRUE(inputs.front().range);
                EXPECT_EQ(inputs.front().range->begin, i * 2048);
                EXPECT_EQ(inputs.front().range->end, (i + 1) * 2048);
            }
        } else {
            ASSERT_EQ(result.tasks.size(), 1u);
            std::multiset<std::string> actual, files;
            for (const auto &input : result.tasks.front().inputs) {
                EXPECT_FALSE(input.range);
                actual.insert(input.uri);
            }
            for (const auto &path : table.files) files.insert("file://" + path.string());
            EXPECT_EQ(actual, files);
        }
    }

    // One isolated Master per case. Its durable request ID is distinct
    // from the execution ID bound to the metadata read, even for zero tasks.
    void check_cursor_history(const std::string &request, std::string &execution) const {
        drain_logging();
        std::ifstream history(root / "master" / "logs" / "query-history.log");
        ASSERT_TRUE(history);
        std::vector<std::string> lifecycle;
        for (std::string line; std::getline(history, line);) {
            if (line.find("\"request_id\":\"" + request + "\"") == std::string::npos) continue;
            for (const std::string event : {"result_cursor_opened", "result_cursor_closed",
                    "result_consumer_detached", "query_released"}) {
                if (line.find("\"event\":\"" + event + "\"") == std::string::npos) continue;
                lifecycle.push_back(event);
                const std::string field = "\"query_id\":";
                const auto pos = line.find(field);
                ASSERT_NE(pos, std::string::npos);
                std::istringstream value(line.substr(pos + field.size()));
                std::string id;
                ASSERT_TRUE(value >> std::quoted(id));
                ASSERT_FALSE(id.empty());
                if (execution.empty()) execution = id;
                EXPECT_EQ(execution, id);
            }
        }
        EXPECT_EQ(lifecycle, (std::vector<std::string>{"result_cursor_opened",
            "result_cursor_closed", "result_consumer_detached"}));
    }

    void check_failed_request(const std::string &execution, const std::string &terminal) const {
        const auto path = root / "master" / "logs" / "query-history.log";
        drain_logging();
        std::ifstream history(path);
        ASSERT_TRUE(history);
        std::string request;
        const std::string field = "\"request_id\":";
        for (std::string line; std::getline(history, line);) {
            if (line.find("\"query_id\":\"" + execution + "\"") == std::string::npos) continue;
            const auto pos = line.find(field);
            if (pos == std::string::npos) continue;
            std::istringstream value(line.substr(pos + field.size()));
            ASSERT_TRUE(value >> std::quoted(request));
            break;
        }
        ASSERT_FALSE(request.empty());
        expect_service_history(path, request, execution, terminal);
    }

    std::shared_ptr<const MessageKey> projection_key(const std::string &name = "projection.key") {
        const auto path = root / name;
        std::ofstream file(path, std::ios::binary);
        fs::permissions(path, fs::perms::owner_read | fs::perms::owner_write);
        file << MessageKey::nonce();
        file.close();
        auto key = std::make_shared<MessageKey>(path.c_str());
        fs::remove(path);
        return key;
    }

    enum class Entry { Isolated, Master, Authenticated, AuthenticatedWithObserver };
    void execute_sql(Case scenario, Entry entry = Entry::Isolated) {
        using namespace std::chrono_literals;
        const bool authenticated = entry == Entry::Authenticated || entry == Entry::AuthenticatedWithObserver;
        const bool observe = entry != Entry::Authenticated;
        const bool groups = scenario == Case::Groups || scenario == Case::StandardGroups;
        const bool standard = scenario == Case::Standard || scenario == Case::StandardGroups;
        const bool denied = scenario == Case::Denied;
        const bool stale = scenario == Case::Stale;
        const bool cancel = scenario == Case::CancelSelected;
        const bool fail = scenario == Case::DeliveryFailure;
        const bool success = !denied && !stale && !cancel && !fail;
        const bool empty = scenario == Case::Empty;
        const bool fragment = scenario == Case::Packed || scenario == Case::Groups || fail || cancel;
        auto table = orders(groups);
        const auto binding = source_binding("orders", table);
        if (stale) ++table.snapshot->snapshot_id;
        FixedReadPeer peer(root / "journal", {{"orders", table}});
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        auto trace = std::make_shared<PublicationTrace>();
        auto retired = trace->retired.get_future();
        trace->expected_tasks = groups ? 2 : 1;
        if (fail) trace->resume.set_value(); // Fail immediately after the real delivery.
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, observe ? trace : nullptr,
            scenario == Case::Disabled, JoinStrategy::Auto, peer.catalog(), false,
            {true, true, groups ? 1ULL : 128ULL << 20, 4ULL << 20});
        const bool native = authenticated && !observe && (fragment || empty || stale);
        std::atomic<unsigned> contexts{0}, plans{0}, compiled{0}, imported{0};
        const auto describe = [&](const std::vector<std::string> &names, const std::string &principal,
                const PlanningCheck &check) {
            check();
            ++contexts;
            EXPECT_EQ(principal, "reader");
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{binding};
        };
        const auto inspect = [&](CompiledQuery job) {
            ++compiled;
            EXPECT_EQ(bool(job.read_published), observe);
            if (!observe) {
                // Keep the fixture's delivery probe independent of NDV observation.
                job.read_published = [owner = std::make_shared<ServiceNotification>(trace)] {
                    ++owner->trace->notifications;
                };
            }
            if (!job.lifecycle || !job.native_job || !job.read_published ||
                bool(job.native_job->fragment) != (fragment || empty))
                throw std::logic_error("unexpected SQL read route");
            if (fragment || standard) check_splits(job, table, groups);
            if (empty) {
                EXPECT_EQ(job.stages.size(), 1u);
                EXPECT_TRUE(job.stages.at(0).tasks.empty());
            }
            if (fragment) observe_scoped_job(job, trace,
                cancel ? PublicationCase::CancelSelected : PublicationCase::RemoteRows, true);
            if (fail) job.result_action_factory = std::make_shared<FragmentDeliveryProbe>(
                job.result_action_factory, trace, true);
            return job;
        };

        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) {
            if (++plans != 1) throw std::logic_error("repeated SQL submission");
            check_binding(plan);
            // The compatibility controls deliberately use the generic compiler.
            // All Master cases exercise the same routing as ordinary clients.
            const auto compile = [&] {
                if (standard) return compiler(plan, partitions, principal, check, {}, {}, false, &jobs);
                if (entry != Entry::Isolated)
                    return compiler.compile_master_read(plan, partitions, principal, check, false, &jobs);
                return compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
            };
            return inspect(compile());
        };
        ClusterProjectionResolver projections;
        if (authenticated) {
            projections.key = projection_key();
            projections.accepts = [&](uint32_t partitions) {
                return compiler.can_receive_projection(partitions, false);
            };
            projections.compile = [&](const VerifiedProjection &input, uint32_t partitions,
                    const std::string &principal, const PlanningCheck &check) {
                if (++plans != 1) throw std::logic_error("repeated projection submission");
                ++imported;
                EXPECT_EQ(input.source().table, "orders");
                EXPECT_EQ(input.source().definition.schema, binding.source_schema);
                EXPECT_EQ(input.output(), logical_scalar_schema(expected));
                auto job = compiler.compile_master_projection(input, partitions, principal, check, false);
                return inspect(std::move(job));
            };
        }

        test::FragmentArchiveJournal journals(root / "catalog", Fault::None);
        QueryConsumptionOptions consumption;
        consumption.journal = journals.make(false);
        NetworkOptions options;
        options.aqe_enabled = false;
        ClusterQueryService master({"127.0.0.1", 0}, "127.0.0.1", root / "master", options, 60000,
            unexpected_read, consumption, describe, {}, {}, {}, {}, {}, resolve, projections);
        DeferredDrain drain(*manager, master);
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker", journals.make(true));
        worker.start();
        WorkerRegistration membership(master.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        duckdb_frontend::Server frontend({{"127.0.0.1", 0}, master.endpoint(), root / "frontend",
            "reader", {"orders"}, {}, groups ? 4u : 1u, export_bound_projection, projections.key});
        std::string sql = "SELECT k, v AS a, v AS b FROM orders WHERE v IS NOT NULL";
        if (scenario == Case::Ordered) sql += " ORDER BY k NULLS FIRST LIMIT 2";
        if (scenario == Case::CastFilter) sql = "SELECT k, v AS a, v AS b FROM orders WHERE v >= 2";
        if (empty) sql = "SELECT k, v AS a, v AS b FROM orders WHERE 1 = 0";
        if (denied) sql = "SELECT k FROM forbidden";
        std::ostringstream output;
        std::string error;
        const auto submit = [&] {
            try {
                duckdb_frontend::run_query(frontend.endpoint().str(), sql, output);
            } catch (const std::exception &e) {
                error = e.what();
            }
        };
        if (cancel) {
            auto reached = trace->reached.get_future();
            auto pending = std::async(std::launch::async, submit);
            {
                Resume resume{*trace};
                ASSERT_EQ(reached.wait_for(5s), std::future_status::ready);
                ClusterClient client(master.endpoint(), 3000);
                const auto active = client.observe();
                ASSERT_EQ(active.queries_size(), 1);
                wire::QueryId request;
                request.set_request_id(active.queries(0).id());
                ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, request.request_id()));
                using Stub = wire::DuckDBFrontend::Stub;
                auto reply = invoke_rpc<wire::Ack, Stub>(frontend.endpoint(), 3000, request,
                    &Stub::CancelQuery, transport_detail::RpcClass::Lifecycle);
                ASSERT_EQ(reply.state(), "accepted");
            }
            pending.get();
        } else {
            submit();
        }
        EXPECT_EQ(contexts.load(), denied ? 0u : 1u);
        EXPECT_EQ(plans.load(), denied ? 0u : 1u);
        EXPECT_EQ(reads.authorizations.load(), denied ? 0u : 1u);
        EXPECT_EQ(compiled.load(), denied || stale ? 0u : 1u) << error;
        EXPECT_EQ(imported.load(), native ? 1u : 0u);
        EXPECT_EQ(reads.observations.load(), denied || stale || !observe ? 0u : 1u);
        if (denied || stale) {
            EXPECT_NE(error.find(denied ? "source is not authorized" :
                "fixed read differs from bound source snapshot"), std::string::npos) << error;
            EXPECT_TRUE(output.str().empty());
            EXPECT_TRUE(journals.events().empty());
            EXPECT_FALSE(peer.recorded.load());
            if (denied) peer.expect_no_read();
            else peer.expect_released();
            return;
        }
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready) << error;
        EXPECT_EQ(trace->notifications, success ? 1u : 0u);
        if (fragment) {
            ASSERT_TRUE(trace->selection) << error;
            EXPECT_EQ(trace->completions, 1u);
            EXPECT_EQ(trace->selection->statistics.selected.size(), trace->expected_tasks);
        }
        if (cancel) {
            EXPECT_NE(error.find("57014"), std::string::npos) << error;
            EXPECT_FALSE(trace->timed_out);
            EXPECT_TRUE(output.str().empty());
            EXPECT_TRUE(journals.events().empty());
        } else if (fail) {
            EXPECT_NE(error.find("injected failure after fragment delivery"), std::string::npos) << error;
            EXPECT_TRUE(output.str().empty());
            ASSERT_TRUE(trace->delivered);
            ASSERT_EQ(trace->delivered->remote_files.size(), 1u);
            expect_released_lease(worker, trace->selected);
        } else {
            ASSERT_TRUE(error.empty()) << error;
            if (scenario == Case::Ordered) {
                EXPECT_EQ(output.str(), "\\N\t2\t2\n1\t3\t3\n");
            } else if (empty) {
                EXPECT_TRUE(output.str().empty());
            } else {
                std::istringstream stream(output.str());
                std::multiset<std::string> rows;
                for (std::string line; std::getline(stream, line);) rows.insert(line);
                EXPECT_EQ(rows, (std::multiset<std::string>{"\\N\t2\t2", "1\t3\t3", "1\t3\t3"}));
            }
        }
        const auto events = journals.events();
        const auto count = [&](const std::string &kind) {
            return std::count_if(events.begin(), events.end(), [&](const auto &e) { return e.first == kind; });
        };
        std::string execution;
        if (!success) {
            EXPECT_EQ(count("committed"), 0);
            execution = trace->selected.query_id;
            ASSERT_NO_FATAL_FAILURE(check_failed_request(execution, cancel ? "cancelled" : "failed"));
        } else {
            ASSERT_EQ(count("committed"), 1);
            const auto &request = std::find_if(events.begin(), events.end(),
                [](const auto &event) { return event.first == "committed"; })->second;
            ASSERT_NO_FATAL_FAILURE(check_cursor_history(request, execution));
            wire::StoredQueryResult history;
            ASSERT_TRUE(history.ParseFromString(durable_metadata::read(
                root / "catalog" / "result-history" / (request + ".pb"))));
            EXPECT_TRUE(history.committed());
            EXPECT_EQ(history.sealed_empty(), empty);
            EXPECT_EQ(history.files_size(), empty ? 0 : groups ? 2 : 1);
            EXPECT_EQ(count("archived"), history.files_size());
        }
        if (fragment) EXPECT_EQ(trace->selected.query_id, execution);
        if (!empty) {
            ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
            peer.expect_held();
            drain.drained.get()();
        }
        peer.expect_released(execution, empty ? nullptr : &worker, success);
    }
};

TEST_F(DuckDBFragmentRead, AuthenticatedObserverPublishesOnceThroughCompatibilitySubmission) {
    execute_sql(Case::Packed, Entry::AuthenticatedWithObserver);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionPacksBothFiles) {
    execute_sql(Case::Packed, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionSplitsAndDeliversBothRowGroups) {
    execute_sql(Case::Groups, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionKeepsZeroTaskResult) {
    execute_sql(Case::Empty, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionDoesNotRetryStaleSnapshot) {
    execute_sql(Case::Stale, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionDrainsCancelledSelection) {
    execute_sql(Case::CancelSelected, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedProjectionDoesNotRetryFailedDelivery) {
    execute_sql(Case::DeliveryFailure, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, AuthenticatedFrontendDeclinesImplicitCastBeforeSubmission) {
    execute_sql(Case::CastFilter, Entry::Authenticated);
}
TEST_F(DuckDBFragmentRead, DisabledRuleKeepsSingleCompatibilitySubmission) {
    execute_sql(Case::Disabled, Entry::Authenticated);
}

TEST_F(DuckDBFragmentRead, MasterPacksBothSmallFiles) {
    execute_sql(Case::Packed, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterSplitsAtRowGroupBoundary) {
    execute_sql(Case::Groups, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterDisabledPruningKeepsStandardRead) {
    execute_sql(Case::Disabled, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterOptimizedEmptySealsFragmentWithoutDispatch) {
    execute_sql(Case::Empty, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterDeclinesImplicitCastOnTheSameRequest) {
    execute_sql(Case::CastFilter, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterStaleSnapshotAbortsBeforeDispatch) {
    execute_sql(Case::Stale, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterCancelAfterSelectionPreventsPublication) {
    execute_sql(Case::CancelSelected, Entry::Master);
}
TEST_F(DuckDBFragmentRead, MasterFailedDeliveryDoesNotResubmit) {
    execute_sql(Case::DeliveryFailure, Entry::Master);
}

TEST_F(DuckDBFragmentRead, StandardReadPreservesDuplicateProjection) { execute_sql(Case::Standard); }
TEST_F(DuckDBFragmentRead, StandardReadSplitsOneFileAtRowGroupBoundary) { execute_sql(Case::StandardGroups); }
TEST_F(DuckDBFragmentRead, FragmentPacksBothSmallFiles) { execute_sql(Case::Packed); }
TEST_F(DuckDBFragmentRead, FragmentSplitsOneFileAtRowGroupBoundary) { execute_sql(Case::Groups); }
TEST_F(DuckDBFragmentRead, OrderedLimitUsesStandardRead) { execute_sql(Case::Ordered); }
TEST_F(DuckDBFragmentRead, DisabledPruningUsesStandardRead) { execute_sql(Case::Disabled); }
TEST_F(DuckDBFragmentRead, OptimizedEmptyUsesZeroTaskFragment) { execute_sql(Case::Empty); }
TEST_F(DuckDBFragmentRead, UnauthorizedTableNeverReachesMaster) { execute_sql(Case::Denied); }
TEST_F(DuckDBFragmentRead, StaleSnapshotAbortsBeforeDispatch) { execute_sql(Case::Stale); }
TEST_F(DuckDBFragmentRead, CancelAfterSelectionPreventsPublication) { execute_sql(Case::CancelSelected); }
TEST_F(DuckDBFragmentRead, FailedDeliveryDoesNotResubmit) { execute_sql(Case::DeliveryFailure); }
} // namespace
