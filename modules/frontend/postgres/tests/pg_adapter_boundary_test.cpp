#include "gtest_runner.hpp"
#include "lemo/frontend/pg_bridge.h"
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

static int run_contract_scenario(int argc, char **argv) {
    try {
        if (argc != 2) throw std::runtime_error("expected a PG adapter boundary case");
        const std::string name = argv[1];
        LemoPgError error{};
        LemoPgQuery query{};
        LemoPgNativeBlock block{};
        query.native_blocks = query.native_root = 1;
        query.native_block = &block;
        if (name == "session-partitions" || name == "session-principal") {
            std::unique_ptr<void, decltype(&lemo_pg_plan_free)> plan(
                lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
            if (!plan) throw std::runtime_error(error.message);
            const auto wire = lemo_pg_plan_wire(plan.get());
            const auto principal = name == "session-principal" ? "" : "reader";
            const uint32_t partitions = name == "session-partitions" ? 0 : 1;
            std::unique_ptr<void, decltype(&lemo_pg_session_free)> session(
                lemo_pg_session_start("127.0.0.1:1", wire, principal, partitions, 10, 1024, &error),
                lemo_pg_session_free);
            if (session || !std::strstr(error.message, "invalid session options"))
                throw std::runtime_error("invalid Session options crossed the thread/RPC boundary");
            std::cout << "PASS " << name << '\n';
            return 0;
        }
        const LemoPgQuery *input = &query;
        const char *expected = "native Query requires scoped blocks";
        if (name == "null-query") input = nullptr;
        else if (name == "source-count") query.sources = 129;
        else if (name == "missing-block") {
            query.native_block = nullptr;
            expected = "invalid PG query dimensions";
        } else throw std::runtime_error("unknown PG adapter boundary case");
        std::unique_ptr<void, decltype(&lemo_pg_plan_free)> rejected(
            lemo_pg_adapt_native_query(input, &error), lemo_pg_plan_free);
        if (rejected || std::strcmp(error.sqlstate, "0A000") ||
            !std::strstr(error.message, expected))
            throw std::runtime_error("PG ABI did not return the expected structured rejection");
        query = {};
        query.native_blocks = query.native_root = 1;
        query.native_block = &block;
        std::unique_ptr<void, decltype(&lemo_pg_plan_free)> healthy(
            lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
        if (!healthy || !lemo_pg_plan_wire(healthy.get()))
            throw std::runtime_error("rejected adapter request damaged the next valid request");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(PgAdapterBoundaryTest, missing_block) {
    char program[] = "pg_adapter_boundary_test";
    char scenario[] = "missing-block";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(PgAdapterBoundaryTest, null_query) {
    char program[] = "pg_adapter_boundary_test";
    char scenario[] = "null-query";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(PgAdapterBoundaryTest, source_count) {
    char program[] = "pg_adapter_boundary_test";
    char scenario[] = "source-count";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(PgAdapterBoundaryTest, session_partitions) {
    char program[] = "pg_adapter_boundary_test";
    char scenario[] = "session-partitions";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(PgAdapterBoundaryTest, session_principal) {
    char program[] = "pg_adapter_boundary_test";
    char scenario[] = "session-principal";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
