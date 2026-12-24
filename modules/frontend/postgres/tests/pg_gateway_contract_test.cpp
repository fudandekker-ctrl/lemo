#include "gtest_runner.hpp"
#include "lemo/frontend/pg_bridge.h"
#include "lemo/protocol/read_context.hpp"
#include "lemo/plan/statement.hpp"
#include <transport.pb.h>
#include <array>
#include <cstring>
#include <cstdlib>
#include <optional>
#include <utility>
#include <vector>
#include <memory>
#include <string>

TEST(PgGateway, IdentityBufferBoundaryAndRecovery) {
    LemoPgError error{};
    std::array<char, 128> buffer{};
    ASSERT_EQ(lemo_pg_new_identity(buffer.data(), buffer.size(), &error), 1);
    const auto length = std::strlen(buffer.data());
    EXPECT_EQ(std::string(buffer.data()).substr(0, 3), "pg-");
    buffer.fill('x');
    EXPECT_EQ(lemo_pg_new_identity(buffer.data(), length, &error), 0);
    EXPECT_STREQ(error.sqlstate, "0A000");
    EXPECT_STREQ(error.message, "identity buffer too small");
    for (char value : buffer) EXPECT_EQ(value, 'x');
    EXPECT_EQ(lemo_pg_new_identity(buffer.data(), length + 1, &error), 1);
    EXPECT_EQ(std::strlen(buffer.data()), length);
    EXPECT_EQ(lemo_pg_new_identity(nullptr, buffer.size(), nullptr), 0);
}

TEST(PgGateway, ReadContextAdmissionBeforeRpc) {
    LemoPgError error{};
    const char *sources[] = {"orders"};
    auto reject = [&](const char *principal, const char *const *names, uint32_t count,
                      const char *message) {
        std::unique_ptr<void, decltype(&lemo_pg_rpc_free)> handle(
            lemo_pg_read_context_start("127.0.0.1:1", principal, names, count, &error),
            lemo_pg_rpc_free);
        EXPECT_FALSE(handle);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, message);
    };
    reject("", sources, 1, "invalid read context input");
    const std::string long_role(257, 'r');
    reject(long_role.c_str(), sources, 1, "invalid read context input");
    reject("reader", nullptr, 1, "invalid read context input");
    reject("reader", sources, 0, "invalid read context input");
    reject("reader", sources, 130, "invalid read context input");
    const char *missing[] = {nullptr};
    reject("reader", missing, 1, "invalid read context source");
    const char *empty[] = {""};
    reject("reader", empty, 1, "invalid read context source");
    const std::string long_source(257, 's');
    const char *oversized[] = {long_source.c_str()};
    reject("reader", oversized, 1, "invalid read context source");
}

TEST(PgGateway, ContextBindingAndMalformedContextIsolation) {
    LemoPgError error{};
    using Context = std::unique_ptr<void, decltype(&lemo_pg_context_free)>;
    Context invalid(lemo_pg_context(nullptr, &error), lemo_pg_context_free);
    EXPECT_FALSE(invalid);
    EXPECT_STREQ(error.sqlstate, "0A000");
    EXPECT_STREQ(error.message, "missing read context");
    const auto binding = lemo::encode_source_binding(lemo::source_binding(
        "orders", lemo::TableDefinition({}, {{1, "id", {lemo::LogicalTypeId::Integer}, false}})));
    const auto wire = lemo::encode_read_context({binding});
    Context healthy(lemo_pg_context(wire.c_str(), &error), lemo_pg_context_free);
    ASSERT_TRUE(healthy);
    EXPECT_EQ(lemo_pg_context_count(healthy.get()), 1u);
    EXPECT_STREQ(lemo_pg_context_binding(healthy.get(), 0), binding.c_str());
    EXPECT_EQ(lemo_pg_context_binding(healthy.get(), 1), nullptr);
    EXPECT_EQ(lemo_pg_context_count(nullptr), 0u);
    EXPECT_EQ(lemo_pg_context_binding(nullptr, 0), nullptr);
}

TEST(PgGateway, MetadataAdmissionRejectsBeforeRpc) {
    LemoPgError error{};
    using Rpc = std::unique_ptr<void, decltype(&lemo_pg_rpc_free)>;
    const std::string oversized(512 * 1024 + 1, 'x');
    for (auto partitions : {0u, 4097u, 10000u, 10001u}) {
        Rpc handle(lemo_pg_explain_start("127.0.0.1:1", "invalid", "reader", partitions, &error), lemo_pg_rpc_free);
        EXPECT_FALSE(handle);
        EXPECT_STREQ(error.message, "invalid plan explanation input");
        EXPECT_STREQ(error.sqlstate, "0A000");
    }
    Rpc explain(lemo_pg_explain_start("127.0.0.1:1", oversized.c_str(), "reader", 1, &error), lemo_pg_rpc_free);
    EXPECT_FALSE(explain);
    EXPECT_STREQ(error.message, "invalid plan explanation input");
    for (const char *wire : {static_cast<const char *>(nullptr), oversized.c_str()}) {
        Rpc describe(lemo_pg_describe_native_start("127.0.0.1:1", "reader", wire, &error), lemo_pg_rpc_free);
        EXPECT_FALSE(describe);
        EXPECT_STREQ(error.message, "invalid native description input");
        EXPECT_STREQ(error.sqlstate, "0A000");
    }
    Rpc owned(lemo_pg_describe_native_plan_start("127.0.0.1:1", "reader", nullptr, &error), lemo_pg_rpc_free);
    EXPECT_FALSE(owned);
    EXPECT_STREQ(error.message, "invalid owned native description input");
    LemoPgNativeBlock block{};
    LemoPgQuery query{};
    query.native_blocks = query.native_root = 1;
    query.native_block = &block;
    std::unique_ptr<void, decltype(&lemo_pg_plan_free)> executable(
        lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
    ASSERT_TRUE(executable) << error.message;
    Rpc wrong_kind(lemo_pg_describe_native_plan_start("127.0.0.1:1", "reader", executable.get(), &error), lemo_pg_rpc_free);
    EXPECT_FALSE(wrong_kind);
    EXPECT_STREQ(error.message, "expected owned native analysis handle");
}

TEST(PgGateway, SessionLimitsRejectBeforeExecution) {
    LemoPgNativeBlock block{};
    LemoPgQuery query{};
    query.native_blocks = query.native_root = 1;
    query.native_block = &block;
    LemoPgError error{};
    std::unique_ptr<void, decltype(&lemo_pg_plan_free)> plan(
        lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
    ASSERT_TRUE(plan) << error.message;
    const char *wire = lemo_pg_plan_wire(plan.get());
    for (const auto limits : {std::array<uint32_t, 2>{0, 256}, {1025, 256}, {1, 255}, {1, 1024 * 1024 + 1}}) {
        std::unique_ptr<void, decltype(&lemo_pg_session_free)> session(
            lemo_pg_session_start("127.0.0.1:1", wire, "reader", 1, limits[0], limits[1], &error),
            lemo_pg_session_free);
        EXPECT_FALSE(session);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, "result batch: invalid negotiated limits");
    }
    const std::string oversized_role(257, 'r');
    std::unique_ptr<void, decltype(&lemo_pg_session_free)> session(
        lemo_pg_session_start("127.0.0.1:1", wire, oversized_role.c_str(), 1, 1, 256, &error),
        lemo_pg_session_free);
    EXPECT_FALSE(session);
    EXPECT_STREQ(error.message, "invalid session options");
}

TEST(PgGateway, WriteOperationAdmissionPreservesSqlstate) {
    LemoPgError error{};
    for (const auto &operation : {std::string(), std::string(31, 'a'), std::string(33, 'a'),
                                  std::string(32, 'A'), std::string(32, 'g')}) {
        std::unique_ptr<void, decltype(&lemo_pg_rpc_free)> rpc(
            lemo_pg_write_receipt_start("127.0.0.1:1", "writer", "scope", operation.c_str(), &error),
            lemo_pg_rpc_free);
        EXPECT_FALSE(rpc);
        EXPECT_STREQ(error.sqlstate, "22023");
        EXPECT_STREQ(error.message, "write operation must be 32 lowercase hexadecimal characters");
    }
    std::unique_ptr<void, decltype(&lemo_pg_rpc_free)> rpc(
        lemo_pg_write_receipt_start("127.0.0.1:1", "writer", "", "0123456789abcdef0123456789abcdef", &error),
        lemo_pg_rpc_free);
    EXPECT_FALSE(rpc);
    EXPECT_STREQ(error.sqlstate, "0A000");
    EXPECT_STREQ(error.message, "missing write operation scope");
}

TEST(PgGateway, NullHandlesHaveDocumentedEmptyResults) {
    LemoPgError error{};
    const char *text = "untouched";
    uint32_t bytes = 19;
    EXPECT_EQ(lemo_pg_rpc_poll(nullptr, &text, &error), -1);
    EXPECT_EQ(lemo_pg_rpc_wait_fd(nullptr), -1);
    EXPECT_EQ(lemo_pg_session_poll(nullptr, &error), -1);
    EXPECT_EQ(lemo_pg_session_wait_fd(nullptr), -1);
    EXPECT_EQ(lemo_pg_session_rows(nullptr), 0u);
    EXPECT_EQ(lemo_pg_session_affected(nullptr), 0u);
    EXPECT_EQ(lemo_pg_session_operation(nullptr), nullptr);
    EXPECT_EQ(lemo_pg_session_query_id(nullptr), nullptr);
    EXPECT_EQ(lemo_pg_session_end(nullptr), 0);
    EXPECT_EQ(lemo_pg_session_cell(nullptr, 0, 0, &text, &bytes), -1);
    EXPECT_STREQ(text, "untouched");
    EXPECT_EQ(bytes, 19u);
    EXPECT_EQ(lemo_pg_ddl_count(nullptr), 0u);
    EXPECT_STREQ(lemo_pg_ddl_text(nullptr, 0, 0), "");
    EXPECT_EQ(lemo_pg_ddl_create_namespace(nullptr, 0), 0u);
    EXPECT_EQ(lemo_pg_ddl_create_owner(nullptr, 0), 0u);
    EXPECT_EQ(lemo_pg_ddl_create_superseded(nullptr, 0), 0);
    lemo_pg_rpc_free(nullptr);
    lemo_pg_session_next(nullptr);
    lemo_pg_session_free(nullptr);
    lemo_pg_context_free(nullptr);
    lemo_pg_ddl_free(nullptr);
}

TEST(PgGateway, InvalidTimeoutConfigurationRejectsBeforeSessionLaunch) {
    const char *key = "LEMO_FRONTEND_PG_RPC_TIMEOUT_MS";
    const auto previous = std::getenv(key);
    const std::optional<std::string> saved = previous ? std::optional<std::string>(previous) : std::nullopt;
    struct Restore {
        const char *key;
        std::optional<std::string> value;
        ~Restore() { if (value) setenv(key, value->c_str(), 1); else unsetenv(key); }
    } restore{key, saved};
    LemoPgNativeBlock block{};
    LemoPgQuery query{};
    query.native_blocks = query.native_root = 1;
    query.native_block = &block;
    LemoPgError error{};
    std::unique_ptr<void, decltype(&lemo_pg_plan_free)> plan(
        lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
    ASSERT_TRUE(plan);
    for (const char *value : {"0", "-1", "3600001", "500ms", "2147483648"}) {
        ASSERT_EQ(setenv(key, value, 1), 0);
        std::unique_ptr<void, decltype(&lemo_pg_session_free)> session(
            lemo_pg_session_start("127.0.0.1:1", lemo_pg_plan_wire(plan.get()), "reader", 1, 1, 256, &error),
            lemo_pg_session_free);
        EXPECT_FALSE(session);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, "LEMO_FRONTEND_PG_RPC_TIMEOUT_MS must be 1..3600000");
    }
}

TEST(PgGateway, DdlAdmissionRejectsMalformedCreateBeforeRpc) {
    LemoPgError error{};
    const std::string oversized(16385, 'x');
    LemoPgField column{1, 0, 0, 0, 0, "id"};
    LemoPgPartitionField partition{1, 0};
    auto reject = [&](const char *principal, uint32_t count, const LemoPgField *columns,
                      const LemoPgPartitionField *partitions, uint32_t partition_count,
                      const char *message) {
        std::unique_ptr<void, decltype(&lemo_pg_rpc_free)> rpc(
            lemo_pg_ddl_start("127.0.0.1:1", principal, "orders", "create", "origin", "mapping",
                "operation", "table-id", "", 0, 0, 0, 0, 1, 1, columns, count, 0, 0,
                partitions, partition_count, &error), lemo_pg_rpc_free);
        EXPECT_FALSE(rpc);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, message);
    };
    reject(nullptr, 1, &column, nullptr, 0, "invalid DDL arguments");
    reject(oversized.c_str(), 1, &column, nullptr, 0, "DDL argument too large");
    reject("owner", 1001, &column, nullptr, 0, "invalid CREATE columns");
    reject("owner", 1, nullptr, nullptr, 0, "invalid CREATE columns");
    reject("owner", 1, &column, nullptr, 1, "invalid CREATE partition fields");
    reject("owner", 1, &column, &partition, 2, "invalid CREATE partition fields");
    std::unique_ptr<void, decltype(&lemo_pg_ddl_free)> reply(
        lemo_pg_ddl_reply(nullptr, &error), lemo_pg_ddl_free);
    EXPECT_FALSE(reply);
    EXPECT_STREQ(error.message, "invalid DDL reply");
    std::unique_ptr<void, decltype(&lemo_pg_plan_free)> binding(
        lemo_pg_ddl_binding(nullptr, 0, 0, &error), lemo_pg_plan_free);
    EXPECT_FALSE(binding);
    EXPECT_STREQ(error.message, "missing DDL binding");
}

TEST(PgGateway, ContextRejectsMalformedEnvelopeAndBindingWithoutPoisoningNextRead) {
    LemoPgError error{};
    using Context = std::unique_ptr<void, decltype(&lemo_pg_context_free)>;
    // wire_text::require throws runtime_error for malformed internal protocol;
    // the ABI guard preserves it as XX000 rather than guessing a user SQL error.
    const std::vector<std::pair<std::string, const char *>> malformed{
        {"LEMO_READ_CONTEXT 1 0", "network protocol: empty read context"},
        {"LEMO_READ_CONTEXT 2 1 \"invalid\"", "network protocol: read context version"},
        {lemo::encode_read_context({"invalid binding"}), "network protocol: source binding version"}};
    for (const auto &entry : malformed) {
        Context rejected(lemo_pg_context(entry.first.c_str(), &error), lemo_pg_context_free);
        EXPECT_FALSE(rejected);
        EXPECT_STREQ(error.sqlstate, "XX000");
        EXPECT_STREQ(error.message, entry.second);
    }
    const auto binding = lemo::encode_source_binding(lemo::source_binding(
        "orders", lemo::TableDefinition({}, {{1, "id", {lemo::LogicalTypeId::Integer}, false}})));
    const auto wire = lemo::encode_read_context({binding, binding});
    Context context(lemo_pg_context(wire.c_str(), &error), lemo_pg_context_free);
    ASSERT_TRUE(context) << error.message;
    EXPECT_EQ(lemo_pg_context_count(context.get()), 2u);
    EXPECT_STREQ(lemo_pg_context_binding(context.get(), 0), binding.c_str());
    EXPECT_STREQ(lemo_pg_context_binding(context.get(), 1), binding.c_str());
    EXPECT_EQ(lemo_pg_context_binding(context.get(), 2), nullptr);
}

TEST(PgGateway, DdlReplyProjectionPreservesBaseAndCommittedIdentities) {
    // A concrete parsed wire value is the input to these local projection APIs.
    // No RPC, service or fake implementation of the projection is involved.
    std::unique_ptr<void, decltype(&lemo_pg_ddl_free)> owned(
        new lemo::wire::SchemaControlResponse(), lemo_pg_ddl_free);
    auto &reply = *static_cast<lemo::wire::SchemaControlResponse *>(owned.get());
    auto *item = reply.add_items();
    item->set_operation("operation");
    item->set_mapping("mapping");
    item->set_source("orders");
    item->set_state("committed");
    item->set_create_namespace_identity(17);
    item->set_create_owner_identity(29);
    item->set_create_owner("writer");
    item->set_create_superseded(true);
    for (auto *snapshot : {item->mutable_base(), item->mutable_result()}) {
        snapshot->set_table_id(snapshot == item->mutable_base() ? "base-table" : "result-table");
        snapshot->set_revision(3);
        snapshot->set_metadata("/tmp/metadata");
        snapshot->set_snapshot(7);
        auto *field = snapshot->add_schema();
        field->set_id(42);
        field->set_name("id");
        field->mutable_type()->set_kind(static_cast<lemo::wire::TypeKindValue>(0));
        field->set_nullable(false);
    }
    EXPECT_EQ(lemo_pg_ddl_count(owned.get()), 1u);
    const char *expected[] = {"operation", "mapping", "orders", "committed", "base-table", "writer"};
    for (uint32_t field = 0; field < 6; ++field)
        EXPECT_STREQ(lemo_pg_ddl_text(owned.get(), 0, field), expected[field]);
    EXPECT_EQ(lemo_pg_ddl_create_namespace(owned.get(), 0), 17u);
    EXPECT_EQ(lemo_pg_ddl_create_owner(owned.get(), 0), 29u);
    EXPECT_EQ(lemo_pg_ddl_create_superseded(owned.get(), 0), 1);
    EXPECT_STREQ(lemo_pg_ddl_text(owned.get(), 1, 0), "");
    EXPECT_EQ(lemo_pg_ddl_create_namespace(owned.get(), 1), 0u);
    EXPECT_EQ(lemo_pg_ddl_create_owner(owned.get(), 1), 0u);
    EXPECT_EQ(lemo_pg_ddl_create_superseded(owned.get(), 1), 0);
    LemoPgError error{};
    for (int result : {0, 1}) {
        std::unique_ptr<void, decltype(&lemo_pg_plan_free)> binding(
            lemo_pg_ddl_binding(owned.get(), 0, result, &error), lemo_pg_plan_free);
        ASSERT_TRUE(binding) << error.message;
        EXPECT_STREQ(lemo_pg_source_name(binding.get()), "orders");
        EXPECT_STREQ(lemo_pg_source_table_id(binding.get()), result ? "result-table" : "base-table");
        EXPECT_EQ(lemo_pg_field_count(binding.get()), 1u);
        LemoPgField field{};
        ASSERT_EQ(lemo_pg_field(binding.get(), 0, &field), 1);
        EXPECT_EQ(field.id, 42u);
        EXPECT_STREQ(field.name, "id");
    }
    item->mutable_drop()->set_table_id("dropped-table");
    EXPECT_STREQ(lemo_pg_ddl_text(owned.get(), 0, 4), "dropped-table");
    item->clear_drop();
    item->set_create_namespace_identity(0);
    EXPECT_STREQ(lemo_pg_ddl_text(owned.get(), 0, 4), "");
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
