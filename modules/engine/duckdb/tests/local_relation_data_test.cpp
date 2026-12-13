#include "gtest_runner.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include <duckdb.hpp>
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <future>
#include <iostream>

namespace {
namespace d = duckdb;
using Data = lemo::NativeLocalRelationData;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
std::shared_ptr<const Data> snapshot(const std::shared_ptr<d::Connection> &connection, const std::string &sql) {
    auto result = connection->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> owned;
    std::vector<std::reference_wrapper<d::DataChunk>> chunks;
    while (auto chunk = result->Fetch()) owned.push_back(std::move(chunk));
    for (auto &chunk : owned) chunks.emplace_back(*chunk);
    return std::make_shared<Data>(connection, result->GetTypes(), chunks);
}
void exact_native_equality() {
    d::DuckDB database(nullptr);
    auto c = std::make_shared<d::Connection>(database);
    auto first = snapshot(c, "SELECT * FROM (VALUES (1, 'a'), (NULL, 'b'), (1, 'a')) t(i,s)");
    auto same = snapshot(c, "SELECT * FROM (VALUES (1, 'a'), (NULL, 'b'), (1, 'a')) t(i,s)");
    auto order = snapshot(c, "SELECT * FROM (VALUES (NULL, 'b'), (1, 'a'), (1, 'a')) t(i,s)");
    auto multiplicity = snapshot(c, "SELECT * FROM (VALUES (1, 'a'), (NULL, 'b')) t(i,s)");
    check(first->equals(*same) && same->equals(*first) && first->equals(*first), "ordered NULL/duplicate equality");
    check(!first->equals(*order) && !first->equals(*multiplicity), "order and multiplicity remain visible");
    auto big_type = snapshot(c, "SELECT * FROM (VALUES (1::BIGINT, 'a'), (NULL, 'b'), (1, 'a')) t(i,s)");
    check(!first->equals(*big_type), "same values with different types are not the same data descriptor");
    auto near = snapshot(c, "SELECT 1.00000001::DOUBLE");
    auto one = snapshot(c, "SELECT 1.0::DOUBLE");
    check(!near->equals(*one), "do not use approximate result comparison");
    auto specials = snapshot(c, "SELECT 'NaN'::DOUBLE x, '-0.0'::DOUBLE y, NULL::DOUBLE z");
    auto specials2 = snapshot(c, "SELECT 'NaN'::DOUBLE x, '0.0'::DOUBLE y, NULL::DOUBLE z");
    check(specials->equals(*specials2), "DuckDB native NaN/signed-zero/NULL equality");
    auto collated = snapshot(c, "SELECT 'A' COLLATE NOCASE");
    auto lower = snapshot(c, "SELECT 'a' COLLATE NOCASE");
    check(!collated->equals(*lower), "stored value identity is not collation-aware SQL equivalence");
    auto nested = snapshot(c, "SELECT {'a': [1, NULL, 3], 'b': 'v'} s, MAP(['k'], [NULL::INTEGER]) m, 12.30::DECIMAL(9,2) d");
    auto nested2 = snapshot(c, "SELECT {'a': [1, NULL, 3], 'b': 'v'} s, MAP(['k'], [NULL::INTEGER]) m, 12.30::DECIMAL(9,2) d");
    auto changed = snapshot(c, "SELECT {'a': [1, NULL, 4], 'b': 'v'} s, MAP(['k'], [NULL::INTEGER]) m, 12.30::DECIMAL(9,2) d");
    check(nested->equals(*nested2) && !nested->equals(*changed), "nested native comparison with NULL values");
    auto many = snapshot(c, "SELECT i, ('value-' || i)::VARCHAR s FROM range(5001) t(i)");
    auto many2 = snapshot(c, "SELECT i, ('value-' || i)::VARCHAR s FROM range(5001) t(i)");
    auto last_changed = snapshot(c, "SELECT i, CASE WHEN i = 5000 THEN 'changed' ELSE ('value-' || i) END s FROM range(5001) t(i)");
    check(many->row_count() == 5001 && many->equals(*many2) && !many->equals(*last_changed), "full scan includes last partial batch");
    std::vector<std::future<bool>> readers;
    for (int i = 0; i < 4; ++i) readers.push_back(std::async(std::launch::async, [many, many2] { return many->equals(*many2); }));
    for (auto &reader : readers) check(reader.get(), "independent native scan states support concurrent comparisons");
}
void ownership_and_empty() {
    auto database = std::make_unique<d::DuckDB>(nullptr);
    auto connection = std::make_shared<d::Connection>(*database);
    std::weak_ptr<d::Connection> lifetime = connection;
    d::DataChunk original;
    original.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
    for (d::idx_t i = 0; i < 3; ++i) original.data[0].Append(d::Value::INTEGER(static_cast<int32_t>(i)));
    original.CheckCardinality(3);
    d::SelectionVector selection(2); selection.set_index(0, 2); selection.set_index(1, 0);
    original.Slice(selection, 2);
    const auto input_kind = original.data[0].GetVectorType();
    auto stored = std::make_shared<Data>(connection, original.GetTypes(),
        std::vector<std::reference_wrapper<d::DataChunk>>{original});
    check(original.data[0].GetVectorType() == input_kind, "snapshot does not change input vector layout");
    auto expected = snapshot(connection, "VALUES (2::INTEGER), (0::INTEGER)");
    original.Reset();
    check(stored->equals(*expected), "native collection owns a copy independent of input batch");
    auto empty = std::make_shared<Data>(connection, d::vector<d::LogicalType>{d::LogicalType::INTEGER});
    auto empty2 = snapshot(connection, "SELECT 1::INTEGER WHERE false");
    d::DataChunk empty_batch;
    empty_batch.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
    empty_batch.SetChildCardinality(0);
    auto from_empty_batch = std::make_shared<Data>(connection, empty_batch.GetTypes(),
        std::vector<std::reference_wrapper<d::DataChunk>>{empty_batch});
    check(empty->equals(*from_empty_batch), "empty input batches do not change collection identity");
    check(empty->row_count() == 0 && empty->equals(*empty2) && !empty->equals(*stored), "typed empty collection");
    auto no_columns = std::make_shared<Data>(connection, d::vector<d::LogicalType>{});
    check(no_columns->row_count() == 0 && !empty->equals(*no_columns), "empty output schema is retained");
    d::DataChunk tuples;
    tuples.InitializeEmpty({}); tuples.SetChildCardinality(5);
    auto zero_width = std::make_shared<Data>(connection, d::vector<d::LogicalType>{},
        std::vector<std::reference_wrapper<d::DataChunk>>{tuples});
    check(zero_width->row_count() == 5 && !zero_width->equals(*no_columns), "zero-column tuple multiplicity");
    auto zero_width2 = std::make_shared<Data>(connection, d::vector<d::LogicalType>{},
        std::vector<std::reference_wrapper<d::DataChunk>>{tuples});
    d::idx_t zero_count = 0;
    zero_width->for_each_chunk([&](const d::DataChunk &chunk) { zero_count += chunk.size(); });
    check(zero_count == 5 && zero_width->equals(*zero_width2), "native zero-column scan and equality");
    d::idx_t count = 0;
    stored->for_each_chunk([&](const d::DataChunk &chunk) { count += chunk.size(); });
    check(count == 2, "native batch scan cardinality");
    bool failed = false;
    try { stored->for_each_chunk([](const d::DataChunk &) { throw std::runtime_error("consumer failed"); }); }
    catch (const std::runtime_error &e) { failed = std::string(e.what()) == "consumer failed"; }
    check(failed && stored->equals(*expected), "callback failure does not damage immutable storage");
    connection.reset(); database.reset();
    check(!lifetime.expired() && stored->equals(*expected), "native owner survives caller connection/database handles");
    expected.reset(); empty.reset(); empty2.reset(); from_empty_batch.reset(); no_columns.reset(); zero_width.reset(); zero_width2.reset(); stored.reset();
    check(lifetime.expired(), "last snapshot releases the native owner");
}
void rejects_bad_inputs() {
    d::DuckDB db(nullptr); auto c = std::make_shared<d::Connection>(db);
    bool rejected = false;
    try { Data data(std::shared_ptr<d::Connection>{}, {}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "missing native owner rejected");
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN}); input.SetChildCardinality(0);
    rejected = false;
    try { Data data(c, {d::LogicalType::INTEGER}, {input}); }
    catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "typed empty chunk type mismatch rejected");
    rejected = false;
    try { Data data(c, {}, {input}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "input width mismatch rejected");
}
void controlled_native_owner() {
    d::DuckDB database(nullptr);
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto connection = lease.get();
    std::weak_ptr<d::Connection> lifetime = connection;
    d::DataChunk chunk;
    chunk.InitializeEmpty({}); chunk.SetChildCardinality(3);
    auto original = std::make_shared<Data>(lease, d::vector<d::LogicalType>{},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    auto copy = std::make_shared<Data>(*original);
    check(original->has_controlled_native_owner() && copy->has_controlled_native_owner() && copy->equals(*original),
        "copying a controlled snapshot shares its original immutable native collection");
    auto ordinary = std::make_shared<Data>(connection, d::vector<d::LogicalType>{});
    check(!ordinary->has_controlled_native_owner(), "an arbitrary shared Connection does not establish controlled provenance");
    connection.reset(); lease = {}; original.reset(); ordinary.reset();
    check(!lifetime.expired() && copy->row_count() == 3, "the exact native backing owns the controlled Connection");
    copy.reset();
    check(lifetime.expired(), "the last native backing releases the controlled Connection");
}
} // namespace

TEST(DuckdbLocalRelationData, ExactNativeEquality) {
    exact_native_equality();
}

TEST(DuckdbLocalRelationData, OwnershipAndEmpty) {
    ownership_and_empty();
}

TEST(DuckdbLocalRelationData, RejectsBadInputs) {
    rejects_bad_inputs();
}

TEST(DuckdbLocalRelationData, ControlledNativeOwner) {
    controlled_native_owner();
}

TEST(DuckdbLocalRelationData, SlicesClipPrefixesAndIteratorsOwnReturnedBatches) {
    d::DuckDB database(nullptr);
    auto connection = std::make_shared<d::Connection>(database);
    auto source = snapshot(connection, "SELECT i::BIGINT k, CASE WHEN i%7=0 THEN NULL ELSE repeat('z',1024) END s FROM range(5001) t(i) ORDER BY i");
    auto sliced = source->slice(2040, 2060);
    EXPECT_TRUE(sliced->shares_backing(*source));
    EXPECT_EQ(sliced->row_count(), 2060u);
    auto nested = sliced->slice(10, 3);
    uint64_t position = 2050;
    nested->for_each_chunk([&](const d::DataChunk &batch) {
        for (d::idx_t row = 0; row < batch.size(); ++row)
            EXPECT_EQ(batch.GetValue(0,row).GetValue<int64_t>(), int64_t(position++));
    });
    EXPECT_EQ(position, 2053u);
    uint64_t visited = 0;
    sliced->for_each_chunk([&](const d::DataChunk &batch) { visited += batch.size(); }, 5);
    EXPECT_EQ(visited, 5u);
    sliced->for_each_chunk([&](const d::DataChunk &) { ADD_FAILURE() << "zero prefix must not invoke consumer"; }, 0);
    EXPECT_THROW(source->slice(5002, 0), std::out_of_range);
    EXPECT_THROW(source->slice(5000, UINT64_MAX), std::out_of_range);
    EXPECT_THROW(source->for_each_chunk({}), std::invalid_argument);
    auto cursor = sliced->to_iterator();
    ASSERT_TRUE(cursor->has_next());
    EXPECT_TRUE(cursor->has_next());
    auto retained = cursor->next();
    ASSERT_TRUE(retained);
    int64_t next = 2040;
    for (d::idx_t row=0; row<retained->size(); ++row)
        EXPECT_EQ(retained->GetValue(0,row).GetValue<int64_t>(), next++);
    while (cursor->has_next()) {
        auto batch = cursor->next();
        for (d::idx_t row=0; row<batch->size(); ++row)
            EXPECT_EQ(batch->GetValue(0,row).GetValue<int64_t>(), next++);
    }
    EXPECT_EQ(next, 4100);
    EXPECT_THROW(cursor->next(), std::out_of_range);
    EXPECT_FALSE(cursor->has_next());
    auto closed = source->to_iterator();
    ASSERT_TRUE(closed->has_next());
    closed->close(); closed->close();
    EXPECT_FALSE(closed->has_next());
    EXPECT_THROW(closed->next(), std::out_of_range);
    source.reset(); sliced.reset(); nested.reset(); cursor.reset(); closed.reset(); connection.reset();
    EXPECT_EQ(retained->GetValue(0,0).GetValue<int64_t>(), 2040);
    EXPECT_EQ(retained->GetValue(1,0).GetValue<std::string>(), std::string(1024,'z'));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
