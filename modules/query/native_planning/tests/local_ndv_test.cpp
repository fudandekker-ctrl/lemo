#include "gtest_runner.hpp"
#include "state_codec_contracts.hpp"
#include "lemo/common/ndv.hpp"
#include <chrono>
#include <iostream>

namespace lemo::test::state_codec_contracts {
namespace {
class LocalNdv : public testing::Test {
protected:
    d::DuckDB database{nullptr}, destination{nullptr};
    d::Connection owner{database}, receiver{destination};

    void SetUp() override {
        execute(receiver, "SET threads=1");
        execute(owner, "SET threads=1");
        lemo::register_native_fragment_source(owner, source_a());
        execute(owner, "PRAGMA disable_optimizer");
    }

    struct Sample {
        std::string name, expression;
        int64_t rows, non_null, distinct, raw;
    };

    void verify(const Sample &sample) {
        using Clock = std::chrono::steady_clock;
        const auto micros = [](auto start) {
            return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
        };
        execute(owner, "CREATE OR REPLACE TABLE a AS SELECT i AS k, (" + sample.expression +
            ")::BIGINT AS v, NULL::VARCHAR AS unused FROM range(" + std::to_string(sample.rows) + ") t(i)");
        const auto scalar = [&](const std::string &call) {
            auto result = owner.Query("SELECT " + call + " FROM a");
            require(!result->HasError(), result->HasError() ? result->GetError() : sample.name);
            auto chunk = result->Fetch();
            require(chunk && chunk->size() == 1 && !chunk->GetValue(0, 0).IsNull(), sample.name);
            return chunk->GetValue(0, 0).GetValue<int64_t>();
        };
        require(scalar("count(*)") == sample.rows && scalar("count(v)") == sample.non_null,
                sample.name + " input counts");
        const NdvIdentity identity{"a", sample.name, "whole-table", 2, {LogicalTypeId::BigInt},
                                   "approx_count_distinct", d::DuckDB::LibraryVersion()};
        for (int round = 0; round <= 3; ++round) {
            auto start = Clock::now();
            const auto exact = scalar("count(distinct v)");
            const auto exact_us = micros(start);
            start = Clock::now();
            const auto direct = scalar("approx_count_distinct(v)");
            const auto direct_us = micros(start);
            start = Clock::now();
            uint64_t batch_bytes = 0;
            const auto state = pack_state(owner, "approx_count_distinct(v)", {}, &batch_bytes);
            const auto restored = decode_state(receiver, state);
            const auto roundtrip_us = micros(start);
            require(exact == sample.distinct && direct == sample.raw,
                    sample.name + " incorrect local counts");
            require(state.type.IsAggregateState() && restored == Rows{{std::to_string(direct)}},
                    sample.name + " NDV changed across the native boundary");
            const auto estimate = Ndv::estimate({identity, static_cast<uint64_t>(direct)}, identity,
                                                sample.rows, sample.rows - sample.non_null);
            require(estimate.kind() == NdvKind::Approximate && !estimate.exact() &&
                    estimate.for_cost() == static_cast<uint64_t>(direct), sample.name + " NDV evidence");
            require(batch_bytes > 0, sample.name + " missing state allocation");
            if (round) {
                std::cout << "N03 " << sample.name << ' ' << round << " exact=" << exact << " raw=" << direct
                          << " exact_us=" << exact_us << " direct_us=" << direct_us
                          << " roundtrip_us=" << roundtrip_us << " batch_bytes=" << batch_bytes << '\n';
            }
        }
    }
};

// Pinned DuckDB estimates for these BIGINT fixtures, not general error bounds.
TEST_F(LocalNdv, Empty) {
    verify({"empty", "i", 0, 0, 0, 0});
}

TEST_F(LocalNdv, AllNull) {
    verify({"null", "NULL", 8192, 0, 0, 0});
}

TEST_F(LocalNdv, Constant) {
    verify({"single", "42", 8192, 8192, 1, 1});
}

TEST_F(LocalNdv, MixedNull) {
    verify({"mixed", "CASE WHEN i%4<>0 THEN i%32 END", 8192, 6144, 24, 24});
}

TEST_F(LocalNdv, Sparse) {
    verify({"sparse", "(i%4096)*1000000007-2000000000000", 16384, 16384, 4096, 4006});
}

TEST_F(LocalNdv, Skew) {
    verify({"skew", "CASE WHEN i<16256 THEN -1 ELSE i END", 16384, 16384, 129, 129});
}

TEST_F(LocalNdv, Unique) {
    verify({"unique", "i", 16384, 16384, 16384, 15600});
}

TEST_F(LocalNdv, RejectMixedAggregateMetadata) {
    setup(owner);
    const auto ndv = pack_state(owner, "approx_count_distinct(v)");
    const auto other = pack_state(owner, "count(v)");
    fails([&] { NativeBoundaryDecoder decoder({ndv.type}, {0}, {ndv.metadata, other.metadata}); },
          "native boundary function/type mismatch");
    EXPECT_EQ(decode_state(receiver, ndv), Rows{{"3"}});
}

TEST_F(LocalNdv, RejectDamagedStateAndRecover) {
    setup(owner);
    const auto valid = pack_state(owner, "approx_count_distinct(v)");
    auto direct = owner.Query("SELECT approx_count_distinct(v) FROM a");
    const Rows expected{{"3"}}; // Non-NULL inputs are 10, 10, 30, 40.
    ASSERT_EQ(collect(*direct), expected);
    ASSERT_EQ(decode_state(receiver, valid), expected);
    const auto reject = [&](const std::string &precision, const std::string &registers, const std::string &why) {
        auto result = owner.Query("SELECT {'precision': (" + precision + ")::UTINYINT, 'registers': (" +
                                  registers + ")::UTINYINT[]}");
        require(!result->HasError(), result->HasError() ? result->GetError() : why);
        auto chunk = result->Fetch();
        require(chunk && chunk->size() == 1, why);
        auto damaged = valid;
        damaged.scalar = chunk->GetValue(0, 0);
        fails([&] { (void)decode_state(receiver, damaged); }, why);
        require(decode_state(receiver, valid) == expected, "NDV recovery after " + why);
    };
    const std::string zeros = "list_resize([]::UTINYINT[],1024,0)";
    reject("NULL", zeros, "state fields cannot be NULL");
    reject("9", zeros, "expected precision 10, got 9");
    reject("10", "[1,2,3]", "expected 1024 registers, got 3");
    reject("10", "list_resize([]::UTINYINT[],1024,NULL)", "registers cannot be NULL");
    reject("10", "list_resize([]::UTINYINT[],1024,56)", "register value 56 exceeds 55");
}

} // namespace
} // namespace lemo::test::state_codec_contracts

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
