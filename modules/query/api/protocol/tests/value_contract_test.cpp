#include "gtest_runner.hpp"
#include "lemo/protocol/read_context.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/protocol/write_result.hpp"
#include <limits>

namespace {
using namespace lemo;

TEST(QueryReadContextContracts, QuotingEmptyBindingAndOrderRoundTripWithoutNormalization) {
    const std::vector<std::string> bindings{"", "table with spaces", "a\"b\\c\nnext", "duplicate", "duplicate"};
    EXPECT_EQ(encode_read_context({"x"}), "LEMO_READ_CONTEXT 1 1 \"x\"");
    EXPECT_EQ(decode_read_context(encode_read_context(bindings)), bindings);
    EXPECT_EQ(decode_read_context("LEMO_READ_CONTEXT 1 1 \"x\" \n"), (std::vector<std::string>{"x"}));
}

TEST(QueryReadContextContracts, SourceCountAndBindingSizeRespectInclusiveLimits) {
    EXPECT_THROW(encode_read_context({}), std::runtime_error);
    const std::vector<std::string> maximum(129, "x");
    EXPECT_EQ(decode_read_context(encode_read_context(maximum)), maximum);
    EXPECT_THROW(encode_read_context(std::vector<std::string>(130, "x")), std::runtime_error);
    const std::vector<std::string> large{std::string(512 * 1024, 'x')};
    EXPECT_EQ(decode_read_context(encode_read_context(large)), large);
    EXPECT_THROW(encode_read_context({std::string(512 * 1024 + 1, 'x')}), std::runtime_error);
    EXPECT_THROW(encode_read_context({large[0], large[0]}), std::runtime_error);
}

TEST(QueryReadContextContracts, MalformedCountVersionQuotesTrailingDataAndNulReject) {
    const std::vector<std::string> invalid{
        "LEMO_READ_CONTEXT 2 1 \"x\"", "OTHER 1 1 \"x\"", "LEMO_READ_CONTEXT 1 0",
        "LEMO_READ_CONTEXT 1 -1", "LEMO_READ_CONTEXT 1 130", "LEMO_READ_CONTEXT 1 1x \"x\"",
        "LEMO_READ_CONTEXT 1 2 \"x\"", "LEMO_READ_CONTEXT 1 1 x",
        "LEMO_READ_CONTEXT 1 1 \"unterminated", "LEMO_READ_CONTEXT 1 1 \"x\" extra"};
    for (const auto &wire : invalid) {
        SCOPED_TRACE(wire);
        EXPECT_THROW(decode_read_context(wire), std::runtime_error);
    }
    EXPECT_THROW(encode_read_context({std::string("a\0b", 3)}), std::runtime_error);
    auto nul = encode_read_context({"x"}); nul.push_back('\0');
    EXPECT_THROW(decode_read_context(nul), std::runtime_error);
    EXPECT_THROW(decode_read_context(std::string(1024 * 1024 + 1, 'x')), std::runtime_error);
    EXPECT_EQ(decode_read_context(encode_read_context({"valid"})), (std::vector<std::string>{"valid"}));
}

TEST(QueryWriteResultContracts, CanonicalTextPreservesQuotedIdentityAndWideCounters) {
    const WriteResult value{"write-7", "table \"quoted\"", "file:///a\\b metadata", 0, 1};
    EXPECT_EQ(encode_write_result(value),
        "LEMO_WRITE_RESULT 1 \"write-7\" \"table \\\"quoted\\\"\" \"file:///a\\\\b metadata\" 0 1");
    auto wide = value; wide.rows = std::numeric_limits<uint64_t>::max();
    wide.revision = std::numeric_limits<int64_t>::max();
    const auto wire = encode_write_result(wide);
    EXPECT_NE(wire.find("18446744073709551615 9223372036854775807"), std::string::npos);
}

TEST(QueryWriteResultContracts, IdentityLengthsNulAndRevisionRejectWithValidBoundaryControls) {
    const WriteResult valid{"write-7", "table", "file:///metadata", 1, 1};
    auto maximum = valid; maximum.operation.assign(80, 'a');
    maximum.table_id.assign(16384, 't'); maximum.metadata.assign(16384, 'm');
    EXPECT_NO_THROW(encode_write_result(maximum));
    for (unsigned mode = 0; mode < 10; ++mode) {
        SCOPED_TRACE(mode); auto invalid = valid;
        if (mode == 0) invalid.operation.clear();
        if (mode == 1) invalid.operation = "write_bad";
        if (mode == 2) invalid.operation.assign(81, 'a');
        if (mode == 3) invalid.table_id.clear();
        if (mode == 4) invalid.table_id.assign(16385, 't');
        if (mode == 5) invalid.metadata.clear();
        if (mode == 6) invalid.metadata.assign(16385, 'm');
        if (mode == 7) invalid.table_id = std::string("a\0b", 3);
        if (mode == 8) invalid.metadata = std::string("a\0b", 3);
        if (mode == 9) invalid.revision = 0;
        EXPECT_THROW(encode_write_result(invalid), std::runtime_error);
    }
    auto negative = valid; negative.revision = -1;
    EXPECT_THROW(encode_write_result(negative), std::runtime_error);
    EXPECT_NO_THROW(encode_write_result(valid));
}

ResultDescriptor descriptor() {
    return {"result-7", {{1, "value", {LogicalTypeId::BigInt}, true}}, {2, 1024}};
}

TEST(QueryResultWireContracts, DescriptorPreservesSchemaTokenAndNegotiatedLimits) {
    const auto original = descriptor();
    const auto decoded = protobuf::from_wire(protobuf::to_wire(original));
    EXPECT_EQ(decoded.token, "result-7");
    EXPECT_EQ(decoded.schema, original.schema);
    EXPECT_EQ(decoded.limits.rows, 2u); EXPECT_EQ(decoded.limits.bytes, 1024u);
}

TEST(QueryResultWireContracts, DescriptorDecoderRevalidatesUntrustedWireFields) {
    const auto good = protobuf::to_wire(descriptor());
    for (unsigned mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode); auto invalid = good;
        if (mode == 0) invalid.set_token("bad_token");
        if (mode == 1) invalid.clear_schema();
        if (mode == 2) invalid.mutable_schema(0)->set_name(std::string(16385, 'n'));
        if (mode == 3) invalid.mutable_limits()->set_rows(0);
        if (mode == 4) invalid.mutable_limits()->set_bytes(255);
        EXPECT_THROW(protobuf::from_wire(invalid), std::exception);
    }
    EXPECT_EQ(protobuf::from_wire(good).token, "result-7");
}

TEST(QueryResultWireContracts, BatchDistinguishesNullEmptyAndEmbeddedNulCells) {
    const ResultBatch original{9, 3, true, {{std::nullopt, std::string{}, std::string("a\0b", 3)}}};
    const auto wire = protobuf::to_wire(original);
    EXPECT_FALSE(wire.rows(0).cells(0).has_value());
    EXPECT_TRUE(wire.rows(0).cells(1).has_value());
    const auto decoded = protobuf::from_wire(wire, {2, 1024});
    EXPECT_EQ(decoded.sequence, 9u); EXPECT_EQ(decoded.columns, 3u); EXPECT_TRUE(decoded.end);
    EXPECT_EQ(decoded.rows, original.rows);
}

TEST(QueryResultWireContracts, BatchRequiresWidthAndRowsUnlessTerminal) {
    const ResultLimits limits{2, 1024};
    const auto good = protobuf::to_wire(ResultBatch{0, 1, false, {{std::string("x")}}});
    for (unsigned mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode); auto invalid = good;
        if (mode == 0) invalid.set_columns(0);
        if (mode == 1) invalid.set_columns(10001);
        if (mode == 2) invalid.mutable_rows(0)->clear_cells();
        if (mode == 3) invalid.clear_rows();
        if (mode == 4) { *invalid.add_rows() = good.rows(0); *invalid.add_rows() = good.rows(0); }
        EXPECT_THROW(protobuf::validate_result_batch(invalid, limits), std::runtime_error);
        EXPECT_THROW(protobuf::from_wire(invalid, limits), std::runtime_error);
    }
    auto terminal = good; terminal.clear_rows(); terminal.set_end(true);
    EXPECT_TRUE(protobuf::from_wire(terminal, limits).rows.empty());
    EXPECT_EQ(protobuf::from_wire(good, limits).rows.size(), 1u);
}

TEST(QueryResultWireContracts, FragmentRequiresContinuousOffsetsAndACompleteRowBeforeEof) {
    const ResultLimits limits{2,256};
    const auto bytes=protobuf::to_wire(ResultRow{std::string(300,'x'),std::nullopt}).SerializeAsString();
    wire::ResultBatch first;
    first.set_columns(2);first.set_row_size(bytes.size());first.set_row_fragment(bytes.substr(0,160));
    EXPECT_THROW(protobuf::from_wire(first,limits),std::runtime_error);
    auto last=first;last.set_sequence(1);last.set_row_offset(160);last.set_row_fragment(bytes.substr(160));
    for (int mode=0;mode<7;++mode) {
        SCOPED_TRACE(mode);
        protobuf::ResultBatchDecoder reader;
        EXPECT_FALSE(reader.consume(first,limits,2));
        auto bad=last;
        if (mode==0) bad.set_row_offset(159);
        if (mode==1) bad.set_row_size(bytes.size()+1);
        if (mode==2) bad.set_end(true);
        if (mode==3) bad.set_sequence(2);
        if (mode==4) bad.set_row_size(max_result_row_bytes+1);
        if (mode==5) bad.clear_row_fragment();
        if (mode==6) {bad.Clear();bad.set_columns(2);bad.set_sequence(1);bad.set_end(true);}
        EXPECT_THROW(reader.consume(bad,limits,2),std::runtime_error);
    }
    protobuf::ResultBatchDecoder reader;
    EXPECT_FALSE(reader.consume(first,limits,2));
    const auto batch=reader.consume(last,limits,2);
    ASSERT_TRUE(batch);
    EXPECT_EQ(batch->rows.at(0), (ResultRow{std::string(300,'x'),std::nullopt}));
}

TEST(QueryResultWireContracts, BatchEnvelopeIncludesReservedBytesAtExactLimit) {
    const auto wire = protobuf::to_wire(ResultBatch{1, 1, false, {{std::string(300, 'x')}}});
    const auto exact = static_cast<uint32_t>(wire.ByteSizeLong() + 32);
    ASSERT_GE(exact, 256u);
    EXPECT_NO_THROW(protobuf::validate_result_batch(wire, {1, exact}));
    EXPECT_THROW(protobuf::validate_result_batch(wire, {1, exact - 1}), std::runtime_error);
    EXPECT_THROW(protobuf::validate_result_batch(wire, {0, exact}), std::invalid_argument);
    EXPECT_EQ(protobuf::from_wire(wire, {1, exact}).rows[0][0], std::string(300, 'x'));
}

TEST(QueryResultWireContracts, StatusAndWriteAdaptersPreserveAllFields) {
    const QueryStatus status{"query-1", "failed", "fetch", "XX001", std::string("a\0b", 3)};
    const auto decoded = protobuf::from_wire(protobuf::to_wire(status));
    EXPECT_EQ(decoded.id, status.id); EXPECT_EQ(decoded.state, status.state);
    EXPECT_EQ(decoded.phase, status.phase); EXPECT_EQ(decoded.sqlstate, status.sqlstate);
    EXPECT_EQ(decoded.message, status.message);
    const WriteResult write{"write-1", "table", "file:///metadata", std::numeric_limits<uint64_t>::max(), 7};
    const auto restored = protobuf::from_wire(protobuf::to_wire(write));
    EXPECT_EQ(restored.operation, write.operation); EXPECT_EQ(restored.table_id, write.table_id);
    EXPECT_EQ(restored.metadata, write.metadata); EXPECT_EQ(restored.rows, write.rows);
    EXPECT_EQ(restored.revision, 7);
}

TEST(QueryReadContextContracts, DecoderEnforcesBindingAndEnvelopeLimitsIndependently) {
    const std::string first(512 * 1024, 'a');
    const std::string prefix = "LEMO_READ_CONTEXT 1 2 \"" + first + "\" \"";
    const std::string second(1024 * 1024 - prefix.size() - 1, 'b');
    const auto exact = prefix + second + "\"";
    ASSERT_EQ(exact.size(), 1024u * 1024u);
    EXPECT_EQ(decode_read_context(exact), (std::vector<std::string>{first, second}));
    EXPECT_EQ(encode_read_context({first, second}), exact);
    EXPECT_THROW(decode_read_context(exact + " "), std::runtime_error);
    const auto oversized_binding = "LEMO_READ_CONTEXT 1 1 \"" + std::string(512 * 1024 + 1, 'x') + "\"";
    ASSERT_LT(oversized_binding.size(), 1024u * 1024u);
    EXPECT_THROW(decode_read_context(oversized_binding), std::runtime_error);
}

TEST(QueryResultWireContracts, DescriptorInclusiveNameAndFieldCountLimitsHaveDistinctFailureControls) {
    auto value = descriptor(); value.schema[0].name.assign(16384, 'n');
    EXPECT_EQ(protobuf::from_wire(protobuf::to_wire(value)).schema, value.schema);
    value.schema.clear();
    for (uint32_t index = 0; index < 10000; ++index)
        value.schema.push_back({index + 1, "c" + std::to_string(index), {LogicalTypeId::BigInt}, true});
    EXPECT_EQ(protobuf::from_wire(protobuf::to_wire(value)).schema.size(), 10000u);
    value.schema.push_back({10001, "extra", {LogicalTypeId::BigInt}, true});
    EXPECT_THROW(protobuf::to_wire(value), std::invalid_argument); // Public schema width guard runs first.
    auto bad_wire = protobuf::to_wire(descriptor());
    for (uint32_t index = 1; index <= 10000; ++index) {
        auto *field = bad_wire.add_schema(); *field = bad_wire.schema(0); field->set_id(index + 1);
        field->set_name("c" + std::to_string(index));
    }
    EXPECT_THROW(protobuf::from_wire(bad_wire), std::invalid_argument);
}

TEST(QueryResultWireContracts, DescriptorRejectsAggregateEnvelopeBelowIndividualFieldLimits) {
    auto value = descriptor(); value.schema.clear();
    for (uint32_t index = 0; index < 100; ++index)
        value.schema.push_back({index + 1, std::to_string(index) + std::string(12000, 'n'), {LogicalTypeId::BigInt}, true});
    EXPECT_THROW(protobuf::to_wire(value), std::runtime_error);
    // An untrusted protobuf can carry a large descriptor without using the checked encoder.
    auto wire = protobuf::to_wire(descriptor()); wire.clear_schema();
    const auto one = protobuf::to_wire(descriptor()).schema(0);
    for (uint32_t index = 0; index < 100; ++index) {
        auto *field = wire.add_schema(); *field = one; field->set_id(index + 1); field->set_name(value.schema[index].name);
    }
    EXPECT_THROW(protobuf::from_wire(wire), std::runtime_error);
    EXPECT_EQ(protobuf::from_wire(protobuf::to_wire(descriptor())).schema.size(), 1u);
}

TEST(QueryResultWireContracts, BatchAcceptsMaximumColumnsAndRowsButRejectsTheirSuccessors) {
    ResultBatch wide{0, 10000, true, {ResultRow(10000, std::nullopt)}};
    const ResultLimits limits{1024, 1024 * 1024};
    EXPECT_EQ(protobuf::from_wire(protobuf::to_wire(wide), limits).rows[0].size(), 10000u);
    wide.columns = 10001; wide.rows[0].push_back(std::nullopt);
    EXPECT_THROW(protobuf::from_wire(protobuf::to_wire(wide), limits), std::runtime_error);
    ResultBatch tall{0, 1, false, std::vector<ResultRow>(1024, ResultRow{std::nullopt})};
    EXPECT_EQ(protobuf::from_wire(protobuf::to_wire(tall), limits).rows.size(), 1024u);
    tall.rows.push_back({std::nullopt});
    EXPECT_THROW(protobuf::from_wire(protobuf::to_wire(tall), limits), std::runtime_error);
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
