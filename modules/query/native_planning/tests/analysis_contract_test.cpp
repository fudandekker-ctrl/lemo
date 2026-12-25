#include "gtest_runner.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"

namespace {
lemo::NativeAnalysisRequest numeric_request(const std::string &text, uint32_t observer_id = 1) {
    using namespace lemo;
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true; query.relational = LogicalPlan{}; query.native_root = 1;
    NativeQueryInput input;
    input.kind = NativeQueryInputKind::Values; input.alias = "v";
    input.schema = {{1, "v", {LogicalTypeId::Decimal, 38, 0}, true}}; input.infer_numeric_columns = {0};
    BoundExpression literal{ExpressionKind::TextLiteral, {LogicalTypeId::Varchar}, false}; literal.name = text;
    BoundExpression numeric{ExpressionKind::Scalar, {LogicalTypeId::Decimal, 38, 0}, true};
    numeric.name = "__lemo_native_analysis_numeric";
    numeric.children = {std::make_shared<const BoundExpression>(literal)};
    input.rows = {{std::make_shared<const BoundExpression>(numeric)}};
    const auto column = bind_column(1, "v", input.schema, "v");
    BoundExpression observer{ExpressionKind::Scalar, column->type, true};
    observer.name = "__lemo_native_analysis_expression"; observer.integer = observer_id; observer.children = {column};
    const auto observed = std::make_shared<const BoundExpression>(observer);
    NativeQueryBlock block;
    block.inputs = {input}; block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; block.join_root = 1;
    block.output_schema = {{1, "v", {LogicalTypeId::Decimal, 38, 0}, true}};
    block.projections = {{"v", observed}}; block.aggregation = true; block.groups = {observed};
    query.native_blocks = {block};
    return request;
}
void expect_decimal(const lemo::NativeInferredType &type, uint32_t id, uint32_t precision, uint32_t scale) {
    EXPECT_EQ(type.id, id);
    EXPECT_EQ(type.kernel_type, "DECIMAL(" + std::to_string(precision) + "," + std::to_string(scale) + ")");
    ASSERT_TRUE(type.public_type);
    EXPECT_EQ(*type.public_type, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, precision, scale}));
}

TEST(NativeAnalysisContract, NativeBinderInfersLiteralScaleAndDeduplicatesRepeatedObserver) {
    const auto request = numeric_request("1.250");
    const auto wire = lemo::encode_native_analysis(request);
    const auto result = lemo::analyze_native_query(request, {});
    ASSERT_EQ(result.fields.size(), 1U); EXPECT_EQ(result.fields[0].name, "v");
    expect_decimal(result.fields[0].type, 0, 4, 3);
    ASSERT_EQ(result.expressions.size(), 1U);
    expect_decimal(result.expressions[0], 1, 4, 3);
    EXPECT_EQ(lemo::encode_native_analysis(request), wire);
    const auto encoded = lemo::encode_native_analysis_result(result);
    EXPECT_EQ(lemo::encode_native_analysis_result(lemo::decode_native_analysis_result(encoded)), encoded);
}

TEST(NativeAnalysisContract, SharedRuntimeKeepsObserverTypesIsolatedBetweenRequests) {
    const auto runtime = lemo::NativePlanningRuntime::create_native_safe();
    using Dialect = lemo::NativeQueryDialect;
    for (auto dialect : {Dialect::Unspecified, Dialect::Spark401V1, Dialect::Postgres174V1, Dialect::Unspecified}) {
        const std::string text = dialect == Dialect::Spark401V1 ? "2.5" : "1.250";
        auto request = numeric_request(text, 9);
        request.query.dialect = dialect;
        const auto result = lemo::analyze_native_query(request, {}, runtime);
        ASSERT_EQ(result.fields.size(), 1U); ASSERT_EQ(result.expressions.size(), 1U);
        expect_decimal(result.expressions[0], 9, text == "2.5" ? 2 : 4, text == "2.5" ? 1 : 3);
    }
}

TEST(NativeAnalysisContract, ZeroColumnAnalysisKeepsPrivateTokenOutOfPublicSignature) {
    auto request = numeric_request("1.250");
    auto &block = request.query.native_blocks[0];
    block.output_schema.clear(); block.projections.clear(); block.groups.clear(); block.aggregation = false;
    const auto result = lemo::analyze_native_query(request, {});
    EXPECT_TRUE(result.fields.empty()); EXPECT_TRUE(result.expressions.empty());
    auto invalid = request; invalid.query.native_root = 0;
    EXPECT_THROW(lemo::analyze_native_query(invalid, {}), std::invalid_argument);
    EXPECT_NO_THROW(lemo::analyze_native_query(request, {}));
}
}
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
