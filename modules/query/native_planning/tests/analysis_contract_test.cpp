#include "gtest_runner.hpp"
#include "../src/shared/native_query_expression.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/local_scalar_binding.hpp"
#include "lemo/native_planning/runtime.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/planner.hpp>

namespace {
lemo::NativeAnalysisRequest numeric_request(const std::string &text, uint32_t observer_id = 1,
        lemo::NativeQueryDialect dialect = lemo::NativeQueryDialect::Unspecified) {
    using namespace lemo;
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true; query.relational = LogicalPlan{}; query.native_root = 1;
    query.dialect = dialect;
    const auto numeric_type = pg_analysis_template(query) ? pg_numeric_family : LogicalType{LogicalTypeId::Decimal, 38, 0};
    NativeQueryInput input;
    input.kind = NativeQueryInputKind::Values; input.alias = "v";
    input.schema = {{1, "v", numeric_type, true}}; input.infer_numeric_columns = {0};
    BoundExpression literal{ExpressionKind::TextLiteral, {LogicalTypeId::Varchar}, false}; literal.name = text;
    BoundExpression numeric{ExpressionKind::Scalar, numeric_type, true};
    numeric.name = "__lemo_native_analysis_numeric";
    numeric.children = {std::make_shared<const BoundExpression>(literal)};
    input.rows = {{std::make_shared<const BoundExpression>(numeric)}};
    const auto column = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column, numeric_type, true, 1, 1, "v", "v", 0, {}});
    BoundExpression observer{ExpressionKind::Scalar, column->type, true};
    observer.name = "__lemo_native_analysis_expression"; observer.integer = observer_id; observer.children = {column};
    const auto observed = std::make_shared<const BoundExpression>(observer);
    NativeQueryBlock block;
    block.inputs = {input}; block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; block.join_root = 1;
    block.output_schema = {{1, "v", numeric_type, true}};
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
        auto request = numeric_request(text, 9, dialect);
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

namespace d = duckdb;
using namespace lemo;
using E = ExpressionKind;
using T = LogicalTypeId;

TEST(NativeAnalysisContract, PgNumericLiteralPreservesPrecisionAcrossBindingPaths) {
    const auto check = [](const std::string &text, uint32_t precision, uint32_t scale) {
        SCOPED_TRACE(text);
        NativeAnalysisRequest projection;
        auto &query = projection.query;
        query.native_analysis_only = true;
        query.dialect = NativeQueryDialect::Postgres174V1;
        query.relational = LogicalPlan{};
        query.native_root = 1;
        query.native_blocks.emplace_back();
        const AnalysisExpression literal{E::Scalar, {}, "__lemo_native_analysis_numeric", 0, 0, 0,
                                         {{E::TextLiteral, LogicalType{T::Varchar}, text}}};
        projection.projections = {{1, "n", literal}};
        const auto local = analyze_native_query(projection, {});
        expect_decimal(local.fields.at(0).type, 0, precision, scale);

        const auto request = numeric_request(text, 1, query.dialect);
        const auto relational = analyze_native_query(request, {});
        expect_decimal(relational.fields.at(0).type, 0, precision, scale);
        expect_decimal(relational.expressions.at(0), 1, precision, scale);

        // Check the value consumed by LP before a VALUES column cast can hide a mismatch.
        const auto &cell = request.query.native_blocks.front().inputs.front().rows.front().front();
        const auto actual = native_query_detail::literal_value(*cell);
        EXPECT_EQ(actual.type().ToString(), local.fields.at(0).type.kernel_type);
        EXPECT_TRUE(actual == d::Value(text).DefaultCastAs(d::LogicalType::DECIMAL(precision, scale)));
    };
    check("0", 1, 0);
    check("0.1250", 5, 4);
    check("-0.12345678901234567890123456789012345678", 38, 38);
    check("12345678901234567890123456789012345678", 38, 0);
    EXPECT_THROW(analyze_native_query(numeric_request("0.123456789012345678901234567890123456789",
        1, NativeQueryDialect::Postgres174V1), {}), std::invalid_argument);
}

TEST(NativeAnalysisContract, RangeAndOrdinaryNumericKeepDistinctLiteralContracts) {
    const auto bind = [](const std::string &text, bool range) {
        auto request = numeric_request(text, 1, NativeQueryDialect::Postgres174V1);
        auto cell = *request.query.native_blocks.front().inputs.front().rows.front().front();
        if (range) {
            cell.name = "__lemo_native_range_numeric";
            cell.type = {T::Decimal, 38, 0};
        }
        return native_query_detail::literal_value(cell);
    };
    EXPECT_TRUE(bind("0.125", false).type() == d::LogicalType::DECIMAL(4, 3));
    EXPECT_TRUE(bind("0.125", true).type() == d::LogicalType::DECIMAL(3, 3));
    EXPECT_THROW(bind("0.1250", true), std::invalid_argument);
    const auto ordinary = bind("", false), range = bind("", true);
    EXPECT_TRUE(ordinary.IsNull() && ordinary.type() == d::LogicalType::SQLNULL);
    EXPECT_TRUE(range.IsNull() && range.type() == d::LogicalType::DECIMAL(38, 0));
}

// A computed descriptor's public hint must not become a requested cast.
Expression operation(E kind, std::vector<Expression> children, std::string name = {}) {
    BoundExpression op{kind, {T::Decimal, 38, 0}, true};
    op.children = std::move(children);
    op.name = std::move(name);
    return std::make_shared<const BoundExpression>(std::move(op));
}

TEST(NativeAnalysisContract, PgIntegerSumKeepsItsNativeTypeUntilExport) {
    for (bool window : {false, true}) {
        SCOPED_TRACE(window ? "window" : "aggregate");
        NativeAnalysisRequest request;
        auto &query = request.query;
        query.native_analysis_only = true;
        query.dialect = NativeQueryDialect::Postgres174V1;
        query.relational = LogicalPlan{};
        query.native_root = 1;
        auto &block = query.native_blocks.emplace_back();
        const auto input = integer_expression(7);
        if (window) {
            NativeQueryWindow call;
            call.function = "sum";
            call.type = pg_numeric_family;
            call.arguments = {input};
            block.windows.push_back(call);
        } else {
            block.aggregation = true;
            block.aggregates.push_back({"sum", pg_numeric_family, {input}, false, {}});
        }
        const auto slot = std::make_shared<const BoundExpression>(BoundExpression{
            E::Scalar, pg_numeric_family, true, 0, 0, {},
            window ? "__lemo_native_window" : "__lemo_native_aggregate", 1, {}});
        const auto observer = std::make_shared<const BoundExpression>(BoundExpression{
            E::Scalar, pg_numeric_family, true, 0, 0, {}, "__lemo_native_analysis_expression", 1, {slot}});
        const LogicalType declared{T::Decimal, 38, 0};
        block.output_schema = {{1, "total", pg_numeric_family, true}, {2, "converted", declared, true}};
        block.projections = {{"total", observer}, {"converted", cast_expression(observer, declared)}};
        for (bool distinct : {false, true}) {
            SCOPED_TRACE(distinct);
            block.distinct = distinct;
            const auto decoded = decode_native_analysis(encode_native_analysis(request));
            const auto result = analyze_native_query(decoded, {});
            ASSERT_EQ(result.fields.size(), 2u);
            ASSERT_EQ(result.expressions.size(), 1u);
            EXPECT_EQ(result.fields[0].type.kernel_type, "HUGEINT");
            EXPECT_FALSE(result.fields[0].type.public_type);
            EXPECT_EQ(result.expressions[0].kernel_type, "HUGEINT");
            EXPECT_FALSE(result.expressions[0].public_type);
            expect_decimal(result.fields[1].type, 0, 38, 0);
        }
    }
}

TEST(NativeAnalysisContract, BindValuesAggregateAndWindowInsideScalarSubquery) {
    auto request = numeric_request("1.250", 1, NativeQueryDialect::Postgres174V1);
    auto other = numeric_request("20.50", 1, NativeQueryDialect::Postgres174V1);
    auto &query = request.query;
    auto &block = query.native_blocks.front();
    block.parent = 2;
    block.inputs.front().rows.push_back(other.query.native_blocks.front().inputs.front().rows.front());
    const auto column = block.projections.front().expression;
    block.groups.clear();
    const auto pending = [](E kind, std::string name, int64_t slot, std::vector<Expression> children) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            kind, pg_numeric_family, true, 0, 0, {}, std::move(name), slot, std::move(children)});
    };
    const auto negated = pending(E::Subtract, {}, 0, {column});
    block.aggregates.push_back({"max", pg_numeric_family, {negated}, false, {}});
    const auto aggregate = pending(E::Scalar, "__lemo_native_aggregate", 1, {});
    NativeQueryWindow window;
    window.function = "sum";
    window.type = pg_numeric_family;
    window.arguments = {aggregate};
    block.windows.push_back(window);
    const auto result_slot = pending(E::Scalar, "__lemo_native_window", 1, {});
    block.projections.front().expression = result_slot;
    auto &outer = query.native_blocks.emplace_back();
    query.native_root = 2;
    outer.subqueries.push_back({NativeQuerySubqueryKind::Scalar, 1, {}});
    const auto subquery = pending(E::Scalar, "__lemo_native_subquery", 1, {});
    const auto observed = pending(E::Scalar, "__lemo_native_analysis_expression", 2, {subquery});
    const LogicalType target{T::Decimal, 38, 0};
    outer.output_schema = {{1, "rounded", target, true}};
    outer.projections = {{"rounded", cast_expression(observed, target)}};
    const auto wire = encode_native_analysis(request);
    EXPECT_NE(wire.find("infer 1 none"), std::string::npos);
    const auto decoded = decode_native_analysis(wire);
    EXPECT_EQ(encode_native_analysis(decoded), wire);
    const auto result = analyze_native_query(decoded, {});
    ASSERT_EQ(result.expressions.size(), 2u);
    expect_decimal(result.expressions[0], 1, 5, 3);
    expect_decimal(result.expressions[1], 2, 38, 3);
    ASSERT_EQ(result.fields.size(), 1u);
    expect_decimal(result.fields.front().type, 0, 38, 0);

    auto invalid = decoded;
    invalid.query.native_blocks[0].inputs[0].infer_numeric_columns.clear();
    EXPECT_THROW(encode_native_analysis(invalid), std::invalid_argument);
    invalid = decoded;
    invalid.query.native_blocks[0].output_schema[0].type = target;
    // A relabeled projection is legal, a stale parent reference is not.
    EXPECT_THROW(encode_native_analysis(invalid), std::invalid_argument);
    invalid = decoded;
    invalid.query.native_blocks[0].windows[0].type = target;
    EXPECT_THROW(encode_native_analysis(invalid), std::invalid_argument);
    invalid = decoded;
    invalid.query.native_blocks.back().output_schema[0].type = pg_numeric_family;
    invalid.query.native_blocks.back().projections[0].expression = pending(E::Cast, {}, 0, {observed});
    EXPECT_THROW(encode_native_analysis(invalid), std::invalid_argument);
    const auto body = encode_native_composition(query);
    EXPECT_ANY_THROW(decode_native_composition(body, false));
    auto malformed = body;
    malformed.replace(malformed.find("infer 1 none"), 12, "1 0 0");
    EXPECT_ANY_THROW(decode_native_composition(malformed, true));
    EXPECT_THROW(validate_table_scalar(pg_numeric_family), std::invalid_argument);
}

TEST(NativeAnalysisContract, DeferredProjectionBindsNativeOverloadsAndRejectsInvalidDeclarations) {
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    query.native_blocks.emplace_back();
    const LogicalType fixed{T::Decimal, 38, 0};
    const AnalysisExpression x{E::DecimalLiteral, LogicalType{T::Decimal, 2, 1}, "0.1"};
    const AnalysisExpression y{E::DecimalLiteral, LogicalType{T::Decimal, 3, 1}, "10.0"};
    const AnalysisExpression product{E::Multiply, {}, {}, 0, 0, 0, {x, y}};
    const AnalysisExpression observed{E::Scalar, {}, "__lemo_native_analysis_expression", 7, 0, 0, {product}};
    const AnalysisExpression literal{E::Scalar, {}, "__lemo_native_analysis_numeric", 0, 0, 0,
                                      {{E::TextLiteral, LogicalType{T::Varchar}, "1.250"}}};
    request.projections = {{1, "product", observed}, {2, "cast", {E::Cast, fixed, {}, 0, 0, 0, {observed}}},
                           {3, "negated", {E::Subtract, {}, {}, 0, 0, 0, {literal}}},
                           {4, "quotient", {E::Divide, {}, {}, 0, 0, 0, {product, y}}},
                           {5, "common", {E::Coalesce, {}, {}, 0, 0, 0, {{E::Null, x.declaration}, y}}},
                           {6, "abs", {E::Scalar, {}, "abs", 0, 0, 0, {literal}}}};
    const auto wire = encode_native_analysis(request);
    const auto decoded = decode_native_analysis(wire);
    EXPECT_EQ(encode_native_analysis(decoded), wire);
    auto corrupted = wire;
    const auto node = corrupted.find("node " + std::to_string(unsigned(E::Multiply)) + " 0 ");
    ASSERT_NE(node, std::string::npos);
    corrupted.replace(corrupted.find(" 0 ", node), 3, " 1 1 38 0 ");
    EXPECT_THROW(decode_native_analysis(corrupted), std::invalid_argument);
    EXPECT_ANY_THROW(decode_native_analysis(wire.substr(0, wire.size() - 4)));
    const auto result = analyze_native_query(decoded, {});
    ASSERT_EQ(result.fields.size(), 6u);
    ASSERT_EQ(result.expressions.size(), 1u);
    expect_decimal(result.expressions.front(), 7, 5, 2);
    expect_decimal(result.fields[0].type, 0, 5, 2);
    expect_decimal(result.fields[1].type, 0, 38, 0);
    expect_decimal(result.fields[2].type, 0, 4, 3);
    EXPECT_EQ(result.fields[3].type.kernel_type, "DOUBLE");
    expect_decimal(result.fields[4].type, 0, 3, 1);
    expect_decimal(result.fields[5].type, 0, 4, 3);

    auto bad = request;
    bad.projections[0].expression.children[0].declaration = fixed;
    EXPECT_THROW(encode_native_analysis(bad), std::invalid_argument);
    bad = request;
    bad.projections[1].expression.declaration.reset();
    EXPECT_THROW(encode_native_analysis(bad), std::invalid_argument);
    bad = request;
    bad.projections[0].expression.children = {x};
    EXPECT_THROW(encode_native_analysis(bad), std::invalid_argument);
    bad = request;
    bad.projections[0].expression.integer = 8;
    EXPECT_THROW(encode_native_analysis(bad), std::invalid_argument);
    bad = request;
    bad.query.native_blocks.front().distinct = true;
    EXPECT_THROW(encode_native_analysis(bad), std::invalid_argument);
    bad = request;
    bad.projections[0].expression = {E::Add, {}, {}, 0, 0, 0, {x, {E::Null, LogicalType{T::Varchar}}}};
    EXPECT_THROW(analyze_native_query(bad, {}), d::Exception);
    EXPECT_EQ(encode_native_analysis_result(analyze_native_query(request, {})), encode_native_analysis_result(result));
}

TEST(NativeAnalysisContract, LocalProjectionRetainsObserversAndMatchesRelationalBinding) {
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    auto literal = numeric_request("1.250", 1, query.dialect).query.native_blocks.front().inputs.front().rows.front().front();
    auto sum = operation(E::Add, {literal, decimal_expression("0.50")});
    auto observation = *operation(E::Scalar, {sum}, "__lemo_native_analysis_expression");
    observation.integer = 1;
    auto observed = std::make_shared<const BoundExpression>(observation);
    block.projections = {{"v", observed}, {"rounded", cast_expression(observed, {T::Decimal, 6, 1})}};
    block.output_schema = {{1, "v", sum->type, true}, {2, "rounded", {T::Decimal, 6, 1}, true}};
    const auto local = analyze_native_query(request, {});
    ASSERT_EQ(local.expressions.size(), 1U);
    ASSERT_EQ(local.fields.size(), 2U);
    expect_decimal(local.expressions.front(), 1, 5, 3);
    expect_decimal(local.fields[0].type, 0, 5, 3);
    expect_decimal(local.fields[1].type, 0, 6, 1);
    block.distinct = true; // Same result types, but requires full query binding.
    EXPECT_EQ(encode_native_analysis_result(local), encode_native_analysis_result(analyze_native_query(request, {})));
}

TEST(NativeAnalysisContract, LocalProjectionRequiresASingleResolvedScope) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    NativeQuery query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    const LogicalSchema schema{{11, "amount", {T::Decimal, 9, 2}, true}};
    query.relational->relations = {{1, "money", "s", TableDefinition({}, schema)}};
    block.inputs = {{1, 0, "s", schema}};
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
    block.join_root = 1;
    auto x = bind_column(1, "s", schema, "amount");
    auto sum = operation(E::Add, {x, x});
    block.projections = {{"v", sum}};
    block.output_schema = {{1, "v", sum->type, true}};
    validate_native_analysis({query});
    auto local = [&] { return native_query_detail::bind_analysis_projection(connection, query); };
    const auto roots = local();
    ASSERT_TRUE(roots);
    ASSERT_EQ(roots->size(), 1U);
    EXPECT_TRUE(roots->front()->GetReturnType() == d::LogicalType::DECIMAL(10, 2));
    NativeAnalysisRequest deferred{query};
    auto &context = deferred.query.native_blocks.front();
    context.projections.clear();
    context.output_schema.clear();
    const AnalysisExpression column{E::Column, schema.front().type, "amount", 0, 1, 11};
    deferred.projections = {{1, "v", {E::Add, {}, {}, 0, 0, 0, {column, column}}}};
    const auto batch = decode_native_analysis(encode_native_analysis(deferred));
    const TableCatalog fixed{{"money", TableDefinition({}, schema)}};
    const auto inferred = analyze_native_query(batch, fixed);
    ASSERT_EQ(inferred.fields.size(), 1u);
    expect_decimal(inferred.fields[0].type, 0, 10, 2);
    EXPECT_ANY_THROW(analyze_native_query(batch, {}));
    auto stale = fixed;
    stale.at("money").schema[0].type = {T::Decimal, 10, 2};
    EXPECT_ANY_THROW(analyze_native_query(batch, stale));
    deferred.projections[0].expression.children[0].column_id = 1;
    EXPECT_THROW(encode_native_analysis(deferred), std::invalid_argument);
    block.filter = std::make_shared<const BoundExpression>(BoundExpression{
        E::Compare, {T::Boolean}, true, 0, 0, {}, "=", 0, {x, x}});
    EXPECT_EQ(encode_native_analysis_result(inferred), encode_native_analysis_result(analyze_native_query({query}, fixed)));
    EXPECT_FALSE(local());
    block.filter.reset();
    block.projections.front().expression = operation(E::Scalar, {x}, "sqrt");
    EXPECT_FALSE(local());
    block.projections.front().expression = operation(E::Add, {x, null_expression({T::Varchar})});
    EXPECT_THROW(local(), d::Exception);
}

TEST(NativeAnalysisContract, IntegerHintsDoNotChooseDivisionOrNarrowScalarResults) {
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    const LogicalType integer{T::Integer};
    const auto hinted = [&](E kind, std::vector<Expression> args, std::string name = {}) {
        return std::make_shared<const BoundExpression>(
            BoundExpression{kind, integer, true, 0, 0, {}, std::move(name), 0, std::move(args)});
    };
    const auto quotient = hinted(E::Divide, {integer_expression(-3), integer_expression(2)});
    const auto absolute = hinted(E::Scalar, {quotient}, "abs");
    // Retain the CAST node even though it has the same nominal type as its input.
    const auto narrowed = hinted(E::Cast, {absolute});
    block.projections = {{"q", quotient}, {"a", absolute}, {"i", narrowed}};
    block.output_schema = {{1, "q", integer, true}, {2, "a", integer, true}, {3, "i", integer, true}};

    d::DuckDB database(nullptr);
    d::Connection connection(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    validate_native_analysis(request);
    const auto roots = native_query_detail::bind_analysis_projection(connection, query);
    ASSERT_TRUE(roots);
    ASSERT_EQ(roots->size(), 3u);
    EXPECT_EQ((*roots)[0]->GetReturnType(), d::LogicalType::DOUBLE);
    EXPECT_EQ((*roots)[1]->GetReturnType(), d::LogicalType::DOUBLE);
    EXPECT_EQ((*roots)[2]->GetReturnType(), d::LogicalType::INTEGER);
    EXPECT_EQ(d::ExpressionExecutor::EvaluateScalar(*connection.context, *(*roots)[0]), d::Value::DOUBLE(-1.5));
    EXPECT_EQ(d::ExpressionExecutor::EvaluateScalar(*connection.context, *(*roots)[1]), d::Value::DOUBLE(1.5));

    const auto local = analyze_native_query(request, {});
    ASSERT_EQ(local.fields.size(), 3u);
    EXPECT_EQ(local.fields[0].type.kernel_type, "DOUBLE");
    EXPECT_EQ(local.fields[1].type.kernel_type, "DOUBLE");
    EXPECT_EQ(local.fields[2].type.kernel_type, "INTEGER");
    block.distinct = true;
    EXPECT_EQ(encode_native_analysis_result(local), encode_native_analysis_result(analyze_native_query(request, {})));
}

TEST(NativeAnalysisContract, PgNumericSpellingsSelectTheParsedOverload) {
    native_query_detail::NativeExpressionScope pg(NativeQueryDialect::Postgres174V1);
    const auto x = decimal_expression("100.25");
    const auto n = cast_expression(integer_expression(2), {T::Integer});
    const auto check = [&](const char *name, std::vector<Expression> args, const char *native, size_t width) {
        SCOPED_TRACE(name);
        auto parsed = pg.parse(operation(E::Scalar, std::move(args), name));
        const auto &call = parsed->Cast<d::FunctionExpression>();
        EXPECT_TRUE(call.FunctionName() == native);
        EXPECT_EQ(call.GetArguments().size(), width);
    };
    for (auto name : {"ceil", "ceiling"}) check(name, {x}, "ceil", 1);
    for (auto name : {"pow", "power"}) check(name, {x, n}, "pow", 2);
    for (auto name : {"log", "log10"}) check(name, {x}, "log10", 1);
    check("log", {n, x}, "log", 2);
    check("ln", {x}, "ln", 1);
    check("mod", {x, n}, "%", 2);
    for (auto name : {"round", "trunc"}) {
        check(name, {x}, name, 1);
        check(name, {x, n}, name, 2);
    }
    check("round_even", {cast_expression(x, {T::Double})}, "round_even", 2);
    for (auto name : {"log10", "ceil", "round_even"})
        EXPECT_THROW(pg.parse(operation(E::Scalar, {x, n}, name)), std::invalid_argument) << name;
    EXPECT_THROW(pg.parse(operation(E::Scalar, {x}, "pow")), std::invalid_argument);
    EXPECT_THROW(pg.parse(operation(E::Scalar, {}, "log")), std::invalid_argument);
}

TEST(NativeAnalysisContract, PgParsedTextCallsMatchTheExecutionAdapters) {
    const auto text = std::make_shared<const BoundExpression>(
        BoundExpression{E::TextLiteral, {T::Varchar}, false, 0, 0, {}, " abc "});
    native_query_detail::NativeExpressionScope pg(NativeQueryDialect::Postgres174V1);
    native_query_detail::NativeExpressionScope ordinary;
    BoundExpression call{E::Scalar, {T::Varchar}, true};
    call.children = {text};
    for (const std::string name : {"btrim", "ltrim", "rtrim"}) {
        SCOPED_TRACE(name);
        call.name = name;
        const auto value = std::make_shared<const BoundExpression>(call);
        auto parsed = pg.parse(value);
        const auto &kernel = parsed->Cast<d::FunctionExpression>();
        EXPECT_EQ(kernel.FunctionName().GetIdentifierName(), name == "btrim" ? "trim" : name);
        const auto &args = kernel.GetArguments();
        ASSERT_EQ(args.size(), 2u);
        EXPECT_EQ(args[1].GetExpression().ToString(), "' '");
        auto explicit_set = call;
        explicit_set.children.push_back(text);
        const auto binary = pg.parse(std::make_shared<const BoundExpression>(explicit_set));
        const auto &both = binary->Cast<d::FunctionExpression>().GetArguments();
        ASSERT_EQ(both.size(), 2u);
        EXPECT_EQ(both[1].GetExpression().ToString(), "' abc '");
        EXPECT_EQ(ordinary.parse(value)->Cast<d::FunctionExpression>().GetArguments().size(), 1u);
    }
    call.name = "strpos";
    call.type = {T::Integer};
    call.children = {text, text};
    const auto position = pg.parse(std::make_shared<const BoundExpression>(call));
    const auto &search = position->Cast<d::CastExpression>().Child().Cast<d::FunctionExpression>();
    EXPECT_TRUE(search.FunctionName() == "strpos");
    EXPECT_EQ(search.GetArguments().size(), 2u);
    const auto measure = [&](const char *name, Expression input, const char *native) {
        SCOPED_TRACE(name);
        auto parsed = pg.parse(operation(E::Scalar, {input}, name));
        const auto &kernel = parsed->Cast<d::CastExpression>().Child().Cast<d::FunctionExpression>();
        EXPECT_TRUE(kernel.FunctionName() == native);
        EXPECT_EQ(kernel.GetArguments().size(), 1u);
    };
    const auto blob = null_expression({T::Blob});
    measure("length", text, "char_length");
    measure("char_length", text, "char_length");
    measure("octet_length", text, "strlen");
    measure("bit_length", text, "bit_length");
    measure("length", blob, "octet_length");
    measure("octet_length", blob, "octet_length");
    measure("bit_length", blob, "bit_length");
    for (auto name : {"char_length", "ascii"})
        EXPECT_THROW(pg.parse(operation(E::Scalar, {blob}, name)), std::invalid_argument) << name;
}

TEST(NativeAnalysisContract, PgAdaptersPreserveFunctionAndOperatorIdentity) {
    native_query_detail::NativeExpressionScope pg(NativeQueryDialect::Postgres174V1);
    const auto text = [](const char *s) {
        return std::make_shared<const BoundExpression>(
            BoundExpression{E::TextLiteral, {T::Varchar}, false, 0, 0, {}, s});
    };
    const auto check = [&](const char *name, std::vector<Expression> args, const char *native) {
        SCOPED_TRACE(name);
        auto parsed = pg.parse(operation(E::Scalar, args, name));
        const auto &function = parsed->Cast<d::FunctionExpression>();
        EXPECT_TRUE(function.FunctionName() == native);
        EXPECT_EQ(function.GetArguments().size(), args.size());
    };
    for (auto name : {"lower", "upper", "ascii"}) check(name, {text("A")}, name);
    check("chr", {cast_expression(integer_expression(65), {T::Integer})}, "chr");
    check("concat", {text("x"), null_expression({T::Varchar}), text("y")}, "concat");
    check("concat_operator", {text("x"), text("y")}, "||");
    check("date_extract", {text("year"), cast_expression(text("2024-02-03"), {T::Date})}, "date_part");
    EXPECT_THROW(pg.parse(operation(E::Scalar, {}, "concat")), std::invalid_argument);
    EXPECT_THROW(pg.parse(operation(E::Scalar, {text("x")}, "concat_operator")), std::invalid_argument);
    EXPECT_THROW(pg.parse(operation(E::Scalar, {text("year")}, "date_extract")), std::invalid_argument);
    EXPECT_THROW(pg.parse(operation(E::Scalar, {text("a"), text("b")}, "lower")), std::invalid_argument);
}

TEST(NativeAnalysisContract, PgAdapterDefaultsAndTemporalFieldsUseNativeTypes) {
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    const auto text = [](const std::string &value) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            E::TextLiteral, {T::Varchar}, false, 0, 0, {}, value});
    };
    const auto add = [&](const std::string &name, LogicalType type, std::vector<Expression> args) {
        BoundExpression call{E::Scalar, type, true};
        call.name = name;
        call.children = std::move(args);
        const auto id = uint32_t(block.projections.size() + 1);
        const auto label = "field" + std::to_string(id);
        block.projections.push_back({label, std::make_shared<const BoundExpression>(call)});
        block.output_schema.push_back({id, label, type, true});
    };
    const auto count = cast_expression(integer_expression(2), {T::Integer});
    add("substring", {T::Varchar}, {text("abc"), count});
    add("lpad", {T::Varchar}, {text("a"), count});
    add("concat_ws", {T::Varchar}, {text(",")});
    add("date_extract", pg_numeric_family, {text("year"), cast_expression(text("2024-02-03"), {T::Date})});
    add("date_extract", pg_numeric_family, {text("epoch"), cast_expression(text("00:00:00.125"), {T::Time})});
    const auto analysis = analyze_native_query(request, {});
    ASSERT_EQ(analysis.fields.size(), 5U);
    for (size_t i = 0; i < 3; ++i) EXPECT_EQ(analysis.fields[i].type.kernel_type, "VARCHAR");
    EXPECT_EQ(analysis.fields[3].type.kernel_type, "BIGINT");
    EXPECT_EQ(analysis.fields[4].type.kernel_type, "DOUBLE");
}

TEST(NativeAnalysisContract, NumericProjectionBindsWithoutResultHints) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    NativeAnalysisRequest request;
    auto &query = request.query;
    query.native_analysis_only = true;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    auto value = decimal_expression("12.345");
    auto negative = operation(E::Subtract, {value});
    auto scale = cast_expression(integer_expression(1), {T::Integer});
    auto quotient = operation(E::Divide, {negative, integer_expression(2)});
    auto rounded = operation(E::Scalar, {negative, scale}, "round");
    auto observed = *operation(E::Scalar, {rounded}, "__lemo_native_analysis_expression");
    observed.integer = 7;
    block.projections = {{"neg", negative}, {"q", quotient}, {"r", std::make_shared<const BoundExpression>(observed)},
        {"t", operation(E::Scalar, {value, scale}, "trunc")}, {"f", operation(E::Scalar, {value}, "floor")},
        {"c", operation(E::Scalar, {value}, "ceiling")}, {"m", operation(E::Scalar, {value, value}, "mod")},
        {"declared", operation(E::Cast, {negative})}};
    for (const auto &p : block.projections)
        block.output_schema.push_back({uint32_t(block.output_schema.size() + 1), p.name, p.expression->type, true});
    validate_native_analysis(request);
    // The private observer is registered only by analyze_native_query.
    block.projections[2].expression = rounded;
    const auto roots = native_query_detail::bind_analysis_projection(connection, query);
    ASSERT_TRUE(roots);
    ASSERT_EQ(roots->size(), 8U);
    EXPECT_EQ((*roots)[0]->GetReturnType(), d::LogicalType::DECIMAL(5, 3));
    EXPECT_EQ((*roots)[1]->GetReturnType(), d::LogicalType::DOUBLE);
    EXPECT_EQ((*roots)[7]->GetReturnType(), d::LogicalType::DECIMAL(38, 0));
    block.projections[2].expression = std::make_shared<const BoundExpression>(observed);
    const auto local = analyze_native_query(request, {});
    ASSERT_EQ(local.expressions.size(), 1U);
    EXPECT_EQ(local.expressions[0].id, 7U);
    EXPECT_EQ(local.expressions[0].kernel_type, local.fields.at(2).type.kernel_type);
    block.distinct = true;
    EXPECT_EQ(encode_native_analysis_result(local), encode_native_analysis_result(analyze_native_query(request, {})));
}

TEST(LocalScalarBinding, PendingNumericIsNotADecimalOrACastTarget) {
    EXPECT_EQ(native_query_detail::declared_type(pg_numeric_family), d::LogicalType::UNKNOWN);
    EXPECT_EQ(native_query_detail::declared_type({T::Decimal, 38, 0}), d::LogicalType::DECIMAL(38, 0));
    EXPECT_THROW(native_query_detail::declared_type({T::Decimal, 0, 1}), std::invalid_argument);
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const LogicalSchema fields{{7, "a", {T::Decimal, 12, 3}}};
    const auto column = bind_column(2, "s2", fields, "a");
    auto batch = bind_local_scalar_batch(connection, {{}, fields}, {column});
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_EQ(batch.front()->GetReturnType(), d::LogicalType::DECIMAL(12, 3));
    EXPECT_EQ(batch.front()->Cast<d::BoundReferenceExpression>().Index(), 0u);
    auto wrong_scale = fields;
    wrong_scale.front().type.scale = 4;
    EXPECT_THROW(bind_local_scalar_batch(connection, {{}, wrong_scale}, {column}), std::invalid_argument);
    auto invalid = std::make_shared<BoundExpression>();
    invalid->kind = E::Cast;
    invalid->type = pg_numeric_family;
    invalid->nullable = true;
    invalid->children = {column};
    EXPECT_THROW(bind_local_scalar_batch(connection, {{}, fields}, {invalid}), std::invalid_argument);
}

TEST(LocalScalarBinding, FieldIdentityAndBatchLifetime) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const LogicalSchema a{{31, "k", {T::Integer}}, {5, "v", {T::BigInt}}};
    const LogicalSchema b{{31, "k", {T::Integer}}};
    auto left = bind_column(1, "s1", a, "k");
    auto right = bind_column(2, "s2", b, "k");
    auto minus = operation(E::Subtract, {right, left});
    auto mixed = operation(E::Multiply, {right, bind_column(1, "s1", a, "v")});
    auto batch = bind_local_scalar_batch(connection, {a, b}, {right, minus, minus, mixed});
    ASSERT_EQ(batch.size(), 4U);
    EXPECT_TRUE(batch[3]->GetReturnType() == d::LogicalType::BIGINT);
    EXPECT_TRUE(d::BoundCastExpression::IsCast(*batch[3]->Cast<d::BoundFunctionExpression>().GetChildren().at(0)));
    EXPECT_EQ(batch[0]->Cast<d::BoundReferenceExpression>().Index(), 2U);
    EXPECT_NE(batch[1].get(), batch[2].get());
    batch[1].reset();
    auto &args = batch[2]->Cast<d::BoundFunctionExpression>().GetChildren();
    ASSERT_EQ(args.size(), 2U);
    EXPECT_EQ(args[0]->Cast<d::BoundReferenceExpression>().Index(), 2U);
    EXPECT_EQ(args[1]->Cast<d::BoundReferenceExpression>().Index(), 0U);
    EXPECT_THROW(bind_local_scalar_batch(connection, {a}, {left, minus}), std::invalid_argument);
    EXPECT_THROW(bind_local_scalar_batch(connection, {{{31, "k", {T::BigInt}}}}, {left}), std::invalid_argument);
    auto next = bind_local_scalar_batch(connection, {a, b}, {minus});
    EXPECT_TRUE(next.front()->GetReturnType() == d::LogicalType::INTEGER);
}

TEST(LocalScalarBinding, LiteralValueControlsOverloadAndInsertedCast) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const LogicalSchema schema{{1, "a", {T::TinyInt}}};
    auto a = bind_column(1, "s1", schema, "a");
    // The PG adapter retains INT4, whereas integer_expression defaults to BIGINT.
    auto int4 = [](int value) {
        return std::make_shared<const BoundExpression>(
            BoundExpression{E::Integer, {T::Integer}, false, 0, 0, {}, {}, value, {}});
    };
    auto batch = bind_local_scalar_batch(connection, {schema}, {
        operation(E::Add, {a, int4(1)}),
        operation(E::Add, {a, int4(10000)})});
    ASSERT_EQ(batch.size(), 2U);
    // Full planning is confined to the oracle. Compare before optimization.
    auto sql = connection.ExtractStatements("SELECT a + 1, a + 10000 FROM (VALUES (1::TINYINT)) t(a)");
    d::unique_ptr<d::LogicalOperator> oracle;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(sql.at(0)));
        oracle = std::move(planner.plan);
    });
    const auto &projection = oracle->Cast<d::LogicalProjection>();
    ASSERT_EQ(projection.expressions.size(), batch.size());
    EXPECT_TRUE(batch[0]->GetReturnType() == d::LogicalType::TINYINT);
    EXPECT_TRUE(batch[1]->GetReturnType() == d::LogicalType::INTEGER);
    EXPECT_TRUE(d::BoundCastExpression::IsCast(*batch[1]->Cast<d::BoundFunctionExpression>().GetChildren().at(0)));
    for (size_t i = 0; i < 2; ++i) {
        auto &fn = batch[i]->Cast<d::BoundFunctionExpression>();
        const auto &expected = projection.expressions[i]->Cast<d::BoundFunctionExpression>();
        EXPECT_TRUE(fn.GetReturnType().EqualsIncludingCollation(expected.GetReturnType()));
        EXPECT_TRUE(fn.Function().GetCallbacks() == expected.Function().GetCallbacks());
        EXPECT_TRUE(fn.Function().GetProperties() == expected.Function().GetProperties());
        ASSERT_EQ(fn.GetChildren().size(), expected.GetChildren().size());
        for (size_t j = 0; j < fn.GetChildren().size(); ++j) {
            const auto &child = *fn.GetChildren()[j];
            const auto &argument = *expected.GetChildren()[j];
            EXPECT_TRUE(child.GetReturnType().EqualsIncludingCollation(argument.GetReturnType()));
            EXPECT_EQ(d::BoundCastExpression::IsCast(child), d::BoundCastExpression::IsCast(argument));
        }
    }
}

TEST(LocalScalarBinding, FixedDecimalFractionRoundTripsWithoutDouble) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const std::string text = "-0.12345678901234567890123456789012345678";
    const auto fixed = std::make_shared<const BoundExpression>(BoundExpression{
        E::DecimalLiteral, {T::Decimal, 38, 38}, false, 0, 0, {}, text});
    auto batch = bind_local_scalar_batch(connection, {}, {fixed});
    const auto actual = d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch.at(0));
    EXPECT_TRUE(actual.type() == d::LogicalType::DECIMAL(38, 38));
    EXPECT_TRUE(actual == d::Value(text).DefaultCastAs(d::LogicalType::DECIMAL(38, 38)));
}

TEST(LocalScalarBinding, DecimalScaleCastsAndTypedNull) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto x = decimal_expression("12.25"), y = decimal_expression("0.125");
    auto sum = operation(E::Add, {x, y});
    auto product = operation(E::Multiply, {x, y});
    auto fallback = operation(E::Coalesce, {null_expression({T::Decimal, 4, 2}), y});
    auto predicate = operation(E::Compare, {x, y}, "<");
    auto choice = operation(E::Case, {predicate, product, fallback});
    auto abs = operation(E::Scalar, {operation(E::Subtract, {y, x})}, "abs");
    auto batch = bind_local_scalar_batch(connection, {}, {
        sum, product, choice, fallback, abs, cast_expression(sum, {T::Decimal, 5, 2}),
        operation(E::Add, {x, null_expression({T::Decimal, 4, 2})}),
        // The outer CAST has the same type as the inner hint but is mandatory.
        operation(E::Cast, {sum}), operation(E::Multiply, {integer_expression(2), x})});
    auto oracle = connection.Query("SELECT x+y, x*y, CASE WHEN x<y THEN x*y ELSE coalesce(n,y) END, "
        "coalesce(n,y), abs(y-x), (x+y)::DECIMAL(5,2), x+n, (x+y)::DECIMAL(38,0), 2::BIGINT*x "
        "FROM (VALUES (12.25::DECIMAL(4,2), 0.125::DECIMAL(4,3), NULL::DECIMAL(4,2))) t(x,y,n)");
    ASSERT_FALSE(oracle->HasError());
    ASSERT_EQ(batch.size(), oracle->GetTypes().size());
    for (size_t i = 0; i < batch.size(); ++i) {
        const auto actual = d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch[i]);
        EXPECT_TRUE(actual.type().EqualsIncludingCollation(oracle->GetTypes()[i])) << i;
        EXPECT_TRUE(d::Value::NotDistinctFrom(actual, oracle->Collection().GetValue(i, 0))) << i;
    }
}

TEST(LocalScalarBinding, FixedNumericParameterKeepsDeclaredScaleAcrossBatches) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    freeze_native_binding_environment(connection);
    const LogicalType target{T::Decimal, 9, 2};
    for (const std::string text : {"1.256", "", "42"}) {
        // The adapter supplies a cast of canonical text or a typed NULL at Bind.
        const auto source = std::make_shared<const BoundExpression>(
            BoundExpression{E::TextLiteral, {T::Varchar}, false, 0, 0, {}, text, 0, {}});
        auto param = text.empty() ? null_expression(target) : cast_expression(source, target);
        auto sum = operation(E::Add, {param, decimal_expression("0.125")});
        auto batch = bind_local_scalar_batch(connection, {}, {sum});
        NativeAnalysisRequest request;
        request.query.dialect = NativeQueryDialect::Postgres174V1;
        request.query.native_analysis_only = true;
        request.query.relational = LogicalPlan{};
        request.query.native_root = 1;
        NativeQueryBlock block;
        block.output_schema = {{1, "v", sum->type, true}};
        block.projections = {{"v", sum}};
        request.query.native_blocks = {block};
        const auto analysis = analyze_native_query(request, {});
        ASSERT_EQ(analysis.fields.size(), 1U);
        EXPECT_EQ(analysis.fields[0].type.kernel_type, batch[0]->GetReturnType().ToString());
        const auto result = d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch[0]);
        EXPECT_TRUE(result.type() == d::LogicalType::DECIMAL(11, 3));
        if (text.empty()) EXPECT_TRUE(result.IsNull());
        else EXPECT_EQ(result.ToString(), text == "42" ? "42.125" : "1.385");
    }
}

TEST(LocalScalarBinding, DecimalOverflowSurvivesNativeRestore) {
    d::DuckDB database(nullptr);
    d::Connection connection(database), consumer(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    freeze_native_binding_environment(connection);
    adopt_native_binding_environment(consumer, capture_native_binding_environment(connection));
    for (uint32_t width : {37U, 38U}) {
        const LogicalType type{T::Decimal, width, 0};
        const LogicalSchema schema{{1, "x", type}, {2, "y", type}};
        auto sum = operation(E::Add, {bind_column(1, "s", schema, "x"), bind_column(1, "s", schema, "y")});
        auto batch = bind_local_scalar_batch(connection, {schema}, {sum});
        auto restored = restore_native_expression(consumer, snapshot_native_expression(connection, *batch[0]));
        const auto input_type = d::LogicalType::DECIMAL(width, 0);
        const auto digits = std::string(width, '9');
        const auto cast = "::" + input_type.ToString();
        auto oracle = connection.Query("SELECT x+y FROM (VALUES (" + digits + cast + ", 1" + cast + ")) t(x,y)");
        ASSERT_EQ(oracle->HasError(), width == 38);
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(), {input_type, input_type});
        input.SetChildCardinality(1);
        input.data[0].SetValue(0, d::Value(digits).DefaultCastAs(input_type));
        input.data[1].SetValue(0, d::Value::INTEGER(1).DefaultCastAs(input_type));
        for (auto *tree : {batch[0].get(), restored.get()}) {
            EXPECT_TRUE(tree->GetReturnType() == d::LogicalType::DECIMAL(38, 0));
            d::ExpressionExecutor executor(*consumer.context, *tree);
            d::Vector output(tree->GetReturnType());
            try {
                executor.ExecuteExpression(input, output);
                ASSERT_FALSE(oracle->HasError());
                EXPECT_TRUE(d::Value::NotDistinctFrom(output.GetValue(0), oracle->Collection().GetValue(0, 0)));
            } catch (const d::Exception &error) {
                ASSERT_TRUE(oracle->HasError());
                EXPECT_EQ(d::ErrorData(error).Type(), oracle->GetErrorType());
            }
        }
    }
}

TEST(LocalScalarBinding, FrozenPostgresEnvironmentCannotDriftBetweenBatches) {
    d::DuckDB database(nullptr);
    d::Connection pg(database), plain(database);
    configure_binding_dialect(pg, SqlDialect::Postgres);
    freeze_native_binding_environment(pg);
    auto sum = operation(E::Add, {integer_expression(1), integer_expression(2)});
    auto batch = bind_local_scalar_batch(pg, {}, {sum});
    const auto snapshot = snapshot_native_expression(pg, *batch[0]);
    EXPECT_EQ(snapshot.sql_dialect, SqlDialect::Postgres);
    EXPECT_THROW(restore_native_expression(plain, snapshot), std::invalid_argument);
    ASSERT_FALSE(pg.Query("SET SESSION old_implicit_casting=true")->HasError());
    EXPECT_THROW(bind_local_scalar_batch(pg, {}, {sum}), std::invalid_argument);
    EXPECT_NO_THROW(bind_local_scalar_batch(plain, {}, {sum}));
}

TEST(LocalScalarBinding, NestedBuiltinDoesNotResolveToSessionMacro) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto setup = connection.Query("CREATE TEMP MACRO abs(x) AS (SELECT 99)");
    ASSERT_FALSE(setup->HasError());
    auto ordinary = connection.Query("SELECT abs(-3)");
    ASSERT_FALSE(ordinary->HasError());
    ASSERT_EQ(ordinary->Collection().GetValue(0, 0).GetValue<int>(), 99);
    auto inner = operation(E::Scalar, {integer_expression(-3)}, "abs");
    auto root = operation(E::Add, {inner, integer_expression(1)});
    auto batch = bind_local_scalar_batch(connection, {}, {root});
    EXPECT_EQ(d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch[0]).GetValue<int>(), 4);
}

TEST(LocalScalarBinding, LiteralKindMustMatchItsDeclaration) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto literal = [](E kind, LogicalType type, int64_t value = 0) {
        return std::make_shared<const BoundExpression>(
            BoundExpression{kind, type, false, 0, 0, {}, kind == E::TextLiteral ? "1" : "", value, {}});
    };
    for (const auto &bad : {literal(E::BooleanLiteral, {T::Boolean}, 2),
                            literal(E::BooleanLiteral, {T::Integer}, 1),
                            literal(E::TextLiteral, {T::Integer}),
                            literal(E::Integer, {T::Decimal, 5, 2}),
                            literal(E::DecimalLiteral, {T::Double}),
                            literal(E::DoubleLiteral, {T::Integer})}) {
        EXPECT_THROW(bind_local_scalar_batch(connection, {}, {bad}), std::invalid_argument);
    }
    // A fake DECIMAL zero is invalid. Real negation keeps the input
    // precision, while binary subtraction widens it.
    const LogicalType decimal{T::Decimal, 12, 2};
    const LogicalSchema schema{{1, "x", decimal}};
    auto x = bind_column(1, "s", schema, "x");
    auto marker = literal(E::Integer, decimal);
    BoundExpression unary{E::Subtract, decimal, true};
    unary.children = {marker, x};
    EXPECT_THROW(bind_local_scalar_batch(connection, {schema}, {std::make_shared<const BoundExpression>(unary)}),
        std::invalid_argument);
    auto negated = bind_local_scalar_batch(connection, {schema}, {operation(E::Subtract, {x})});
    EXPECT_TRUE(negated[0]->GetReturnType() == d::LogicalType::DECIMAL(12, 2));
    auto binary = bind_local_scalar_batch(connection, {schema}, {operation(E::Subtract, {x, x})});
    EXPECT_TRUE(binary[0]->GetReturnType() == d::LogicalType::DECIMAL(13, 2));
    auto batch = bind_local_scalar_batch(connection, {}, {
        literal(E::BooleanLiteral, {T::Boolean}, 1), literal(E::TextLiteral, {T::Varchar})});
    ASSERT_EQ(batch.size(), 2U);
    EXPECT_TRUE(batch[0]->GetReturnType() == d::LogicalType::BOOLEAN);
    EXPECT_TRUE(batch[1]->GetReturnType() == d::LogicalType::VARCHAR);
    EXPECT_TRUE(d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch[0]).GetValue<bool>());
    EXPECT_EQ(d::ExpressionExecutor::EvaluateScalar(*connection.context, *batch[1]).ToString(), "1");
}

TEST(LocalScalarBinding, RejectsUnboundScopeAndIncompatibleOperandsBeforeReuse) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const LogicalSchema schema{{1, "k", {T::Integer}}, {2, "v", {T::Varchar}}};
    auto k = bind_column(1, "s1", schema, "k");
    auto v = bind_column(1, "s1", schema, "v");
    EXPECT_THROW(bind_local_scalar_batch(connection, {schema}, {operation(E::Divide, {k, k})}),
        std::invalid_argument);
    EXPECT_THROW(bind_local_scalar_batch(connection, {schema}, {operation(E::Case, {k, v})}),
        std::invalid_argument);
    EXPECT_THROW(bind_local_scalar_batch(connection, {schema}, {operation(E::Scalar, {}, "__lemo_native_window")}),
        std::invalid_argument);
    auto oracle = connection.Query("SELECT k+v FROM (VALUES (1,'x')) t(k,v)");
    ASSERT_TRUE(oracle->HasError());
    try {
        bind_local_scalar_batch(connection, {schema}, {k, operation(E::Add, {k, v})});
        FAIL() << "invalid overload accepted";
    } catch (const d::Exception &error) {
        EXPECT_EQ(d::ErrorData(error).Type(), oracle->GetErrorType());
    }
    auto after = bind_local_scalar_batch(connection, {schema}, {operation(E::Add, {k, k})});
    ASSERT_EQ(after.size(), 1U);
    EXPECT_TRUE(after.front()->GetReturnType() == d::LogicalType::INTEGER);
}

}
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
