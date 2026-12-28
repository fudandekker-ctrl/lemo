#include "gtest_runner.hpp"
#include "lemo/frontend/pg_bridge.h"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_analysis.hpp"
#include <memory>
#include <string>

namespace {
using Plan = std::unique_ptr<void, decltype(&lemo_pg_plan_free)>;
using Analysis = std::unique_ptr<void, decltype(&lemo_pg_native_analysis_result_free)>;

struct QueryFixture {
    LemoPgNativeBlock block{};
    LemoPgQuery query{};
    LemoPgError error{};
    QueryFixture() {
        query.native_blocks = query.native_root = 1;
        query.native_block = &block;
    }
    Plan adapt() { return Plan(lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free); }
    Plan analyze() { return Plan(lemo_pg_adapt_native_analysis(&query, &error), lemo_pg_plan_free); }
};

TEST(PgAdapterContract, ObservedDecimalAndExplicitCastRemainDistinct) {
    QueryFixture fixture;
    LemoPgExpr x{LEMO_PG_DECIMAL, 1, 0, 0, 0, "1.25", nullptr, 4, 2};
    const LemoPgExpr *args[]{&x, &x};
    LemoPgExpr sum{LEMO_PG_ARITHMETIC, 1, 0, 0, 2, "+", args, 5, 2};
    const LemoPgExpr *operand[]{&sum};
    LemoPgExpr cast{LEMO_PG_CAST, 1, 0, 0, 1, nullptr, operand, 38, 0};
    LemoPgField field{1, 1, 38, 0, 1, "v"};
    LemoPgOutput target{"v", &cast};
    fixture.block.outputs = 1;
    fixture.block.schema = &field;
    fixture.block.target = &target;
    fixture.query.native_binder_types = 1;
    auto plan = fixture.adapt();
    ASSERT_TRUE(plan) << fixture.error.message;
    auto query = lemo::decode_native_query(lemo_pg_plan_wire(plan.get()));
    const auto root = query.native_blocks.at(0).projections.at(0).expression;
    ASSERT_EQ(root->kind, lemo::ExpressionKind::Cast);
    EXPECT_EQ(root->type, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 38, 0}));
    ASSERT_EQ(root->children.at(0)->kind, lemo::ExpressionKind::Add);
    EXPECT_EQ(root->children[0]->type, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 5, 2}));
    sum.precision = 0;
    EXPECT_FALSE(fixture.adapt());
}

TEST(PgAdapterContract, AnalysisObserverCarriesIdentityWithoutResultType) {
    QueryFixture fixture;
    LemoPgExpr x{LEMO_PG_DECIMAL, 1, 0, 0, 0, "1.25", nullptr, 4, 2};
    const LemoPgExpr *args[]{&x, &x};
    LemoPgExpr sum{LEMO_PG_ARITHMETIC, 1, 0, 0, 2, "+", args, 5, 2};
    const LemoPgExpr *operand[]{&sum};
    LemoPgExpr observer{LEMO_PG_SCALAR, 1, 0, 7, 1, "__lemo_native_analysis_expression", operand};
    LemoPgField field{1, 1, 0, 0, 1, "v"};
    LemoPgOutput target{"v", &observer};
    fixture.block.outputs = 1;
    fixture.block.schema = &field;
    fixture.block.target = &target;

    auto plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const std::string wire = lemo_pg_plan_wire(plan.get());
    EXPECT_EQ(wire.find("LEMO_NATIVE_ANALYSIS 2 "), 0u);
    const auto request = lemo::decode_native_analysis(wire);
    EXPECT_EQ(lemo::encode_native_analysis(request), wire);
    const auto &block = request.query.native_blocks.at(0);
    EXPECT_TRUE(block.output_schema.empty());
    EXPECT_TRUE(block.projections.empty());
    const auto &root = request.projections.at(0).expression;
    EXPECT_EQ(root.integer, 7);
    EXPECT_FALSE(root.declaration);
    EXPECT_EQ(root.children.at(0).kind, lemo::ExpressionKind::Add);
    EXPECT_FALSE(root.children.at(0).declaration);
    EXPECT_EQ(root.children.at(0).children.at(0).declaration,
              (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 4, 2}));
    auto old = wire;
    old.replace(old.find(" 2 "), 3, " 1 ");
    EXPECT_ANY_THROW(lemo::decode_native_analysis(old));
    EXPECT_ANY_THROW(lemo::decode_native_query(wire));
    EXPECT_ANY_THROW(lemo::decode_native_analysis(wire + " trailing"));
    fixture.block.distinct = 1;
    auto relational = fixture.analyze();
    ASSERT_TRUE(relational) << fixture.error.message;
    const auto full = lemo::decode_native_analysis(lemo_pg_plan_wire(relational.get()));
    EXPECT_TRUE(full.projections.empty());
    const auto &relation = full.query.native_blocks.at(0);
    EXPECT_EQ(relation.output_schema.at(0).type, lemo::pg_numeric_family);
    const auto &observed = relation.projections.at(0).expression;
    EXPECT_EQ(observed->integer, 7);
    EXPECT_EQ(observed->type, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 5, 2}));
    EXPECT_EQ(observed->children.at(0)->type, observed->type);
    fixture.block.distinct = 0;

    observer.precision = 38;
    EXPECT_FALSE(fixture.analyze());
    EXPECT_STREQ(fixture.error.sqlstate, "0A000");
    observer.precision = 0;
    observer.scale = 1;
    EXPECT_FALSE(fixture.analyze());
    observer.scale = 0;
    observer.type = unsigned(lemo::LogicalTypeId::Integer);
    EXPECT_FALSE(fixture.analyze());
    observer.type = 1;
    field.precision = 5;
    field.scale = 2;
    EXPECT_FALSE(fixture.adapt());
    EXPECT_TRUE(fixture.analyze()) << fixture.error.message;
}

TEST(PgAdapterContract, InvalidComparisonCannotImpersonateAnObserver) {
    QueryFixture fixture;
    LemoPgExpr comparison{LEMO_PG_COMPARE, 2, 0, 0, 0, "__lemo_native_analysis_expression", nullptr};
    LemoPgOutput output{"v", &comparison};
    LemoPgField field{1, 2, 0, 0, 1, "v"};
    fixture.block.outputs = 1;
    fixture.block.schema = &field;
    fixture.block.target = &output;
    EXPECT_FALSE(fixture.analyze());
    EXPECT_STREQ(fixture.error.sqlstate, "0A000");
    LemoPgExpr one{LEMO_PG_INTEGER, 5, 0, 0, 0, "1", nullptr};
    const LemoPgExpr *args[]{&one, &one};
    comparison.children = 2;
    comparison.args = args;
    EXPECT_FALSE(fixture.analyze());
    comparison.value = "=";
    EXPECT_TRUE(fixture.analyze()) << fixture.error.message;
}

TEST(PgAdapterContract, DeferredUnaryOperandPreservesExplicitCast) {
    QueryFixture fixture;
    LemoPgExpr x{LEMO_PG_DECIMAL, 1, 0, 0, 0, "1.25", nullptr, 4, 2};
    const LemoPgExpr *operand[]{&x};
    LemoPgExpr negate{LEMO_PG_ARITHMETIC, 1, 0, 0, 1, "-", operand};
    const LemoPgExpr *args[]{&negate};
    LemoPgExpr cast{LEMO_PG_CAST, 1, 0, 0, 1, nullptr, args, 38, 0};
    LemoPgOutput target{"v", &cast};
    LemoPgField field{1, 1, 0, 0, 1, "v"};
    fixture.block.outputs = 1;
    fixture.block.schema = &field;
    fixture.block.target = &target;

    auto plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const auto request = lemo::decode_native_analysis(lemo_pg_plan_wire(plan.get()));
    const auto &root = request.projections.at(0).expression;
    ASSERT_EQ(root.kind, lemo::ExpressionKind::Cast);
    EXPECT_EQ(root.declaration, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 38, 0}));
    const auto &child = root.children.at(0);
    ASSERT_EQ(child.kind, lemo::ExpressionKind::Subtract);
    EXPECT_FALSE(child.declaration);
    ASSERT_EQ(child.children.size(), 1u);
    EXPECT_EQ(child.children.at(0).declaration, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 4, 2}));
    EXPECT_FALSE(fixture.adapt());
    field.scale = 2;
    EXPECT_FALSE(fixture.analyze());
}

TEST(PgAdapterContract, DeferredProjectionKeepsSourceIdentityAndExactNumericText) {
    QueryFixture fixture;
    const auto binding = lemo::encode_source_binding({"money", {{11, "amount", {lemo::LogicalTypeId::Decimal, 9, 2}, true}}, {}});
    const char *sources[]{binding.c_str()};
    fixture.query.sources = 1;
    fixture.query.bindings = sources;
    LemoPgField field{11, 1, 9, 2, 1, "amount"};
    LemoPgNativeInput input{1, 0, 1, "s1", &field};
    LemoPgNativeJoin join{1, 0, 0, 0, nullptr};
    LemoPgExpr column{LEMO_PG_COLUMN, 1, 1, 1, 0, nullptr, nullptr, 9, 2};
    LemoPgExpr lexeme{LEMO_PG_TEXT, 3, 0, 0, 0, "1.250", nullptr};
    const LemoPgExpr *text[]{&lexeme};
    LemoPgExpr numeric{LEMO_PG_SCALAR, 1, 0, 0, 1, "__lemo_native_analysis_numeric", text};
    const LemoPgExpr *args[]{&column, &numeric};
    LemoPgExpr sum{LEMO_PG_ARITHMETIC, 1, 0, 0, 2, "+", args};
    LemoPgOutput output{"v", &sum};
    LemoPgField result{1, 1, 0, 0, 1, "v"};
    auto &block = fixture.block;
    block.inputs = block.joins = block.join_root = block.outputs = 1;
    block.input = &input;
    block.join = &join;
    block.target = &output;
    block.schema = &result;
    auto plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const auto request = lemo::decode_native_analysis(lemo_pg_plan_wire(plan.get()));
    const auto &root = request.projections.at(0).expression;
    EXPECT_FALSE(root.declaration);
    EXPECT_EQ(root.children.at(0).column_id, 11u);
    EXPECT_FALSE(root.children.at(1).declaration);
    EXPECT_EQ(root.children[1].children.at(0).name, "1.250");
    EXPECT_EQ(lemo_pg_field_count(plan.get()), 0u);
    column.slot = 2;
    EXPECT_FALSE(fixture.analyze());
}

TEST(PgAdapterContract, RelationalAnalysisKeepsPendingCallsSeparateFromCastTargets) {
    QueryFixture fixture;
    LemoPgExpr x{LEMO_PG_DECIMAL, 1, 0, 0, 0, "1.25", nullptr, 4, 2};
    const LemoPgExpr *args[]{&x};
    LemoPgExpr minus{LEMO_PG_ARITHMETIC, 1, 0, 0, 1, "-", args};
    const LemoPgExpr *aggregate_args[]{&minus};
    LemoPgNativeAggregate maximum{"max", 1, 0, 0, 1, aggregate_args, 0, nullptr};
    LemoPgExpr aggregate{LEMO_PG_NATIVE_AGGREGATE, 1, 0, 1, 0, nullptr, nullptr};
    const LemoPgExpr *window_args[]{&aggregate};
    LemoPgNativeWindow sum{};
    sum.function = "sum";
    sum.type = sum.arguments = 1;
    sum.argument = window_args;
    sum.end = 2;
    LemoPgExpr window{LEMO_PG_WINDOW, 1, 0, 1, 0, nullptr, nullptr};
    const LemoPgExpr *operand[]{&window};
    LemoPgExpr cast{LEMO_PG_CAST, 1, 0, 0, 1, nullptr, operand, 38, 0};
    LemoPgOutput output{"v", &cast};
    LemoPgField field{1, 1, 38, 0, 1, "v"};
    auto &b = fixture.block;
    b.outputs = b.aggregation = b.aggregates = b.windows = 1;
    b.target = &output;
    b.schema = &field;
    b.aggregate = &maximum;
    b.window = &sum;
    auto plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const auto request = lemo::decode_native_analysis(lemo_pg_plan_wire(plan.get()));
    ASSERT_TRUE(request.projections.empty());
    const auto &block = request.query.native_blocks.front();
    EXPECT_EQ(block.aggregates.at(0).type, lemo::pg_numeric_family);
    EXPECT_EQ(block.windows.at(0).type, lemo::pg_numeric_family);
    const auto negative = block.aggregates[0].arguments.at(0);
    EXPECT_EQ(negative->kind, lemo::ExpressionKind::Subtract);
    EXPECT_EQ(negative->children.size(), 1u);
    const auto root = block.projections.at(0).expression;
    ASSERT_EQ(root->kind, lemo::ExpressionKind::Cast);
    EXPECT_EQ(root->type, (lemo::LogicalType{lemo::LogicalTypeId::Decimal, 38, 0}));
    EXPECT_EQ(root->children.at(0)->type, lemo::pg_numeric_family);
    // The output can lose its typmod without changing the CAST itself.
    field.precision = 0;
    plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const auto unbounded = lemo::decode_native_analysis(lemo_pg_plan_wire(plan.get()));
    const auto &projection = unbounded.query.native_blocks.front();
    EXPECT_EQ(projection.output_schema.at(0).type, lemo::pg_numeric_family);
    EXPECT_EQ(projection.projections.at(0).expression->type, root->type);
    field.precision = 30;
    EXPECT_FALSE(fixture.analyze());
    field.precision = 38;
    output.expression = &window;
    plan = fixture.analyze();
    ASSERT_TRUE(plan) << fixture.error.message;
    const auto relabeled = lemo::decode_native_analysis(lemo_pg_plan_wire(plan.get()));
    const auto &published = relabeled.query.native_blocks.front();
    EXPECT_EQ(published.output_schema.at(0).type, root->type);
    EXPECT_EQ(published.projections.at(0).expression->type, lemo::pg_numeric_family);
    auto execution = fixture.adapt();
    ASSERT_TRUE(execution) << fixture.error.message;
    const std::string wire = lemo_pg_plan_wire(execution.get());
    const auto query = lemo::decode_native_query(wire);
    const auto &executed = query.native_blocks.at(0);
    EXPECT_EQ(executed.output_schema.at(0).type, root->type);
    EXPECT_EQ(executed.projections.at(0).expression->type, lemo::pg_numeric_family);
    EXPECT_EQ(executed.aggregates.at(0).type, lemo::pg_numeric_family);
    EXPECT_EQ(executed.windows.at(0).type, lemo::pg_numeric_family);
    EXPECT_EQ(executed.aggregates.at(0).arguments.at(0)->children.size(), 1u);
    EXPECT_EQ(lemo::encode_native_query(query), wire);
    EXPECT_NE(wire.find("infer 1 none"), std::string::npos);
    minus.precision = 38;
    auto changed_child = fixture.adapt();
    ASSERT_TRUE(changed_child) << fixture.error.message;
    EXPECT_FALSE(lemo_pg_native_signature(wire.c_str(), changed_child.get(), &fixture.error));
    minus.precision = 0;
    x.value = "2.50";
    auto rebound = fixture.adapt();
    ASSERT_TRUE(rebound) << fixture.error.message;
    EXPECT_TRUE(lemo_pg_native_signature(wire.c_str(), rebound.get(), &fixture.error));
    sum.precision = window.precision = 38;
    auto concrete = fixture.adapt();
    ASSERT_TRUE(concrete) << fixture.error.message;
    EXPECT_FALSE(lemo_pg_native_signature(wire.c_str(), concrete.get(), &fixture.error));
    maximum.scale = 2;
    EXPECT_FALSE(fixture.analyze());
}

TEST(PgAdapterContract, BindingIdentityAndFieldBounds) {
    lemo::SourceBinding source{"catalog.ns.orders",
        {{9, "id", {lemo::LogicalTypeId::Integer}, false},
         {42, "amount", {lemo::LogicalTypeId::Decimal, 12, 3}, true}},
        lemo::SourceSnapshot{"table-orders", 3, "/tmp/orders-metadata", 7}};
    const auto wire = lemo::encode_source_binding(source);
    LemoPgError error{};
    Plan plan(lemo_pg_binding(wire.c_str(), &error), lemo_pg_plan_free);
    ASSERT_TRUE(plan) << error.message;
    EXPECT_STREQ(lemo_pg_source_name(plan.get()), "catalog.ns.orders");
    EXPECT_STREQ(lemo_pg_source_table_id(plan.get()), "table-orders");
    EXPECT_EQ(lemo_pg_field_count(plan.get()), 2u);
    LemoPgField field{};
    ASSERT_EQ(lemo_pg_field(plan.get(), 1, &field), 1);
    EXPECT_EQ(field.id, 42u);
    EXPECT_STREQ(field.name, "amount");
    EXPECT_EQ(field.type, unsigned(lemo::LogicalTypeId::Decimal));
    EXPECT_EQ(field.precision, 12u);
    EXPECT_EQ(field.scale, 3u);
    EXPECT_TRUE(field.nullable);
    EXPECT_EQ(lemo_pg_field(plan.get(), 2, &field), 0);
    EXPECT_EQ(lemo_pg_field(plan.get(), 0, nullptr), 0);
    EXPECT_EQ(lemo_pg_field(nullptr, 0, &field), 0);
    EXPECT_EQ(lemo_pg_field_count(nullptr), 0u);
    EXPECT_EQ(lemo_pg_source_name(nullptr), nullptr);
    EXPECT_STREQ(lemo_pg_source_table_id(nullptr), "");
    source.snapshot.reset();
    const auto unversioned_wire = lemo::encode_source_binding(source);
    Plan unversioned(lemo_pg_binding(unversioned_wire.c_str(), &error), lemo_pg_plan_free);
    ASSERT_TRUE(unversioned) << error.message;
    EXPECT_STREQ(lemo_pg_source_table_id(unversioned.get()), "");
    QueryFixture query;
    auto executable = query.adapt();
    ASSERT_TRUE(executable);
    EXPECT_EQ(lemo_pg_source_name(executable.get()), nullptr);
    EXPECT_STREQ(lemo_pg_source_table_id(executable.get()), "");
}

TEST(PgAdapterContract, AnalysisCountsTypesAndOutputBounds) {
    lemo::NativeAnalysisResult result{
        {{"amount", {0, "DECIMAL(12,3)", lemo::LogicalType{lemo::LogicalTypeId::Decimal, 12, 3}}},
         {"opaque", {0, "HUGEINT", {}}}},
        {{7, "HUGEINT", {}}, {11, "BOOLEAN", lemo::LogicalType{lemo::LogicalTypeId::Boolean}}}};
    const auto wire = lemo::encode_native_analysis_result(result);
    LemoPgError error{};
    Analysis analysis(lemo_pg_native_analysis_result(wire.c_str(), &error), lemo_pg_native_analysis_result_free);
    ASSERT_TRUE(analysis) << error.message;
    EXPECT_EQ(lemo_pg_native_analysis_field_count(analysis.get()), 2u);
    EXPECT_EQ(lemo_pg_native_analysis_expression_count(analysis.get()), 2u);
    EXPECT_EQ(lemo_pg_native_analysis_field_count(nullptr), 0u);
    EXPECT_EQ(lemo_pg_native_analysis_expression_count(nullptr), 0u);
    LemoPgField field{};
    const char *kernel = nullptr;
    int public_type = -1;
    ASSERT_EQ(lemo_pg_native_analysis_field(analysis.get(), 0, &field, &kernel, &public_type), 1);
    EXPECT_EQ(field.id, 1u);
    EXPECT_STREQ(field.name, "amount");
    EXPECT_STREQ(kernel, "DECIMAL(12,3)");
    EXPECT_EQ(public_type, 1);
    EXPECT_EQ(field.precision, 12u);
    EXPECT_EQ(field.scale, 3u);
    ASSERT_EQ(lemo_pg_native_analysis_field(analysis.get(), 1, &field, &kernel, &public_type), 1);
    EXPECT_EQ(public_type, 0);
    EXPECT_STREQ(kernel, "HUGEINT");
    EXPECT_EQ(field.precision, 0u); // Must not retain the previous public type.
    EXPECT_EQ(field.scale, 0u);
    ASSERT_EQ(lemo_pg_native_analysis_expression(analysis.get(), 1, &field, &kernel, &public_type), 1);
    EXPECT_EQ(field.id, 11u);
    EXPECT_EQ(field.type, unsigned(lemo::LogicalTypeId::Boolean));
    EXPECT_STREQ(field.name, "");
    EXPECT_EQ(public_type, 1);
    ASSERT_EQ(lemo_pg_native_analysis_expression(analysis.get(), 0, &field, &kernel, &public_type), 1);
    EXPECT_EQ(field.id, 7u);
    EXPECT_EQ(public_type, 0);
    for (bool expression : {false, true}) {
        const auto read = expression ? lemo_pg_native_analysis_expression : lemo_pg_native_analysis_field;
        EXPECT_EQ(read(nullptr, 0, &field, &kernel, &public_type), 0);
        EXPECT_EQ(read(analysis.get(), 2, &field, &kernel, &public_type), 0);
        EXPECT_EQ(read(analysis.get(), 0, nullptr, &kernel, &public_type), 0);
        EXPECT_EQ(read(analysis.get(), 0, &field, nullptr, &public_type), 0);
        EXPECT_EQ(read(analysis.get(), 0, &field, &kernel, nullptr), 0);
    }
}

TEST(PgAdapterContract, WireLimitsRejectAndRecover) {
    LemoPgError error{};
    const std::string oversized(512 * 1024 + 1, 'x');
    for (auto decode : {lemo_pg_decode_plan, lemo_pg_binding}) {
        for (const char *wire : {static_cast<const char *>(nullptr), oversized.c_str()}) {
            Plan plan(decode(wire, &error), lemo_pg_plan_free);
            EXPECT_FALSE(plan);
            EXPECT_STREQ(error.sqlstate, "0A000");
            EXPECT_STREQ(error.message, "invalid binding wire size");
        }
    }
    for (const char *wire : {static_cast<const char *>(nullptr), oversized.c_str()}) {
        Analysis value(lemo_pg_native_analysis_result(wire, &error), lemo_pg_native_analysis_result_free);
        EXPECT_FALSE(value);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, "native analysis result wire limit");
    }
    QueryFixture query;
    auto plan = query.adapt();
    ASSERT_TRUE(plan) << query.error.message;
    Plan recovered(lemo_pg_decode_plan(lemo_pg_plan_wire(plan.get()), &error), lemo_pg_plan_free);
    ASSERT_TRUE(recovered) << error.message;
    EXPECT_STREQ(lemo_pg_plan_wire(recovered.get()), lemo_pg_plan_wire(plan.get()));
    EXPECT_EQ(lemo_pg_plan_wire(nullptr), nullptr);
    lemo_pg_plan_free(nullptr);
    lemo_pg_native_analysis_result_free(nullptr);
}

TEST(PgAdapterContract, DeleteAndUpdatePreserveStableFieldIdentity) {
    LemoPgError error{};
    const lemo::SourceBinding target{"orders",
        {{42, "id", {lemo::LogicalTypeId::BigInt}, false},
         {99, "value", {lemo::LogicalTypeId::BigInt}, true}},
        lemo::SourceSnapshot{"table-orders", 3, "/tmp/orders-metadata", 7}};
    const auto source = lemo::encode_source_binding(target);
    for (int updating : {0, 1}) {
        auto query = lemo::rewrite_files_query(target);
        auto &block = query.native_blocks.front();
        lemo::BoundExpression predicate{lemo::ExpressionKind::Compare, {lemo::LogicalTypeId::Boolean}, true};
        predicate.name = "=";
        predicate.children = {block.projections[0].expression, lemo::integer_expression(-7)};
        const auto match = std::make_shared<const lemo::BoundExpression>(predicate);
        if (updating) {
            lemo::BoundExpression assignment{lemo::ExpressionKind::Case, {lemo::LogicalTypeId::BigInt}, true};
            assignment.children = {match, lemo::integer_expression(9), block.projections[1].expression};
            block.projections[1].expression = std::make_shared<const lemo::BoundExpression>(assignment);
            block.projections.push_back({"match", match});
            block.output_schema.push_back({100, "match", {lemo::LogicalTypeId::Boolean}, false});
        } else {
            lemo::BoundExpression truth{lemo::ExpressionKind::BooleanLiteral, {lemo::LogicalTypeId::Boolean}, false};
            truth.integer = 1;
            lemo::BoundExpression keep{lemo::ExpressionKind::Scalar, {lemo::LogicalTypeId::Boolean}, false};
            keep.name = "distinct_from";
            keep.children = {match, std::make_shared<const lemo::BoundExpression>(truth)};
            block.filter = std::make_shared<const lemo::BoundExpression>(keep);
        }
        const auto wire = lemo::encode_native_query(query);
        Plan plan(lemo_pg_delete_plan(wire.c_str(), source.c_str(), "id", -7,
                                     updating, &error), lemo_pg_plan_free);
        ASSERT_TRUE(plan) << error.message;
        const auto statement = lemo::decode_statement(lemo_pg_plan_wire(plan.get()));
        ASSERT_TRUE(statement.insert_target);
        ASSERT_TRUE(statement.cow_delete);
        EXPECT_EQ(statement.cow_delete->field_id, 42u);
        EXPECT_EQ(statement.cow_delete->value, -7);
        EXPECT_EQ(statement.cow_update, bool(updating));
        EXPECT_EQ(lemo_pg_field_count(plan.get()), 0u);
    }
    const auto wire = lemo::encode_native_query(lemo::rewrite_files_query(target));
    Plan rejected(lemo_pg_delete_plan(wire.c_str(), source.c_str(), "missing", 0,
                                     0, &error), lemo_pg_plan_free);
    EXPECT_FALSE(rejected);
    EXPECT_STREQ(error.sqlstate, "0A000");
    EXPECT_STREQ(error.message, "DELETE field missing");
}
TEST(PgAdapterContract, InsertPartitionModesAndDecodedResultSchema) {
    const lemo::SourceBinding target{"orders",
        {{42, "id", {lemo::LogicalTypeId::BigInt}, false}},
        lemo::SourceSnapshot{"table-orders", 3, "/tmp/orders-metadata", 7}};
    const auto source = lemo::encode_source_binding(target);
    const auto query = lemo::encode_native_query(lemo::rewrite_files_query(target));
    LemoPgError error{};
    for (const char *partitions : {static_cast<const char *>(nullptr), "-7 0 99"}) {
        Plan plan(lemo_pg_insert_plan(query.c_str(), source.c_str(), partitions, &error), lemo_pg_plan_free);
        ASSERT_TRUE(plan) << error.message;
        const auto statement = lemo::decode_statement(lemo_pg_plan_wire(plan.get()));
        ASSERT_TRUE(statement.insert_target);
        ASSERT_TRUE(statement.insert_target->snapshot);
        EXPECT_EQ(statement.insert_target->snapshot->table_id, "table-orders");
        EXPECT_EQ(statement.overwrite_partitions, partitions ? std::vector<int64_t>({-7, 0, 99}) : std::vector<int64_t>{});
        EXPECT_EQ(lemo_pg_field_count(plan.get()), 0u);
        Plan decoded(lemo_pg_decode_plan(lemo_pg_plan_wire(plan.get()), &error), lemo_pg_plan_free);
        ASSERT_TRUE(decoded) << error.message;
        EXPECT_EQ(lemo_pg_field_count(decoded.get()), 0u);
        EXPECT_STREQ(lemo_pg_plan_wire(decoded.get()), lemo_pg_plan_wire(plan.get()));
    }
    for (const char *partitions : {"", "1 invalid", "1 1"}) {
        Plan plan(lemo_pg_insert_plan(query.c_str(), source.c_str(), partitions, &error), lemo_pg_plan_free);
        EXPECT_FALSE(plan);
        EXPECT_STREQ(error.sqlstate, "0A000");
    }
}

TEST(PgAdapterContract, SignatureRejectsMissingOrAnalysisHandleAndRecovers) {
    QueryFixture fixture;
    auto executable = fixture.adapt();
    ASSERT_TRUE(executable) << fixture.error.message;
    const std::string wire = lemo_pg_plan_wire(executable.get());
    EXPECT_EQ(lemo_pg_native_signature(nullptr, executable.get(), &fixture.error), 0);
    EXPECT_STREQ(fixture.error.sqlstate, "0A000");
    EXPECT_EQ(lemo_pg_native_signature(wire.c_str(), nullptr, &fixture.error), 0);
    Plan analysis(lemo_pg_adapt_native_analysis(&fixture.query, &fixture.error), lemo_pg_plan_free);
    ASSERT_TRUE(analysis) << fixture.error.message;
    EXPECT_EQ(lemo_pg_field_count(analysis.get()), 0u);
    LemoPgField field{};
    EXPECT_EQ(lemo_pg_field(analysis.get(), 0, &field), 0);
    EXPECT_EQ(lemo_pg_native_signature(wire.c_str(), analysis.get(), &fixture.error), 0);
    EXPECT_STREQ(fixture.error.message, "missing native signature or analysis template");
    EXPECT_EQ(lemo_pg_native_signature(wire.c_str(), executable.get(), &fixture.error), 1);
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
