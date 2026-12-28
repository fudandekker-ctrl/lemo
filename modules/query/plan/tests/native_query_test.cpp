#include "gtest_runner.hpp"
#include "../../../../tests/expression_builders.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/plan/native_scalar.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/common/integer_series.hpp"
#include <functional>
#include <iostream>
#include <iomanip>
#include <sstream>
using namespace lemo;
bool current_layout_roundtrips(const NativeQuery &query) {
    const auto wire=encode_native_composition(query);
    return wire.rfind("LEMO_NATIVE_COMPOSITION\nrelations ",0)==0 &&
        encode_native_composition(decode_native_composition(wire,query.native_analysis_only))==wire;
}
namespace {
void checked(bool ok,int line){if(!ok)throw std::runtime_error("native query contract assertion at line "+std::to_string(line));}
#define check(...) checked((__VA_ARGS__),__LINE__)
void check_rejected(const std::function<void()> &action, int line) {
    try { action(); }
    catch (const std::exception &) { return; }
    throw std::runtime_error("invalid native query accepted at line " + std::to_string(line));
}
#define rejects(...) check_rejected((__VA_ARGS__), __LINE__)
}

TEST(NativeQueryScalarContract, RegistrationRejectsAmbiguousAndPrivateSpellings) {
    using scalar_detail::valid_native_additions;
    constexpr auto sample = scalar_detail::native_only_contracts[0];
    constexpr ScalarContract single[] = {sample};
    constexpr ScalarContract duplicate[] = {sample, sample};
    constexpr ScalarContract shadow[] = {scalar_detail::common_contracts[0]};
    constexpr ScalarContract marker[] = {{"__lemo_private", "abs", 1, 1, ScalarFamily::Absolute}};
    constexpr ScalarContract inverted[] = {{sample.name, sample.native_name, 2, 1, sample.family}};
    static_assert(valid_native_additions(single));
    static_assert(!valid_native_additions(duplicate));
    static_assert(!valid_native_additions(shadow));
    static_assert(!valid_native_additions(marker));
    static_assert(!valid_native_additions(inverted));
    EXPECT_THROW(native_scalar_contract("__lemo_private", 1), std::invalid_argument);
    EXPECT_THROW(scalar_contract(sample.name), std::invalid_argument);
    EXPECT_STREQ(native_scalar_contract(sample.name, sample.min_args).name, sample.name);
}

TEST(NativeQueryDialectContract, SharedAnalysisAndExecutionMarkerPreservesUnmarkedQueries) {
    auto query = test::layered_project_set_query_fixture(false, LogicalType{LogicalTypeId::Integer});
    const auto legacy = encode_native_query(query);
    EXPECT_TRUE(current_layout_roundtrips(query));
    EXPECT_EQ(decode_native_query(legacy).dialect, NativeQueryDialect::Unspecified);
    query.dialect = NativeQueryDialect::Spark401V1;
    const auto spark = encode_native_query(query);
    EXPECT_NE(legacy, spark);
    EXPECT_EQ(decode_native_query(spark).dialect, NativeQueryDialect::Spark401V1);
    EXPECT_EQ(encode_native_query(decode_native_query(spark)), spark);
    query.native_analysis_only = true;
    EXPECT_EQ(decode_native_analysis(encode_native_analysis({query})).query.dialect, NativeQueryDialect::Spark401V1);
    auto invalid = encode_native_composition(query);
    const std::string marker = "dialect spark_4_0_1_v1";
    const auto at = invalid.find(marker);
    ASSERT_NE(at, std::string::npos);
    EXPECT_THROW(decode_native_composition(std::string(invalid).insert(at, marker + "\n"),true), std::invalid_argument);
    EXPECT_THROW(decode_native_composition(invalid.replace(at, marker.size(), "dialect spark_4_0_1_v2"),true), std::invalid_argument);
    query.dialect = static_cast<NativeQueryDialect>(255);
    EXPECT_THROW(encode_native_composition(query), std::invalid_argument);
}

TEST(NativeQueryDialectContract, PublishedTextPoliciesStayVersioned) {
    // Independent compatibility anchors. The generic execution matrix derives
    // its cases from the registry, so it cannot by itself catch policy drift.
    const auto check_text = [](NativeQueryDialect version, TextLengthPolicy length, TrimPolicy trim) {
        SCOPED_TRACE(static_cast<int>(version));
        const auto &profile = query_dialect_profile(version);
        EXPECT_EQ(profile.text_length, length);
        EXPECT_EQ(profile.trim, trim);
    };
    check_text(NativeQueryDialect::Unspecified, TextLengthPolicy::Length, TrimPolicy::UnicodeSpaceSeparator);
    check_text(NativeQueryDialect::Spark401V1, TextLengthPolicy::Length, TrimPolicy::UnicodeSpaceSeparator);
    check_text(NativeQueryDialect::Spark401RtrimV1, TextLengthPolicy::Length, TrimPolicy::UnicodeSpaceSeparator);
    check_text(NativeQueryDialect::Postgres174V1, TextLengthPolicy::CharLength, TrimPolicy::AsciiSpace);
}

TEST(NativeQueryDialectContract, ResolveOverridesWithoutChangingProfileOrLosingSource) {
    NativeQuery query;
    EXPECT_EQ(query.resolve_policy().source, DivisionSource::Session);
    EXPECT_EQ(query.resolve_policy().division, DivisionPolicy::Native);
    query.dialect = NativeQueryDialect::Postgres174V1;
    EXPECT_EQ(query.resolve_policy().source, DivisionSource::Dialect);
    EXPECT_EQ(query.resolve_policy().division, DivisionPolicy::Error);
    EXPECT_EQ(query.resolve_policy().profile.text_length, TextLengthPolicy::CharLength);
    for (auto dialect : {NativeQueryDialect::Spark401V1, NativeQueryDialect::Spark401RtrimV1}) {
        query.dialect = dialect;
        query.spark_ansi.reset();
        const auto defaults = query.resolve_policy();
        EXPECT_EQ(defaults.source, DivisionSource::Dialect);
        EXPECT_EQ(defaults.division, DivisionPolicy::Error);
        const auto key = dialect == NativeQueryDialect::Spark401V1 ?
            ComparisonKeyPolicy::NativeCollation : ComparisonKeyPolicy::RtrimSpace;
        for (bool ansi : {false, true}) {
            query.spark_ansi = ansi;
            const auto policy = query.resolve_policy();
            EXPECT_EQ(policy.source, DivisionSource::SparkAnsi);
            EXPECT_EQ(policy.division, ansi ? DivisionPolicy::Error : DivisionPolicy::Null);
            EXPECT_EQ(policy.profile.id, defaults.profile.id);
            EXPECT_EQ(policy.profile.comparison.equality, key);
            EXPECT_EQ(policy.profile.single_pair, SinglePairCorrelation::Null);
        }
    }
    for (auto dialect : {NativeQueryDialect::Unspecified, NativeQueryDialect::Postgres174V1}) {
        query.dialect = dialect;
        for (bool ansi : {false, true}) {
            query.spark_ansi = ansi;
            EXPECT_THROW(query.resolve_policy(), std::invalid_argument);
        }
    }
}

TEST(NativeQueryDialectContract, SparkArithmeticHasOneVersionAndOneOwner) {
    auto query = test::layered_project_set_query_fixture(false, LogicalType{LogicalTypeId::Integer});
    query.dialect = NativeQueryDialect::Spark401V1;
    const auto original = encode_native_query(query);
    EXPECT_EQ(original.find("spark_arithmetic"), std::string::npos);
    for (bool ansi : {true, false}) {
        query.spark_ansi = ansi;
        const auto wire = encode_native_query(query);
        EXPECT_NE(wire, original);
        const auto decoded = decode_native_query(wire);
        EXPECT_EQ(decoded.spark_ansi, query.spark_ansi);
        EXPECT_EQ(decoded.resolve_policy().division, ansi ? DivisionPolicy::Error : DivisionPolicy::Null);
        EXPECT_EQ(encode_native_query(decoded), wire);
        query.native_analysis_only = true;
        EXPECT_EQ(decode_native_analysis(encode_native_analysis({query})).query.spark_ansi, query.spark_ansi);
        query.native_analysis_only = false;
    }
    const auto composition = encode_native_composition(query);
    const std::string field = "spark_arithmetic_v1 0";
    const auto pos = composition.find(field);
    ASSERT_NE(pos, std::string::npos);
    for (auto invalid : {"spark_arithmetic_v2 0", "spark_arithmetic_v1 2", "spark_arithmetic_v1 01",
            "spark_arithmetic_v1 00", "spark_arithmetic_v1 0\nspark_arithmetic_v1 1"})
        EXPECT_THROW(decode_native_composition(std::string(composition).replace(pos, field.size(), invalid), false),
            std::invalid_argument);
    for (auto other : {NativeQueryDialect::Unspecified, NativeQueryDialect::Postgres174V1}) {
        query.dialect = other;
        EXPECT_THROW(encode_native_query(query), std::invalid_argument);
    }
    const std::string spark = "spark_4_0_1_v1";
    ASSERT_NE(composition.find(spark), std::string::npos);
    EXPECT_THROW(decode_native_composition(std::string(composition).replace(composition.find(spark), spark.size(),
        "postgres_17_4_v1"), false), std::invalid_argument);
}

TEST(NativeQueryDialectContract, RtrimUsesAnIndependentVersionedSparkProfile) {
    auto query = test::layered_project_set_query_fixture(false, LogicalType{LogicalTypeId::Integer});
    query.dialect = NativeQueryDialect::Spark401V1;
    query.spark_ansi = false;
    const auto standard = encode_native_query(query);
    query.dialect = NativeQueryDialect::Spark401RtrimV1;
    const auto wire = encode_native_query(query);
    EXPECT_NE(standard, wire);
    const auto decoded = decode_native_query(wire);
    EXPECT_EQ(decoded.dialect, NativeQueryDialect::Spark401RtrimV1);
    EXPECT_EQ(decoded.resolve_policy().division, DivisionPolicy::Null);
    EXPECT_EQ(encode_native_query(decoded), wire);
    query.native_analysis_only = true;
    EXPECT_EQ(decode_native_analysis(encode_native_analysis({query})).query.dialect, decoded.dialect);
    auto composition = encode_native_composition(query);
    const std::string marker = "dialect spark_4_0_1_rtrim_v1";
    const auto at = composition.find(marker);
    ASSERT_NE(at, std::string::npos);
    composition.replace(at, marker.size(), "dialect spark_4_0_1_rtrim_v2");
    EXPECT_THROW(decode_native_composition(composition, true), std::invalid_argument);
}

TEST(NativeQueryDialectContract, PostgresMarkerRoundTripsAndRejectsUnknownVersions) {
    auto query = test::layered_project_set_query_fixture(false, LogicalType{LogicalTypeId::Integer});
    query.dialect = NativeQueryDialect::Postgres174V1;
    const auto wire = encode_native_query(query);
    EXPECT_EQ(decode_native_query(wire).dialect, NativeQueryDialect::Postgres174V1);
    query.native_analysis_only = true;
    EXPECT_EQ(decode_native_analysis(encode_native_analysis({query})).query.dialect, NativeQueryDialect::Postgres174V1);
    auto composition = encode_native_composition(query);
    const std::string marker = "dialect postgres_17_4_v1";
    const auto at = composition.find(marker);
    ASSERT_NE(at, std::string::npos);
    EXPECT_THROW(decode_native_composition(std::string(composition).insert(at, "dialect spark_4_0_1_v1\n"), true),
        std::invalid_argument);
    EXPECT_THROW(decode_native_composition(composition.replace(at, marker.size(), "dialect postgres_17_4_v2"), true),
        std::invalid_argument);
}

TEST(NativeQueryDialectContract, PostgresExecutionFamiliesStayInsideComputations) {
    NativeQuery query;
    query.dialect = NativeQueryDialect::Postgres174V1;
    query.relational = LogicalPlan{};
    query.native_root = 1;
    auto &block = query.native_blocks.emplace_back();
    const LogicalType target{LogicalTypeId::Decimal, 38, 0};
    const auto negative = std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Subtract, pg_numeric_family, true, 0, 0, {}, {}, 0, {decimal_expression("1.25")}});
    test::query_outputs(query, {{"rounded", cast_expression(negative, target)}});
    const auto payload = encode_native_composition(query);
    const auto at = payload.find("infer 1 none");
    ASSERT_NE(at, std::string::npos);
    EXPECT_EQ(encode_native_composition(decode_native_composition(payload)), payload);
    for (const auto *invalid : {"1 38 0", "1 0 0", "infer 1 0 0", "infer 1 4 5"})
        EXPECT_ANY_THROW(decode_native_composition(std::string(payload).replace(at, 12, invalid)));
    for (auto dialect : {NativeQueryDialect::Unspecified, NativeQueryDialect::Spark401V1}) {
        auto other = query;
        other.dialect = dialect;
        EXPECT_THROW(encode_native_query(other), std::invalid_argument);
    }
    block.output_schema.front().type = pg_numeric_family;
    EXPECT_THROW(encode_native_query(query), std::invalid_argument);
    block.output_schema.front().type = target;
    auto cast = *block.projections.front().expression;
    cast.type = pg_numeric_family;
    block.projections.front().expression = std::make_shared<const BoundExpression>(cast);
    EXPECT_THROW(encode_native_query(query), std::invalid_argument);
    auto fake = *negative;
    fake.children.insert(fake.children.begin(), std::make_shared<const BoundExpression>(
        BoundExpression{ExpressionKind::Integer, target, false}));
    block.projections.front().expression = std::make_shared<const BoundExpression>(fake);
    EXPECT_THROW(encode_native_query(query), std::invalid_argument);
}

static int run_contract() {
    try {
        for(bool parallel:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}){
            const auto query=test::layered_project_set_query_fixture(parallel,type);const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[0].project_set_size()==2 && decoded.native_blocks[0].series_size()==size_t(parallel?3:2) && encode_native_query(decoded)==wire);
            check(decoded.native_blocks[0].additional_project_sets[0].generator.end->integer==1);
            auto future=query;auto marker=std::make_shared<BoundExpression>(*future.native_blocks[0].additional_project_sets[0].generator.end);marker->integer=parallel?3:2;
            future.native_blocks[0].additional_project_sets[0].generator.end=marker;rejects([&]{encode_native_query(future);});
            BoundExpression wrapped_future{ExpressionKind::Add,type,false};wrapped_future.children={marker,query.native_blocks[0].project_set->generator.start};
            future.native_blocks[0].additional_project_sets[0].generator.end=std::make_shared<const BoundExpression>(wrapped_future);rejects([&]{encode_native_query(future);});
            auto orphan=query;orphan.native_blocks[0].project_set.reset();rejects([&]{encode_native_query(orphan);});
            auto order=query;order.native_blocks[0].additional_project_sets[0].phase=NativeQueryProjectSetPhase::BeforeGroup;rejects([&]{encode_native_query(order);});
            auto budget=query;budget.native_blocks[0].additional_project_sets.assign(32,*query.native_blocks[0].project_set);rejects([&]{encode_native_query(budget);});
            auto wrong=query;auto cast=std::make_shared<BoundExpression>(*wrong.native_blocks[0].additional_project_sets[0].generator.end);cast->type={LogicalTypeId::Boolean};wrong.native_blocks[0].additional_project_sets[0].generator.end=cast;rejects([&]{encode_native_query(wrong);});
            auto analysis=query;analysis.native_analysis_only=true;check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({analysis})).query));
        }
        {
            auto query=test::layered_project_set_query_fixture();auto child=query.native_blocks[0];child.parent=2;
            NativeQueryBlock owner;owner.projections={{"value",integer_expression(42)}};owner.output_schema={{1,"value",{LogicalTypeId::BigInt},false}};
            owner.has_slice=true;owner.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
            BoundExpression count{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};count.name="__lemo_native_subquery";count.integer=1;
            owner.limit_expression=std::make_shared<const BoundExpression>(count);query.native_blocks={child,owner};query.native_root=2;
            const auto wire=encode_native_query(query);
            check(encode_native_query(decode_native_query(wire))==wire); // Local SRF slots are not lexical capture depths.
        }
        for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply})
            for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}){
                const auto query=test::arithmetic_project_set_query_fixture(kind,NativeQueryProjectSetPhase::AfterWindow,type);
                const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
                check(decoded.native_blocks[0].project_set->generator.end->kind==kind && encode_native_query(decoded)==wire);
                auto fixed=query;fixed.native_blocks[0].project_set->generator.end=fixed.native_blocks[0].project_set->generator.start;
                check(!native_generator_has_row_arguments(fixed.native_blocks[0].project_set->generator));
                auto invalid=query;auto arithmetic=std::make_shared<BoundExpression>(*invalid.native_blocks[0].project_set->generator.end);arithmetic->children[1]=null_expression({LogicalTypeId::Boolean});invalid.native_blocks[0].project_set->generator.end=arithmetic;rejects([&]{encode_native_query(invalid);});
                auto malformed=query;arithmetic=std::make_shared<BoundExpression>(*malformed.native_blocks[0].project_set->generator.end);arithmetic->children.pop_back();malformed.native_blocks[0].project_set->generator.end=arithmetic;rejects([&]{encode_native_query(malformed);});
                auto outside=query;arithmetic=std::make_shared<BoundExpression>(*outside.native_blocks[0].project_set->generator.end);auto column=std::make_shared<BoundExpression>(*arithmetic->children[0]);column->relation_id=2;arithmetic->children[0]=column;outside.native_blocks[0].project_set->generator.end=arithmetic;rejects([&]{encode_native_query(outside);});
            }
        for(const auto name:{"abs","mod","length","ascii","nested","case","cast","text_cast"}){
            const auto query=test::scalar_project_set_query_fixture(name);const auto wire=encode_native_query(query);
            check(encode_native_query(decode_native_query(wire))==wire);
            auto unknown=query;BoundExpression call{ExpressionKind::Scalar,query.native_blocks[0].project_set->generator.type,true};call.name="random";
            unknown.native_blocks[0].project_set->generator.end=std::make_shared<const BoundExpression>(call);rejects([&]{encode_native_query(unknown);});
            call.name="__lemo_native_subquery";call.integer=1;unknown.native_blocks[0].project_set->generator.end=std::make_shared<const BoundExpression>(call);rejects([&]{encode_native_query(unknown);});
            auto fixed=query;auto &block=fixed.native_blocks[0];block.inputs.clear();block.joins.clear();block.join_root=0;fixed.relational->relations.clear();rejects([&]{encode_native_query(fixed);});
        }
        {
            auto query=test::layered_project_set_query_fixture();auto &later=query.native_blocks[0].additional_project_sets[0].generator;
            later.end=scalar_expression("abs",{later.end});check(encode_native_query(decode_native_query(encode_native_query(query)))==encode_native_query(query));
            auto future=std::make_shared<BoundExpression>(*later.end->children[0]);future->integer=2;later.end=scalar_expression("abs",{future});rejects([&]{encode_native_query(query);});
        }
        for (const char *name : {"__lemo_bound_subquery", "__lemo_bound_exists",
             "__lemo_bound_mark", "__lemo_bound_mark_true", "__lemo_bound_mark_output",
             "__lemo_bound_series_value", "__lemo_bound_parameter", "__lemo_regr_pair",
             "__lemo_range_bucket", "__lemo_partition_hash", "__lemo_scalar_value",
             "__lemo_slice_bounds", "__lemo_deferred_error"}) {
            rejects([&] { scalar_contract(name); });
        }
        {
            auto query=test::sample_query_fixture();const auto wire=encode_native_query(query);
            const auto decoded=decode_native_query(wire);
            check(encode_native_query(decoded)==wire && decoded.native_blocks[0].inputs[0].sample->repeatable->integer==42);
            auto analysis=query;analysis.native_analysis_only=true;
            check(decode_native_analysis(encode_native_analysis({analysis})).query.native_blocks[0].inputs[0].sample.has_value());
            auto absent=query;absent.native_blocks[0].inputs[0].sample.reset();check(!decode_native_query(encode_native_query(absent)).native_blocks[0].inputs[0].sample);
            auto missing=query;missing.native_blocks[0].inputs[0].sample->percentage.reset();rejects([&]{encode_native_query(missing);});
            auto column=query;column.native_blocks[0].inputs[0].sample->percentage=test::query_column(column,1,"v");rejects([&]{encode_native_query(column);});
            auto unseeded=test::sample_query_fixture(integer_expression(25),{});
            check(!decode_native_query(encode_native_query(unseeded)).native_blocks[0].inputs[0].sample->repeatable);
            auto method=wire;auto at=method.find("sample_method 1");check(at!=std::string::npos);method.replace(at,15,"sample_method 2");rejects([&]{decode_native_query(method);});
        }
        for(bool left:{false,true})for(bool lateral:{false,true}) {
            auto query=test::parallel_ordinal_input_query_fixture(left,lateral);const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[0].inputs[1].series_size()==3 && encode_native_query(decoded)==wire);
            auto mode=query;mode.native_blocks[0].inputs[1].generator->ordinality=false;rejects([&]{encode_native_query(mode);});
            auto extra=query;extra.native_blocks[0].inputs[1].additional_generators[0].ordinality=true;rejects([&]{encode_native_query(extra);});
            auto schema=query;schema.native_blocks[0].inputs[1].schema.back().nullable=true;rejects([&]{encode_native_query(schema);});
            auto padding=query;padding.native_blocks[0].inputs[1].schema[1].nullable=false;rejects([&]{encode_native_query(padding);});
            auto self=query;self.native_blocks[0].inputs[1].additional_generators[1].end=bind_column(2,"g",self.native_blocks[0].inputs[1].schema,"w");rejects([&]{encode_native_query(self);});
            auto analysis=query;analysis.native_analysis_only=true;check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({analysis})).query));
            if(lateral){auto forward=query;forward.native_blocks[0].joins[0].source=2;forward.native_blocks[0].joins[1].source=1;rejects([&]{encode_native_query(forward);});
                for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}){auto bad=query;bad.native_blocks[0].joins.back().kind=kind;rejects([&]{encode_native_query(bad);});}}
        }
        for(auto phase:{NativeQueryProjectSetPhase::BeforeGroup,NativeQueryProjectSetPhase::BeforeWindow,NativeQueryProjectSetPhase::AfterWindow,NativeQueryProjectSetPhase::AfterOrder}) {
            auto query=test::row_project_set_query_fixture(phase);const auto wire=encode_native_query(query);
            const auto decoded=decode_native_query(wire);check(encode_native_query(decoded)==wire && native_generator_has_row_arguments(decoded.native_blocks[0].project_set->generator));
            auto fixed=query;fixed.native_blocks[0].project_set->generator.end=integer_expression(2);check(decode_native_query(encode_native_query(fixed)).native_blocks[0].project_set->generator.end->integer==2);
            auto invalid=query;auto missing=std::make_shared<BoundExpression>(*invalid.native_blocks[0].project_set->generator.end);missing->relation_id=2;
            invalid.native_blocks[0].project_set->generator.end=missing;rejects([&]{encode_native_query(invalid);});
            auto arithmetic=query;arithmetic.native_blocks[0].project_set->generator.end=arithmetic_expression(ExpressionKind::Divide,test::query_column(query,1,"k"),integer_expression(1));rejects([&]{encode_native_query(arithmetic);});
            auto analysis=query;analysis.native_analysis_only=true;check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({analysis})).query));
            auto sampled=query;sampled.native_blocks[0].inputs[0].sample=NativeQuerySample{integer_expression(25),{}};check(decode_native_query(encode_native_query(sampled)).native_blocks[0].inputs[0].sample.has_value());
            auto from=query;from.native_blocks[0].inputs[0].source=0;from.native_blocks[0].inputs[0].kind=NativeQueryInputKind::IntegerSeries;
            from.native_blocks[0].inputs[0].generator=from.native_blocks[0].project_set->generator;
            rejects([&]{encode_native_query(from);}); // Target SRF support does not widen the separate FROM generator domain.
        }
        for(auto phase:{NativeQueryProjectSetPhase::BeforeGroup,NativeQueryProjectSetPhase::BeforeWindow,NativeQueryProjectSetPhase::AfterWindow,NativeQueryProjectSetPhase::AfterOrder}) {
            auto query=test::parallel_project_set_query_fixture(phase);const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[0].project_set->size()==3 && encode_native_query(decoded)==wire);
            auto absent=query;absent.native_blocks[0].project_set->additional_generators.clear();rejects([&]{encode_native_query(absent);});
            auto marker=query;auto bad=std::make_shared<BoundExpression>(*marker.native_blocks[0].projections[1].expression);bad->integer=4;marker.native_blocks[0].projections[1].expression=bad;rejects([&]{encode_native_query(marker);});
            auto type=query;auto wrong=std::make_shared<BoundExpression>(*type.native_blocks[0].projections[1].expression);wrong->type={LogicalTypeId::Integer};type.native_blocks[0].projections[1].expression=wrong;type.native_blocks[0].output_schema[1].type=wrong->type;rejects([&]{encode_native_query(type);});
            auto ordinal=query;ordinal.native_blocks[0].project_set->additional_generators[0].ordinality=true;rejects([&]{encode_native_query(ordinal);});
            auto analysis=query;analysis.native_analysis_only=true;check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({analysis})).query));
            auto forged=query;forged.native_blocks[0].project_set->additional_generators[0].end=bind_column(2,"bad",forged.native_blocks[0].inputs[0].schema,"k");rejects([&]{encode_native_query(forged);});
        }
        for(bool left:{false,true}) {
            auto query=test::lateral_row_project_set_query_fixture(left);check(current_layout_roundtrips(decode_native_query(encode_native_query(query))));
            query.native_blocks[1].inputs[1].lateral=false;rejects([&]{encode_native_query(query);});
        }
        for(bool left:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}) {
            auto query=test::ordinal_lateral_query_fixture(left,type);const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[0].inputs[1].lateral && decoded.native_blocks[0].inputs[1].generator->ordinality && encode_native_query(decoded)==wire);
            auto no_ordinal=query;no_ordinal.native_blocks[0].inputs[1].generator->ordinality=false;rejects([&]{encode_native_query(no_ordinal);});
            auto self=query;self.native_blocks[0].inputs[1].generator->end=bind_column(2,"g",self.native_blocks[0].inputs[1].schema,"v");rejects([&]{encode_native_query(self);});
            auto forward=query;forward.native_blocks[0].joins[0].source=2;forward.native_blocks[0].joins[1].source=1;rejects([&]{encode_native_query(forward);});
            for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}){auto bad=query;bad.native_blocks[0].joins.back().kind=kind;rejects([&]{encode_native_query(bad);});}
            auto ancestor=query;BoundExpression outer{ExpressionKind::Scalar,type,true};outer.name="__lemo_native_outer_ref";outer.integer=1;outer.children={ancestor.native_blocks[0].inputs[1].generator->end};ancestor.native_blocks[0].inputs[1].generator->end=std::make_shared<const BoundExpression>(outer);rejects([&]{encode_native_query(ancestor);});
            auto analysis=query;analysis.native_analysis_only=true;check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({analysis})).query));
            auto fixed=query;auto number=std::make_shared<BoundExpression>(*integer_expression(3));number->type=type;fixed.native_blocks[0].inputs[1].generator->end=number;fixed.native_blocks[0].inputs[1].lateral=false;
            check(current_layout_roundtrips(decode_native_query(encode_native_query(fixed)))); // Existing independent ordinal input remains legal.
        }
        for(unsigned depth:{2u,3u})for(bool parallel:{false,true}) {
            const auto query=test::ancestor_ordinal_query_fixture(parallel,false,{LogicalTypeId::BigInt},depth);
            const auto wire=encode_native_query(query);check(encode_native_query(decode_native_query(wire))==wire);
        }
        for(bool parallel:{false,true})for(bool left:{false,true})for(auto type:{LogicalType{LogicalTypeId::Integer},LogicalType{LogicalTypeId::BigInt}}) {
            const auto query=test::ancestor_ordinal_query_fixture(parallel,left,type);
            const auto wire=encode_native_query(query);check(encode_native_query(decode_native_query(wire))==wire);
            auto unauthorized=query;unauthorized.native_blocks[1].inputs[1].lateral=false;rejects([&]{encode_native_query(unauthorized);});
            auto self=query;auto &generator=*self.native_blocks[0].inputs[1].generator;
            BoundExpression outer{ExpressionKind::Scalar,generator.type,true};outer.name="__lemo_native_outer_ref";outer.integer=1;
            // Parent input 2 is the derived input itself, not its legal prefix.
            outer.children={bind_column(2,"d",self.native_blocks[1].inputs[1].schema,"v")};
            generator.end=std::make_shared<const BoundExpression>(outer);rejects([&]{encode_native_query(self);});
            for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}){auto bad=query;bad.native_blocks[1].joins.back().kind=kind;rejects([&]{encode_native_query(bad);});}
        }
        for(bool distinct:{false,true})for(bool repeated:{false,true}) {
            const auto query=test::recursive_query_fixture(distinct,repeated);const auto wire=encode_native_query(query);
            const auto decoded=decode_native_query(wire);check(decoded.native_blocks[2].recursive &&
                decoded.native_blocks[1].inputs[0].kind==NativeQueryInputKind::RecursiveReference && decoded.native_blocks[1].inputs[0].loop==3 &&
                !decoded.native_blocks[1].inputs[0].query && encode_native_query(decoded)==wire);
            auto analysis=query;analysis.native_analysis_only=true;check(decode_native_analysis(encode_native_analysis({analysis})).query.native_blocks[2].recursive);
            auto unbound=query;unbound.native_blocks[1].inputs[0].loop=128;rejects([&]{encode_native_query(unbound);});
            auto owner=query;owner.native_blocks[1].inputs[0].loop=4;rejects([&]{encode_native_query(owner);});
            auto cycle=query;cycle.native_blocks[1].inputs[0].query=3;rejects([&]{encode_native_query(cycle);});
            auto anchor=query;std::swap(anchor.native_blocks[2].left,anchor.native_blocks[2].right);rejects([&]{encode_native_query(anchor);});
            auto bad_schema=query;bad_schema.native_blocks[1].inputs[0].schema[0].nullable=false;rejects([&]{encode_native_query(bad_schema);});
            auto modifiers=query;modifiers.native_blocks[2].has_slice=true;modifiers.native_blocks[2].limit=1;rejects([&]{encode_native_query(modifiers);});
            auto escaped=query;escaped.native_blocks[3].inputs[0]=escaped.native_blocks[1].inputs[0];rejects([&]{encode_native_query(escaped);});
            auto two=query;auto &term=two.native_blocks[1];term.inputs.push_back(term.inputs[0]);term.inputs.back().alias="other";
            term.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,comparison_expression("=",integer_expression(1),integer_expression(1))}};term.join_root=3;
            rejects([&]{encode_native_query(two);});
            auto aggregate=query;aggregate.native_blocks[1].aggregation=true;aggregate.native_blocks[1].groups={bind_column(1,"work",aggregate.native_blocks[1].inputs[0].schema,"n")};rejects([&]{encode_native_query(aggregate);});
        }
        for(bool left:{false,true}) {
            auto lateral=test::lateral_query_fixture(left);
            const auto wire=encode_native_query(lateral);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[1].inputs[1].lateral &&
                !decoded.native_blocks[1].inputs[0].lateral && encode_native_query(decoded)==wire);
            auto missing=lateral;missing.native_blocks[1].inputs[1].lateral=false;rejects([&]{encode_native_query(missing);});
            auto self=lateral;auto marker=std::make_shared<BoundExpression>(*self.native_blocks[0].projections[0].expression);
            marker->children={bind_column(2,"r",self.native_blocks[1].inputs[1].schema,"copy")};
            self.native_blocks[0].projections[0].expression=marker;rejects([&]{encode_native_query(self);});
            for(auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
                auto invalid=lateral;invalid.native_blocks[1].joins.back().kind=kind;rejects([&]{encode_native_query(invalid);});
            }
            auto analysis=lateral;analysis.native_analysis_only=true;
            const auto roundtrip=decode_native_analysis(encode_native_analysis({analysis}));
            check(roundtrip.query.native_blocks[1].inputs[1].lateral);
            auto truncated=wire;const auto offset=truncated.find("input_lateral 1");check(offset!=std::string::npos);
            truncated.replace(offset,std::string("input_lateral 1").size(),"input_lateral 2");rejects([&]{decode_native_query(truncated);});
        }
        for(bool left:{false,true}) {
            const auto query=test::lateral_values_query_fixture(left);const auto wire=encode_native_query(query);
            const auto decoded=decode_native_query(wire);
            check(encode_native_query(decoded)==wire &&
                decoded.native_blocks[0].inputs[0].rows.size()==4 && !decoded.native_blocks[0].inputs[0].lateral);
            auto old=query;old.native_blocks[1].inputs[1].lateral=false;
            rejects([&]{encode_native_query(old);});
            auto self=query;auto marker=std::make_shared<BoundExpression>(*self.native_blocks[0].inputs[0].rows[0][0]);
            marker->children={bind_column(2,"r",self.native_blocks[1].inputs[1].schema,"copy")};
            self.native_blocks[0].inputs[0].rows[0][0]=marker;rejects([&]{encode_native_query(self);});
            auto local=query;local.native_blocks[0].inputs[0].rows[0][0]=local.native_blocks[0].projections[0].expression;
            rejects([&]{encode_native_query(local);});
            auto analysis=query;analysis.native_analysis_only=true;
            check(decode_native_analysis(encode_native_analysis({analysis})).query.native_blocks[0].inputs[0].rows.size()==4);
        }
        {
            auto query=test::scan_query_fixture("expression_slice",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},false}}));
            auto &block=query.native_blocks[0];block.has_slice=true;
            block.limit_expression=arithmetic_expression(ExpressionKind::Add,integer_expression(2),integer_expression(3));
            block.offset_expression=null_expression({LogicalTypeId::BigInt});
            const auto wire=encode_native_query(query);const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks[0].limit_expression->kind==ExpressionKind::Add &&
                decoded.native_blocks[0].offset_expression->kind==ExpressionKind::Null && encode_native_query(decoded)==wire);
            auto empty=query;empty.native_blocks[0].limit_expression={};empty.native_blocks[0].offset_expression={};check(!decode_native_query(encode_native_query(empty)).native_blocks[0].limit_expression);
            auto two=query;two.native_blocks[0].limit=3;rejects([&]{encode_native_query(two);});
            two=query;two.native_blocks[0].offset=1;rejects([&]{encode_native_query(two);});
            auto scope=query;scope.native_blocks[0].limit_expression=test::query_column(scope,1,"k");rejects([&]{encode_native_query(scope);});
            auto type=query;type.native_blocks[0].limit_expression=null_expression({LogicalTypeId::Integer});rejects([&]{encode_native_query(type);});
            auto missing=query;missing.native_blocks[0].has_slice=false;rejects([&]{encode_native_query(missing);});
            auto ties=query;ties.native_blocks[0].with_ties=true;ties.native_blocks[0].order={{integer_expression(1),false,false}};rejects([&]{encode_native_query(ties);});
            auto template_query=query;template_query.native_analysis_only=true;
            check(current_layout_roundtrips(decode_native_analysis(encode_native_analysis({template_query})).query));
            auto fixed_counts=query;fixed_counts.native_blocks[0].limit_expression={};fixed_counts.native_blocks[0].offset_expression={};fixed_counts.native_blocks[0].limit=5;
            const auto fixed_counts_wire=encode_native_query(fixed_counts);check(fixed_counts_wire.find("slice_expression 0")!=std::string::npos && encode_native_query(decode_native_query(fixed_counts_wire))==fixed_counts_wire);
            auto lateral=test::lateral_query_fixture(true);lateral.native_blocks.back().has_slice=true;
            lateral.native_blocks.back().limit_expression=integer_expression(2);
            check(decode_native_query(encode_native_query(lateral)).native_blocks.back().inputs[1].lateral);
            NativeQueryBlock rhs;rhs.parent=2;rhs.projections={{"n",integer_expression(3)}};rhs.output_schema={{1,"n",{LogicalTypeId::BigInt},false}};
            auto root=query.native_blocks[0];root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
            BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true};marker.name="__lemo_native_subquery";marker.integer=1;
            root.limit_expression=std::make_shared<const BoundExpression>(marker);query.native_blocks={rhs,root};query.native_root=2;
            check(encode_native_query(decode_native_query(encode_native_query(query)))==encode_native_query(query));
            BoundExpression outer{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};outer.name="__lemo_native_outer_ref";outer.integer=1;
            outer.children={bind_column(1,"s1",root.inputs[0].schema,"k")};query.native_blocks[0].projections[0].expression=std::make_shared<const BoundExpression>(outer);
            rejects([&]{encode_native_query(query);});
        }
        {
            const auto cardinality = [](int64_t start, int64_t end, int64_t step) {
                return integer_series_cardinality(std::vector<Expression>{
                    integer_expression(start), integer_expression(end), integer_expression(step)});
            };
            check(cardinality(-3, 3, 2) == std::optional<uint64_t>(4));
            check(cardinality(3, -3, -2) == std::optional<uint64_t>(4));
            check(cardinality(3, -3, 2) == std::optional<uint64_t>(0));
            check(cardinality(-3, 3, -2) == std::optional<uint64_t>(0));
            check(cardinality(1, 1, INT64_MIN) == std::optional<uint64_t>(1));
            check(cardinality(INT64_MIN, INT64_MAX, INT64_MIN) == std::optional<uint64_t>(0));
            check(!cardinality(1, 3, 0));
            check(integer_series_cardinality(std::vector<Expression>{
                null_expression(), integer_expression(3), integer_expression(0)}) == std::optional<uint64_t>(0));
            rejects([&]{ cardinality(INT64_MIN, INT64_MAX, 1); });
            rejects([&]{ integer_series_cardinality(std::vector<Expression>{}); });
            rejects([&]{ integer_series_cardinality(std::vector<Expression>{
                {}, integer_expression(3), integer_expression(1)}); });
            BoundExpression nonliteral{ExpressionKind::Cast, {LogicalTypeId::BigInt}, false};
            nonliteral.children = {integer_expression(1)};
            rejects([&]{ integer_series_cardinality(std::vector<Expression>{
                std::make_shared<const BoundExpression>(nonliteral), integer_expression(3), integer_expression(1)}); });
        }

        {
            const LogicalSchema schema{{1,"k",{LogicalTypeId::BigInt},false},{2,"v",{LogicalTypeId::BigInt},true}};
            const SourceBinding target{"written",schema,SourceSnapshot{"written-id",1,"/tmp/written-metadata",1}};
            StatementPlan insert{rewrite_files_query(target),target};
            auto overwrite=insert;overwrite.overwrite_partitions={1,2};
            auto rewrite=insert;rewrite.rewrite_files={"/tmp/a.parquet","/tmp/b.parquet"};
            auto partition_rewrite=rewrite;partition_rewrite.rewrite_partition=4;
            auto importing=insert;importing.query=import_files_query(target);
            importing.import_files={"/tmp/input-a.parquet","/tmp/input-b.parquet"};
            auto wrong_import=importing;wrong_import.query=insert.query;
            rejects([&]{validate_statement(wrong_import);});
            auto preserved_import=importing;preserved_import.import_files.resize(1);preserved_import.preserve_import_file=true;
            check(decode_statement(encode_statement(preserved_import)).preserve_import_file);
            auto wide_preserved=importing;wide_preserved.preserve_import_file=true;
            rejects([&]{validate_statement(wide_preserved);});
            auto repeated_import=importing;repeated_import.import_files.push_back(importing.import_files.front());
            check(decode_statement(encode_statement(repeated_import)).import_files == repeated_import.import_files);
            wrong_import=importing;wrong_import.import_files={"relative.parquet"};
            rejects([&]{validate_statement(wrong_import);});
            wrong_import=importing;wrong_import.overwrite_partitions={1};
            rejects([&]{validate_statement(wrong_import);});
            const auto key=test::query_column(insert.query,1,"k");
            const auto match=comparison_expression("=",key,integer_expression(7));
            BoundExpression truth{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};truth.integer=1;
            const auto yes=std::make_shared<const BoundExpression>(truth);
            auto deleted=insert;deleted.cow_delete=StatementPlan::DeleteEquality{1,7};
            deleted.query.native_blocks[0].filter=scalar_expression("distinct_from",{match,yes});
            auto updated=insert;updated.cow_delete=deleted.cow_delete;updated.cow_update=true;
            BoundExpression assignment{ExpressionKind::Case,{LogicalTypeId::BigInt},true};
            assignment.children={match,integer_expression(9),test::query_column(insert.query,1,"v")};
            auto &block=updated.query.native_blocks[0];
            block.projections[1].expression=std::make_shared<const BoundExpression>(assignment);
            block.projections.push_back({"match",match});block.output_schema.push_back({3,"match",{LogicalTypeId::Boolean},false});
            for (const auto &statement : {insert,overwrite,deleted,updated,rewrite,partition_rewrite,importing}) {
                validate_statement(statement);
                const auto wire=encode_statement(statement);
                check(encode_statement(decode_statement(wire))==wire);
                rejects([&]{decode_statement(wire+" trailing");});
            }
            const auto unchecked_insert=[](const NativeQuery &query,const SourceBinding &binding) {
                std::ostringstream out;
                out<<"LEMO_STATEMENT 2 INSERT "<<std::quoted(encode_native_query(query))<<' '<<std::quoted(encode_source_binding(binding));
                return out.str();
            };
            auto wrong_type=target;wrong_type.source_schema[1].type={LogicalTypeId::Boolean};
            rejects([&]{decode_statement(unchecked_insert(insert.query,wrong_type));});
            auto wrong_width=target;wrong_width.source_schema.pop_back();
            rejects([&]{decode_statement(unchecked_insert(insert.query,wrong_width));});
            auto unfixed=target;unfixed.snapshot.reset();
            rejects([&]{decode_statement(unchecked_insert(insert.query,unfixed));});
            auto invalid=insert;invalid.query.native_root=0;rejects([&]{validate_statement(invalid);});
            auto duplicate=encode_statement(overwrite);const auto tail=duplicate.rfind(" 2 1 2");check(tail!=std::string::npos);duplicate.replace(tail,6," 2 1 1");
            rejects([&]{decode_statement(duplicate);});
            auto wrong_command=encode_statement(deleted);wrong_command.replace(0,std::string("LEMO_STATEMENT 4 DELETE").size(),"LEMO_STATEMENT 4 UPDATE");
            rejects([&]{decode_statement(wrong_command);});
        }

        {
            const LogicalSchema fields{{1,"k",{},true}};
            const TableCatalog tables{{"left",TableDefinition({},fields)},{"right",TableDefinition({},fields)}};
            auto extended=test::join_query_fixture(tables,"left","right");
            const auto left=test::query_column(extended,1,"k"),right=test::query_column(extended,2,"k");
            test::query_outputs(extended,{{"k",left}});
            check(statement_query_schema(extended)==LogicalSchema{{1,"k",{LogicalTypeId::BigInt},true}});
            auto invalid_root=extended;invalid_root.native_root=0;rejects([&]{statement_query_schema(invalid_root);});
            rejects([&]{validate_native_query(invalid_root);});
            rejects([&]{encode_native_query(invalid_root);});
            invalid_root=extended;invalid_root.native_root=99;rejects([&]{statement_query_schema(invalid_root);});
            const auto wire=encode_native_query(extended);
            check(encode_native_query(decode_native_query(wire))==wire);
            rejects([&]{decode_native_query(wire+" trailing");});
            // The description has one current layout, including every optional field.
            const auto composition=encode_native_composition(extended);
            check(composition.rfind("LEMO_NATIVE_COMPOSITION\nrelations ",0)==0);
            check(wire.rfind("LEMO_NATIVE_QUERY \"",0)==0);
            rejects([&]{decode_native_composition("bad_magic\n"+composition);});
            rejects([&]{decode_native_composition(composition+" trailing");});
            rejects([&]{decode_native_composition(composition.substr(0,composition.size()/2));});
            rejects([&]{decode_native_query("bad_magic \"payload\"");});
            rejects([&]{encode_native_analysis({extended});});
            auto analysis_only=extended;analysis_only.native_analysis_only=true;
            check(decode_native_analysis(encode_native_analysis({analysis_only})).query.native_analysis_only);
            rejects([&]{encode_native_query(analysis_only);});
            rejects([&]{validate_statement({analysis_only,{}});});

            auto expression=arithmetic_expression(ExpressionKind::Add,left,integer_expression(1));
            auto computed=extended;test::query_outputs(computed,{{"k",expression}});
            check(encode_native_query(decode_native_query(encode_native_query(computed)))==encode_native_query(computed));
            auto wrong=extended;wrong.native_blocks[0].projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},true,0,0,{},"unregistered",0,{left}});
            rejects([&]{encode_native_query(wrong);});
            wrong=extended;wrong.native_blocks[0].output_schema[0].type={LogicalTypeId::Boolean};
            rejects([&]{encode_native_query(wrong);});
            auto terminal=extended;auto &block=terminal.native_blocks[0];
            block.order={{right,true,true}};block.has_slice=true;block.limit=7;block.offset=2;
            const auto decoded=decode_native_query(encode_native_query(terminal));
            check(decoded.native_blocks[0].order[0].descending && decoded.native_blocks[0].order[0].nulls_first &&
                decoded.native_blocks[0].limit==7 && decoded.native_blocks[0].offset==2);
            terminal.native_blocks[0].limit.reset();
            check(!decode_native_query(encode_native_query(terminal)).native_blocks[0].limit);
            auto invalid=terminal;invalid.native_blocks[0].has_slice=false;rejects([&]{encode_native_query(invalid);});
            invalid=terminal;invalid.native_blocks[0].offset=UINT64_MAX;rejects([&]{encode_native_query(invalid);});
            for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
                auto outer=test::join_query_fixture(tables,"left","right",kind);
                test::query_outputs(outer,{{"k",test::query_column(outer,kind==NativeJoinKind::Left?2:1,"k")}});
                const auto outer_wire=encode_native_query(outer);
                check(decode_native_query(outer_wire).native_blocks[0].joins.back().kind==kind &&
                    encode_native_query(decode_native_query(outer_wire))==outer_wire);
            }
            auto physical = extended;
            physical.relational->relations.front().definition.selected_file_rows = 0;
            rejects([&]{ encode_native_query(physical); });
            auto multi=extended;
            multi.relational->relations.push_back({3,"third","t",TableDefinition({},fields)});
            auto &multi_block=multi.native_blocks[0];multi_block.inputs.push_back({3,0,"t",fields});
            const auto third=bind_column(3,"t",fields,"k");
            multi_block.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
                {0,1,2,NativeJoinKind::Left,comparison_expression("=",left,right)},
                {3,0,0,NativeJoinKind::Inner,{}},{0,3,4,NativeJoinKind::Full,comparison_expression("=",right,third)}};
            multi_block.join_root=5;
            const auto multi_wire=encode_native_query(multi);
            check(encode_native_query(decode_native_query(multi_wire))==multi_wire);
            auto bad_multi=multi;bad_multi.native_blocks[0].joins[4].left=5;rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_blocks[0].joins[3].source=2;rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_blocks[0].joins[2].condition=comparison_expression("=",left,third);rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_blocks[0].joins[4].right=1;rejects([&]{encode_native_query(bad_multi);});
            auto invalid_outer=multi;auto nonnull=*left;nonnull.nullable=false;
            invalid_outer.native_blocks[0].projections[0].expression=std::make_shared<const BoundExpression>(nonnull);
            rejects([&]{encode_native_query(invalid_outer);});
            {
                NativeQuery composed;composed.relational=LogicalPlan{};
                composed.relational->relations={extended.relational->relations[0]};
                NativeQueryBlock leaf;leaf.inputs={{1,0,"s1",fields}};leaf.joins={{1,0,0,NativeJoinKind::Inner,{}}};leaf.join_root=1;
                leaf.output_schema={{1,"__pg_col_1",left->type,true}};leaf.projections={{"__pg_col_1",left}};leaf.materialized=true;
                NativeQueryBlock derived;derived.inputs={{0,1,"s1",leaf.output_schema}};derived.joins=leaf.joins;derived.join_root=1;derived.output_schema=leaf.output_schema;
                derived.projections={{"__pg_col_1",bind_column(1,"s1",leaf.output_schema,"__pg_col_1")}};derived.distinct=true;
                NativeQueryBlock set;set.kind=NativeQueryKind::UnionDistinct;set.left=1;set.right=2;set.output_schema=leaf.output_schema;
                composed.native_blocks={leaf,derived,set};composed.native_root=3;
                const auto wire=encode_native_query(composed);check(wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && encode_native_query(decode_native_query(wire))==wire);
                // Frontend literal/parameter mappings use the existing
                // CAST(VARCHAR) representation, not a new wire expression kind.
                for(const auto kind:{NativeQueryKind::IntersectDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptDistinct,NativeQueryKind::ExceptAll}) {
                    auto sets=composed;sets.native_blocks.back().kind=kind;
                    const auto set_wire=encode_native_query(sets);
                    check(set_wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && set_wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos &&
                        encode_native_query(decode_native_query(set_wire))==set_wire);
                }
                {
                    auto aggregated=composed;aggregated.native_blocks={leaf};aggregated.native_root=1;
                    auto &block=aggregated.native_blocks[0];block.materialized=false;block.aggregation=true;
                    block.output_schema={{1,"__pg_col_1",{},true}};
                    BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__lemo_native_aggregate";reference.integer=1;
                    block.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(reference)}};
                    NativeQueryAggregate call;call.function="count";call.type={};call.arguments={left};call.distinct=true;
                    call.filter=comparison_expression(">",left,integer_expression(0));block.aggregates={call};

                    const auto aggregate_wire=encode_native_query(aggregated);
                    check(aggregate_wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && aggregate_wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos &&
                        encode_native_query(decode_native_query(aggregate_wire))==aggregate_wire);
                    auto misplaced=aggregated;misplaced.native_blocks[0].filter=block.projections[0].expression;rejects([&]{encode_native_query(misplaced);});
                    auto nested=aggregated;nested.native_blocks[0].aggregates[0].arguments={block.projections[0].expression};rejects([&]{encode_native_query(nested);});
                    auto window_arg=aggregated;auto win=reference;win.name="__lemo_native_window";
                    window_arg.native_blocks[0].aggregates[0].arguments={std::make_shared<const BoundExpression>(win)};rejects([&]{encode_native_query(window_arg);});
                    auto bad_filter=aggregated;bad_filter.native_blocks[0].aggregates[0].filter=integer_expression(1);rejects([&]{encode_native_query(bad_filter);});
                    auto bad_function=aggregated;bad_function.native_blocks[0].aggregates[0].function="regr_count";rejects([&]{encode_native_query(bad_function);});
                    auto wrong_count_type = aggregated;
                    auto &invalid_count = wrong_count_type.native_blocks[0].aggregates[0];
                    invalid_count.arguments.push_back(left);
                    check(current_layout_roundtrips(wrong_count_type));
                    invalid_count.type = {LogicalTypeId::Integer};
                    try {
                        (void)encode_native_query(wrong_count_type);
                        throw std::runtime_error("native COUNT accepted a non-BIGINT return type");
                    } catch (const std::invalid_argument &error) {
                        check(std::string(error.what()) == "native query values: native aggregate count return type");
                    }
                    auto mixed=aggregated;auto other=block;other.aggregates[0].distinct=false;mixed.native_blocks.push_back(other);
                    auto difference=set;difference.kind=NativeQueryKind::ExceptAll;difference.output_schema=block.output_schema;mixed.native_blocks.push_back(difference);mixed.native_root=3;
                    check(encode_native_query(decode_native_query(encode_native_query(mixed)))==encode_native_query(mixed));
                    auto grouping=aggregated;auto &gb=grouping.native_blocks[0];gb.groups={left};gb.grouping_sets={{0},{},{0}};
                    const auto grouping_wire=encode_native_query(grouping);check(grouping_wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos && encode_native_query(decode_native_query(grouping_wire))==grouping_wire);
                    auto invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{1}};rejects([&]{encode_native_query(invalid_group);});
                    invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{0,0}};rejects([&]{encode_native_query(invalid_group);});
                    BoundExpression grouping_call{ExpressionKind::Scalar,{LogicalTypeId::Integer},false};grouping_call.name="__lemo_native_grouping";grouping_call.children={left};
                    gb.aggregates.clear();gb.grouping_sets.clear();gb.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(grouping_call)}};gb.output_schema[0].type={LogicalTypeId::Integer};
                    check(encode_native_query(decode_native_query(encode_native_query(grouping)))==encode_native_query(grouping));
                    auto misplaced_group=grouping;misplaced_group.native_blocks[0].filter=gb.projections[0].expression;rejects([&]{encode_native_query(misplaced_group);});
                    misplaced_group=grouping;misplaced_group.native_blocks[0].groups={gb.projections[0].expression};rejects([&]{encode_native_query(misplaced_group);});
                    for(const auto &name:{"count","regr_count"}){
                        auto compatible=aggregated;auto &call=compatible.native_blocks[0].aggregates[0];call.function=name;call.arguments={left,left};
                        const auto wire=encode_native_query(compatible);check(wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                        if(call.function=="count"){call.arguments.assign(100,left);check(encode_native_query(decode_native_query(encode_native_query(compatible)))==encode_native_query(compatible));call.arguments.push_back(left);rejects([&]{encode_native_query(compatible);});}
                        else {call.arguments.pop_back();rejects([&]{encode_native_query(compatible);});}
                    }
                }
                auto typed=composed;typed.native_blocks={leaf};typed.native_root=1;
                auto &typed_block=typed.native_blocks[0];typed_block.materialized=false;
                typed_block.projections.clear();typed_block.output_schema.clear();
                const std::vector<std::pair<LogicalType,std::string>> typed_values{
                    {{LogicalTypeId::Date},"2024-02-29"},
                    {{LogicalTypeId::Uuid},"00112233-4455-6677-8899-aabbccddeeff"},
                    {{LogicalTypeId::Blob},"\\x00\\xff"},
                    {{LogicalTypeId::Timestamp},"2024-02-29 23:59:59.123456"},
                    {{LogicalTypeId::Time},"24:00:00.000000"},
                    {{LogicalTypeId::TimestampTz},"2024-02-29 23:59:59.123456+00"},
                    {{LogicalTypeId::Decimal,18,5},"12.34000"},
                    {{LogicalTypeId::Float},"1.234567"},{{LogicalTypeId::Double},"1.23456789012345"}
                };
                for(size_t i=0;i<typed_values.size();++i) {
                    const auto &value=typed_values[i];const auto name="value"+std::to_string(i),null_name="null"+std::to_string(i);
                    const auto literal=std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},value.second});
                    typed_block.projections.push_back({name,cast_expression(literal,value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+1),name,value.first,false});
                    typed_block.projections.push_back({null_name,cast_expression(null_expression({LogicalTypeId::Varchar}),value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+2),null_name,value.first,true});
                }

                const auto typed_wire=encode_native_query(typed);const auto restored_typed=decode_native_query(typed_wire);
                check(typed_wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && encode_native_query(restored_typed)==typed_wire &&
                    restored_typed.native_blocks[0].output_schema==typed_block.output_schema);
                auto bad=composed;bad.native_blocks[1].inputs[0].query=2;rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[2].left=3;rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[1].inputs[0].schema[0].name="wrong";rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[1].projections[0].expression=bind_column(2,"s2",fields,"k");rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_root=1;rejects([&]{encode_native_query(bad);});
                auto windowed=composed;windowed.native_blocks={leaf};windowed.native_root=1;
                auto &block=windowed.native_blocks[0];block.materialized=false;
                NativeQueryWindow rank;rank.function="row_number";rank.type={LogicalTypeId::BigInt};rank.partitions={left};rank.order={{left,false,true}};
                block.windows.push_back(rank);BoundExpression reference{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};reference.name="__lemo_native_window";reference.integer=1;
                auto ref=std::make_shared<const BoundExpression>(reference);block.projections.push_back({"rn",ref});block.output_schema.push_back({2,"rn",{LogicalTypeId::BigInt},false});
                const auto window_wire=encode_native_query(windowed);check(window_wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && encode_native_query(decode_native_query(window_wire))==window_wire);
                {
                    for(const auto &name:{"lag","lead","first_value","last_value","nth_value","ntile","stddev_samp","var_pop","covar_pop","corr","regr_avgx","regr_avgy","bool_and","bool_or"}){
                        auto newer=windowed;auto &w=newer.native_blocks[0].windows[0];w.function=name;w.arguments={left};
                        if(w.function=="nth_value" || w.function=="covar_pop" || w.function=="corr" || w.function=="regr_avgx" || w.function=="regr_avgy")w.arguments.push_back(integer_expression(2));
                        if(w.function=="ntile")w.type={LogicalTypeId::Integer};else if(w.function=="bool_and" || w.function=="bool_or")w.type={LogicalTypeId::Boolean};
                        auto r=reference;r.type=w.type;newer.native_blocks[0].projections.back().expression=std::make_shared<const BoundExpression>(r);newer.native_blocks[0].output_schema.back().type=w.type;
                        const auto wire=encode_native_query(newer);check(wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                        w.arguments.clear();rejects([&]{encode_native_query(newer);});
                    }
                    auto filtered=windowed;auto &w=filtered.native_blocks[0].windows[0];w.function="count_star";w.filter=comparison_expression(">",left,integer_expression(0));
                    check(encode_native_query(decode_native_query(encode_native_query(filtered)))==encode_native_query(filtered));
                    w.filter=ref;rejects([&]{encode_native_query(filtered);});w.filter=integer_expression(1);rejects([&]{encode_native_query(filtered);});
                    w.filter={};check(encode_native_query(decode_native_query(encode_native_query(filtered)))==encode_native_query(filtered));
                    auto bad_rank=windowed;bad_rank.native_blocks[0].windows[0].filter=comparison_expression(">",left,integer_expression(0));rejects([&]{encode_native_query(bad_rank);});
                }
                for(const auto &name:{"count","regr_count"}){
                    auto compatible=windowed;auto &w=compatible.native_blocks[0].windows[0];w.function=name;w.arguments={left,left};w.filter=comparison_expression(">",left,integer_expression(0));
                    const auto wire=encode_native_query(compatible);check(encode_native_query(decode_native_query(wire))==wire);
                    w.arguments.assign(101,left);rejects([&]{encode_native_query(compatible);});
                }
                {
                    auto ranged=windowed;auto &w=ranged.native_blocks[0].windows[0];w.function="count_star";w.frame_unit=NativeWindowFrameUnit::Range;w.start=NativeWindowBoundary::Preceding;w.start_expression=integer_expression(2);
                    const auto wire=encode_native_query(ranged);check(wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                    auto bad=ranged;bad.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_native_query(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression=left;rejects([&]{encode_native_query(bad);});
                    auto rows = ranged;
                    rows.native_blocks[0].windows[0].frame_unit = NativeWindowFrameUnit::Rows;
                    const auto rows_wire = encode_native_query(rows);
                    check(encode_native_query(decode_native_query(rows_wire)) == rows_wire);
                    CalendarOffset literal{1,2,3,0};w.start_expression={};w.start_calendar=literal;
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    bad = ranged;
                    bad.native_blocks[0].windows[0].frame_unit = NativeWindowFrameUnit::Rows;
                    rejects([&] { encode_native_query(bad); });
                    w.start_calendar->operation=5;w.start_calendar->months=0;w.start_calendar->days=0;w.start_calendar->micros=0;w.start_calendar->arguments={literal};w.start_calendar->factor=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{LogicalTypeId::Double},false,0,0,{},"0.5",0,{}});
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    w.start_calendar->infinity=1;rejects([&]{encode_native_query(ranged);});w.start_calendar={};
                    BoundExpression lexeme{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};lexeme.name="0.125";
                    BoundExpression numeric{ExpressionKind::Scalar,{LogicalTypeId::Decimal,38,0},true};numeric.name="__lemo_native_range_numeric";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};rejects([&]{encode_native_query(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};bad.native_blocks[0].windows[0].start=NativeWindowBoundary::UnboundedPreceding;bad.native_blocks[0].filter=comparison_expression("=",w.start_expression,w.start_expression);rejects([&]{encode_native_query(bad);});
                    lexeme.name="NaN";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);rejects([&]{encode_native_query(ranged);});
                }
                {
                    NativeAnalysisRequest request;auto &q=request.query;q.native_analysis_only=true;q.relational=LogicalPlan{};q.native_root=1;
                    NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";input.schema={{1,"v",{LogicalTypeId::Decimal,38,0},true}};input.infer_numeric_columns={0};
                    BoundExpression numeric{ExpressionKind::Scalar,{LogicalTypeId::Decimal,38,0},true};numeric.name="__lemo_native_analysis_numeric";numeric.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},"1.250",0,{}})};input.rows={{std::make_shared<const BoundExpression>(numeric)}};
                    NativeQueryBlock b;b.inputs={input};b.joins={{1,0,0,NativeJoinKind::Inner,{}}};b.join_root=1;b.output_schema={{1,"v",{LogicalTypeId::Decimal,38,0},true}};
                    auto c=bind_column(1,"v",input.schema,"v");BoundExpression observer{ExpressionKind::Scalar,c->type,true};observer.name="__lemo_native_analysis_expression";observer.integer=1;observer.children={c};auto observed=std::make_shared<const BoundExpression>(observer);b.projections={{"v",observed}};b.aggregation=true;b.groups={observed};q.native_blocks={b};
                    const auto wire=encode_native_analysis(request);check(encode_native_analysis(decode_native_analysis(wire))==wire && wire.find("LEMO_NATIVE_COMPOSITION")!=std::string::npos);
                    rejects([&]{encode_native_query(q);});rejects([&]{validate_statement({q,{}});});rejects([&]{decode_native_query(wire);});rejects([&]{decode_statement(wire);});rejects([&]{decode_native_analysis(wire+" trailing");});
                    auto invalid_structure = request;
                    invalid_structure.query.native_root = 0;
                    rejects([&] { validate_native_analysis(invalid_structure); });
                    rejects([&] { encode_native_analysis(invalid_structure); });
                    auto bad=request;observer.integer=2;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;observer.integer=1;observer.children={decimal_expression("2.00")};observer.type=observer.children[0]->type;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;bad.query.native_analysis_only=false;rejects([&]{encode_native_query(bad.query);});
                    bad=request;bad.query.native_blocks[0].inputs[0].infer_numeric_columns={1};rejects([&]{encode_native_analysis(bad);});
                    NativeAnalysisResult result{{{"v",{0,"DECIMAL(4,3)",LogicalType{LogicalTypeId::Decimal,4,3}}}},{{1,"HUGEINT",{}},{2,"BIGINT",LogicalType{LogicalTypeId::BigInt}}}};
                    const auto result_wire=encode_native_analysis_result(result);check(encode_native_analysis_result(decode_native_analysis_result(result_wire))==result_wire);
                    rejects([&]{decode_native_analysis_result(result_wire+" trailing");});
                    auto invalid_result=result;invalid_result.fields[0].type.public_type=LogicalType{LogicalTypeId::BigInt};rejects([&]{encode_native_analysis_result(invalid_result);});
                    auto malformed=result_wire;auto version=malformed.find("RESULT 1");malformed.replace(version,8,"RESULT 2");rejects([&]{decode_native_analysis_result(malformed);});
                    auto resolved=request.query;resolved.native_analysis_only=false;resolved.native_blocks[0].inputs[0].infer_numeric_columns.clear();resolved.native_blocks[0].projections[0].expression=c;resolved.native_blocks[0].groups={c};
                    const auto resolved_wire=encode_native_query(resolved);check(encode_native_query(decode_native_query(resolved_wire))==resolved_wire);
                    result.expressions[1].id=1;rejects([&]{encode_native_analysis_result(result);});
                }
                auto invalid_window=windowed;
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].function="lag";rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].filter=ref;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].partitions={ref};rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start=NativeWindowBoundary::Following;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].type={LogicalTypeId::Double};rejects([&]{encode_native_query(invalid_window);});
                auto framed=windowed;auto &aggregate_window=framed.native_blocks[0].windows[0];aggregate_window.function="count";aggregate_window.arguments={left};aggregate_window.start=NativeWindowBoundary::Preceding;aggregate_window.end=NativeWindowBoundary::Following;aggregate_window.start_offset=3;aggregate_window.end_offset=2;
                const auto framed_wire=encode_native_query(framed);check(encode_native_query(decode_native_query(framed_wire))==framed_wire);
                invalid_window=framed;invalid_window.native_blocks[0].windows[0].end_offset=UINT64_MAX;rejects([&]{encode_native_query(invalid_window);});
                for(const auto unit:{NativeWindowFrameUnit::Rows,NativeWindowFrameUnit::Groups}) {
                    auto dynamic=framed;
                    auto &w=dynamic.native_blocks[0].windows[0];w.frame_unit=unit;
                    w.start_offset=w.end_offset=0;w.start_expression=left;w.end_expression=left;
                    const auto wire=encode_native_query(dynamic);
                    check(encode_native_query(decode_native_query(wire))==wire);
                    auto bad=dynamic;
                    bad=dynamic;auto outside=*left;outside.relation_id=99;
                    bad.native_blocks[0].windows[0].start_expression=std::make_shared<const BoundExpression>(outside);
                    rejects([&]{encode_native_query(bad);});
                    bad=dynamic;bad.native_blocks[0].windows[0].start_expression=ref;
                    rejects([&]{encode_native_query(bad);});
                }
                auto extended=framed;
                auto &extended_window=extended.native_blocks[0].windows[0];
                extended_window.frame_unit=NativeWindowFrameUnit::Groups;extended_window.exclusion=NativeWindowExclusion::Ties;
                const auto groups_wire=encode_native_query(extended);check(groups_wire.rfind("LEMO_NATIVE_QUERY ",0)==0 && encode_native_query(decode_native_query(groups_wire))==groups_wire);
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].order.clear();rejects([&]{encode_native_query(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Range;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].exclusion=static_cast<NativeWindowExclusion>(4);rejects([&]{encode_native_query(invalid_window);});
                extended_window.frame_unit=NativeWindowFrameUnit::Range;extended_window.start=NativeWindowBoundary::UnboundedPreceding;extended_window.end=NativeWindowBoundary::CurrentRow;extended_window.start_offset=extended_window.end_offset=0;
                for(const auto exclusion:{NativeWindowExclusion::NoOthers,NativeWindowExclusion::CurrentRow,NativeWindowExclusion::Group,NativeWindowExclusion::Ties}){
                    extended_window.exclusion=exclusion;const auto encoded=encode_native_query(extended);check(encode_native_query(decode_native_query(encoded))==encoded);
                }
                auto mixed_sets=extended;
                NativeQueryBlock intersect;intersect.kind=NativeQueryKind::IntersectAll;intersect.left=1;intersect.right=1;
                intersect.output_schema=mixed_sets.native_blocks[0].output_schema;mixed_sets.native_blocks.push_back(intersect);
                mixed_sets.native_root=2;
                const auto mixed_set_wire=encode_native_query(mixed_sets);
                const auto mixed_set_value=decode_native_query(mixed_set_wire);
                check(encode_native_query(mixed_set_value)==mixed_set_wire && mixed_set_value.native_blocks[0].windows[0].frame_unit==NativeWindowFrameUnit::Range &&
                    mixed_set_value.native_blocks[0].windows[0].exclusion==NativeWindowExclusion::Ties);
                for(const auto function:{"percent_rank","cume_dist"}){
                    auto fractional=windowed;auto &fractional_block=fractional.native_blocks[0];fractional_block.windows[0].function=function;fractional_block.windows[0].type={LogicalTypeId::Double};
                    auto fraction_reference=reference;fraction_reference.type={LogicalTypeId::Double};fractional_block.projections.back().expression=std::make_shared<const BoundExpression>(fraction_reference);fractional_block.output_schema.back().type={LogicalTypeId::Double};
                    const auto encoded=encode_native_query(fractional);check(encode_native_query(decode_native_query(encoded))==encoded);
                }


            }

        }
        std::cout<<"PASS native query codecs, current layout, invalid descriptors and analysis isolation\n";
    }catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(NativeQueryContract, NativeQueryValidationAndWireRoundTrips) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(NativeQueryContract, ExecutableEnvelopeRequiresQuotedPayloadAndCompleteInput) {
    TableDefinition source;
    source.schema={{1,"value",{LogicalTypeId::BigInt},true}};
    source.files={"/fixture/not-read.parquet"};
    const auto query=test::scan_query_fixture("fixture",source);
    const auto wire=encode_native_query(query);
    EXPECT_EQ(encode_native_query(decode_native_query(wire)),wire);
    EXPECT_EQ(encode_native_query(decode_native_query(wire+" \t\r\n")),wire);
    EXPECT_THROW(decode_native_query(""),std::invalid_argument);
    EXPECT_THROW(decode_native_query("OTHER \"payload\""),std::invalid_argument);
    EXPECT_THROW(decode_native_query("LEMO_NATIVE_QUERY unquoted"),std::runtime_error);
    EXPECT_THROW(decode_native_query("LEMO_NATIVE_QUERY \"unterminated"),std::runtime_error);
    EXPECT_THROW(decode_native_query(wire+" trailing"),std::runtime_error);
}

TEST(NativeQueryContract, ExecutableEnvelopeRejectsNulAndEnforcesExactFourMiBLimit) {
    TableDefinition source;
    source.schema={{1,"value",{LogicalTypeId::BigInt},true}};
    source.files={"/fixture/not-read.parquet"};
    const auto wire=encode_native_query(test::scan_query_fixture("fixture",source));
    auto nul=wire; nul.push_back('\0');
    EXPECT_THROW(decode_native_query(nul),std::invalid_argument);
    constexpr size_t limit=4u*1024u*1024u;
    ASSERT_LT(wire.size(),limit);
    auto exact=wire; exact.resize(limit,' ');
    EXPECT_EQ(encode_native_query(decode_native_query(exact)),wire);
    exact.push_back(' ');
    try { (void)decode_native_query(exact); FAIL() << "oversized executable envelope accepted"; }
    catch (const std::invalid_argument &error) { EXPECT_STREQ(error.what(),"native query wire limit"); }
}

TEST(SourceBindingContract, FixedDescriptorCopiesSchemaSnapshotAndQuotedIdentity) {
    TableDefinition table;
    table.schema={{7,"amount",{LogicalTypeId::Decimal,18,3},false},{19,"value",{LogicalTypeId::Varchar},true}};
    table.snapshot=SourceSnapshot{"table-id",7,"/metadata/version 7.json",0};
    const std::string name="fixed \"source\"";
    const auto binding=source_binding(name,table);
    const auto wire=encode_source_binding(binding);
    const auto decoded=decode_source_binding(wire);
    EXPECT_EQ(decoded.source_name,name); EXPECT_EQ(decoded.source_schema, (LogicalSchema{
        {7, "amount", {LogicalTypeId::Decimal, 18, 3}, false},
        {19, "value", {LogicalTypeId::Varchar}, true}}));
    ASSERT_TRUE(decoded.snapshot); EXPECT_EQ(decoded.snapshot->table_id,"table-id");
    EXPECT_EQ(decoded.snapshot->catalog_revision,7); EXPECT_EQ(decoded.snapshot->snapshot_id,0);
    EXPECT_EQ(decoded.snapshot->metadata_uri,"/metadata/version 7.json");
    EXPECT_EQ(encode_source_binding(decoded),wire);
    table.schema.clear(); table.snapshot.reset();
    EXPECT_EQ(binding.source_schema.size(),2u); ASSERT_TRUE(binding.snapshot);
    EXPECT_EQ(binding.snapshot->catalog_revision,7);
    auto unfixed=binding; unfixed.snapshot.reset();
    EXPECT_FALSE(decode_source_binding(encode_source_binding(unfixed)).snapshot);
}
TEST(SourceBindingContract, DescriptorValidationRejectsInvalidIdentityAndSnapshotBeforeEncoding) {
    const SourceBinding valid{"source",{{1,"value",{LogicalTypeId::BigInt},true}},
        SourceSnapshot{"table",1,"/metadata/v1",0}};
    for (const auto &name : std::vector<std::string>{"",std::string("a\0b",3),std::string(16385,'x')}) {
        auto invalid=valid; invalid.source_name=name;
        EXPECT_THROW(validate_source_binding(invalid),std::invalid_argument);
        EXPECT_THROW(encode_source_binding(invalid),std::invalid_argument);
    }
    for (int mode=0;mode<5;++mode) {
        auto invalid=valid;
        if (mode==0) invalid.snapshot->table_id.clear();
        if (mode==1) invalid.snapshot->metadata_uri.clear();
        if (mode==2) invalid.snapshot->catalog_revision=0;
        if (mode==3) invalid.snapshot->snapshot_id=-1;
        if (mode==4) invalid.source_schema[0].id=0;
        EXPECT_THROW(validate_source_binding(invalid),std::invalid_argument) << mode;
        EXPECT_THROW(encode_source_binding(invalid),std::invalid_argument) << mode;
    }
    const StorageType internal_list{StorageTypeId::InternalList,0,0,{},{{StorageTypeId::BigInt}}};
    const StorageType internal_struct{StorageTypeId::InternalStruct,0,0,{"field"},{{StorageTypeId::BigInt}}};
    for (const auto &type : {internal_list,internal_struct}) {
        StorageSchema internal{{1, "value", type, true}};
        EXPECT_NO_THROW(validate_storage_schema(internal));
        EXPECT_THROW(logical_scalar_schema(internal), std::invalid_argument);
    }
    // The legacy logical wire reserves 19 and 20 for Task-only types.
    for (const auto reserved : {19, 20}) {
        auto invalid = valid;
        invalid.source_schema[0].type.kind = static_cast<LogicalTypeId>(reserved);
        EXPECT_THROW(validate_source_binding(invalid), std::invalid_argument);
        EXPECT_THROW(encode_source_binding(invalid), std::invalid_argument);
    }
    auto boundary=valid; boundary.source_name.assign(16384,'x');
    EXPECT_EQ(decode_source_binding(encode_source_binding(boundary)).source_name,boundary.source_name);
}
TEST(SourceBindingContract, LegacyWireDescribesLogicalFieldsWithStableIdsAndParameters) {
    const std::string wire = "LEMO_SOURCE_BINDING 1 \"orders\" 2\n"
                             "9 \"price\" 1 18 3 0\n42 \"label\" 3 0 0 1\n0\n";
    const auto binding = decode_source_binding(wire);
    const LogicalSchema expected{{9, "price", {LogicalTypeId::Decimal, 18, 3}, false},
                                 {42, "label", {LogicalTypeId::Varchar}, true}};
    EXPECT_EQ(binding.source_schema, expected);
    EXPECT_EQ(encode_source_binding(binding), wire);
    EXPECT_EQ(statement_query_schema(rewrite_files_query(binding)), expected);
}
TEST(SourceBindingContract, WireRejectsVersionTrailingNulAndOversizedEnvelope) {
    const SourceBinding binding{"source",{{1,"value",{LogicalTypeId::BigInt},true}},{}};
    const auto wire=encode_source_binding(binding);
    EXPECT_EQ(decode_source_binding(wire+" \t\n").source_name,"source");
    auto version=wire; const auto at=version.find("LEMO_SOURCE_BINDING 1"); ASSERT_EQ(at,0u);
    version.replace(0,std::string("LEMO_SOURCE_BINDING 1").size(),"LEMO_SOURCE_BINDING 2");
    EXPECT_THROW(decode_source_binding(version),std::runtime_error);
    EXPECT_THROW(decode_source_binding(wire+" trailing"),std::runtime_error);
    auto nul=wire; nul.push_back('\0');
    EXPECT_THROW(decode_source_binding(nul),std::invalid_argument);
    EXPECT_THROW(decode_source_binding(std::string(512u*1024u+1u,' ')),std::invalid_argument);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
