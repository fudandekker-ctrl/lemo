#include "gtest_runner.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include "lemo/common/task_metrics_state.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/main/config.hpp>
#include <iomanip>
#include <sstream>

namespace {
namespace d = duckdb;
using namespace lemo;
using Expr = d::unique_ptr<d::Expression>;
Expr value(d::Value v) { return d::make_uniq<d::BoundConstantExpression>(std::move(v)); }
Expr ref(const d::LogicalType &t, d::idx_t n = 0) { return d::make_uniq<d::BoundReferenceExpression>(t, n); }
class EngineContract : public testing::Test {
protected:
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    void sql(const std::string &text) {
        auto r = connection.Query(text); r->Complete();
        ASSERT_FALSE(r->HasError()) << r->GetError();
    }
    d::Value evaluate(const Expr &e) { return evaluate_native_constant(connection, *e); }
    d::Value execute(const Expr &e) {
        d::Value result;
        connection.context->RunFunctionInTransaction([&] {
            result = d::ExpressionExecutor::EvaluateScalar(*connection.context,*e);
        });
        return result;
    }
    Expr list(std::initializer_list<int> numbers = {3, 1, 2}) {
        d::vector<d::Value> values;
        for (auto n : numbers) values.push_back(d::Value::INTEGER(n));
        return value(d::Value::LIST(d::LogicalType::INTEGER, std::move(values)));
    }
    Expr add(Expr a, Expr b) {
        d::vector<Expr> args; args.push_back(std::move(a)); args.push_back(std::move(b));
        return bind_native_scalar(connection, "main", "+", std::move(args), true);
    }
};

static_assert(std::is_same_v<ComputeType, d::LogicalType>);
static_assert(!std::is_convertible_v<LogicalType, ComputeType>);
static_assert(!std::is_convertible_v<StorageType, ComputeType>);
static_assert(!std::is_convertible_v<ComputeType, LogicalType>);
static_assert(!std::is_convertible_v<ComputeType, StorageType>);

using PublicTypeCase = std::pair<LogicalTypeId, d::LogicalType>;
const std::vector<PublicTypeCase> &public_type_cases() {
    static const std::vector<std::pair<LogicalTypeId, d::LogicalType>> cases{
        {LogicalTypeId::BigInt,d::LogicalType::BIGINT},{LogicalTypeId::Integer,d::LogicalType::INTEGER},
        {LogicalTypeId::SmallInt,d::LogicalType::SMALLINT},{LogicalTypeId::TinyInt,d::LogicalType::TINYINT},
        {LogicalTypeId::UTinyInt,d::LogicalType::UTINYINT},{LogicalTypeId::USmallInt,d::LogicalType::USMALLINT},
        {LogicalTypeId::UInteger,d::LogicalType::UINTEGER},{LogicalTypeId::UBigInt,d::LogicalType::UBIGINT},
        {LogicalTypeId::Boolean,d::LogicalType::BOOLEAN},{LogicalTypeId::Varchar,d::LogicalType::VARCHAR},
        {LogicalTypeId::Date,d::LogicalType::DATE},{LogicalTypeId::Double,d::LogicalType::DOUBLE},
        {LogicalTypeId::Float,d::LogicalType::FLOAT},{LogicalTypeId::Uuid,d::LogicalType::UUID},
        {LogicalTypeId::Blob,d::LogicalType::BLOB},{LogicalTypeId::Timestamp,d::LogicalType::TIMESTAMP},
        {LogicalTypeId::Time,d::LogicalType::TIME},{LogicalTypeId::TimestampTz,d::LogicalType::TIMESTAMP_TZ}};
    return cases;
}
class EnginePublicType : public testing::TestWithParam<PublicTypeCase> {};
TEST_P(EnginePublicType, ExactFixedMapping) {
    const auto &entry = GetParam();
    EXPECT_TRUE(decode_duckdb_type({entry.first}).EqualsIncludingCollation(entry.second));
    EXPECT_EQ(encode_duckdb_type(entry.second).kind, entry.first);
    EXPECT_TRUE(is_duckdb_storage_scalar(entry.second));
    const auto storage = encode_duckdb_storage_type(entry.second);
    EXPECT_EQ(logical_scalar_type(storage), LogicalType{entry.first});
    EXPECT_TRUE(decode_duckdb_type(storage).EqualsIncludingCollation(entry.second));
}
INSTANTIATE_TEST_SUITE_P(PublicTypes, EnginePublicType,
    testing::ValuesIn(public_type_cases()), [](const testing::TestParamInfo<PublicTypeCase> &info) {
        std::string name = info.param.second.ToString();
        for (auto &c : name) if (c < 'A' || c > 'Z') c = '_';
        return name;
    });
struct DecimalCase { uint32_t precision, scale; bool valid; };
class EngineDecimalType : public testing::TestWithParam<DecimalCase> {};
TEST_P(EngineDecimalType, ExactParametersOrExplicitRejection) {
    const auto &shape = GetParam();
    if (!shape.valid) {
        EXPECT_THROW(decode_duckdb_type({LogicalTypeId::Decimal,shape.precision,shape.scale}), std::invalid_argument);
        return;
    }
    const auto native = d::LogicalType::DECIMAL(shape.precision,shape.scale);
    const auto encoded = encode_duckdb_type(native);
    EXPECT_EQ(encoded.precision,shape.precision);
    EXPECT_EQ(encoded.scale,shape.scale);
    const StorageType storage{StorageTypeId::Decimal, shape.precision, shape.scale};
    EXPECT_EQ(encode_duckdb_storage_type(native), storage);
    EXPECT_EQ(decode_duckdb_type(storage), native);
    EXPECT_EQ(decode_duckdb_type({LogicalTypeId::Decimal,shape.precision,shape.scale}),native);
}
INSTANTIATE_TEST_SUITE_P(DecimalParameters, EngineDecimalType,
    testing::Values(DecimalCase{1,0,true},DecimalCase{18,9,true},DecimalCase{38,38,true},
        DecimalCase{39,0,false},DecimalCase{3,4,false}),
    [](const testing::TestParamInfo<DecimalCase> &info) {
        return "Precision"+std::to_string(info.param.precision)+"Scale"+std::to_string(info.param.scale);
    });
TEST(EngineTypes, PublicEncodingRejectsLossyAndNestedTypes) {
    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::SQLNULL,d::LogicalType::HUGEINT,
            d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::VARCHAR_COLLATION("nocase")})
        EXPECT_THROW(encode_duckdb_type(type), UnsupportedTypeEncoding);
    EXPECT_TRUE(same_duckdb_types({d::LogicalType::INTEGER},{d::LogicalType::INTEGER}));
    EXPECT_FALSE(same_duckdb_types({d::LogicalType::INTEGER},{}));
    EXPECT_FALSE(same_duckdb_types({d::LogicalType::INTEGER},{d::LogicalType::BIGINT}));
    EXPECT_FALSE(same_duckdb_types({d::LogicalType::VARCHAR},{d::LogicalType::VARCHAR_COLLATION("nocase")}));
}
TEST(EngineTypes, NativeStorageRequiresACompleteExactCarrier) {
    const auto decimal = d::LogicalType::DECIMAL(38, 18);
    EXPECT_TRUE(is_duckdb_storage_scalar(decimal));
    EXPECT_EQ(encode_duckdb_storage_type(decimal), (StorageType{StorageTypeId::Decimal, 38, 18}));
    for (const auto &type : std::vector<d::LogicalType>{
            decimal.WithAlias("money"), d::LogicalType::VARCHAR_COLLATION("nocase"),
            d::LogicalType::HUGEINT, d::LogicalType::DECIMAL(0, 0), d::LogicalType::UNKNOWN}) {
        EXPECT_FALSE(is_duckdb_storage_scalar(type));
        EXPECT_THROW(encode_duckdb_storage_type(type), UnsupportedTypeEncoding);
        EXPECT_THROW(encode_duckdb_type(type), UnsupportedTypeEncoding);
    }
    const auto nested = d::LogicalType::LIST(decimal);
    EXPECT_FALSE(is_duckdb_storage_scalar(nested));
    const auto encoded = encode_duckdb_storage_type(nested);
    const auto fields = decode_duckdb_schema(StorageSchema{{9, "amounts", encoded, false}});
    ASSERT_EQ(fields.size(), 1U);
    EXPECT_TRUE(fields.front().type.EqualsIncludingCollation(nested));
    EXPECT_FALSE(fields.front().nullable);
    EXPECT_THROW(encode_duckdb_schema(fields), UnsupportedTypeEncoding);
    auto invalid = encoded;
    invalid.children.front().precision = 294; // Would narrow to 38 in DuckDB's uint8_t constructor.
    EXPECT_THROW(decode_duckdb_type(invalid), std::invalid_argument);
    EXPECT_THROW(decode_duckdb_schema(StorageSchema{{9, "amounts", invalid, false}}), std::invalid_argument);
}

TEST(EngineTypes, StorageNestedShapeAndSchemaMetadataStayExact) {
    const auto native = d::LogicalType::STRUCT({{"xs",d::LogicalType::LIST(d::LogicalType::DECIMAL(9,2))}});
    const auto encoded = encode_duckdb_storage_type(native);
    ASSERT_EQ(encoded.kind, StorageTypeId::InternalStruct);
    ASSERT_EQ(encoded.child_names, std::vector<std::string>{"xs"});
    ASSERT_EQ(encoded.children.size(), 1u);
    EXPECT_EQ(encoded.children[0].kind, StorageTypeId::InternalList);
    EXPECT_TRUE(decode_duckdb_type(encoded).EqualsIncludingCollation(native));
    LogicalSchema source{{7,"key",{LogicalTypeId::BigInt},false},{19,"label",{LogicalTypeId::Varchar},true}};
    const auto restored = encode_duckdb_schema(decode_duckdb_schema(source));
    ASSERT_EQ(restored.size(),2u);
    EXPECT_EQ(restored[0].id,7u);
    EXPECT_EQ(restored[0].name,"key");
    EXPECT_FALSE(restored[0].nullable);
    EXPECT_EQ(restored[1].id,19u);
    EXPECT_EQ(restored[1].name,"label");
    EXPECT_TRUE(restored[1].nullable);
    source[1].id = 7;
    EXPECT_THROW(decode_duckdb_schema(source),std::invalid_argument);
    EXPECT_THROW(encode_duckdb_storage_type(d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER)),UnsupportedTypeEncoding);
    d::LogicalType deep = d::LogicalType::INTEGER;
    for (int n=0;n<34;++n) deep=d::LogicalType::LIST(deep);
    EXPECT_THROW(encode_duckdb_storage_type(deep),UnsupportedTypeEncoding);
}
TEST_F(EngineContract, PostgresAndUnmarkedPlansRemainDistinctWithTheSameBackendMode) {
    d::Connection plain(database), worker(database);
    const auto legacy = capture_native_binding_environment(plain);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    freeze_native_binding_environment(connection);
    ASSERT_EQ(native_expression_dialect(plain), native_expression_dialect(connection));
    EXPECT_EQ(binding_dialect(plain), SqlDialect::Default);
    EXPECT_EQ(binding_dialect(connection), SqlDialect::Postgres);
    const auto pg = capture_native_binding_environment(connection);
    EXPECT_EQ(legacy.find("LEMO_BINDING_ENVIRONMENT 2 "), 0U);
    EXPECT_EQ(pg.find("LEMO_BINDING_ENVIRONMENT 3 \"postgres_17_4_v1\" "), 0U);
    const auto snapshot = snapshot_native_expression(connection, *value(d::Value::INTEGER(7)));
    EXPECT_EQ(snapshot.sql_dialect, SqlDialect::Postgres);
    EXPECT_THROW(restore_native_expression(plain, snapshot), std::invalid_argument);
    EXPECT_THROW(validate_native_binding_environment(plain, pg), std::invalid_argument);
    adopt_native_binding_environment(worker, pg);
    ASSERT_EQ(binding_dialect(worker), SqlDialect::Postgres);
    EXPECT_EQ(capture_native_binding_environment(worker), pg);
    EXPECT_EQ(evaluate_native_constant(worker, *restore_native_expression(worker, snapshot)), d::Value::INTEGER(7));
    EXPECT_THROW(adopt_native_binding_environment(worker, legacy), std::invalid_argument);
    EXPECT_THROW(configure_binding_dialect(worker, SqlDialect::Spark), std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(worker), pg);
    freeze_native_binding_environment(plain);
    EXPECT_THROW(adopt_native_binding_environment(plain, pg), std::invalid_argument);
}

TEST_F(EngineContract, InvalidDialectEnvelopeCannotChangeTheTargetSession) {
    d::Connection worker(database);
    configure_binding_dialect(connection, SqlDialect::Postgres);
    const auto original = capture_native_binding_environment(worker);
    const auto pg = capture_native_binding_environment(connection);
    auto bad = pg;
    const std::string marker = "postgres_17_4_v1";
    const auto pos = bad.find(marker);
    ASSERT_NE(pos, std::string::npos);
    bad.erase(pos, marker.size());
    EXPECT_THROW(adopt_native_binding_environment(worker, bad), std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(worker), original);
    bad = pg;
    bad.replace(pos, marker.size(), "postgres_17_4_v2");
    EXPECT_THROW(adopt_native_binding_environment(worker, bad), std::invalid_argument);
    bad = pg;
    const auto mode = bad.find("\"NONE\"");
    ASSERT_NE(mode, std::string::npos);
    bad.replace(mode, 6, "\"SPARK\"");
    EXPECT_THROW(adopt_native_binding_environment(worker, bad), std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(worker), original);
    EXPECT_EQ(binding_dialect(worker), SqlDialect::Default);
    sql("SET SESSION dialect_compatibility_mode='SPARK'");
    EXPECT_THROW(freeze_native_binding_environment(connection), std::invalid_argument);
}

TEST_F(EngineContract, BoundPolicyUsesSessionFactsAndFencesFrozenArithmeticDrift) {
    sql("SET SESSION dialect_compatibility_mode='SPARK'");
    sql("SET SESSION ieee_floating_point_ops=false");
    sql("SET SESSION error_on_division_by_zero=false");
    const auto inherited = binding_policy(connection);
    EXPECT_EQ(inherited.profile.id, SqlDialect::Default);
    EXPECT_FALSE(inherited.ieee);
    EXPECT_FALSE(inherited.error_on_zero);
    EXPECT_FALSE(inherited.spark_legacy_division());

    d::Connection origin(database), worker(database);
    configure_binding_dialect(origin, SqlDialect::SparkRtrim, DivisionPolicy::Null);
    ASSERT_FALSE(origin.Query("SET SESSION ieee_floating_point_ops=true")->HasError());
    freeze_native_binding_environment(origin);
    const auto environment = capture_native_binding_environment(origin);
    adopt_native_binding_environment(worker, environment);
    const auto restored = binding_policy(*worker.context);
    EXPECT_EQ(restored.profile.id, SqlDialect::SparkRtrim);
    EXPECT_EQ(restored.profile.comparison.hash, ComparisonKeyPolicy::RtrimSpace);
    EXPECT_TRUE(restored.ieee);
    EXPECT_FALSE(restored.error_on_zero);
    EXPECT_TRUE(restored.spark_legacy_division());
    ASSERT_FALSE(worker.Query("SET SESSION ieee_floating_point_ops=false")->HasError());
    EXPECT_THROW(binding_policy(worker), std::invalid_argument);
    ASSERT_FALSE(worker.Query("SET SESSION ieee_floating_point_ops=true")->HasError());
    ASSERT_FALSE(worker.Query("SET SESSION error_on_division_by_zero=true")->HasError());
    EXPECT_THROW(binding_policy(worker), std::invalid_argument);
    EXPECT_THROW(native_dialect_transforms_key(*worker.context, d::LogicalType::VARCHAR,
        ComparisonKeyUse::Equality), std::invalid_argument);
    EXPECT_TRUE(binding_policy(origin).spark_legacy_division());
    EXPECT_EQ(capture_native_binding_environment(origin), environment);
}

TEST_F(EngineContract, ComparisonPoliciesRequireCompatibleDomains) {
    using Key = ComparisonKeyPolicy;
    using Nulls = NullOrderPolicy;
    constexpr auto native = Key::NativeCollation;
    constexpr auto trimmed = Key::RtrimSpace;
    static_assert(!ComparisonPolicy{trimmed, native, trimmed, Nulls::Low}.valid());
    static_assert(!ComparisonPolicy{trimmed, trimmed, native, Nulls::Low}.valid());
    static_assert(!ComparisonPolicy::shared(static_cast<Key>(255), Nulls::Low).valid());
    static_assert(!ComparisonPolicy::shared(native, static_cast<Nulls>(255)).valid());
    const auto &pg = dialect_profile(SqlDialect::Postgres).comparison;
    EXPECT_THROW(pg.default_nulls_first(false), std::invalid_argument);
    EXPECT_THROW(pg.key(static_cast<ComparisonKeyUse>(255)), std::invalid_argument);
    constexpr auto high = ComparisonPolicy::shared(native, Nulls::High);
    static_assert(!high.default_nulls_first(false) && high.default_nulls_first(true));
}

TEST_F(EngineContract, RecoveredComparisonKeysAgreeForEqualityOrderingAndHash) {
    for (auto dialect : {SqlDialect::Default, SqlDialect::Spark, SqlDialect::Postgres, SqlDialect::SparkRtrim}) {
        SCOPED_TRACE(static_cast<int>(dialect));
        d::Connection origin(database), worker(database);
        if (dialect != SqlDialect::Default) configure_binding_dialect(origin, dialect);
        freeze_native_binding_environment(origin);
        adopt_native_binding_environment(worker, capture_native_binding_environment(origin));
        const bool trim = dialect == SqlDialect::SparkRtrim;
        for (auto use : {ComparisonKeyUse::Equality, ComparisonKeyUse::Ordering, ComparisonKeyUse::Hash}) {
            EXPECT_EQ(native_dialect_transforms_key(*worker.context, d::LogicalType::VARCHAR, use), trim);
            EXPECT_FALSE(native_dialect_transforms_key(*worker.context, d::LogicalType::VARCHAR_COLLATION("binary"), use));
            EXPECT_FALSE(native_dialect_transforms_key(*worker.context, d::LogicalType::BLOB, use));
        }
        const auto compare = [&](d::ExpressionType operation, d::Value a, d::Value b) {
            auto bound = bind_native_comparison(worker, value(std::move(a)), value(std::move(b)), operation);
            return evaluate_native_constant(worker, *bound);
        };
        EXPECT_EQ(compare(d::ExpressionType::COMPARE_EQUAL, d::Value("a"), d::Value("a ")), d::Value::BOOLEAN(trim));
        EXPECT_EQ(compare(d::ExpressionType::COMPARE_LESSTHAN, d::Value("a"), d::Value("a ")), d::Value::BOOLEAN(!trim));
        const d::Value nil(d::LogicalType::VARCHAR);
        EXPECT_TRUE(compare(d::ExpressionType::COMPARE_EQUAL, nil, nil).IsNull());
        EXPECT_EQ(compare(d::ExpressionType::COMPARE_NOT_DISTINCT_FROM, nil, nil), d::Value::BOOLEAN(true));
        const auto order = prepare_native_order_key(worker, value(d::Value("a ")));
        const auto group = prepare_native_grouping_key(worker, value(d::Value("a ")));
        EXPECT_EQ(evaluate_native_constant(worker, *order), d::Value(trim ? "a" : "a "));
        EXPECT_EQ(evaluate_native_constant(worker, *group.key), d::Value(trim ? "a" : "a "));
        EXPECT_EQ(native_direct_hash_key(worker, d::LogicalType::VARCHAR), !trim);
    }
}

TEST_F(EngineContract, RecoveredComparisonKeysUseTheProfileAndFrozenCollation) {
    for (auto dialect : {SqlDialect::Default, SqlDialect::Spark, SqlDialect::Postgres}) {
        SCOPED_TRACE(static_cast<int>(dialect));
        d::Connection origin(database), worker(database);
        if (dialect != SqlDialect::Default) configure_binding_dialect(origin, dialect);
        ASSERT_FALSE(origin.Query("SET SESSION default_collation='nocase'")->HasError());
        freeze_native_binding_environment(origin);
        adopt_native_binding_environment(worker, capture_native_binding_environment(origin));
        ASSERT_EQ(binding_dialect(*worker.context), dialect);
        EXPECT_FALSE(native_direct_hash_key(worker, d::LogicalType::VARCHAR));
        EXPECT_TRUE(native_direct_hash_key(worker, d::LogicalType::VARCHAR_COLLATION("binary")));
        const auto equals = [&](const char *other) {
            auto expression = bind_native_comparison(worker, value(d::Value("a")), value(d::Value(other)),
                d::ExpressionType::COMPARE_EQUAL);
            return evaluate_native_constant(worker, *expression).GetValue<bool>();
        };
        EXPECT_TRUE(equals("A"));
        EXPECT_FALSE(equals("a "));
        EXPECT_FALSE(equals(" a"));
    }
}

TEST_F(EngineContract, RtrimKeySkipsOnlyTrailingAsciiSpaceAcrossRecovery) {
    configure_binding_dialect(connection, SqlDialect::SparkRtrim);
    freeze_native_binding_environment(connection);
    const auto environment = capture_native_binding_environment(connection);
    d::Connection original(database), worker(database);
    configure_binding_dialect(original, SqlDialect::Spark);
    EXPECT_THROW(adopt_native_binding_environment(original, environment), std::invalid_argument);
    adopt_native_binding_environment(worker, environment);
    EXPECT_EQ(binding_dialect(worker), SqlDialect::SparkRtrim);
    EXPECT_FALSE(native_direct_hash_key(worker, d::LogicalType::VARCHAR));
    EXPECT_TRUE(native_direct_hash_key(worker, d::LogicalType::VARCHAR_COLLATION("binary")));
    auto equals = [&](const char *left, const char *right) {
        auto expr = bind_native_comparison(worker, value(d::Value(left)), value(d::Value(right)),
            d::ExpressionType::COMPARE_EQUAL);
        return evaluate_native_constant(worker, *expr).GetValue<bool>();
    };
    EXPECT_TRUE(equals("a", "a   "));
    EXPECT_TRUE(equals("", "   "));
    EXPECT_TRUE(equals("中", "中 "));
    EXPECT_FALSE(equals("a", " a"));
    EXPECT_FALSE(equals("a", "A "));
    EXPECT_FALSE(equals("a", "a\t "));
    EXPECT_FALSE(equals("a", "a\xC2\xA0"));
    d::vector<Expr> inputs;
    inputs.push_back(value(d::Value("a ")));
    inputs.push_back(value(d::Value("a")));
    inputs.push_back(value(d::Value(d::LogicalType::VARCHAR)));
    EXPECT_TRUE(evaluate_native_constant(worker, *bind_native_in(worker, std::move(inputs))).GetValue<bool>());
}

TEST_F(EngineContract, BackendSettingAloneDoesNotAssignAFrontendProfile) {
    sql("SET SESSION dialect_compatibility_mode='SPARK'");
    const auto unmarked = capture_native_binding_environment(connection);
    EXPECT_EQ(binding_dialect(connection), SqlDialect::Default);
    d::Connection spark(database), pg(database);
    configure_binding_dialect(spark, SqlDialect::Spark);
    ASSERT_EQ(native_expression_dialect(spark), native_expression_dialect(connection));
    EXPECT_NE(capture_native_binding_environment(spark), unmarked);
    EXPECT_THROW(adopt_native_binding_environment(spark, unmarked), std::invalid_argument);
    sql("SET GLOBAL dialect_compatibility_mode='SPARK'");
    configure_binding_dialect(pg, SqlDialect::Postgres);
    EXPECT_NE(native_expression_dialect(pg), native_expression_dialect(spark));
    EXPECT_EQ(binding_dialect(pg), SqlDialect::Postgres);
    sql("RESET GLOBAL dialect_compatibility_mode");
}

TEST_F(EngineContract, BindingEnvironmentAdoptionIsLocalAndIdempotent) {
    sql("SET default_order='DESC'"); sql("SET integer_division=true");
    const auto env = capture_native_binding_environment(connection);
    d::Connection target(database), sibling(database);
    const auto original = capture_native_binding_environment(sibling);
    adopt_native_binding_environment(target,env);
    adopt_native_binding_environment(target,env);
    EXPECT_EQ(capture_native_binding_environment(target),env);
    EXPECT_EQ(capture_native_binding_environment(sibling),original);
    EXPECT_THROW(adopt_native_binding_environment(target,original),std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(target),env);
    EXPECT_THROW(validate_native_binding_environment(sibling,env),std::invalid_argument);
}
TEST_F(EngineContract, ReplayedEnvironmentChecksCanonicalBytesAndLiveSettings) {
    const auto bytes = capture_native_binding_environment(connection);
    d::Connection target(database);
    adopt_native_binding_environment(target, bytes);
    EXPECT_NO_THROW(validate_native_binding_environment(target, bytes));
    d::Connection other(database);
    ASSERT_FALSE(other.Query("SET SESSION integer_division=true")->HasError());
    const auto different = capture_native_binding_environment(other);
    ASSERT_NE(different, bytes);
    EXPECT_THROW(validate_native_binding_environment(target, different), std::invalid_argument);
    auto noncanonical = bytes;
    noncanonical.insert(noncanonical.find(' '), " ");
    for (const auto &invalid : {noncanonical, bytes + '\0'}) {
        try {
            adopt_native_binding_environment(target, invalid);
            FAIL() << "accepted a noncanonical environment on replay";
        } catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string_view(error.what()).find("noncanonical or trailing metadata"),
                      std::string_view::npos);
        }
    }
    EXPECT_NO_THROW(adopt_native_binding_environment(target, bytes));
    auto changed = target.Query("SET SESSION integer_division=true");
    ASSERT_FALSE(changed->HasError());
    EXPECT_THROW(adopt_native_binding_environment(target, bytes), std::invalid_argument);
    EXPECT_THROW(validate_native_binding_environment(target, bytes), std::invalid_argument);
    // Matching the mutated live connection cannot override its frozen settings.
    EXPECT_THROW(validate_native_binding_environment(target, different), std::invalid_argument);
    // A bad descriptor must still fail decoding before checking live settings.
    for (const auto &invalid : {noncanonical, bytes + '\0'}) {
        try {
            validate_native_binding_environment(target, invalid);
            FAIL() << "accepted a malformed binding environment during validation";
        } catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string_view(error.what()).find("noncanonical or trailing metadata"),
                      std::string_view::npos);
        }
    }
    ASSERT_FALSE(target.Query("SET SESSION integer_division=false")->HasError());
    EXPECT_NO_THROW(validate_native_binding_environment(target, bytes));
    EXPECT_EQ(capture_native_binding_environment(connection), bytes);
}
TEST_F(EngineContract, BindingEnvironmentMatchesQuotedV2ForEscapedValues) {
    const std::string text = std::string("quote\" space\\ newline\n") + '\0' + "tail";
    auto &config = d::DBConfig::GetConfig(*connection.context);
    config.AddExtensionOption("integer_division", "Override for wire check", d::LogicalType::VARCHAR, d::Value(text));
    std::ostringstream expected;
    expected << "LEMO_BINDING_ENVIRONMENT 2 " << std::quoted(d::DuckDB::LibraryVersion())
             << ' ' << std::quoted(native_engine_build_id);
    for (const auto *name : {"dialect_compatibility_mode", "default_collation", "default_order",
                             "default_null_order", "integer_division", "ieee_floating_point_ops",
                             "old_implicit_casting", "error_on_division_by_zero",
                             "scalar_subquery_error_on_multiple_rows", "TimeZone", "Calendar"}) {
        d::Value value;
        const bool present = connection.context->TryGetCurrentSetting(d::Identifier(name), value);
        auto setting = present ? value.ToString() : std::string{};
        if (std::string_view(name) == "integer_division") ASSERT_EQ(setting, text);
        if (std::string_view(name) == "default_order" && setting == "ASCENDING") setting = "ASC";
        expected << ' ' << std::quoted(name) << ' ' << present << ' ' << std::quoted(setting);
    }
    EXPECT_EQ(capture_native_binding_environment(connection), expected.str());
    EXPECT_NO_THROW(validate_native_binding_environment(connection, expected.str()));
}
TEST_F(EngineContract, ExecutionSettingsSurviveIndependentRestoreAndRejectDrift) {
    const auto defaults = capture_native_binding_environment(connection);
    sql("SET SESSION error_on_division_by_zero=false");
    const auto nullable = capture_native_binding_environment(connection);
    ASSERT_NE(nullable, defaults);
    sql("SET SESSION scalar_subquery_error_on_multiple_rows=false");
    const auto relaxed = capture_native_binding_environment(connection);
    ASSERT_NE(relaxed, nullable);
    d::DuckDB other(nullptr);
    d::Connection target(other);
    auto obsolete = defaults;
    obsolete.replace(0, std::string("LEMO_BINDING_ENVIRONMENT 2").size(), "LEMO_BINDING_ENVIRONMENT 1");
    EXPECT_THROW(adopt_native_binding_environment(target, obsolete), std::invalid_argument);
    adopt_native_binding_environment(target, relaxed);
    auto result = target.Query("SELECT 7 % 0, current_setting('scalar_subquery_error_on_multiple_rows')");
    ASSERT_FALSE(result->HasError()) << result->GetError();
    auto chunk = result->Fetch();
    ASSERT_TRUE(chunk);
    EXPECT_TRUE(chunk->GetValue(0, 0).IsNull());
    EXPECT_FALSE(chunk->GetValue(1, 0).GetValue<bool>());
    EXPECT_THROW(adopt_native_binding_environment(target, nullable), std::invalid_argument);
    ASSERT_FALSE(target.Query("SET SESSION error_on_division_by_zero=true")->HasError());
    EXPECT_THROW(check_native_binding_environment(target), std::invalid_argument);
    ASSERT_FALSE(target.Query("SET SESSION error_on_division_by_zero=false")->HasError());
    EXPECT_NO_THROW(check_native_binding_environment(target));
    ASSERT_FALSE(target.Query("SET SESSION scalar_subquery_error_on_multiple_rows=true")->HasError());
    EXPECT_THROW(check_native_binding_environment(target), std::invalid_argument);
}
TEST_F(EngineContract, BindingEnvironmentPreservesDuckDBSettingTextAcrossSessionChanges) {
    sql("SET SESSION default_order='DESCENDING'");
    sql("SET SESSION default_null_order='postgres'");
    sql("SET SESSION default_collation='nocase'");
    for (bool enabled : {true, false}) {
        sql(enabled ? "SET SESSION integer_division=true" : "SET SESSION integer_division=false");
        sql(enabled ? "SET SESSION ieee_floating_point_ops=false" : "SET SESSION ieee_floating_point_ops=true");
        const auto environment = capture_native_binding_environment(connection);
        // Use the engine's generic conversion as an independent wire-text oracle.
        for (const auto *name : {"default_order", "default_null_order", "default_collation",
                                 "integer_division", "ieee_floating_point_ops", "old_implicit_casting"}) {
            d::Value actual;
            const bool found = connection.context->TryGetCurrentSetting(d::Identifier(name), actual);
            ASSERT_TRUE(found) << name;
            std::ostringstream expected;
            expected << ' ' << std::quoted(name) << " 1 " << std::quoted(actual.ToString());
            EXPECT_NE(environment.find(expected.str()), std::string::npos) << name;
        }
        d::Connection target(database);
        adopt_native_binding_environment(target, environment);
        EXPECT_EQ(capture_native_binding_environment(target), environment);
    }
}
TEST_F(EngineContract, InstallingBooleanSettingsHonorsRegisteredTextCasts) {
    const auto env = capture_native_binding_environment(connection);
    d::Connection target(database);
    auto reject = [](d::Vector &, d::Vector &, d::idx_t, d::CastParameters &) -> bool {
        throw std::runtime_error("registered setting cast invoked");
    };
    d::CastFunctionSet::Get(*target.context).RegisterCastFunction(d::LogicalType::VARCHAR,
        d::LogicalType::BOOLEAN, d::BoundCastInfo(reject));
    try {
        adopt_native_binding_environment(target, env);
        FAIL() << "setting installation bypassed the registered cast";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string_view(error.what()).find("registered setting cast invoked"), std::string_view::npos);
    }
    EXPECT_THROW(check_native_binding_environment(target), std::invalid_argument);
    EXPECT_THROW(binding_policy(target), std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(connection), env);
}
TEST_F(EngineContract, InstallingBooleanSettingsRespectsConfigurationLock) {
    const auto env = capture_native_binding_environment(connection);
    d::Connection target(database);
    sql("SET allowed_configs=['dialect_compatibility_mode','default_collation','default_order','default_null_order']");
    sql("SET lock_configuration=true");
    try {
        adopt_native_binding_environment(target, env);
        FAIL() << "an equal inherited boolean escaped the configuration lock";
    } catch (const std::exception &error) {
        const std::string_view message(error.what());
        EXPECT_NE(message.find("integer_division"), std::string_view::npos);
        EXPECT_NE(message.find("configuration has been locked"), std::string_view::npos);
    }
    EXPECT_THROW(check_native_binding_environment(target), std::invalid_argument);
    EXPECT_THROW(binding_policy(target), std::invalid_argument);
    EXPECT_EQ(capture_native_binding_environment(connection), env);
}
TEST_F(EngineContract, BindingDefaultsFollowSessionAndGlobalResets) {
    d::Connection sibling(database);
    const auto initial = capture_native_binding_environment(connection);
    ASSERT_NE(initial.find(R"("default_order" 1 "ASC")"), std::string::npos);
    ASSERT_NE(initial.find(R"("integer_division" 1 "false")"), std::string::npos);
    sql("SET GLOBAL default_order='DESC'");
    sql("SET GLOBAL integer_division=true");
    const auto inherited = capture_native_binding_environment(sibling);
    EXPECT_NE(inherited.find(R"("default_order" 1 "DESC")"), std::string::npos);
    EXPECT_NE(inherited.find(R"("integer_division" 1 "true")"), std::string::npos);
    sql("SET SESSION default_order='ASC'");
    sql("SET SESSION integer_division=false");
    EXPECT_EQ(capture_native_binding_environment(connection), initial);
    EXPECT_EQ(capture_native_binding_environment(sibling), inherited);
    sql("RESET SESSION default_order");
    sql("RESET SESSION integer_division");
    EXPECT_EQ(capture_native_binding_environment(connection), inherited);
    sql("RESET GLOBAL default_order");
    sql("RESET GLOBAL integer_division");
    EXPECT_EQ(capture_native_binding_environment(connection), initial);
    EXPECT_EQ(capture_native_binding_environment(sibling), initial);
}
TEST_F(EngineContract, BindingEnvironmentHonorsLateExtensionOverridesOnlyInTheirDatabase) {
    d::DuckDB other_database(nullptr);
    d::Connection other(other_database);
    const auto original = capture_native_binding_environment(other);
    freeze_native_binding_environment(connection);
    auto &config = d::DBConfig::GetConfig(*connection.context);
    config.AddExtensionOption("integer_division", "Override in this database",
                              d::LogicalType::BIGINT, d::Value::BIGINT(17));
    EXPECT_THROW(check_native_binding_environment(connection), std::invalid_argument);
    d::Connection fresh(database);
    const auto overridden = capture_native_binding_environment(fresh);
    EXPECT_NE(overridden.find(R"("integer_division" 1 "17")"), std::string::npos);
    EXPECT_EQ(capture_native_binding_environment(other), original);
}
TEST_F(EngineContract, MalformedEnvironmentDoesNotAttachOrMutateConnection) {
    const auto env = capture_native_binding_environment(connection);
    const std::string field = R"("integer_division" 1 "false")";
    const auto at = env.find(field);
    ASSERT_NE(at, std::string::npos);
    const auto replace = [&](const std::string &replacement) {
        return std::string(env).replace(at, field.size(), replacement);
    };
    for (const auto &bad : {std::string{}, env+" ", env+" trailing", std::string(65537,'x'),
            std::string("LEMO_BINDING_ENVIRONMENT 99"), env.substr(0, env.size()-1), env.substr(0, at + field.size() - 1) + '\\',
            replace(R"("integer_division" 1 "fa\lse")"), replace(R"("integer_division" 1 false)"),
            replace(R"("integer_division" 01 "false")"), replace(R"("integer_division" 0 "")"),
            replace(R"("default_order" 1 "false")"), replace("\"integer_division\" 1 \"" + std::string(4097,'x') + "\"")}) {
        EXPECT_THROW(validate_native_binding_environment(connection,bad),std::invalid_argument);
        EXPECT_THROW(adopt_native_binding_environment(connection,bad),std::invalid_argument);
        EXPECT_NO_THROW(check_native_binding_environment(connection));
        EXPECT_EQ(capture_native_binding_environment(connection),env);
    }
    adopt_native_binding_environment(connection,env);
    EXPECT_EQ(capture_native_binding_environment(connection),env);
}
TEST_F(EngineContract, FrozenEnvironmentDetectsMutationAndPinsInheritedDefaults) {
    d::Connection admin(database);
    const auto env = capture_native_binding_environment(connection);
    EXPECT_NO_THROW(check_native_binding_environment(connection));
    freeze_native_binding_environment(connection);
    auto changed = admin.Query("SET GLOBAL default_order='DESC'");
    ASSERT_FALSE(changed->HasError());
    EXPECT_EQ(capture_native_binding_environment(connection),env);
    EXPECT_NO_THROW(check_native_binding_environment(connection));
    sql("SET SESSION default_order='DESC'");
    EXPECT_THROW(capture_native_binding_environment(connection),std::invalid_argument);
    EXPECT_THROW(check_native_binding_environment(connection),std::invalid_argument);
}
TEST_F(EngineContract, PlanningConnectionRechecksSettingsAfterEveryMutation) {
    auto source = std::make_unique<d::Connection>(database);
    auto initialized = source->Query("SET SESSION integer_division=false");
    ASSERT_FALSE(initialized->HasError());
    auto owner = NativePlanningConnection::create(std::move(source));
    const auto native = owner.get();
    const auto environment = capture_native_binding_environment(*native);
    for (int attempt = 0; attempt < 2; ++attempt) {
        SCOPED_TRACE(attempt);
        auto changed = native->Query("SET SESSION integer_division=true");
        ASSERT_FALSE(changed->HasError());
        EXPECT_THROW(owner.get(), std::invalid_argument);
        EXPECT_THROW(check_native_binding_environment(*native), std::invalid_argument);
        EXPECT_THROW(capture_native_binding_environment(*native), std::invalid_argument);
        EXPECT_THROW(validate_native_binding_environment(*native, environment), std::invalid_argument);
        auto restored = native->Query("SET SESSION integer_division=false");
        ASSERT_FALSE(restored->HasError());
        EXPECT_EQ(owner.get(), native);
        EXPECT_NO_THROW(validate_native_binding_environment(*native, environment));
        EXPECT_EQ(capture_native_binding_environment(*native), environment);
    }
}
TEST_F(EngineContract, PlanningConnectionOwnsIdentityAndChecksCancellation) {
    EXPECT_THROW(NativePlanningConnection{}.get(),std::logic_error);
    EXPECT_THROW(NativePlanningConnection::create({}),std::invalid_argument);
    auto owner = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto copy = owner;
    EXPECT_EQ(owner.get(),copy.get());
    std::weak_ptr<d::Connection> weak = owner.get();
    owner = {};
    EXPECT_FALSE(weak.expired()); copy = {};
    EXPECT_TRUE(weak.expired());
    CancellationSource source;
    NativePlanningConnection escaped;
    {
        NativePlanningCancellationScope scope(CancellationContext{}.with(source.token()));
        escaped = scope.create_connection(std::make_unique<d::Connection>(database));
        ASSERT_TRUE(escaped);
        source.cancel();
        EXPECT_THROW(escaped.get(),Cancelled);
        EXPECT_THROW(scope.create_connection(std::make_unique<d::Connection>(database)),Cancelled);
    }
    // Scope teardown drains subscriptions; escaped connections only retain a weak check.
    EXPECT_NO_THROW(escaped.get());
}
class EngineSnapshotContract : public EngineContract, public testing::WithParamInterface<int> {};
TEST_P(EngineSnapshotContract, RoundTripAndMetadataTampering) {
    auto expression = add(value(d::Value::INTEGER(2)),value(d::Value::INTEGER(3)));
    const auto snapshot = snapshot_native_expression(connection,*expression);
    EXPECT_EQ(evaluate_native_constant(connection,*restore_native_expression(connection,snapshot)).GetValue<int32_t>(),5);
    const int field = GetParam();
    {
        auto changed=snapshot;
        switch(field) {
        case 0: ++changed.version; break;
        case 1: changed.build="other"; break;
        case 2: changed.dialect_compatibility_mode=-999; break;
        case 3: changed.payload.clear(); break;
        case 4: changed.payload+='x'; break;
        case 5: changed.properties.type=d::LogicalType::VARCHAR; break;
        case 6: changed.properties.foldable=!changed.properties.foldable; break;
        case 7: changed.properties.consistent=!changed.properties.consistent; break;
        case 8: changed.properties.can_throw=!changed.properties.can_throw; break;
        }
        SCOPED_TRACE(field);
        EXPECT_THROW(restore_native_expression(connection,changed),std::exception);
    }
    EXPECT_EQ(evaluate_native_constant(connection,*restore_native_expression(connection,snapshot)).GetValue<int32_t>(),5);
    sql("SET integer_division=true");
    EXPECT_THROW(restore_native_expression(connection,snapshot),std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(SnapshotFields, EngineSnapshotContract, testing::Range(0,9),
    ([](const testing::TestParamInfo<int> &info) {
        const char *names[] = {"Version","Build","Dialect","EmptyPayload","TrailingPayload",
            "Type","Foldable","Consistent","CanThrow"};
        return std::string(names[info.param]);
    }));
TEST_F(EngineContract, NativeMetricsCopyOwnsLongStringsNullsAndSelection) {
    d::DataChunk chunk; chunk.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});
    chunk.SetCardinality(3); chunk.SetValue(0,0,d::Value("old")); chunk.SetValue(0,1,d::Value(d::LogicalType::VARCHAR));
    chunk.SetValue(0,2,d::Value(std::string(4096,'z')));
    d::SelectionVector selection(2); selection.set_index(0,2); selection.set_index(1,1); chunk.Slice(selection,2);
    auto copy=NativeMetricsStateData::copy(chunk);
    chunk.Reset();
    ASSERT_EQ(copy->batch().size(),2u);
    EXPECT_EQ(copy->batch().GetValue(0,0).GetValue<std::string>(),std::string(4096,'z'));
    EXPECT_TRUE(copy->batch().GetValue(0,1).IsNull());
}
TEST_F(EngineContract, FixedBuiltinIdentitiesRemainStableAfterProducerDestruction) {
    { d::Connection producer(database); initialize_builtin_identities(producer); }
    ASSERT_TRUE(builtin_identities_ready());
    const auto *series=&fixed_integer_series_identity(), *range=&fixed_integer_range_identity();
    initialize_builtin_identities(connection);
    EXPECT_EQ(series,&fixed_integer_series_identity());
    EXPECT_EQ(range,&fixed_integer_range_identity());
    EXPECT_NE(series,range);

}

TEST_F(EngineContract, SetAndSubqueryTypeFoldsHaveDifferentContracts) {
    EXPECT_EQ(find_native_set_operation_type(connection,{d::LogicalType::INTEGER,d::LogicalType::BIGINT}),d::LogicalType::BIGINT);
    EXPECT_EQ(find_native_set_operation_type(connection,{d::LogicalType::INTEGER,d::LogicalType::VARCHAR}),d::LogicalType::VARCHAR);
    EXPECT_FALSE(find_native_subquery_comparison_type(connection,d::LogicalType::INTEGER,d::LogicalType::VARCHAR));
    auto promoted=find_native_subquery_comparison_type(connection,d::LogicalType::INTEGER,d::LogicalType::BIGINT);
    ASSERT_TRUE(promoted);
    EXPECT_EQ(*promoted,d::LogicalType::BIGINT);
    EXPECT_THROW(find_native_set_operation_type(connection,{}),std::invalid_argument);
    EXPECT_THROW(find_native_set_operation_type(connection,{d::LogicalType::INVALID}),std::invalid_argument);
    EXPECT_THROW(find_native_subquery_comparison_type(connection,d::LogicalType::INVALID,d::LogicalType::INTEGER),std::invalid_argument);
}
TEST_F(EngineContract, StructComparisonAndInPreserveNullSemantics) {
    d::vector<Expr> fields;fields.push_back(value(d::Value::INTEGER(4)));fields.push_back(value(d::Value(d::LogicalType::VARCHAR)));
    auto structure=bind_native_struct(connection,{"x","s"},std::move(fields));
    auto result=evaluate(structure);
    EXPECT_EQ(d::StructValue::GetChildren(result)[0].GetValue<int32_t>(),4);
    EXPECT_TRUE(d::StructValue::GetChildren(result)[1].IsNull());
    auto equal=bind_native_comparison(connection,value(d::Value(d::LogicalType::INTEGER)),value(d::Value(d::LogicalType::INTEGER)),d::ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    EXPECT_TRUE(evaluate(equal).GetValue<bool>());
    EXPECT_THROW(bind_native_comparison(connection,value(d::Value::INTEGER(1)),value(d::Value::BIGINT(1)),d::ExpressionType::COMPARE_EQUAL),std::invalid_argument);
    d::vector<Expr> empty;empty.push_back(value(d::Value(d::LogicalType::INTEGER)));
    EXPECT_FALSE(evaluate(bind_native_in(connection,std::move(empty))).GetValue<bool>());
    d::vector<Expr> modern;modern.push_back(value(d::Value(d::LogicalType::INTEGER)));
    EXPECT_FALSE(evaluate(bind_native_in(connection,std::move(modern))).GetValue<bool>());
    d::vector<Expr> options;options.push_back(value(d::Value::INTEGER(2))); options.push_back(value(d::Value::INTEGER(1)));options.push_back(value(d::Value(d::LogicalType::INTEGER)));
    EXPECT_TRUE(evaluate(bind_native_in(connection,std::move(options))).IsNull());
    EXPECT_THROW(bind_native_in(connection,{}),std::invalid_argument);
}
TEST_F(EngineContract, TryRepeatabilityDistinguishesPureErrorFromVolatility) {
    auto error=bind_native_error(connection,value(d::Value("fixed failure")));
    EXPECT_TRUE(native_expression_properties(*error).volatile_expression);
    EXPECT_TRUE(native_try_child_is_repeatable(connection,*error));
    auto random=bind_native_scalar(connection,"main","random",{});
    EXPECT_FALSE(native_try_child_is_repeatable(connection,*random));
    EXPECT_THROW(bind_native_error(connection,value(d::Value::INTEGER(1))),std::invalid_argument);
}
TEST_F(EngineContract, ArrayItemUsesZeroBasedBoundsAndNullShortCircuit) {
    for (int index : {-1,0,2,3}) {
        auto e=bind_native_array_item(connection,list(),value(d::Value::INTEGER(index)),{},false);
        const auto actual=evaluate(e);
        if(index<0 || index>=3) EXPECT_TRUE(actual.IsNull());
        else EXPECT_EQ(actual.GetValue<int32_t>(),index==0?3:2);
    }
    try {
        execute(bind_native_array_item(connection,list(),value(d::Value::INTEGER(3)),{},true));
        FAIL() << "out-of-range array index accepted";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string(error.what()).find("INVALID_ARRAY_INDEX"),std::string::npos);
    }
    auto bad=bind_native_cast(connection,value(d::Value("not an index")),d::LogicalType::BIGINT);
    EXPECT_TRUE(execute(bind_native_array_item(connection,value(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER))),std::move(bad),{},true)).IsNull());
    EXPECT_THROW(bind_native_array_item(connection,list(),value(d::Value("x")),{},false),std::invalid_argument);
}
TEST_F(EngineContract, TransformFilterFoldAndInvokeExecuteNativeBodies) {
    auto transformed=bind_native_list_transform(connection,list(),add(ref(d::LogicalType::INTEGER),value(d::Value::INTEGER(10))),1);
    const auto output=d::ListValue::GetChildren(evaluate(transformed));
    ASSERT_EQ(output.size(),3u);
    EXPECT_EQ(output[0].GetValue<int32_t>(),13);
    EXPECT_EQ(output[1].GetValue<int32_t>(),11);
    EXPECT_EQ(output[2].GetValue<int32_t>(),12);
    auto predicate=bind_native_comparison(connection,ref(d::LogicalType::INTEGER),value(d::Value::INTEGER(1)),d::ExpressionType::COMPARE_GREATERTHAN);
    auto filtered=evaluate(bind_native_list_filter(connection,list(),std::move(predicate),1));
    const auto kept=d::ListValue::GetChildren(filtered);
    ASSERT_EQ(kept.size(),2u);
    EXPECT_EQ(kept[0].GetValue<int32_t>(),3);
    EXPECT_EQ(kept[1].GetValue<int32_t>(),2);
    auto folded=bind_native_list_fold(connection,list(),value(d::Value::INTEGER(10)),add(ref(d::LogicalType::INTEGER,0),ref(d::LogicalType::INTEGER,1)));
    EXPECT_EQ(evaluate(folded).GetValue<int32_t>(),16);
    EXPECT_EQ(evaluate(bind_native_lambda_invoke(connection,value(d::Value::INTEGER(4)),add(ref(d::LogicalType::INTEGER),value(d::Value::INTEGER(5))))).GetValue<int32_t>(),9);
}
TEST_F(EngineContract, QuantifiersPreserveEmptyNullAndUnknown) {
    for (bool empty : {false,true}) {
        auto exists=bind_native_list_exists(connection,empty?list({}):list(),value(d::Value(d::LogicalType::BOOLEAN)));
        auto forall=bind_native_list_for_all(connection,empty?list({}):list(),value(d::Value(d::LogicalType::BOOLEAN)));
        if(empty) { EXPECT_FALSE(evaluate(exists).GetValue<bool>());
    EXPECT_TRUE(evaluate(forall).GetValue<bool>()); }
        else { EXPECT_TRUE(evaluate(exists).IsNull());
    EXPECT_TRUE(evaluate(forall).IsNull()); }
    }
    EXPECT_FALSE(evaluate(bind_native_list_exists(connection,list(),value(d::Value::BOOLEAN(false)))).GetValue<bool>());
    EXPECT_TRUE(evaluate(bind_native_list_for_all(connection,value(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER))),value(d::Value::BOOLEAN(true)))).IsNull());
}
TEST_F(EngineContract, LambdaLayoutsRejectInvalidReferencesAndPredicateTypes) {
    EXPECT_THROW(bind_native_list_transform(connection,list(),ref(d::LogicalType::INTEGER,1),1),std::invalid_argument);
    EXPECT_THROW(bind_native_list_transform(connection,list(),ref(d::LogicalType::VARCHAR),1),std::invalid_argument);
    EXPECT_THROW(bind_native_list_transform(connection,list(),ref(d::LogicalType::INTEGER),0),std::invalid_argument);
    EXPECT_THROW(bind_native_list_filter(connection,list(),value(d::Value::INTEGER(1)),1),std::invalid_argument);
    EXPECT_THROW(bind_native_list_fold(connection,list(),value(d::Value::INTEGER(0)),value(d::Value::BIGINT(1))),std::invalid_argument);
    EXPECT_THROW(bind_native_lambda_invoke(connection,value(d::Value::INTEGER(1)),ref(d::LogicalType::INTEGER,1)),std::invalid_argument);
}
TEST_F(EngineContract, NativeSortAndGroupingPreparationDoNotEvaluateUserInput) {
    auto error=bind_native_cast(connection,bind_native_error(connection,value(d::Value("must not execute"))),d::LogicalType::INTEGER);
    EXPECT_NO_THROW(prepare_native_order_key(connection,error->Copy()));
    EXPECT_NO_THROW(prepare_native_grouping_key(connection,error->Copy()));
    EXPECT_TRUE(native_grouping_type_supported(connection,d::LogicalType::LIST(d::LogicalType::INTEGER)));
    EXPECT_THROW(prepare_native_order_key(connection,nullptr),std::invalid_argument);
}
TEST_F(EngineContract, ComparatorSortPreservesStableValuesAndRejectsNullComparator) {
    d::vector<Expr> args;
    args.push_back(ref(d::LogicalType::INTEGER,1));
    args.push_back(ref(d::LogicalType::INTEGER,0));
    auto comparator=bind_native_scalar(connection,"main","-",std::move(args),true);
    auto sorted=bind_native_list_sort(connection,list({3,1,2,1}),std::move(comparator));
    const auto result=d::ListValue::GetChildren(evaluate(sorted));
    ASSERT_EQ(result.size(),4u);
    for (unsigned i=0;i<4;++i) EXPECT_EQ(result[i].GetValue<int32_t>(),(std::vector<int>{1,1,2,3})[i]);
    EXPECT_THROW(execute(bind_native_list_sort(connection,list(),value(d::Value(d::LogicalType::INTEGER)))),std::exception);
    auto unchanged=execute(bind_native_list_sort(connection,list({7}),value(d::Value(d::LogicalType::INTEGER))));
    EXPECT_EQ(d::ListValue::GetChildren(unchanged)[0].GetValue<int32_t>(),7);
    EXPECT_THROW(bind_native_list_sort(connection,list(),value(d::Value::BIGINT(1))),std::invalid_argument);
    d::vector<Expr> captured_arguments;
    d::vector<Expr> difference_arguments;
    difference_arguments.push_back(ref(d::LogicalType::INTEGER,1));
    difference_arguments.push_back(ref(d::LogicalType::INTEGER,0));
    captured_arguments.push_back(bind_native_scalar(connection,"main","-",std::move(difference_arguments),true));
    captured_arguments.push_back(ref(d::LogicalType::INTEGER,2));
    auto captured_comparator=bind_native_scalar(connection,"main","*",std::move(captured_arguments),true);
    d::vector<Expr> captures; captures.push_back(value(d::Value::INTEGER(-1)));
    auto captured=bind_native_list_sort(connection,list({3,1,2}),std::move(captured_comparator),std::move(captures));
    const auto values=d::ListValue::GetChildren(evaluate(captured));
    ASSERT_EQ(values.size(),3u);
    for(unsigned i=0;i<3;++i) EXPECT_EQ(values[i].GetValue<int32_t>(),int(3-i));
}
TEST_F(EngineContract, LambdaIndexSelectsTheAdapterForTheCurrentSessionAndOrdinal) {
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT, d::LogicalType::BIGINT});
    input.SetChildCardinality(1);
    input.data[0].SetValue(0, d::Value::BIGINT(99));
    input.data[1].SetValue(0, d::Value::BIGINT(1));
    const auto verify = [&](LambdaIndexAdapter adapter, int32_t expected) {
        auto bound = resolve_native_zero_based_lambda_index(connection, 1);
        ASSERT_EQ(bound.adapter, adapter);
        ASSERT_EQ(bound.expression->GetReturnType(), d::LogicalType::INTEGER);
        d::Vector result(d::LogicalType::INTEGER);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *bound.expression);
            executor.ExecuteExpression(input, result);
        });
        EXPECT_EQ(result.GetValue(0).GetValue<int32_t>(), expected);
    };
    verify(LambdaIndexAdapter::SubtractOne, 0);
    sql("SET SESSION dialect_compatibility_mode='SPARK'");
    verify(LambdaIndexAdapter::Direct, 1);
    sql("RESET dialect_compatibility_mode");
    verify(LambdaIndexAdapter::SubtractOne, 0);
}
TEST_F(EngineContract, LambdaCapturesAndIndexesUseDeclaredSlots) {
    d::vector<Expr> captures;
    captures.push_back(value(d::Value::INTEGER(10)));
    auto expression=bind_native_list_transform(connection,list(),add(ref(d::LogicalType::INTEGER,0),ref(d::LogicalType::INTEGER,1)),1,std::move(captures));
    EXPECT_EQ(d::ListValue::GetChildren(evaluate(expression))[0].GetValue<int32_t>(),13);
    auto index=bind_native_zero_based_lambda_index(connection);
    auto indexed=bind_native_list_transform(connection,list(),std::move(index),2);
    const auto result=d::ListValue::GetChildren(evaluate(indexed));
    ASSERT_EQ(result.size(),3u);
    for(unsigned i=0;i<3;++i) EXPECT_EQ(result[i].GetValue<int32_t>(),int32_t(i));
    EXPECT_THROW(bind_native_list_filter(connection,value(d::Value::ARRAY(d::LogicalType::INTEGER,{d::Value::INTEGER(1)})),value(d::Value::BOOLEAN(true)),1),std::invalid_argument);
}
TEST_F(EngineContract, EmptyAggregateDefaultsAndArgumentLayoutAreNative) {
    auto count=bind_native_aggregate(connection,"main","count",{});
    EXPECT_EQ(evaluate_native_empty_aggregate(connection,*count,{}).GetValue<int64_t>(),0);
    d::vector<Expr> args;args.push_back(ref(d::LogicalType::INTEGER));
    auto sum=bind_native_aggregate(connection,"main","sum",std::move(args));
    EXPECT_TRUE(evaluate_native_empty_aggregate(connection,*sum,{d::LogicalType::INTEGER}).IsNull());
    EXPECT_THROW(evaluate_native_empty_aggregate(connection,*sum,{d::LogicalType::VARCHAR}),std::invalid_argument);
    EXPECT_THROW(export_native_aggregate_state(connection,{}),std::invalid_argument);
}
TEST_F(EngineContract, ValueWindowValidationAcceptsBuiltinAndRejectsChangedArguments) {
    for (const std::string name : {"lead(k,1,0)","lag(k,1,0)","last_value(k)","nth_value(k,1)"}) {
        SCOPED_TRACE(name);
        d::Parser parser(*connection.context);
        parser.ParseQuery("SELECT "+name+" OVER (ORDER BY k) FROM (VALUES (1),(2)) t(k)");
        d::unique_ptr<d::LogicalOperator> root;
        connection.context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection.context);
            root=binder->Bind(*parser.statements[0]).plan;
        });
        d::BoundWindowExpression *window=nullptr;
        const auto find=[&](const auto &self,d::LogicalOperator &node)->void {
            for(auto &expression:node.expressions)
                if(expression->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW)
                    window=&expression->Cast<d::BoundWindowExpression>();
            for(auto &child:node.children) self(self,*child);
        };
        find(find,*root);
        ASSERT_NE(window,nullptr);
        const auto validate=[&] {
            if(name.find("nth_value")==0) validate_native_nth_value_window(*window);
            else if(name.find("last_value")==0) validate_native_last_value_window(*window);
            else validate_native_lead_lag_window(*window);
        };
        EXPECT_NO_THROW(validate());
        auto original=std::move(window->GetChildrenMutable()[0]);
        window->GetChildrenMutable()[0]=value(d::Value("wrong type"));
        EXPECT_THROW(validate(),std::invalid_argument);
        window->GetChildrenMutable()[0]=std::move(original);
        EXPECT_NO_THROW(validate());
        window->WindowFunctionMutable().reset();
        EXPECT_THROW(validate(),std::invalid_argument);
    }
}
TEST_F(EngineContract, QuantifiersShortCircuitBeforeUnreachedErrors) {
    const auto predicate=[&](bool first) -> Expr {
        auto condition=bind_native_comparison(connection,ref(d::LogicalType::INTEGER),value(d::Value::INTEGER(1)),d::ExpressionType::COMPARE_EQUAL);
        auto failure=bind_native_cast(connection,bind_native_error(connection,value(d::Value("unreached predicate"))),d::LogicalType::BOOLEAN);
        return d::make_uniq<d::BoundCaseExpression>(std::move(condition),value(d::Value::BOOLEAN(first)),std::move(failure));
    };
    EXPECT_TRUE(execute(bind_native_list_exists(connection,list({1,2}),predicate(true))).GetValue<bool>());
    EXPECT_FALSE(execute(bind_native_list_for_all(connection,list({1,2}),predicate(false))).GetValue<bool>());
    EXPECT_THROW(execute(bind_native_list_exists(connection,list({2,1}),predicate(true))),std::exception);
    EXPECT_THROW(execute(bind_native_list_for_all(connection,list({2,1}),predicate(false))),std::exception);
}
TEST_F(EngineContract, FoldUsesPositionalStructNamesWithoutTypeWidening) {
    const auto initial_type=d::LogicalType::STRUCT({{"left",d::LogicalType::INTEGER},{"right",d::LogicalType::VARCHAR}});
    const auto merge_type=d::LogicalType::STRUCT({{"different",d::LogicalType::INTEGER},{"names",d::LogicalType::VARCHAR}});
    auto initial=value(d::Value::STRUCT(initial_type,{d::Value::INTEGER(0),d::Value("initial")}));
    auto merge=value(d::Value::STRUCT(merge_type,{d::Value::INTEGER(7),d::Value("merged")}));
    auto folded=bind_native_list_fold(connection,list(),std::move(initial),std::move(merge));
    auto actual=evaluate(folded);
    EXPECT_TRUE(actual.type().EqualsIncludingCollation(initial_type));
    const auto &fields=d::StructValue::GetChildren(actual);
    EXPECT_EQ(fields[0].GetValue<int32_t>(),7);
    EXPECT_EQ(fields[1].GetValue<std::string>(),"merged");
}
TEST_F(EngineContract, FailedEnvironmentInstallationPoisonsOnlyThatAttachment) {
    const auto original=capture_native_binding_environment(connection);
    auto malformed=original;
    const auto marker=std::string("\"default_collation\" 1 \"\"");
    const auto at=malformed.find(marker);
    ASSERT_NE(at,std::string::npos);
    malformed.replace(at,marker.size(),"\"default_collation\" 1 \"__missing_unit_collation\"");
    EXPECT_THROW(adopt_native_binding_environment(connection,malformed),std::exception);
    EXPECT_THROW(capture_native_binding_environment(connection),std::invalid_argument);
    EXPECT_THROW(adopt_native_binding_environment(connection,original),std::invalid_argument);
    d::Connection sibling(database);
    EXPECT_EQ(capture_native_binding_environment(sibling),original);
}
} // namespace
int main(int argc,char **argv) { lemo::test::initialize_googletest(argc,argv); return RUN_ALL_TESTS(); }
