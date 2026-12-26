#include "gtest_runner.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/spark_task/unary.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include "lemo/native_planning/udf_selection.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/execution/native_scalar/native_scalar_eval_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <cmath>
#include <tuple>

namespace {
namespace d = duckdb;
namespace c = lemo::catalyst;
namespace e = lemo::execution;

TEST(NativeLeafContract, EmptyOutputPreservesFrozenTypesAndBindingsIncludingZeroColumns) {
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        const auto integer = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, false);
        const auto text = c::NodeFactory<c::AttributeReference>::make(access, "payload", d::LogicalType::VARCHAR, true);
        for (bool zero_columns : {false, true}) {
            const e::SparkPlan::Attributes columns = zero_columns ? e::SparkPlan::Attributes{} :
                e::SparkPlan::Attributes{integer, text};
            const auto logical = c::NodeFactory<c::LocalRelation>::make(access, columns);
            const auto physical = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
            const auto index = d::TableIndex(17001);
            auto direct = lemo::compile_native_empty_output(columns, index);
            auto wrapped = lemo::compile_native_empty_relation(*physical, index);
            EXPECT_EQ(direct->type, d::LogicalOperatorType::LOGICAL_EMPTY_RESULT);
            EXPECT_EQ(wrapped->type, direct->type);
            EXPECT_TRUE(wrapped->children.empty());
            EXPECT_EQ(wrapped->estimated_cardinality, 0U);
            EXPECT_EQ(wrapped->types, direct->types);
            EXPECT_EQ(wrapped->GetColumnBindings(), direct->GetColumnBindings());
            ASSERT_EQ(wrapped->types.size(), columns.size());
            const auto bindings = wrapped->GetColumnBindings();
            for (size_t i = 0; i < columns.size(); ++i) {
                EXPECT_EQ(wrapped->types[i], columns[i]->data_type());
                EXPECT_EQ(bindings[i], d::ColumnBinding(index, d::ProjectionIndex(i)));
            }
            // The retained LP has no native data attachment. Compilation reads
            // the frozen PP output and never binds or evaluates that provenance.
            EXPECT_EQ(physical->logical(), logical);
        }
    });
}

TEST(NativeLeafContract, NullOutputAttributeIsRejectedBeforeNativePlanCreation) {
    EXPECT_THROW(lemo::compile_native_empty_output(e::SparkPlan::Attributes{nullptr}, d::TableIndex(17002)),
        std::invalid_argument);
    auto valid = lemo::compile_native_empty_output({}, d::TableIndex(17002));
    ASSERT_TRUE(valid);
    EXPECT_TRUE(valid->types.empty());
    EXPECT_TRUE(valid->GetColumnBindings().empty());
}

TEST(NativeLeafContract, ScalarEvalProjectionRetainsActualChildAndResultIdentity) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", d::LogicalType::BIGINT, false);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{key});
        auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {c::AnnotatedType(d::LogicalType::BIGINT)});
        auto udf = c::NodeFactory<c::NativeScalarUDF>::make(access, "native_abs", function, function->result_type(),
            c::Expression::Children{key}, function->deterministic());
        auto result = udf->result_attribute();
        auto batch = c::NodeFactory<e::native_scalar::NativeScalarEvalExec>::make(access,
            e::native_scalar::NativeScalarEvalExec::UDFs{udf}, e::SparkPlan::Attributes{result}, child);
        for (e::SparkPlan::Ptr eval : e::SparkPlan::Children{batch}) {
            EXPECT_TRUE(lemo::is_native_projection(eval));
            const auto view = lemo::native_project_view(eval);
            ASSERT_TRUE(view);
            EXPECT_EQ(view->child(), child);
            const auto output = view->output(); const auto actual = eval->output();
            ASSERT_EQ(output.size(), 2U); ASSERT_EQ(actual.size(), output.size());
            EXPECT_EQ(output[0]->expr_id(), key->expr_id());
            EXPECT_EQ(output[1]->expr_id(), result->expr_id());
            for (size_t i = 0; i < output.size(); ++i) EXPECT_TRUE(output[i]->fast_equals(*actual[i]));
            // A compile-only view does not replace the actual Eval node.
            EXPECT_EQ(eval->children()[0], child);
        }
        auto identity = c::NodeFactory<e::ProjectExec>::make(access, e::ProjectExec::NamedList{key}, child);
        EXPECT_EQ(lemo::native_project_view(identity), identity);
        EXPECT_FALSE(lemo::is_native_projection(child));
        EXPECT_FALSE(lemo::native_project_view(child));
    });
}

TEST(NativeLeafContract, ScalarEvalViewRefusesArityResultAndMissingNativeDefinition) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", d::LogicalType::BIGINT, true);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{key});
        auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {c::AnnotatedType(d::LogicalType::BIGINT)});
        auto udf = c::NodeFactory<c::NativeScalarUDF>::make(access, "native_abs", function, function->result_type(),
            c::Expression::Children{key}, function->deterministic());
        const auto eval = [&](c::PlanningBorrow<const c::NativeScalarUDF> value, e::SparkPlan::Attributes output) {
            return c::NodeFactory<e::native_scalar::NativeScalarEvalExec>::make(access,
                e::native_scalar::NativeScalarEvalExec::UDFs{value}, std::move(output), child);
        };
        auto arity = eval(udf, {});
        EXPECT_THROW(lemo::native_project_view(arity), std::invalid_argument);
        auto wrong_type = c::NodeFactory<c::AttributeReference>::make(access, "wrong", d::LogicalType::VARCHAR, true);
        auto mismatched = eval(udf, {wrong_type});
        EXPECT_THROW(lemo::native_project_view(mismatched), std::invalid_argument);
        auto absent = c::NodeFactory<c::NativeScalarUDF>::make(access, "metadata_only",
            c::PlanningBorrow<const c::NativeScalarFunction>{}, c::AnnotatedType(d::LogicalType::BIGINT),
            c::Expression::Children{key}, true);
        auto unbound = eval(absent, {absent->result_attribute()});
        EXPECT_THROW(lemo::native_project_view(unbound), std::invalid_argument);
        EXPECT_NO_THROW(lemo::native_project_view(eval(udf, {udf->result_attribute()})));
    });
}

TEST(NativeLeafContract, ScalarUdfRestoresTheSelectedRemainderPolicy) {
    d::DuckDB database(nullptr);
    d::Connection strict(database), nullable(database);
    ASSERT_FALSE(strict.Query("SET SESSION error_on_division_by_zero=true")->HasError());
    ASSERT_FALSE(nullable.Query("SET SESSION error_on_division_by_zero=false")->HasError());
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        const auto type = d::LogicalType::BIGINT;
        const auto left = c::NodeFactory<c::AttributeReference>::make(access, "amount", type, true);
        const auto right = c::NodeFactory<c::AttributeReference>::make(access, "divisor", type, true);
        const auto bind = [&](d::Connection &connection) {
            auto function = lemo::bind_native_scalar_function(connection, "main", "%",
                {c::AnnotatedType(type), c::AnnotatedType(type)});
            return c::NodeFactory<c::NativeScalarUDF>::make(access, "remainder", function,
                function->result_type(), c::Expression::Children{left, right}, function->deterministic());
        };
        const auto on_error = bind(strict);
        const auto on_null = bind(nullable);
        EXPECT_THROW(lemo::restore_native_scalar_function(strict, *on_null->scalar_function()), std::invalid_argument);
        EXPECT_THROW(lemo::restore_native_scalar_function(nullable, *on_error->scalar_function()), std::invalid_argument);
        const auto evaluate = [&](d::Connection &connection, const auto &udf, int64_t divisor) {
            auto expression = lemo::restore_native_scalar_function(connection, *udf->scalar_function());
            d::DataChunk input;
            input.Initialize(d::Allocator::DefaultAllocator(), {type, type});
            input.SetChildCardinality(1);
            input.data[0].SetValue(0, d::Value::BIGINT(7));
            input.data[1].SetValue(0, d::Value::BIGINT(divisor));
            d::Vector output(type);
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context, *expression);
                executor.ExecuteExpression(input, output);
            });
            return output.GetValue(0);
        };
        EXPECT_EQ(evaluate(strict, on_error, 3).GetValue<int64_t>(), 1);
        EXPECT_EQ(evaluate(nullable, on_null, 3).GetValue<int64_t>(), 1);
        EXPECT_TRUE(evaluate(nullable, on_null, 0).IsNull());
        EXPECT_THROW(evaluate(strict, on_error, 0), d::Exception);
    });
}

using Kernel = lemo::NativeScalarKernel;
struct DivisionPolicy {
    const char *name;
    bool ieee;
    bool strict;
    Kernel floating;
    Kernel integral;
    Kernel decimal;
    Kernel floating_div;
};

struct DivisionProfile {
    const char *name;
    lemo::SqlDialect dialect;
    bool raw_spark = false;
};
class NativeDivisionMatrix : public testing::TestWithParam<std::tuple<DivisionProfile, DivisionPolicy>> {};

TEST_P(NativeDivisionMatrix, RestoreAndExecute) {
    const auto &profile = std::get<0>(GetParam());
    const auto &policy = std::get<1>(GetParam());
    d::DuckDB database(nullptr);
    d::Connection origin(database), recovered(database), other(database);
    if (profile.dialect == lemo::SqlDialect::Default) {
        auto &spark_connection = profile.raw_spark ? origin : other;
        ASSERT_FALSE(spark_connection.Query("SET SESSION dialect_compatibility_mode='SPARK'")->HasError());
    } else {
        lemo::configure_binding_dialect(origin, profile.dialect);
    }
    for (auto *connection : {&origin, &other}) {
        ASSERT_FALSE(connection->Query(policy.ieee ? "SET SESSION ieee_floating_point_ops=true"
                                                   : "SET SESSION ieee_floating_point_ops=false")->HasError());
        ASSERT_FALSE(connection->Query(policy.strict ? "SET SESSION error_on_division_by_zero=true"
                                                     : "SET SESSION error_on_division_by_zero=false")->HasError());
    }
    lemo::adopt_native_binding_environment(recovered, lemo::capture_native_binding_environment(origin));
    ASSERT_EQ(lemo::binding_dialect(recovered), profile.dialect);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        using V = d::Value;
        const auto verify = [&](const char *name, const char *logical, Kernel kernel,
                                V left, V right, V expected, V zero) {
            const auto type = left.type();
            SCOPED_TRACE(std::string(name) + " " + type.ToString());
            const auto function = lemo::bind_native_scalar_function(origin, "main", name,
                {c::AnnotatedType(type), c::AnnotatedType(type)});
            const auto selected = lemo::native_scalar_selection(*function);
            ASSERT_TRUE(selected);
            EXPECT_EQ(selected->logical_name, logical);
            EXPECT_EQ(selected->native_name, std::string("main.") + name);
            EXPECT_EQ(selected->kernel, kernel);
            EXPECT_THROW(lemo::restore_native_scalar_function(other, *function), std::invalid_argument);
            ASSERT_EQ(function->result_type().native_type, expected.type());
            auto expression = lemo::restore_native_scalar_function(recovered, *function);
            const auto evaluate = [&](const V &a, const V &b) {
                d::DataChunk input;
                input.Initialize(d::Allocator::DefaultAllocator(), {type, type});
                input.SetChildCardinality(1);
                input.data[0].SetValue(0, a);
                input.data[1].SetValue(0, b);
                d::Vector output(type);
                recovered.context->RunFunctionInTransaction([&] {
                    d::ExpressionExecutor executor(*recovered.context, *expression);
                    executor.ExecuteExpression(input, output);
                });
                return output.GetValue(0);
            };
            EXPECT_EQ(evaluate(left, right), expected);
            EXPECT_TRUE(evaluate(left, V(type)).IsNull());
            EXPECT_TRUE(evaluate(V(type), zero).IsNull());
            switch (kernel) {
            case Kernel::FloatingIEEE: {
                const auto value = evaluate(left, zero).GetValue<double>();
                if (std::string(name) == "/") {
                    EXPECT_TRUE(std::isinf(value) && value > 0);
                } else {
                    EXPECT_TRUE(std::isnan(value));
                }
                break;
            }
            case Kernel::IntegralNull:
            case Kernel::DecimalNull:
            case Kernel::FloatingNull:
                EXPECT_TRUE(evaluate(left, zero).IsNull());
                break;
            case Kernel::IntegralError:
            case Kernel::DecimalError:
            case Kernel::FloatingError:
                try {
                    evaluate(left, zero);
                    FAIL() << "expected division by zero";
                } catch (const d::Exception &error) {
                    EXPECT_NE(std::string(error.what()).find("Division by zero"), std::string::npos) << error.what();
                }
                EXPECT_EQ(evaluate(left, right), expected);
                break;
            default:
                FAIL() << "unexpected division policy";
            }
        };
        verify("/", "DIVIDE", policy.floating, V::DOUBLE(7.5), V::DOUBLE(2), V::DOUBLE(3.75), V::DOUBLE(0));
        verify("/", "DIVIDE", policy.floating, V::FLOAT(7.5), V::FLOAT(2), V::FLOAT(3.75), V::FLOAT(0));
        verify("%", "REMAINDER", policy.floating, V::FLOAT(7.5), V::FLOAT(2), V::FLOAT(1.5), V::FLOAT(0));
        verify("%", "REMAINDER", policy.floating, V::DOUBLE(7.5), V::DOUBLE(2), V::DOUBLE(1.5), V::DOUBLE(0));
        verify("//", "INTEGRAL_DIVIDE", policy.floating_div, V::DOUBLE(7.5), V::DOUBLE(2), V::DOUBLE(3.75), V::DOUBLE(0));
        verify("//", "INTEGRAL_DIVIDE", policy.integral, V::BIGINT(7), V::BIGINT(2), V::BIGINT(3), V::BIGINT(0));
        for (auto name : {"%", "mod"})
            verify(name, "REMAINDER", policy.integral, V::BIGINT(7), V::BIGINT(2), V::BIGINT(1), V::BIGINT(0));
        const auto decimal = [](int64_t raw) { return V::DECIMAL(raw, 12, 2); };
        verify("%", "REMAINDER", policy.decimal, decimal(750), decimal(200), decimal(150), decimal(0));
    });
}

// DuckDB 2.0.0 applies IEEE to floating / and %, but never to //.
INSTANTIATE_TEST_SUITE_P(Dialects, NativeDivisionMatrix, testing::Combine(testing::Values(
    DivisionProfile{"Default", lemo::SqlDialect::Default},
    DivisionProfile{"RawSpark", lemo::SqlDialect::Default, true},
    DivisionProfile{"Spark", lemo::SqlDialect::Spark},
    DivisionProfile{"Postgres", lemo::SqlDialect::Postgres}), testing::Values(
    DivisionPolicy{"Nullable", false, false, Kernel::FloatingNull, Kernel::IntegralNull, Kernel::DecimalNull, Kernel::FloatingNull},
    DivisionPolicy{"Strict", false, true, Kernel::FloatingError, Kernel::IntegralError, Kernel::DecimalError, Kernel::FloatingError},
    DivisionPolicy{"IeeeNullable", true, false, Kernel::FloatingIEEE, Kernel::IntegralNull, Kernel::DecimalNull, Kernel::FloatingNull},
    DivisionPolicy{"IeeeStrict", true, true, Kernel::FloatingIEEE, Kernel::IntegralError, Kernel::DecimalError, Kernel::FloatingError})),
    [](const auto &info) {
        return std::string(std::get<0>(info.param).name) + std::get<1>(info.param).name;
    });

TEST(NativeLeafContract, SharedPoliciesSelectIndependentlyAcrossFamilies) {
    namespace u = lemo::udf;
    using D = lemo::SqlDialect;
    enum class Op { Text, Correlation };
    constexpr u::LogicalUdf<Op> ops[] = {{Op::Text, "text", 1, 1}, {Op::Correlation, "correlation", 2, 2}};
    using Candidate = u::PhysicalUdf<Op, const char *>;
    constexpr Candidate choices[] = {
        {Op::Text, "length", {u::Domain::Standard,
            u::DialectSet::where([](const auto &p) { return p.text_length == lemo::TextLengthPolicy::Length; })}},
        {Op::Text, "char_length", {u::Domain::Standard,
            u::DialectSet::where([](const auto &p) { return p.text_length == lemo::TextLengthPolicy::CharLength; })}},
        {Op::Correlation, "corr", {u::Domain::Standard,
            u::DialectSet::where([](const auto &p) { return p.single_pair == lemo::SinglePairCorrelation::Native; })}},
        {Op::Correlation, "corr_null", {u::Domain::Standard,
            u::DialectSet::where([](const auto &p) { return p.single_pair == lemo::SinglePairCorrelation::Null; })}},
    };
    static_assert(u::complete(ops, choices));
    constexpr Candidate gap[] = {choices[0], choices[2], choices[3]};
    constexpr Candidate overlap[] = {choices[0], choices[1], choices[2], choices[3],
        {Op::Text, "extra", {u::Domain::Standard, D::Spark}}};
    static_assert(!u::complete(ops, gap));
    static_assert(!u::complete(ops, overlap));
    EXPECT_STREQ(u::select(ops[0], 1, {D::Default}, choices), "length");
    EXPECT_STREQ(u::select(ops[0], 1, {D::Spark}, choices), "length");
    EXPECT_STREQ(u::select(ops[0], 1, {D::Postgres}, choices), "char_length");
    EXPECT_STREQ(u::select(ops[1], 2, {D::Default}, choices), "corr");
    EXPECT_STREQ(u::select(ops[1], 2, {D::Spark}, choices), "corr_null");
    EXPECT_STREQ(u::select(ops[1], 2, {D::Postgres}, choices), "corr");
    EXPECT_THROW(u::select(ops[0], 1, {D::Spark}, overlap), std::invalid_argument);
    EXPECT_THROW(u::select(ops[0], 1, {D::Postgres}, gap), std::invalid_argument);
}

TEST(NativeLeafContract, EmptyProviderCannotSatisfyCoverage) {
    namespace u = lemo::udf;
    enum class Op { Unary };
    constexpr u::LogicalUdf<Op> ops[] = {{Op::Unary, "unary", 1, 1}};
    constexpr u::PhysicalUdf<Op, const char *> empty[] = {{Op::Unary, ""}};
    constexpr u::PhysicalUdf<Op, const char *> missing[] = {{Op::Unary, nullptr}};
    constexpr u::PhysicalUdf<Op, void (*)()> no_factory[] = {{Op::Unary, nullptr}};
    struct Provider {
        const char *name;
        void (*factory)();
        constexpr bool valid_for(Op) const { return name && *name && factory; }
    };
    constexpr u::PhysicalUdf<Op, Provider> incomplete[] = {{Op::Unary, {"abs", nullptr}}};
    static_assert(!u::complete(ops, incomplete));
    static_assert(!u::complete(ops, empty));
    static_assert(!u::complete(ops, missing));
    static_assert(!u::complete(ops, no_factory));
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Spark}, incomplete), std::invalid_argument);
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Default}, empty), std::invalid_argument);
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Spark}, missing), std::invalid_argument);
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Default}, no_factory), std::invalid_argument);
}

TEST(NativeLeafContract, CandidateSelectionRequiresOneEligibleProvider) {
    namespace u = lemo::udf;
    enum class Op { Sample, Missing };
    constexpr u::LogicalUdf<Op> ops[] = {{Op::Sample, "sample", 1, 1, u::domains(u::Domain::Text, u::Domain::Binary)}};
    using Candidate = u::PhysicalUdf<Op, int>;
    constexpr Candidate distinct[] = {
        {Op::Sample, 1, {u::Domain::Text, {u::Dialect::Default, u::Dialect::Postgres}}},
        {Op::Sample, 2, {u::Domain::Text, {u::Dialect::Spark, u::Dialect::SparkRtrim}}},
        {Op::Sample, 3, {u::Domain::Binary}}
    };
    static_assert(u::complete(ops, distinct));
    constexpr Candidate missing_pg[] = {
        {Op::Sample, 1, {u::Domain::Text, u::Dialect::Default}}, distinct[1], distinct[2]};
    static_assert(!u::complete(ops, missing_pg));
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Postgres, u::Domain::Text}, missing_pg), std::invalid_argument);
    EXPECT_EQ(u::select(ops[0], 1, {u::Dialect::Postgres, u::Domain::Text}, distinct), 1);
    constexpr Candidate ambiguous[] = {
        {Op::Sample, 1, {u::Domain::Text}}, {Op::Sample, 2, {u::Domain::Text}}, {Op::Sample, 3, {u::Domain::Binary}}
    };
    constexpr Candidate absent_domain[] = {{Op::Sample, 1, {u::Domain::Text}}};
    static_assert(!u::complete(ops, absent_domain));
    constexpr Candidate orphan[] = {distinct[0], distinct[1], distinct[2], {Op::Missing, 1}};
    constexpr Candidate gap[] = {distinct[1], distinct[2]};
    static_assert(!u::complete(ops, ambiguous));
    static_assert(!u::complete(ops, orphan));
    static_assert(!u::complete(ops, gap));
    EXPECT_EQ(u::select(ops[0], 1, {u::Dialect::Default, u::Domain::Text}, distinct), 1);
    EXPECT_EQ(u::select(ops[0], 1, {u::Dialect::Spark, u::Domain::Text}, distinct), 2);
    EXPECT_EQ(u::select(ops[0], 1, {u::Dialect::SparkRtrim, u::Domain::Text}, distinct), 2);
    EXPECT_THROW(u::select(ops[0], 1, {u::Dialect::Default, u::Domain::Text}, gap), std::invalid_argument);
    for (auto dialect : {u::Dialect::Default, u::Dialect::Spark, u::Dialect::Postgres}) {
        EXPECT_EQ(u::select(ops[0], 1, {dialect, u::Domain::Binary}, distinct), 3);
        EXPECT_THROW(u::select(ops[0], 2, {dialect, u::Domain::Text}, distinct), std::invalid_argument);
        EXPECT_THROW(u::select(ops[0], 1, {dialect}, distinct), std::invalid_argument);
        EXPECT_THROW(u::select(ops[0], 1, {dialect, u::Domain::Text}, ambiguous), std::invalid_argument);
    }
}

TEST(NativeLeafContract, ExplicitUtf8BindingRetainsIdentityAndNativeErrorSemantics) {
    d::DuckDB database(nullptr);
    d::Connection baseline(database), spark(database);
    ASSERT_FALSE(spark.Query("SET SESSION dialect_compatibility_mode='SPARK'")->HasError());
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        const c::AnnotatedType text(d::LogicalType::VARCHAR), bytes(d::LogicalType::BLOB);
        const auto evaluate = [](d::Connection &connection, const auto &function, const d::Value &value) {
            auto expression = lemo::restore_native_scalar_function(connection, *function);
            d::DataChunk input;
            input.Initialize(d::Allocator::DefaultAllocator(), {value.type()});
            input.SetChildCardinality(1);
            input.data[0].SetValue(0, value);
            d::Vector output(expression->GetReturnType());
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context, *expression);
                executor.ExecuteExpression(input, output);
            });
            return output.GetValue(0);
        };
        for (auto *session : {&baseline, &spark}) {
            const auto encode = lemo::bind_native_query_builtin(*session, "ENCODE_UTF8", {text});
            const auto decode = lemo::bind_native_query_builtin(*session, "DECODE_UTF8", {bytes});
            const auto generic = lemo::bind_native_scalar_function(*session, "main", "encode", {text});
            EXPECT_FALSE(lemo::native_scalar_selection(*generic));
            EXPECT_FALSE(lemo::is_native_utf8_encoding_function(*generic));
            ASSERT_TRUE(lemo::is_native_utf8_encoding_function(*encode));
            ASSERT_TRUE(lemo::is_native_utf8_decoding_function(*decode));
            const auto selected = lemo::native_scalar_selection(*encode);
            ASSERT_TRUE(selected);
            EXPECT_EQ(selected->logical_name, "ENCODE_UTF8");
            EXPECT_EQ(selected->native_name, "main.encode");
            EXPECT_EQ(selected->kernel, lemo::NativeScalarKernel::Catalog);
            const auto encoded = evaluate(*session, encode, d::Value("你好"));
            EXPECT_EQ(encoded.type(), d::LogicalType::BLOB);
            EXPECT_EQ(evaluate(*session, decode, encoded).GetValue<std::string>(), "你好");
            EXPECT_TRUE(evaluate(*session, encode, d::Value(d::LogicalType::VARCHAR)).IsNull());
            EXPECT_TRUE(evaluate(*session, decode, d::Value(d::LogicalType::BLOB)).IsNull());
            EXPECT_THROW(evaluate(*session, decode, d::Value::BLOB_RAW(std::string_view("\xff", 1))), d::Exception);
            EXPECT_THROW(lemo::bind_native_query_builtin(*session, "ENCODE_UTF8", {bytes}), std::invalid_argument);
            EXPECT_THROW(lemo::bind_native_query_builtin(*session, "DECODE_UTF8", {text}), std::invalid_argument);
            EXPECT_THROW(lemo::bind_native_query_builtin(*session, "LAMBDA_INDEX", {text}), std::invalid_argument);
            EXPECT_THROW(lemo::restore_native_scalar_function(session == &spark ? baseline : spark, *encode),
                std::invalid_argument);
        }
    });
}

TEST(NativeLeafContract, QueryBuiltinsRestoreActualSlotsAndComposedExpressions) {
    d::DuckDB database(nullptr);
    d::Connection baseline(database), spark(database);
    ASSERT_FALSE(spark.Query("SET SESSION dialect_compatibility_mode='SPARK'")->HasError());
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        const c::AnnotatedType text(d::LogicalType::VARCHAR), bytes(d::LogicalType::BLOB), number(d::LogicalType::BIGINT);
        const auto one = d::Value::BIGINT(1);
        for (auto *session : {&baseline, &spark}) {
            const auto evaluate = [&](const auto &function, std::vector<d::Value> values,
                                      const char *logical, lemo::NativeScalarKernel kernel) {
                auto selected = lemo::native_scalar_selection(*function);
                EXPECT_TRUE(selected && selected->logical_name == logical && selected->kernel == kernel);
                auto expression = lemo::restore_native_scalar_function(*session, *function);
                d::vector<d::LogicalType> types;
                for (const auto &value : values) types.push_back(value.type());
                d::DataChunk input;
                input.Initialize(d::Allocator::DefaultAllocator(), types);
                input.SetChildCardinality(1);
                for (size_t i = 0; i < values.size(); ++i) input.data[i].SetValue(0, values[i]);
                d::Vector output(expression->GetReturnType());
                session->context->RunFunctionInTransaction([&] {
                    d::ExpressionExecutor executor(*session->context, *expression);
                    executor.ExecuteExpression(input, output);
                });
                return output.GetValue(0);
            };
            const auto call = [&](const char *name, std::vector<c::AnnotatedType> types, std::vector<d::Value> values) {
                return evaluate(lemo::bind_native_query_builtin(*session, name, types), values, name,
                    lemo::NativeScalarKernel::Catalog);
            };
            EXPECT_EQ(call("HEX", {text}, {d::Value("A")}).ToString(), "41");
            EXPECT_EQ(call("HEX", {bytes}, {call("UNHEX", {text}, {d::Value("41")})}).ToString(), "41");
            EXPECT_EQ(call("HEX", {number}, {d::Value::BIGINT(15)}).ToString(), "F");
            EXPECT_EQ(call("BIN", {number}, {d::Value::BIGINT(5)}).ToString(), "101");
            auto match = lemo::bind_native_query_builtin(*session, "REGEXP_FULL_MATCH", {text, text});
            const auto matches = [&](const char *pattern) {
                return evaluate(match, {d::Value("aa"), d::Value(pattern)}, "REGEXP_FULL_MATCH",
                    lemo::NativeScalarKernel::Catalog).GetValue<bool>();
            };
            EXPECT_TRUE(matches("a+"));
            EXPECT_FALSE(matches("a"));
            const d::Value null_text(d::LogicalType::VARCHAR);
            EXPECT_TRUE(evaluate(match, {null_text, d::Value("a")}, "REGEXP_FULL_MATCH",
                lemo::NativeScalarKernel::Catalog).IsNull());
            EXPECT_TRUE(evaluate(match, {d::Value("a"), null_text}, "REGEXP_FULL_MATCH",
                lemo::NativeScalarKernel::Catalog).IsNull());
            EXPECT_THROW(matches("["), d::InvalidInputException);
            EXPECT_TRUE(matches("a{2}"));
            EXPECT_THROW(lemo::bind_native_query_builtin(*session, "MAKE_DATE", {number, text, number}), std::invalid_argument);
            auto date = call("MAKE_DATE", {number, number, number}, {d::Value::BIGINT(2024), one, one});
            constexpr auto composed = lemo::NativeScalarKernel::Expression;
            EXPECT_EQ(evaluate(lemo::bind_native_spark_date_format(*session), {date}, "FORMAT_SPARK_DATE", composed)
                .ToString(), "2024-01-01");
            EXPECT_EQ(evaluate(lemo::bind_native_date_text_normalization(*session), {d::Value("2024")},
                "NORMALIZE_DATE_TEXT", composed).ToString(), "2024-01-01");
            EXPECT_EQ(evaluate(lemo::bind_native_codepoint_reverse(*session), {d::Value("a好")},
                "REVERSE_CODEPOINTS", composed).ToString(), "好a");
        }
    });
}

TEST(NativeLeafContract, NumericRecipesShareKernelsAcrossDialectsButKeepTheirBindingEnvironment) {
    using K = lemo::NativeScalarKernel;
    d::DuckDB database(nullptr);
    d::Connection baseline(database), spark(database);
    ASSERT_FALSE(spark.Query("SET SESSION dialect_compatibility_mode='SPARK'")->HasError());
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        const auto bind = [](d::Connection &connection, const char *name, const d::LogicalType &type) {
            return lemo::bind_native_scalar_function(connection, "main", name,
                {c::AnnotatedType(type), c::AnnotatedType(type)});
        };
        for (auto *connection : {&baseline, &spark}) {
            ASSERT_FALSE(connection->Query("SET SESSION ieee_floating_point_ops=true")->HasError());
            ASSERT_FALSE(connection->Query("SET SESSION error_on_division_by_zero=false")->HasError());
            const auto verify = [&](const char *name, const d::LogicalType &type, const char *logical, K kernel) {
                const auto function = bind(*connection, name, type);
                const auto selected = lemo::native_scalar_selection(*function);
                ASSERT_TRUE(selected);
                EXPECT_EQ(selected->logical_name, logical);
                EXPECT_EQ(selected->native_name, std::string("main.") + name);
                EXPECT_EQ(selected->kernel, kernel);
                EXPECT_NO_THROW(lemo::restore_native_scalar_function(*connection, *function));
            };
            verify("%", d::LogicalType::BIGINT, "REMAINDER", K::IntegralNull);
            verify("mod", d::LogicalType::BIGINT, "REMAINDER", K::IntegralNull);
            const auto mixed = lemo::bind_native_scalar_function(*connection, "MAIN", "MoD",
                {c::AnnotatedType(d::LogicalType::DECIMAL(38, 0)), c::AnnotatedType(d::LogicalType::DECIMAL(38, 38))});
            const auto choice = lemo::native_scalar_selection(*mixed);
            ASSERT_TRUE(choice);
            EXPECT_EQ(choice->native_name, "main.mod");
            EXPECT_EQ(choice->kernel, K::DecimalNull);
            EXPECT_THROW(lemo::restore_native_scalar_function(*connection, *mixed), std::invalid_argument);
            verify("%", d::LogicalType::DOUBLE, "REMAINDER", K::FloatingIEEE);
            verify("/", d::LogicalType::DOUBLE, "DIVIDE", K::FloatingIEEE);
            verify("//", d::LogicalType::BIGINT, "INTEGRAL_DIVIDE", K::IntegralNull);
            verify("%", d::LogicalType::DECIMAL(12, 2), "REMAINDER", K::DecimalNull);
            ASSERT_FALSE(connection->Query("SET SESSION ieee_floating_point_ops=false")->HasError());
            verify("%", d::LogicalType::DOUBLE, "REMAINDER", K::FloatingNull);
            ASSERT_FALSE(connection->Query("SET SESSION error_on_division_by_zero=true")->HasError());
            verify("%", d::LogicalType::DOUBLE, "REMAINDER", K::FloatingError);
            verify("%", d::LogicalType::BIGINT, "REMAINDER", K::IntegralError);
            EXPECT_FALSE(lemo::native_scalar_selection(*bind(*connection, "+", d::LogicalType::BIGINT)));
        }
        const auto left = bind(baseline, "%", d::LogicalType::BIGINT);
        const auto right = bind(spark, "%", d::LogicalType::BIGINT);
        auto a = lemo::restore_native_scalar_function(baseline, *left);
        auto b = lemo::restore_native_scalar_function(spark, *right);
        using Execute = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
        const auto execute = [](const d::Expression &expression) -> Execute {
            const auto &callbacks = expression.Cast<d::BoundFunctionExpression>().Function().GetCallbacks();
            const auto target = callbacks.function.target<Execute>();
            return target ? *target : nullptr;
        };
        ASSERT_NE(execute(*a), nullptr);
        EXPECT_EQ(execute(*a), execute(*b));
        EXPECT_THROW(lemo::restore_native_scalar_function(spark, *left), std::invalid_argument);
        EXPECT_THROW(lemo::restore_native_scalar_function(baseline, *right), std::invalid_argument);
        ASSERT_FALSE(baseline.Query("SET SESSION error_on_division_by_zero=false")->HasError());
        const auto nullable = bind(baseline, "%", d::LogicalType::BIGINT);
        auto other = lemo::restore_native_scalar_function(baseline, *nullable);
        ASSERT_NE(execute(*other), nullptr);
        EXPECT_NE(execute(*a), execute(*other));
    });
}

TEST(NativeLeafContract, ScalarEvalCompilationKeepsArgumentsInOneNativeProjectionLayer) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", d::LogicalType::BIGINT, true);
        const e::SparkPlan::Attributes columns{key};
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, columns);
        auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {c::AnnotatedType(d::LogicalType::BIGINT)});
        auto udf = c::NodeFactory<c::NativeScalarUDF>::make(access, "native_abs", function, function->result_type(),
            c::Expression::Children{key}, function->deterministic());
        auto eval = c::NodeFactory<e::native_scalar::NativeScalarEvalExec>::make(access,
            e::native_scalar::NativeScalarEvalExec::UDFs{udf}, e::SparkPlan::Attributes{udf->result_attribute()}, child);
        uint64_t next_index = 17011;
        const auto allocate = [&] { return d::TableIndex(next_index++); };
        auto native = lemo::compile_native_scalar_eval(connection, eval,
            lemo::compile_native_empty_output(columns, d::TableIndex(17010)), allocate);
        ASSERT_TRUE(native);
        EXPECT_EQ(next_index, 17014U);
        ASSERT_EQ(native->types.size(), 2U);
        EXPECT_EQ(native->types[0], d::LogicalType::BIGINT);
        EXPECT_EQ(native->types[1], d::LogicalType::BIGINT);
        ASSERT_EQ(native->children.size(), 1U);
        const auto &body = *native->children[0];
        ASSERT_EQ(body.expressions.size(), 3U);
        ASSERT_EQ(body.expressions[2]->GetExpressionClass(), d::ExpressionClass::BOUND_FUNCTION);
        const auto &call = body.expressions[2]->Cast<d::BoundFunctionExpression>();
        ASSERT_EQ(call.GetChildren().size(), 1U);
        ASSERT_EQ(call.GetChildren()[0]->GetExpressionClass(), d::ExpressionClass::BOUND_COLUMN_REF);
        EXPECT_EQ(call.GetChildren()[0]->Cast<d::BoundColumnRefExpression>().Binding(),
            d::ColumnBinding(d::TableIndex(17011), d::ProjectionIndex(1)));
        ASSERT_EQ(body.children.size(), 1U);
        const auto &arguments = *body.children[0];
        ASSERT_EQ(arguments.expressions.size(), 2U);
        EXPECT_EQ(native->expressions[1]->Cast<d::BoundColumnRefExpression>().Binding(),
            d::ColumnBinding(d::TableIndex(17012), d::ProjectionIndex(2)));
        // The bound argument and function remain native AST nodes. No value is
        // evaluated, and only original inputs and final UDF results escape.
        const auto before_refusal = next_index;
        EXPECT_THROW(lemo::compile_native_scalar_eval(connection, eval,
            lemo::compile_native_empty_output({}, d::TableIndex(17010)), allocate), std::invalid_argument);
        EXPECT_EQ(next_index, before_refusal);
    });
}

TEST(NativeLeafContract, ScalarEvalChainsShareMaterializedInputsAndHideIntermediateResults) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", d::LogicalType::BIGINT, true);
        const e::SparkPlan::Attributes columns{key};
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, columns);
        auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {c::AnnotatedType(d::LogicalType::BIGINT)});
        const auto udf = [&](c::Expression::Ptr argument) {
            return c::NodeFactory<c::NativeScalarUDF>::make(access, "native_abs", function, function->result_type(),
                c::Expression::Children{argument}, function->deterministic());
        };
        auto inner = udf(key); auto outer = udf(inner); auto sibling = udf(key);
        auto eval = c::NodeFactory<e::native_scalar::NativeScalarEvalExec>::make(access,
            e::native_scalar::NativeScalarEvalExec::UDFs{outer, sibling},
            e::SparkPlan::Attributes{outer->result_attribute(), sibling->result_attribute()}, child);
        const auto layout = eval->input_layout();
        ASSERT_EQ(layout.inputs.size(), 1U);
        ASSERT_EQ(layout.chains.size(), 2U);
        ASSERT_EQ(layout.chains[0].functions.size(), 2U);
        ASSERT_EQ(layout.chains[1].functions.size(), 1U);
        ASSERT_EQ(layout.arguments[0].size(), 1U); ASSERT_EQ(layout.arguments[1].size(), 1U);
        EXPECT_EQ(layout.arguments[0][0].offset, layout.arguments[1][0].offset);
        uint64_t next = 17101;
        auto native = lemo::compile_native_scalar_eval(connection, eval,
            lemo::compile_native_empty_output(columns, d::TableIndex(17100)), [&] { return d::TableIndex(next++); });
        ASSERT_TRUE(native);
        EXPECT_EQ(next, 17106U);
        ASSERT_EQ(native->types.size(), 3U);
        EXPECT_EQ(native->expressions[1]->Cast<d::BoundColumnRefExpression>().Binding(),
            d::ColumnBinding(d::TableIndex(17104), d::ProjectionIndex(3)));
        EXPECT_EQ(native->expressions[2]->Cast<d::BoundColumnRefExpression>().Binding(),
            d::ColumnBinding(d::TableIndex(17104), d::ProjectionIndex(4)));
        // Trace the original parameter binding rather than evaluating any UDF.
        const auto &last = *native->children[0];
        const auto &second = *last.children[0];
        const auto &first = *second.children[0];
        const auto &arguments = *first.children[0];
        ASSERT_EQ(arguments.expressions.size(), 2U);
        const auto &outer_call = second.expressions.back()->Cast<d::BoundFunctionExpression>();
        EXPECT_EQ(outer_call.GetChildren()[0]->Cast<d::BoundColumnRefExpression>().Binding(),
            d::ColumnBinding(d::TableIndex(17102), d::ProjectionIndex(2)));
    });
}

TEST(NativeLeafContract, ScalarEvalRejectsUnqualifiedArgumentMappingAndFabricatedDeterminism) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    e::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", d::LogicalType::BIGINT, true);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{key});
        auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {c::AnnotatedType(d::LogicalType::BIGINT)});
        const auto refuses = [&](c::Expression::Ptr argument, bool deterministic, const char *reason) {
            auto udf = c::NodeFactory<c::NativeScalarUDF>::make(access, "native_abs", function, function->result_type(),
                c::Expression::Children{argument}, deterministic);
            auto eval = c::NodeFactory<e::native_scalar::NativeScalarEvalExec>::make(access,
                e::native_scalar::NativeScalarEvalExec::UDFs{udf}, e::SparkPlan::Attributes{udf->result_attribute()}, child);
            try { (void)lemo::native_project_view(eval); FAIL() << "expected refusal: " << reason; }
            catch (const std::invalid_argument &error) {
                EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
            }
        };
        auto named = c::NodeFactory<c::NamedArgumentExpression>::make(access, "value", key);
        refuses(named, function->deterministic(), "named arguments require a qualified native parameter mapping");
        auto text = c::NodeFactory<c::AttributeReference>::make(access, "text", d::LogicalType::VARCHAR, true);
        refuses(text, function->deterministic(), "native argument type requires rebinding");
        refuses(key, !function->deterministic(), "native result type or determinism differs");
    });
}
}
