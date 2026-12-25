#include "gtest_runner.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <iostream>
#include <cstring>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/appender.hpp>

namespace {
namespace d = duckdb;
using namespace lemo;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + message);
}
d::unique_ptr<d::Expression> constant(d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); }
void independent_binding() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    d::vector<d::unique_ptr<d::Expression>> args;
    args.push_back(constant(d::Value::INTEGER(2)));
    args.push_back(constant(d::Value::BIGINT(3)));
    auto sum = bind_native_scalar(connection, "main", "+", std::move(args), true);
    const auto facts = native_expression_properties(*sum);
    check(facts.type == d::LogicalType::BIGINT && facts.foldable && facts.consistent && !facts.volatile_expression, "native overload/type and constant facts");
    check(evaluate_native_constant(connection, *sum).GetValue<int64_t>() == 5, "engine evaluates scalar constant without global planning");
    auto input = d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::INTEGER, 0);
    check(!native_expression_properties(*input).foldable, "input dependence retained");
    rejects([&] { evaluate_native_constant(connection, *input); }, "deterministic constant");
    auto random = bind_native_scalar(connection, "main", "random", {});
    check(native_expression_properties(*random).volatile_expression, "native volatility fact");
    rejects([&] { evaluate_native_constant(connection, *random); }, "deterministic constant");
    auto now = bind_native_scalar(connection, "main", "now", {});
    rejects([&] { evaluate_native_constant(connection, *now); }, "deterministic constant");
    auto cast = bind_native_cast(connection, constant(d::Value("bad")), d::LogicalType::INTEGER);
    rejects([&] { evaluate_native_constant(connection, *cast); }, "Could not convert");
    auto try_cast = bind_native_cast(connection, constant(d::Value("bad")), d::LogicalType::INTEGER, true);
    check(evaluate_native_constant(connection, *try_cast).IsNull(), "TRY_CAST behavior remains native");
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DECIMAL(12, 2), 0));
    auto aggregate = bind_native_aggregate(connection, "main", "sum", std::move(arguments));
    check(aggregate->GetReturnType() == d::LogicalType::DECIMAL(38, 2), "aggregate overload remains native");
    auto state = export_native_aggregate_state(connection, std::move(aggregate));
    check(state->GetReturnType().IsAggregateState(), "aggregate state definition remains native");
    rejects([&] { bind_native_scalar(connection, "main", "__missing_semantic_function", {}); }, "does not exist");
    rejects([&] { bind_native_cast(connection, nullptr, d::LogicalType::INTEGER); }, "input is missing");
}
void unpivot_type_binding() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const std::vector<std::vector<d::LogicalType>> groups{
        {d::LogicalType::INTEGER, d::LogicalType::BIGINT},
        {d::LogicalType::DECIMAL(2,1), d::LogicalType::DECIMAL(3,2)},
        {d::LogicalType::SQLNULL, d::LogicalType::INTEGER},
        {d::LogicalType::BOOLEAN, d::LogicalType::INTEGER},
        {d::LogicalType::DATE, d::LogicalType::TIMESTAMP},
        {d::LogicalType::LIST(d::LogicalType::INTEGER), d::LogicalType::LIST(d::LogicalType::BIGINT)},
        {d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}}), d::LogicalType::STRUCT({{"n", d::LogicalType::BIGINT}})},
        {d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER), d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::BIGINT)},
        {d::LogicalType::INTEGER, d::LogicalType::DECIMAL(4,2), d::LogicalType::DOUBLE}
    };
    const auto native_bound_type = [&](const std::vector<d::LogicalType> &types) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &type : types) arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
        auto function = bind_native_scalar(connection, "main", "unpivot_list", std::move(arguments));
        return d::ListType::GetChildType(function->GetReturnType());
    };
    for (const auto &types : groups) {
        const auto common = find_native_unpivot_type(connection, types);
        check(common && common->EqualsIncludingCollation(native_bound_type(types)), "type-only common type agrees with engine's actual unpivot_list binder");
    }
    check(!find_native_unpivot_type(connection, {d::LogicalType::INTEGER, d::LogicalType::VARCHAR}), "incompatible native inputs return no common type");
    rejects([&] { native_bound_type({d::LogicalType::INTEGER, d::LogicalType::VARCHAR}); }, "Cannot unpivot");
    rejects([&] { find_native_unpivot_type(connection, {d::LogicalType::INVALID}); }, "incomplete");
    auto empty = find_native_unpivot_type(connection, {});
    check(empty && empty->EqualsIncludingCollation(native_bound_type({})), "native zero-argument normalization");
    auto settings = connection.Query("SET old_implicit_casting=true");
    check(!settings->HasError(), "isolated test connection accepts native setting");
    auto legacy = find_native_unpivot_type(connection, {d::LogicalType::INTEGER, d::LogicalType::VARCHAR});
    check(legacy && legacy->EqualsIncludingCollation(native_bound_type({d::LogicalType::INTEGER, d::LogicalType::VARCHAR})), "native session cast settings remain authoritative");
}

void grouping_key_preparation() {
    d::DuckDB database(nullptr); d::Connection con(database);
    const auto query = [&](const std::string &sql) {
        auto result = con.Query(sql); result->Complete();
        if (result->HasError()) result->ThrowError();
        return result;
    };
    const auto pair = [&](const d::LogicalType &type, d::Value first, d::Value second, bool representative,
        const std::string &sql_type) {
        auto original = d::make_uniq<d::BoundReferenceExpression>(type,0);
        auto prepared = prepare_native_grouping_key(con, original->Copy());
        check(prepared.requires_representative == representative, "native grouping reports representative requirement");
        check(native_direct_hash_key(con, type) == !representative,
            "raw Hash admission follows effective grouping preparation");
        if (type.id() == d::LogicalTypeId::VARCHAR) {
            auto ordered = prepare_native_order_key(con, original->Copy());
            check(ordered->Equals(*prepared.key), "ORDER BY and GROUP BY agree on the text key before NULL ordering");
        }
        d::DataChunk batch; batch.Initialize(d::Allocator::DefaultAllocator(), {type});
        batch.SetChildCardinality(2); batch.data[0].SetValue(0,first); batch.data[0].SetValue(1,second);
        d::Vector keys(prepared.key->GetReturnType());
        con.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor evaluator(*con.context,*prepared.key); evaluator.ExecuteExpression(batch,keys);
        });
        d::Vector hashes(d::LogicalType::HASH);
        d::VectorOperations::Hash(keys,hashes,2);
        check(hashes.GetValue(0).GetValue<uint64_t>() == hashes.GetValue(1).GetValue<uint64_t>(),
            "equal native grouping keys receive equal native routing hashes");
        query("CREATE OR REPLACE TABLE group_keys(k " + sql_type + ")");
        { d::Appender appender(con,"group_keys"); appender.AppendDataChunk(batch); appender.Close(); }
        auto groups=query("SELECT count(*) FROM (SELECT k FROM group_keys GROUP BY k)");
        check(groups->Collection().GetValue(0,0).GetValue<int64_t>() == 1,
            "actual native GROUP BY agrees with prepared key equivalence");
    };
    uint64_t nan_bits1=0x7ff8000000000001ULL,nan_bits2=0xfff8000000000002ULL;
    double nan1,nan2; std::memcpy(&nan1,&nan_bits1,sizeof(nan1)); std::memcpy(&nan2,&nan_bits2,sizeof(nan2));
    pair(d::LogicalType::DOUBLE,d::Value::DOUBLE(nan1),d::Value::DOUBLE(nan2),false,"DOUBLE");
    pair(d::LogicalType::DOUBLE,d::Value::DOUBLE(-0.0),d::Value::DOUBLE(0.0),false,"DOUBLE");
    pair(d::LogicalType::FLOAT,d::Value::FLOAT(-0.0f),d::Value::FLOAT(0.0f),false,"FLOAT");
    const auto list=d::LogicalType::LIST(d::LogicalType::DOUBLE);
    pair(list,d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(nan1),d::Value(d::LogicalType::DOUBLE)}),
        d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(nan2),d::Value(d::LogicalType::DOUBLE)}),false,"DOUBLE[]");
    const auto structure=d::LogicalType::STRUCT({{"x",d::LogicalType::DOUBLE}});
    pair(structure,d::Value::STRUCT(structure,{d::Value::DOUBLE(-0.0)}),
        d::Value::STRUCT(structure,{d::Value::DOUBLE(0.0)}),false,"STRUCT(x DOUBLE)");
    pair(d::LogicalType::DOUBLE,d::Value(d::LogicalType::DOUBLE),d::Value(d::LogicalType::DOUBLE),false,"DOUBLE");
    pair(d::LogicalType::VARCHAR_COLLATION("nocase"),d::Value("Z"),d::Value("z"),true,"VARCHAR COLLATE nocase");
    query("SET default_collation='nocase'");
    pair(d::LogicalType::VARCHAR,d::Value("Z"),d::Value("z"),true,"VARCHAR");
    check(native_direct_hash_key(con, d::LogicalType::VARCHAR_COLLATION("binary")),
        "explicit binary comparison overrides a nocase default");
    check(native_direct_hash_key(con, d::LogicalType::BLOB),
        "prepared binary Join keys must not inherit text collation");
    const auto nested_text=d::LogicalType::STRUCT({{"x",d::LogicalType::VARCHAR}});
    pair(nested_text,d::Value::STRUCT(nested_text,{d::Value("Z")}),
        d::Value::STRUCT(nested_text,{d::Value("z")}),true,"STRUCT(x VARCHAR)");
    query("SET default_collation=''");
    auto untouched=d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DOUBLE,0);
    auto result=prepare_native_grouping_key(con,untouched->Copy());
    check(!result.requires_representative && result.key->Equals(*untouched),
        "floating grouping retains original expression; native hash owns normalization");
    rejects([&]{prepare_native_grouping_key(con,nullptr);},"missing or incomplete");
}

}

TEST(DuckdbSemantics, GroupingKeyPreparation) {
    grouping_key_preparation();
}

TEST(DuckdbSemantics, UnpivotTypeBinding) {
    unpivot_type_binding();
}

TEST(DuckdbSemantics, IndependentBinding) {
    independent_binding();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
