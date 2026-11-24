#include "cspark/native_planning/catalyst_least.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "../planning_fixture.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>

// Spark 4.0.1 arithmetic.scala1191-1264 / ArithmeticExpressionSuite590-648;
// DuckDB2.0.0 fixed core_functions least.cpp owns every value calculation.
namespace {
using namespace cspark::catalyst;
using Expr = Expression::Ptr;
using cspark::test::planning_node;
using cspark::test::planning_cast;
template<class View> auto snapshot(const View &view) { return std::vector<typename View::Ptr>(view.begin(), view.end()); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *part) {
    try { action(); } catch (const std::exception &e) {
        check(std::string(e.what()).find(part) != std::string::npos, "unexpected rejection"); return;
    }
    throw std::runtime_error("expected rejection");
}
auto literal(int n) { return planning_node<Literal>(duckdb::Value::INTEGER(n)); }
struct Fixture {
    duckdb::DuckDB database{nullptr};
    duckdb::Connection connection{database};
    AttributePtr a = planning_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq({a})};
    auto bind(Expression::Children children) { return cspark::bind_native_least(connection, planning_node<Least>(std::move(children))); }
};
void contracts() {
    Fixture f;
    auto n = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto raw = planning_node<Least>(Expression::Children{literal(7), n, literal(3)});
    check(raw->foldable() && !raw->nullable() && !raw->resolved() && !raw->deterministic() && raw->throwable(),
        "source foldable/nullable are structural; unbound native qualification stays conservative");
    auto bound = cspark::bind_native_least(f.connection, raw);
    check(bound->resolved() && bound->deterministic() && !bound->throwable() && !bound->nullable(), "real native INTEGER facts");
    check(snapshot(bound->children()) == snapshot(raw->children()) && !raw->native_binding(), "binding preserves input identity and original tree");
    check(f.compiler.evaluate_constant(bound).GetValue<int32_t>() == 3, "n-ary native NULL skipping");
    check(f.bind({n,n})->nullable() && f.compiler.evaluate_constant(f.bind({n,n})).IsNull(), "all NULL produces NULL");
    auto attribute = f.bind({n,f.a});
    check(!attribute->foldable() && !attribute->nullable() && attribute->resolved(), "nonnullable/nonfoldable input facts");
    rejects([&] { bound->with_new_children({literal(9),literal(2)}); }, "Incorrect number of children");
    auto altered = planning_node<Least>(Expression::Children{literal(9),literal(2),literal(8),literal(4)}, bound->native_binding());
    check(altered->binding_matches_input() && f.compiler.evaluate_constant(altered).GetValue<int32_t>() == 2,
        "homogeneous type facts survive arity change; compiler rebinds every slot");
    auto bad_type = bound->with_new_children({planning_node<Literal>(duckdb::Value::BIGINT(1)),literal(2),literal(3)});
    check(!bad_type->resolved(), "changed type invalidates facts");
    rejects([&] { f.compiler.compile(bad_type); }, "resolved");
    rejects([&] { planning_node<Least>(Expression::Children{})->check_input_data_types(); }, "WRONG_NUM_ARGS");
    rejects([&] { planning_node<Least>(Expression::Children{literal(1)})->check_input_data_types(); }, "WRONG_NUM_ARGS");
    check(planning_node<Least>(Expression::Children{literal(1),planning_node<Literal>(duckdb::Value::BIGINT(2))})->check_input_data_types().message == "DATA_DIFF_TYPES", "source mixed type diagnostic");
    rejects([&] { f.bind({planning_node<Literal>(duckdb::Value::DOUBLE(1)),planning_node<Literal>(duckdb::Value::DOUBLE(2))}); }, "exact INTEGER");
    rejects([&] { cspark::bind_native_least(f.connection, {}); }, "null");
    auto stale = *bound->native_binding(); stale.can_throw = !stale.can_throw;
    rejects([&] { f.compiler.compile(bound->with_native_binding(stale)); }, "environment changed");
    auto failing = f.compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(duckdb::Value("bad")),duckdb::LogicalType::INTEGER));
    auto eager = f.bind({literal(-100), n, failing});
    check(eager->foldable() && eager->throwable(), "child errors included in native descriptor");
    rejects([&] { f.compiler.evaluate_constant(eager); }, "convert");
    auto nested = f.bind({literal(9),f.bind({literal(3),literal(9)}),literal(7)});
    auto flat = f.bind({literal(7),literal(9),literal(9),literal(3)});
    auto canonical = planning_cast<const Least>(nested->canonicalized());
    check(canonical && canonical->children().size() == 4 && canonical->resolved(), "canonical uses n-ary Least, retains duplicates and native type qualification");
    check(nested->semantic_equals(*flat) && nested->canonicalized()->hash_code() == flat->canonicalized()->hash_code(), "source flatten and hash ordering independent of grouping/permutation");
    check(f.compiler.evaluate_constant(canonical).GetValue<int32_t>() == 3 && nested->children().size() == 3,
        "canonical arity compiles natively; execution input tree unchanged");
    auto project_name = f.a->with_name("renamed");
    check(f.bind({f.a,literal(3)})->semantic_equals(*f.bind({literal(3),project_name})), "leaf canonicalization preserves ExprId identity");
}
void native_rows() {
    Fixture f;
    auto rows = f.connection.Query("VALUES (5::INTEGER,2::INTEGER,2::INTEGER),(NULL,3,3),(4,NULL,4),(NULL,NULL,NULL),(-7,9,-7)");
    if (rows->HasError()) rows->ThrowError();
    auto batch = rows->Fetch();
    auto a = planning_node<AttributeReference>("left",duckdb::LogicalType::INTEGER);
    auto b = planning_node<AttributeReference>("right",duckdb::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(f.connection,AttributeSeq({a,b}));
    auto logical = cspark::bind_native_least(f.connection,planning_node<Least>(Expression::Children{b,a,b}));
    duckdb::DataChunk input;
    input.Initialize(duckdb::Allocator::DefaultAllocator(),{duckdb::LogicalType::INTEGER,duckdb::LogicalType::INTEGER});
    input.SetChildCardinality(batch->size());
    for (duckdb::idx_t row = 0; row < batch->size(); ++row)
        for (duckdb::idx_t col = 0; col < 2; ++col) input.data[col].SetValue(row,batch->GetValue(col,row));
    auto native = compiler.compile(logical);
    f.connection.context->RunFunctionInTransaction([&] {
        duckdb::ExpressionExecutor executor(*f.connection.context,*native);
        duckdb::Vector output(duckdb::LogicalType::INTEGER);
        executor.ExecuteExpression(input,output);
        for (duckdb::idx_t row = 0; row < batch->size(); ++row)
            check(duckdb::Value::NotDistinctFrom(output.GetValue(row),batch->GetValue(2,row)),
                "real vector execution retains bound column slot mapping, NULLs and repeated inputs");
    });
}
int resolve_calls = 0;
void unknown_resolver(duckdb::ResolveScalarFunctionTypesInput &) { ++resolve_calls; throw std::runtime_error("unknown callback ran"); }
void identity_guard() {
    Fixture f;
    auto frozen = f.bind({literal(7),literal(3)});
    decltype(std::declval<duckdb::ScalarFunctionCatalogEntry>().functions.functions) saved;
    const auto catalog_entry = [&]() -> duckdb::ScalarFunctionCatalogEntry & {
        return duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*f.connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("least")));
    };
    f.connection.context->RunFunctionInTransaction([&] {
        auto &entry = catalog_entry(); saved = entry.functions.functions;
        entry.functions.ApplyToFunctions([](auto &function) { function.SetResolveTypesCallback(unknown_resolver); });
    });
    const auto restore = [&] { f.connection.context->RunFunctionInTransaction([&] { catalog_entry().functions.functions = std::move(saved); }); };
    try { rejects([&] { f.compiler.compile(frozen); }, "fixed native builtin"); }
    catch (...) { restore(); throw; }
    restore();
    check(resolve_calls == 0 && f.compiler.evaluate_constant(frozen).GetValue<int32_t>() == 3,
        "unknown builtin rejected before callback; restored catalog usable");
}
void independent_engine() {
    cspark::execution::PlanningBorrow<const Least> portable;
    cspark::NativeExpressionSnapshot snapshot;
    {
        Fixture producer;
        portable = producer.bind({literal(5),literal(-2),literal(9)});
        snapshot = cspark::snapshot_native_expression(producer.connection,*producer.compiler.compile(portable));
    }
    Fixture consumer;
    check(consumer.compiler.evaluate_constant(portable).GetValue<int32_t>() == -2, "metadata descriptor rebinds after producer destroyed");
    auto restored = cspark::restore_native_expression(consumer.connection,snapshot);
    check(cspark::evaluate_native_constant(consumer.connection,*restored).GetValue<int32_t>() == -2, "native definition restored in independent engine");
}
}
int main() {
    try {
        cspark::execution::PlanningHeapHost host;
        host.invoke([](cspark::execution::PlanningOwnerAccess &) { contracts(); native_rows(); identity_guard(); independent_engine(); });
        host.close();
        std::cout << "Least contracts passed" << std::endl; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << std::endl; return 1; }
}
