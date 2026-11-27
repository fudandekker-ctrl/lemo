#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>

// Spark 4.0.1 arithmetic.scala1191-1264 / ArithmeticExpressionSuite590-648;
// DuckDB2.0.0 fixed core_functions least.cpp owns every value calculation.
namespace {
using namespace lemo::catalyst;
using Expr = Expression::Ptr;
using lemo::test::planning_node;
using lemo::test::planning_cast;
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
    lemo::CatalystExpressionCompiler compiler{connection, AttributeSeq({a})};
    auto bind(Expression::Children children) { return lemo::bind_native_least(connection, planning_node<Least>(std::move(children))); }
};
void contracts() {
    Fixture f;
    auto n = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto raw = planning_node<Least>(Expression::Children{literal(7), n, literal(3)});
    check(raw->foldable() && !raw->nullable() && !raw->resolved() && !raw->deterministic() && raw->throwable(),
        "source foldable/nullable are structural; unbound native qualification stays conservative");
    auto bound = lemo::bind_native_least(f.connection, raw);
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
    auto floating=f.bind({planning_node<Literal>(duckdb::Value::DOUBLE(1)),planning_node<Literal>(duckdb::Value::DOUBLE(2))});
    check(floating->resolved() && f.compiler.evaluate_constant(floating).GetValue<double>()==1,
        "fixed native DOUBLE family now binds without granting INTEGER canonical reordering");
    auto x=planning_node<AttributeReference>("x",duckdb::LogicalType::DOUBLE),y=planning_node<AttributeReference>("y",duckdb::LogicalType::DOUBLE);
    auto ordered=f.bind({x,f.bind({y,x})});
    const auto floating_canonical=planning_cast<const Least>(ordered->canonicalized());
    check(floating_canonical && floating_canonical->children().size()==2 && !ordered->semantic_equals(*f.bind({y,x,x})),
        "new native domains keep grouping and operand order in canonical identity");
    rejects([&] { lemo::bind_native_least(f.connection, {}); }, "null");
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
void greatest_contracts() {
    Fixture f;
    const auto bind=[&](Expression::Children children) {return lemo::bind_native_greatest(f.connection,planning_node<Greatest>(std::move(children)));};
    const auto n=planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    const auto bound=bind({literal(7),n,literal(3)});
    check(bound->resolved() && bound->foldable() && !bound->nullable() && f.compiler.evaluate_constant(bound).GetValue<int32_t>()==7,
        "Greatest preserves its own source class and native maximum/NULL semantics");
    check(bind({n,n})->nullable() && f.compiler.evaluate_constant(bind({n,n})).IsNull(),"Greatest all-NULL result");
    check(!bound->semantic_equals(*f.bind({literal(7),n,literal(3)})),"shared type-only facts cannot erase Greatest/Least operator identity");
    const auto nested=bind({literal(9),bind({literal(3),literal(9)}),literal(7)});
    const auto flat=bind({literal(7),literal(9),literal(9),literal(3)});
    const auto canonical=planning_cast<const Greatest>(nested->canonicalized());
    check(canonical && canonical->children().size()==4 && nested->semantic_equals(*flat) &&
        f.compiler.evaluate_constant(canonical).GetValue<int32_t>()==9,"Greatest INTEGER canonicalization gathers only its own class");
    const auto mixed_operator=bind({literal(9),f.bind({literal(3),literal(9)})});
    check(planning_cast<const Greatest>(mixed_operator->canonicalized())->children().size()==2,"Greatest cannot flatten a nested Least");
    const auto x=planning_node<AttributeReference>("x",duckdb::LogicalType::DOUBLE),y=planning_node<AttributeReference>("y",duckdb::LogicalType::DOUBLE);
    const auto ordered=bind({x,bind({y,x})});
    check(planning_cast<const Greatest>(ordered->canonicalized())->children().size()==2 && !ordered->semantic_equals(*bind({y,x,x})),
        "Greatest non-INTEGER binding preserves order/grouping in canonical identity");
    auto stale=*bound->native_binding();stale.can_throw=!stale.can_throw;
    rejects([&]{(void)f.compiler.compile(bound->with_native_binding(stale));},"environment changed");
    rejects([&]{(void)lemo::bind_native_greatest(f.connection,{});},"null");
    rejects([&]{planning_node<Greatest>(Expression::Children{})->check_input_data_types();},"WRONG_NUM_ARGS");
    rejects([&]{planning_node<Greatest>(Expression::Children{literal(1)})->check_input_data_types();},"WRONG_NUM_ARGS");
}
void native_rows() {
    Fixture f;
    auto rows = f.connection.Query("VALUES (5::INTEGER,2::INTEGER,2::INTEGER),(NULL,3,3),(4,NULL,4),(NULL,NULL,NULL),(-7,9,-7)");
    if (rows->HasError()) rows->ThrowError();
    auto batch = rows->Fetch();
    auto a = planning_node<AttributeReference>("left",duckdb::LogicalType::INTEGER);
    auto b = planning_node<AttributeReference>("right",duckdb::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(f.connection,AttributeSeq({a,b}));
    auto logical = lemo::bind_native_least(f.connection,planning_node<Least>(Expression::Children{b,a,b}));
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
void identity_guard(bool greatest=false) {
    Fixture f;
    Expression::Ptr frozen=greatest?Expression::Ptr(lemo::bind_native_greatest(f.connection,planning_node<Greatest>(Expression::Children{literal(7),literal(3)}))):Expression::Ptr(f.bind({literal(7),literal(3)}));
    decltype(std::declval<duckdb::ScalarFunctionCatalogEntry>().functions.functions) saved;
    const auto catalog_entry = [&]() -> duckdb::ScalarFunctionCatalogEntry & {
        return duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*f.connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier(greatest?"greatest":"least")));
    };
    f.connection.context->RunFunctionInTransaction([&] {
        auto &entry = catalog_entry(); saved = entry.functions.functions;
        entry.functions.ApplyToFunctions([](auto &function) { function.SetResolveTypesCallback(unknown_resolver); });
    });
    const auto restore = [&] { f.connection.context->RunFunctionInTransaction([&] { catalog_entry().functions.functions = std::move(saved); }); };
    try { rejects([&] { f.compiler.compile(frozen); }, "fixed native builtin"); }
    catch (...) { restore(); throw; }
    restore();
    check(resolve_calls == 0 && f.compiler.evaluate_constant(frozen).GetValue<int32_t>() == (greatest?7:3),
        "unknown builtin rejected before callback; restored catalog usable");
}
void independent_engine() {
    lemo::execution::PlanningBorrow<const Least> portable;
    lemo::NativeExpressionSnapshot snapshot;
    {
        Fixture producer;
        portable = producer.bind({literal(5),literal(-2),literal(9)});
        snapshot = lemo::snapshot_native_expression(producer.connection,*producer.compiler.compile(portable));
    }
    Fixture consumer;
    check(consumer.compiler.evaluate_constant(portable).GetValue<int32_t>() == -2, "metadata descriptor rebinds after producer destroyed");
    auto restored = lemo::restore_native_expression(consumer.connection,snapshot);
    check(lemo::evaluate_native_constant(consumer.connection,*restored).GetValue<int32_t>() == -2, "native definition restored in independent engine");
}
}
int main() {
    try {
        lemo::execution::PlanningHeapHost host;
        host.invoke([](lemo::execution::PlanningOwnerAccess &) { contracts(); greatest_contracts(); native_rows(); identity_guard(); identity_guard(true); independent_engine(); });
        host.close();
        std::cout << "Least/Greatest contracts passed" << std::endl; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << std::endl; return 1; }
}
