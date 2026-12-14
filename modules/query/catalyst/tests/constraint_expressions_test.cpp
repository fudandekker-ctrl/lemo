#include "gtest_runner.hpp"
// Fixed Spark 4.0.1 commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// constraintExpressions.scala:24-30,66-69. These tests cover the permanent
// transparent marker, not NormalizeNaNAndZero or NormalizeFloatingNumbers.
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <cmath>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Expr = c::Expression::Ptr;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + message);
}
auto marked(Expr child) { return planning_node<c::KnownFloatingPointNormalized>(std::move(child)); }

// Metadata-only unsupported child. No C++ value evaluator is supplied.
class UnknownChild final : public c::LeafExpression {
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::Expression>::PreparedChildren children;};
    friend struct lemo::catalyst::NodeFactory<UnknownChild>;
    static GCArgs prepare(Access &access){
        auto origin=capture_origin();auto children=c::LeafLike<c::Expression>::prepare_children(access,Children{});
        return {std::move(origin),std::move(children)};
    }
public:
    UnknownChild(Access &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);}
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    bool deterministic() const override { return false; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "UnsupportedTaggedChild"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnsupportedTaggedChild is a leaf");
        return planning_node<UnknownChild>();
    }
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

void permanent_contract() {
    const auto list_type = d::LogicalType::LIST(d::LogicalType::DOUBLE);
    auto annotations = c::TypeAnnotations::collection(list_type, false);
    auto attribute = planning_node<c::AttributeReference>("key", list_type, false)->with_type_annotations(annotations);
    c::Origin origin; origin.line = 23;
    auto marker = c::CurrentOrigin::with_origin(origin, [&] { return marked(attribute); });
    const c::TreeNodeTag<std::string> tag{"constraint-marker-test"};
    marker->set_tag_value(tag, std::string("retained"));
    check(dynamic_cast<const c::TaggingExpression *>(marker.operator->()) && marker->children().size() == 1 &&
          marker->child() == attribute, "marker has the source tagging/unary role and exactly one child");
    check(marker->data_type() == list_type && marker->type_annotations() == attribute->type_annotations() &&
          c::same_type_annotations(marker->type_annotations(),annotations) && !marker->nullable(),
          "marker transparently retains native type, nested annotations and nonnullability");
    check(marker->references() == attribute->references() && marker->deterministic() && !marker->foldable() &&
          marker->resolved() && marker->throwable() == attribute->throwable(),
          "marker inherits child reference, resolution and expression traits");
    auto same = marked(attribute);
    check(marker->fast_equals(*same) && marker->hash_code() == same->hash_code() &&
          !marker->fast_equals(*attribute), "marker has no extra parameter but retains its own node identity");
    check(marker->clone()->fast_equals(*marker) && marker->with_new_children({attribute}) == marker,
          "clone and unchanged-child replacement preserve source identity");
    auto replacement = planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));
    auto copied = planning_cast<const c::KnownFloatingPointNormalized>(marker->with_new_children({replacement}));
    check(copied && copied->child() == replacement && copied->data_type() == d::LogicalType::INTEGER &&
          !copied->type_annotations() && copied->nullable() && copied->foldable() &&
          copied->origin().line == 23 && copied->get_tag_value(tag) == std::optional<std::string>{"retained"},
          "source copy replaces only child while preserving marker class, origin and tags");
    rejects([&] { marker->with_new_children({}); }, "Incorrect number of children");
    rejects([&] { marker->with_new_children({attribute, attribute}); }, "Incorrect number of children");
    auto unknown = marked(planning_node<UnknownChild>());
    check(!unknown->deterministic() && unknown->throwable() && !unknown->foldable() && unknown->nullable(),
          "marker does not erase volatile or throwable child traits");
}

void native_transparency() {
    int64_t calls = 0;
    bool throw_now = false;
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    for (const auto &value : std::vector<d::Value>{d::Value::INTEGER(37), d::Value(d::LogicalType::INTEGER),
            d::Value::DOUBLE(-0.0), d::Value::DOUBLE(1.25)}) {
        auto child = planning_node<c::Literal>(value);
        auto plain = compiler.evaluate_constant(child);
        auto tagged = compiler.evaluate_constant(marked(child));
        check(plain.type() == value.type() && tagged.type() == value.type() &&
              plain.IsNull() == value.IsNull() && tagged.IsNull() == value.IsNull() &&
              d::Value::NotDistinctFrom(plain, value) && d::Value::NotDistinctFrom(tagged, value),
              "native marker transparently returns child values and typed NULL");
        if (!value.IsNull() && value.type() == d::LogicalType::DOUBLE && value.GetValue<double>() == 0.0)
            check(std::signbit(plain.GetValue<double>()) == std::signbit(value.GetValue<double>()) &&
                  std::signbit(tagged.GetValue<double>()) == std::signbit(value.GetValue<double>()),
                  "marking does not itself normalize negative zero");
    }
    rejects([&] { compiler.compile(marked(planning_node<UnknownChild>())); }, "UnsupportedTaggedChild");

    d::ScalarFunction probe("constraint_tag_transparency_probe", {}, d::LogicalType::INTEGER,
        [&](d::DataChunk &input, d::ExpressionState &, d::Vector &output) {
            for (d::idx_t i = 0; i < input.size(); ++i) {
                ++calls;
                if (throw_now) throw std::runtime_error("tag child execution sentinel");
                output.SetValue(i, d::Value::INTEGER(37));
            }
        });
    probe.SetVolatile();
    probe.SetFallible();
    connection.context->RunFunctionInTransaction([&] {
        // Same explicit system catalog mechanism as fixed ExtensionLoader;
        // this fixture is not an application UDF or a normalization kernel.
        d::CreateScalarFunctionInfo info(std::move(probe));
        info.SetSchema(d::Identifier("main")); info.internal = true;
        auto &instance = d::DatabaseInstance::GetDatabase(*connection.context);
        auto &catalog = d::Catalog::GetSystemCatalog(instance);
        auto transaction = d::CatalogTransaction::GetSystemTransaction(instance);
        catalog.CreateFunction(transaction, info);
    });
    auto definition = lemo::bind_native_scalar_function(connection, "main", "constraint_tag_transparency_probe", {});
    auto child = planning_node<c::ApplyFunctionExpression>(definition, c::Expression::Children{});
    auto marker = marked(child);
    check(!marker->deterministic() && marker->throwable(), "real native probe traits survive marking");
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
    input.SetChildCardinality(3);
    for (d::idx_t i = 0; i < 3; ++i) input.data[0].SetValue(i, d::Value::INTEGER(1));
    auto execute = [&](const Expr &expression) {
        auto native = compiler.compile(expression);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            d::Vector output(d::LogicalType::INTEGER);
            executor.ExecuteExpression(input, output);
            for (d::idx_t i = 0; i < 3; ++i)
                check(output.GetValue(i) == d::Value::INTEGER(37), "native probe values are unchanged");
        });
    };
    for (const Expr &expression : std::vector<Expr>{child, marker}) {
        calls = 0; execute(expression);
        check(calls == 3, "plain and tagged native child execute exactly once per input row");
        calls = 0; throw_now = true;
        rejects([&] { execute(expression); }, "tag child execution sentinel");
        check(calls == 1, "marker preserves first child failure without retry or duplicate evaluation");
        throw_now = false;
    }
}
} // namespace

TEST(CatalystConstraintExpressions, PermanentContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        permanent_contract();
    });
    host.close();
}

TEST(CatalystConstraintExpressions, NativeTransparency) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        native_transparency();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
