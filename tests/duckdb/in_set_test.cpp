#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "../planning_fixture.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <algorithm>
#include <limits>
#include <type_traits>
#include <iostream>
namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("expected rejection: ") + text);
}
auto integer(int value) { return planning_node<c::Literal>(d::Value::INTEGER(value)); }
void set_identity(d::Connection &connection) {
    static_assert(!std::is_copy_assignable<c::LiteralValueSet>::value && !std::is_move_assignable<c::LiteralValueSet>::value,
        "raw literal-description set is immutable through mutable aliases too");
    const auto nan = d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    const auto other_nan = d::Value::DOUBLE(std::numeric_limits<double>::signaling_NaN());
    c::LiteralValueSet left({nan, other_nan, d::Value::DOUBLE(0.0), d::Value::DOUBLE(-0.0),
        d::Value(d::LogicalType::DOUBLE), d::Value(d::LogicalType::DOUBLE)});
    c::LiteralValueSet right({d::Value(d::LogicalType::DOUBLE), d::Value::DOUBLE(-0.0), other_nan});
    check(left.size() == 3 && left.has_null() && left == right && left.hash_code() == right.hash_code(),
        "native NaN/zero/NULL constant identity is order independent and hash consistent");
    check(left.contains_literal(nan) && left.contains_literal(d::Value::DOUBLE(-0.0)), "raw constant lookup uses native description identity");
    c::LiteralValueSet float_values({d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN()),
        d::Value::FLOAT(std::numeric_limits<float>::signaling_NaN()), d::Value::FLOAT(0.0f), d::Value::FLOAT(-0.0f)});
    check(float_values.size() == 2 && !float_values.has_null(), "native Float NaN and signed zero normalize in both equality and hash");
    c::LiteralValueSet numeric_types({d::Value::INTEGER(1), d::Value::BIGINT(1), d::Value(d::LogicalType::INTEGER), d::Value(d::LogicalType::BIGINT)});
    check(numeric_types.size() == 4, "constant identity does not force a common type for numbers or typed NULLs");
    const auto small_decimal_null = d::Value(d::LogicalType::DECIMAL(4, 0));
    const auto large_decimal_null = d::Value(d::LogicalType::DECIMAL(6, 0));
    c::LiteralValueSet decimal_nulls({small_decimal_null, large_decimal_null});
    check(c::LiteralValueSet({small_decimal_null}).hash_code() == c::LiteralValueSet({large_decimal_null}).hash_code() && decimal_nulls.size() == 2,
        "native constant hash collision does not collapse different decimal type parameters");
    auto nocase = d::LogicalType::VARCHAR_COLLATION("nocase");
    const auto upper = d::Value("A").WithType(nocase), lower = d::Value("a").WithType(nocase);
    c::LiteralValueSet collated({upper, lower, upper});
    check(collated.size() == 2 && !collated.contains_literal(d::Value("A")),
        "raw set preserves distinct strings and exact collation despite runtime equivalence");
    c::LiteralValueSet binary_and_collated({d::Value("A"), upper});
    check(binary_and_collated.size() == 2, "native constant Equals alone does not isolate collation; explicit type guard does");
    auto binary = d::Value::BLOB_RAW(std::string("a\0b", 3));
    c::LiteralValueSet binaries({binary, d::Value::BLOB_RAW(std::string("a\0b", 3)), d::Value::BLOB_RAW(std::string("a"))});
    check(binaries.size() == 2 && binaries.contains_literal(binary), "BLOB content identity preserves embedded NUL bytes");
    auto list = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)});
    auto structure = d::Value::STRUCT({{"list", list}, {"i", d::Value(d::LogicalType::INTEGER)}});
    c::LiteralValueSet nested({list, list, structure, structure});
    check(nested.size() == 2 && !nested.has_null(), "nested NULL identity is native, and nested NULL is not a top-level NULL element");
    auto variants = connection.Query("SELECT 1::TINYINT::VARIANT, 1::INTEGER::VARIANT, [1::TINYINT::VARIANT], [1::INTEGER::VARIANT]");
    if (variants->HasError()) variants->ThrowError();
    auto chunk = variants->Fetch(); check(bool(chunk) && chunk->size() == 1, "native VARIANT representation fixture");
    for (d::idx_t col : {d::idx_t(0), d::idx_t(2)}) {
        auto first = chunk->GetValue(col, 0), second = chunk->GetValue(col + 1, 0);
        check(d::Value::NotDistinctFrom(first, second), "VARIANT fixture values are native SQL-equal");
        c::LiteralValueSet set({first, first, second});
        check(set.size() == 2 && set.contains_literal(first) && set.contains_literal(second),
            "constant description identity retains scalar/nested VARIANT payload types");
        c::LiteralValueSet reverse({second, first});
        check(set == reverse && set.hash_code() == reverse.hash_code(), "VARIANT identity/hash pair stays consistent across set order");
    }
    auto alias = std::make_shared<c::LiteralValueSet>(std::vector<d::Value>{d::Value::INTEGER(1)});
    auto node = planning_node<c::InSet>(integer(1), alias);
    // The public native-set input may use an arbitrary caller control block.
    // Its owner must not be retained by the managed immutable payload.
    auto external = std::make_shared<c::LiteralValueSet>(std::vector<d::Value>{d::Value::INTEGER(7)});
    std::weak_ptr<c::LiteralValueSet> external_owner = external;
    auto detached = planning_node<c::InSet>(integer(7), external);
    check(detached->hset_ptr().get() != external.get() && detached->hset() == *external,
        "external set payload is rebuilt without retaining the caller control block");
    external.reset();
    check(external_owner.expired() && detached->hset().contains_literal(d::Value::INTEGER(7)),
        "owned InSet payload survives release of its external native-set owner");
    auto detached_clone = planning_cast<const c::InSet>(detached->clone());
    check(detached_clone && detached_clone->hset_ptr() == detached->hset_ptr(),
        "cloning reuses the already owned internal immutable payload identity");
    c::LiteralValueSet moved(std::move(*alias));
    check(node->hset().size() == 1 && node->hset() == moved && alias->size() == 1,
        "moving a mutable alias cannot invalidate the immutable backing of a planning node");
}
void contracts(d::Connection &connection) {
    auto attribute = planning_node<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({attribute}));
    auto raw = planning_node<c::InSet>(attribute, c::LiteralValueSet({d::Value::INTEGER(2), d::Value::INTEGER(1), d::Value::INTEGER(2)}));
    check(raw->children().size() == 1 && raw->child() == attribute && raw->hset().size() == 2 && raw->references().size() == 1,
        "source InSet is unary; hset is a constructor parameter, not expression children");
    check(!raw->resolved() && !raw->deterministic() && !raw->foldable() && raw->throwable() && !raw->nullable(), "unbound metadata is conservative");
    check(raw->has_own_pattern(c::TreePattern::INSET), "permanent source INSET pattern");
    rejects([&] { compiler.compile(raw); }, "resolved expression");
    auto bound = compiler.bind_in_set(raw);
    check(bound->resolved() && bound->deterministic() && !bound->foldable() && !bound->nullable() && !bound->null_intolerant(), "native capability and source nullable contracts");
    auto cloned = planning_cast<const c::InSet>(bound->clone());
    check(cloned && cloned->hset_ptr() == bound->hset_ptr() && cloned->fast_equals(*bound) && cloned->hash_code() == bound->hash_code(), "tree clone preserves immutable hset and binding identity");
    auto canonical = planning_cast<const c::InSet>(bound->canonicalized());
    auto canonical_child = planning_cast<const c::AttributeReference>(canonical->child());
    check(canonical_child && canonical_child->name() == "none" && canonical_child != attribute &&
        canonical->hset_ptr() == bound->hset_ptr(), "canonical child actually changes while the original hset remains a constructor parameter");
    auto same = compiler.bind_in_set(planning_node<c::InSet>(attribute, c::LiteralValueSet({d::Value::INTEGER(1), d::Value::INTEGER(2)})));
    check(bound->semantic_equals(*same) && bound->semantic_hash() == same->semantic_hash(), "set insertion order is not expression identity");
    auto replacement = planning_cast<const c::InSet>(bound->with_new_children({integer(1)}));
    check(replacement->hset_ptr() == bound->hset_ptr() && replacement->resolved() && replacement->foldable(), "child-only rewrite retains hset and valid type facts");
    auto changed = bound->with_new_children({planning_node<c::Literal>(d::Value::BIGINT(1))});
    check(!changed->resolved() && changed->check_input_data_types().message == "DATA_DIFF_TYPES", "child type changes invalidate hset binding");
    auto stale = *bound->native_binding(); stale.can_throw = !stale.can_throw;
    rejects([&] { compiler.compile(bound->with_native_binding(stale)); }, "binding changed after analysis");
    auto different_count = planning_node<c::InSet>(attribute, c::LiteralValueSet({d::Value::INTEGER(1)}), false, bound->native_binding());
    check(!different_count->resolved(), "hset cardinality mismatch invalidates native facts");
    auto typed_wrong = planning_node<c::InSet>(attribute, c::LiteralValueSet({d::Value::BIGINT(1)}));
    rejects([&] { compiler.bind_in_set(typed_wrong); }, "identically typed");
    auto with_null = compiler.bind_in_set(planning_node<c::InSet>(integer(1), c::LiteralValueSet({d::Value(d::LogicalType::INTEGER)})));
    check(with_null->nullable(), "top-level NULL in raw hset makes result nullable");
    auto unresolved = planning_node<c::InSet>(c::UnresolvedAttribute::quoted("missing"), c::LiteralValueSet({d::Value::INTEGER(1)}));
    check(!unresolved->resolved() && unresolved->simple_string().find("unresolved data types") != std::string::npos, "unresolved diagnostics do not ask child for a native type");
    rejects([&] { compiler.bind_in_set(unresolved); }, "resolved child");
    rejects([&] { planning_node<c::InSet>(integer(1), std::shared_ptr<const c::LiteralValueSet>{}); }, "null InSet hset");
    check(bound->simple_string().find(" INSET 1, 2") != std::string::npos && bound->arg_string(1).find("1 more fields") != std::string::npos,
        "complete diagnostics sort values; truncated diagnostics retain source count");
    check(replacement->sql() == "(1 IN (1, 2))" && replacement->to_json().find("hset") != std::string::npos, "source SQL diagnostics sort set values and JSON keeps hset separate");
}
void native_execution(d::Connection &connection) {
    cspark::CatalystExpressionCompiler constants(connection, c::AttributeSeq({}));
    auto evaluate = [&](d::Value value, std::vector<d::Value> set, bool legacy = false) {
        auto expression = constants.bind_in_set(planning_node<c::InSet>(planning_node<c::Literal>(std::move(value)), c::LiteralValueSet(std::move(set)), legacy));
        check(expression->foldable(), "constant InSet uses native folding capability");
        return constants.evaluate_constant(expression);
    };
    for (bool legacy : {false, true}) {
        auto null = d::Value(d::LogicalType::INTEGER);
        check(evaluate(null, {d::Value::INTEGER(1)}, legacy).IsNull(), "NULL probe with a nonempty set");
        check(evaluate(d::Value::INTEGER(1), {null, d::Value::INTEGER(1)}, legacy).GetValue<bool>(), "match wins over set NULL");
        check(evaluate(d::Value::INTEGER(2), {null, d::Value::INTEGER(1)}, legacy).IsNull(), "miss with set NULL");
        check(!evaluate(d::Value::INTEGER(3), {d::Value::INTEGER(1), d::Value::INTEGER(2)}, legacy).GetValue<bool>(), "nonempty set miss");
        auto empty = evaluate(null, {}, legacy);
        check(legacy ? empty.IsNull() : !empty.GetValue<bool>(), "captured source empty-set configuration");
        check(!evaluate(d::Value::INTEGER(1), {}, legacy).GetValue<bool>(), "non-NULL empty set is false");
    }
    check(evaluate(d::Value(), {d::Value()}).IsNull(), "native NULL type");
    const auto nan = d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    check(evaluate(nan, {nan, d::Value::DOUBLE(2)}).GetValue<bool>(), "native Double NaN membership");
    check(evaluate(nan, {d::Value::DOUBLE(2), d::Value(d::LogicalType::DOUBLE)}).IsNull(), "native SQL NULL behavior for NaN miss, not Spark interpreted-eval quirk");
    check(evaluate(d::Value::DOUBLE(-0.0), {d::Value::DOUBLE(0.0)}).GetValue<bool>(), "native signed-zero membership");
    const auto float_nan = d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN());
    check(evaluate(float_nan, {float_nan}).GetValue<bool>(), "native Float NaN membership");
    auto blob = d::Value::BLOB_RAW(std::string("a\0b", 3));
    check(evaluate(blob, {blob}).GetValue<bool>(), "native BLOB membership");
    auto list = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)});
    check(evaluate(list, {list}).GetValue<bool>(), "native nested NULL list membership");
    auto structure = d::Value::STRUCT({{"x", list}});
    check(evaluate(structure, {structure}).GetValue<bool>(), "native structure membership");
    auto wide = d::Value("99999999999999999999999999999999999999").DefaultCastAs(d::LogicalType::DECIMAL(38, 0));
    check(evaluate(wide, {wide}).GetValue<bool>(), "wide native decimal does not pass through double");
    for (auto type : {d::LogicalType::TINYINT, d::LogicalType::SMALLINT, d::LogicalType::INTEGER, d::LogicalType::BIGINT,
            d::LogicalType::UTINYINT, d::LogicalType::USMALLINT, d::LogicalType::UINTEGER, d::LogicalType::UBIGINT,
            d::LogicalType::HUGEINT, d::LogicalType::UHUGEINT}) {
        const auto maximum = d::Value::MaximumValue(type);
        check(evaluate(maximum, {maximum}).GetValue<bool>(), "native integral literal-specific binding preserves exact maximum");
    }
    auto type = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto attribute = planning_node<c::AttributeReference>("probe", type);
    const auto upper = d::Value("A").WithType(type), lower = d::Value("a").WithType(type);
    auto set = constants.bind_in_set(planning_node<c::InSet>(attribute, c::LiteralValueSet({upper, lower, d::Value(type)})));
    const auto before = set->hset().hash_code();
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({attribute}));
    auto native = compiler.compile(set);
    check(native->GetExpressionType() == d::ExpressionType::COMPARE_IN, "runtime membership belongs to DuckDB native IN");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value("a")); input.data[0].SetValue(1, d::Value("b")); input.data[0].SetValue(2, d::Value(type));
    d::Vector output(d::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0).GetValue<bool>() && output.GetValue(1).IsNull() && output.GetValue(2).IsNull(), "native collation with NULL in a real mixed batch");
    check(set->hset().size() == 3 && set->hset().hash_code() == before && set->hset().contains_literal(upper) && set->hset().contains_literal(lower),
        "native binding/execution does not replace raw hset with collation keys for statistics");
    auto wrong_collation = set->with_new_children({planning_node<c::AttributeReference>("probe", d::LogicalType::VARCHAR)});
    check(!wrong_collation->resolved(), "child collation changes invalidate native facts");
}
void errors_and_volatility(d::Connection &connection) {
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    auto bad = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("not-an-integer")), d::LogicalType::INTEGER));
    auto nonempty = compiler.bind_in_set(planning_node<c::InSet>(bad, c::LiteralValueSet({d::Value::INTEGER(1)})));
    check(nonempty->throwable() && compiler.evaluate_for_folding(nonempty).error() != nullptr, "native probe failure reaches the shared folding error boundary");
    auto empty = compiler.bind_in_set(planning_node<c::InSet>(bad, c::LiteralValueSet{}));
    check(!compiler.evaluate_constant(empty).GetValue<bool>(), "current empty set skips throwing probe at runtime");
    auto legacy = compiler.bind_in_set(planning_node<c::InSet>(bad, c::LiteralValueSet{}, true));
    check(compiler.evaluate_for_folding(legacy).error() != nullptr, "legacy empty set evaluates probe to test NULL");
    auto function = cspark::bind_native_callable(connection, "main", "error", c::AnnotatedType(d::LogicalType::VARCHAR));
    auto error = planning_node<c::ApplyFunctionExpression>(function, c::Expression::Children{planning_node<c::Literal>(d::Value("inset-probe-error"))});
    auto cast = compiler.bind_cast(planning_node<c::Cast>(error, d::LogicalType::INTEGER));
    auto volatile_set = compiler.bind_in_set(planning_node<c::InSet>(cast, c::LiteralValueSet({d::Value::INTEGER(1)})));
    check(!volatile_set->deterministic() && !volatile_set->foldable() && volatile_set->throwable(), "real native volatile probe stays conservative in permanent metadata");
    auto folding = compiler.evaluate_for_folding(volatile_set);
    check(!folding.value() && !folding.error(), "volatile probe is never run during native constant folding");
    auto native = compiler.compile(volatile_set);
    rejects([&] {
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); d::Vector output(d::LogicalType::BOOLEAN); executor.ExecuteExpression(output); });
    }, "inset-probe-error");
}
}
int main() {
    try {
        cspark::execution::PlanningHeapHost host;
        host.invoke([](cspark::execution::PlanningOwnerAccess &) {
            d::DuckDB database(nullptr);
            d::Connection connection(database);
            set_identity(connection);
            contracts(connection);
            native_execution(connection);
            errors_and_volatility(connection);
        });
        host.close();
        std::cout << "InSet raw identity, permanent description and native execution passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
