#include "cspark/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/update_fields.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <limits>
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected: " + message);
}
Expr lit(d::Value value) { return std::make_shared<c::Literal>(std::move(value)); }
Expr integer(int value) { return lit(d::Value::INTEGER(value)); }
Plan project(Expr e) { return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(e, "out")}, std::make_shared<c::OneRowRelation>()); }
Expr result(Plan p) { return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(p)->project_list()[0])->child(); }
class VolatileFixture final : public c::UnaryExpression {
public:
    explicit VolatileFixture(Expr child) : UnaryExpression(std::move(child)) {}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "VolatileExtractionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return std::make_shared<VolatileFixture>(children.at(0)); }
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    explicit Executor(cspark::CatalystExpressionCompiler &compiler, bool enabled = true) : compiler_(compiler), enabled_(enabled) {}
protected:
    std::string name() const override { return "SimplifyExtractValueBatchFixture"; }
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled_) {
            rules.push_back(std::make_shared<c::SimplifyExtractValueOps>(
                [&](const Expr &l, const Expr &r) { return std::dynamic_pointer_cast<const c::EqualTo>(compiler_.bind_comparison(std::make_shared<c::EqualTo>(l, r))); },
                [&](const c::CreateMap &m, const Expr &key) { return compiler_.map_lookup_rewrite_keys_safe(m, key); }));
            rules.push_back(std::make_shared<c::ConstantFolding>([&](const Expr &e) { return compiler_.evaluate_for_folding(e); }));
            rules.push_back(std::make_shared<c::SimplifyConditionals>([&](const Expr &l, const Expr &r) {
                return std::dynamic_pointer_cast<const c::EqualNullSafe>(compiler_.bind_comparison(std::make_shared<c::EqualNullSafe>(l, r)));
            }));
        }
        return {{"SimplifyExtractValueExecutor", fixed_point(10), std::move(rules)}};
    }
private:
    cspark::CatalystExpressionCompiler &compiler_; bool enabled_;
};
c::SimplifyExtractValueOps rule(cspark::CatalystExpressionCompiler &compiler) {
    return c::SimplifyExtractValueOps([&](const Expr &l, const Expr &r) {
        return std::dynamic_pointer_cast<const c::EqualTo>(compiler.bind_comparison(std::make_shared<c::EqualTo>(l, r)));
    }, [&](const c::CreateMap &map, const Expr &key) { return compiler.map_lookup_rewrite_keys_safe(map, key); });
}
std::vector<d::Value> evaluate(cspark::CatalystExpressionCompiler &compiler, d::Connection &connection, const Expr &expression, d::DataChunk &input) {
    auto native = compiler.compile(expression); d::Vector output(expression->data_type());
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    std::vector<d::Value> values; for (d::idx_t i = 0; i < input.size(); ++i) values.push_back(output.GetValue(i)); return values;
}
void same_native(cspark::CatalystExpressionCompiler &compiler, d::Connection &connection, const Expr &before, const Expr &after, d::DataChunk &input) {
    const auto a = evaluate(compiler, connection, before, input), b = evaluate(compiler, connection, after, input);
    check(a.size() == b.size(), "native cardinality differs");
    for (size_t i = 0; i < a.size(); ++i) check(d::Value::NotDistinctFrom(a[i], b[i]), "native extraction values differ after rewrite");
}
void source_shapes_and_failures() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a}));
    auto simplify = [&](const Expr &e) { return result(rule(compiler).apply(project(e))); };
    auto named = compiler.bind_named_struct(std::make_shared<c::CreateNamedStruct>(c::Expression::Children{lit(d::Value("a")), a, lit(d::Value("b")), integer(2)}));
    check(simplify(std::make_shared<c::GetStructField>(named, 0)) == a, "source named-struct ordinal elimination");
    auto array = std::make_shared<c::CreateArray>(c::Expression::Children{a, integer(4)}, true);
    auto first = std::make_shared<c::GetArrayItem>(array, integer(0), true);
    check(simplify(first) == a, "valid strict literal index returns selected member");
    auto wide = std::make_shared<c::GetArrayItem>(array, lit(d::Value::BIGINT(0)), false);
    check(simplify(wide) == wide, "source IntegerLiteral extractor does not cast wider integral literals");
    auto lenient = std::make_shared<c::GetArrayItem>(array, integer(-1), false);
    check(std::dynamic_pointer_cast<const c::Literal>(simplify(lenient)) && simplify(lenient)->nullable(), "lenient out-of-range access produces typed NULL");
    auto strict = std::make_shared<c::GetArrayItem>(array, integer(3), true);
    check(simplify(strict) == strict, "strict out-of-range access retains native error");
    auto bad = compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto eager_array = std::make_shared<c::CreateArray>(c::Expression::Children{a, bad});
    auto discarded_error = std::make_shared<c::GetArrayItem>(eager_array, integer(0), true);
    check(simplify(discarded_error) == discarded_error, "unselected eager throwing array element cannot disappear");
    auto eager_struct = compiler.bind_named_struct(std::make_shared<c::CreateNamedStruct>(c::Expression::Children{lit(d::Value("a")), a, lit(d::Value("b")), bad}));
    auto struct_error = std::make_shared<c::GetStructField>(eager_struct, 0);
    check(simplify(struct_error) == struct_error, "unselected eager throwing struct field cannot disappear");
    auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}, {"y", d::LogicalType::INTEGER}});
    auto s = std::make_shared<c::AttributeReference>("s", struct_type);
    auto updated = compiler.bind_update_fields(std::make_shared<c::UpdateFields>(s, c::UpdateFields::Operations{std::make_shared<c::WithField>("z", integer(3))}));
    auto existing = std::make_shared<c::GetStructField>(updated, 0);
    auto existing_after = std::dynamic_pointer_cast<const c::GetStructField>(simplify(existing));
    check(existing_after && existing_after->child() == s, "same-source field avoids redundant NULL wrapper");
    auto added = std::make_shared<c::GetStructField>(updated, 2);
    auto guarded = std::dynamic_pointer_cast<const c::If>(simplify(added));
    check(guarded && std::dynamic_pointer_cast<const c::IsNull>(guarded->predicate()) && guarded->true_value()->nullable(), "added field retains nullable source guard");
    auto nonnull = s->with_nullability(false);
    auto nonnull_update = compiler.bind_update_fields(std::make_shared<c::UpdateFields>(nonnull, c::UpdateFields::Operations{std::make_shared<c::WithField>("z", integer(3))}));
    check(simplify(std::make_shared<c::GetStructField>(nonnull_update, 2))->semantic_equals(*integer(3)), "nonnull source needs no guard");
    auto nested_update = compiler.bind_update_fields(std::make_shared<c::UpdateFields>(updated, c::UpdateFields::Operations{std::make_shared<c::WithField>("w", integer(4))}));
    auto nested_field = std::make_shared<c::GetStructField>(nested_update, 3);
    check(simplify(nested_field) == nested_field, "source skips directly nested UpdateFields until its optimizing rule");
    auto volatile_member = std::make_shared<VolatileFixture>(a);
    auto volatile_array = std::make_shared<c::GetArrayItem>(std::make_shared<c::CreateArray>(c::Expression::Children{a, volatile_member}), integer(0));
    check(simplify(volatile_array) == volatile_array, "unselected volatile evaluation cannot disappear");
    auto structs = std::make_shared<c::CreateArray>(c::Expression::Children{named, named}, true);
    auto fields = std::make_shared<c::GetArrayStructFields>(structs, c::StructField{"a", d::LogicalType::INTEGER, true, {}, {}}, 0, 2, false);
    auto invalid_fields = std::make_shared<c::GetArrayStructFields>(structs, c::StructField{"a", d::LogicalType::INTEGER, true, {}, {}}, 0, 1, false);
    rejects([&] { simplify(invalid_fields); }, "numFields");
    auto fields_after = std::dynamic_pointer_cast<const c::CreateArray>(simplify(fields));
    check(fields_after && fields_after->use_string_type_when_empty() && std::dynamic_pointer_cast<const c::GetStructField>(fields_after->children()[0]), "source pushes struct field into each array member and preserves config");
    auto composite = std::make_shared<c::GetArrayItem>(fields, integer(1), true);
    auto composite_plan = project(composite);
    auto optimized = Executor(compiler).execute(composite_plan);
    check(result(optimized) == a && optimized->output()[0]->expr_id() == composite_plan->output()[0]->expr_id(), "real source-order batch simplifies nested extraction and preserves output identity");
    check(Executor(compiler, false).execute(composite_plan) == composite_plan, "independent optimizer exclusion");
    auto eq = [&](const Expr &l, const Expr &r) { return std::dynamic_pointer_cast<const c::EqualTo>(compiler.bind_comparison(std::make_shared<c::EqualTo>(l, r))); };
    auto keyed = c::CaseKeyWhen::apply(a, {integer(1), integer(10), integer(2), integer(20), integer(30)}, eq);
    check(keyed->branches().size() == 2 && keyed->else_value()->semantic_equals(*integer(30)), "CaseKeyWhen pairs in order and retains odd trailing else");
    check(c::CaseKeyWhen::apply(a, {}, {})->branches().empty(), "source helper materializes empty cases without forcing type");
    rejects([&] { c::CaseKeyWhen::apply(a, {integer(1), integer(2)}, {}); }, "requires native equality");
    rejects([&] { c::CaseKeyWhen::apply(a, {integer(1), integer(2)}, [](const Expr &l, const Expr &r) { return std::make_shared<c::EqualTo>(l, r); }); }, "invalid native equality");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(1)); input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER)); input.data[0].SetValue(2, d::Value::INTEGER(9));
    for (const Expr &expression : std::vector<Expr>{first, lenient, std::make_shared<c::GetStructField>(named, 0), fields, composite})
        same_native(compiler, connection, expression, result(Executor(compiler).execute(project(expression))), input);
    rejects([&] { evaluate(compiler, connection, strict, input); }, "INVALID_ARRAY_INDEX");
    rejects([&] { evaluate(compiler, connection, discarded_error, input); }, "Could not convert");
    rejects([&] { evaluate(compiler, connection, struct_error, input); }, "Could not convert");
    auto no_op = project(a); check(rule(compiler).apply(no_op) == no_op, "pattern pruning returns exact plan");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] { rejects([&] { rule(compiler).apply(composite_plan); }, "transform method called in Analyzer"); });
}
void map_domain(d::Connection &connection, const d::LogicalType &type, const std::vector<d::Value> &keys, const std::vector<d::Value> &lookups) {
    auto key = std::make_shared<c::AttributeReference>("key", type);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({key}));
    c::Expression::Children pairs;
    for (size_t i = 0; i < keys.size(); ++i) { pairs.push_back(lit(keys[i])); pairs.push_back(integer(10 + static_cast<int>(i))); }
    auto map = std::make_shared<c::CreateMap>(pairs);
    auto lookup = std::make_shared<c::GetMapValue>(map, key);
    check(compiler.map_lookup_rewrite_keys_safe(*map, key), "native map key/equality proof rejects supported domain");
    auto after = result(rule(compiler).apply(project(lookup)));
    check(std::dynamic_pointer_cast<const c::CaseWhen>(after) != nullptr, "source map pattern emits CaseKeyWhen");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type}); input.SetChildCardinality(lookups.size());
    for (size_t i = 0; i < lookups.size(); ++i) input.data[0].SetValue(i, lookups[i]);
    same_native(compiler, connection, lookup, after, input);
    same_native(compiler, connection, lookup, result(Executor(compiler).execute(project(lookup))), input);
}
void map_proofs() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    map_domain(connection, d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value::INTEGER(2)}, {d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value::INTEGER(3), d::Value(d::LogicalType::INTEGER)});
    map_domain(connection, d::LogicalType::VARCHAR, {d::Value("a"), d::Value("b")}, {d::Value("a"), d::Value("b"), d::Value("A"), d::Value(d::LogicalType::VARCHAR)});
    const auto nan = d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    map_domain(connection, d::LogicalType::DOUBLE, {d::Value::DOUBLE(0), nan}, {d::Value::DOUBLE(0), d::Value::DOUBLE(-0.0), nan, d::Value::DOUBLE(std::numeric_limits<double>::infinity()), d::Value(d::LogicalType::DOUBLE)});
    const auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto list1 = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)});
    const auto list2 = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(2)});
    map_domain(connection, list_type, {list1, list2}, {list1, list2, d::Value::LIST(d::LogicalType::INTEGER, {}), d::Value(list_type)});
    const auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    const auto struct1 = d::Value::STRUCT(struct_type, {d::Value(d::LogicalType::INTEGER)}), struct2 = d::Value::STRUCT(struct_type, {d::Value::INTEGER(2)});
    map_domain(connection, struct_type, {struct1, struct2}, {struct1, struct2, d::Value::STRUCT(struct_type, {d::Value::INTEGER(3)}), d::Value(struct_type)});
    auto key = std::make_shared<c::AttributeReference>("key", d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({key}));
    auto dynamic = std::make_shared<c::CreateMap>(c::Expression::Children{key, integer(1)});
    auto dynamic_lookup = std::make_shared<c::GetMapValue>(dynamic, key);
    check(result(rule(compiler).apply(project(dynamic_lookup))) == dynamic_lookup, "dynamic key NULL/duplicate validation retains original native map");
    for (const auto &map : {std::make_shared<c::CreateMap>(c::Expression::Children{integer(1), integer(2), integer(1), integer(3)}),
            std::make_shared<c::CreateMap>(c::Expression::Children{lit(d::Value(d::LogicalType::INTEGER)), integer(1)})}) {
        auto expression = std::make_shared<c::GetMapValue>(map, key);
        check(result(rule(compiler).apply(project(expression))) == expression, "invalid constant map keys do not lose native validation");
    }
    auto bad = compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto eager = std::make_shared<c::GetMapValue>(std::make_shared<c::CreateMap>(c::Expression::Children{integer(1), integer(10), integer(2), bad}), key);
    check(result(rule(compiler).apply(project(eager))) == eager, "unselected eager map error cannot be skipped by lazy CASE");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(1); input.data[0].SetValue(0, d::Value::INTEGER(1));
    rejects([&] { evaluate(compiler, connection, eager, input); }, "Could not convert");
    auto volatile_lookup = std::make_shared<c::GetMapValue>(std::make_shared<c::CreateMap>(c::Expression::Children{integer(1), integer(2)}),
        std::make_shared<VolatileFixture>(key));
    check(result(rule(compiler).apply(project(volatile_lookup))) == volatile_lookup, "volatile lookup cannot be repeated by CASE branches");
    auto valid_map = std::make_shared<c::CreateMap>(c::Expression::Children{integer(1), integer(2)});
    rejects([&] { c::SimplifyExtractValueOps().apply(project(std::make_shared<c::GetMapValue>(valid_map, key))); }, "requires native map key proof");
    auto collated_type = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto collated_key = std::make_shared<c::AttributeReference>("c", collated_type);
    cspark::CatalystExpressionCompiler collated_compiler(connection, c::AttributeSeq({collated_key}));
    auto collated_literal = std::make_shared<c::Literal>(d::Value("a").WithType(collated_type));
    auto collated_map = std::make_shared<c::CreateMap>(c::Expression::Children{collated_literal, integer(1)});
    check(!collated_compiler.map_lookup_rewrite_keys_safe(*collated_map, collated_key), "collated lookup cannot assume raw map comparison equals SQL collation");
    // Verify the review's UNION counterexample against actual native execution.
    const auto union_value = d::Value::UNION({{"i", d::LogicalType::INTEGER}}, 0, d::Value(d::LogicalType::INTEGER));
    const auto union_type = union_value.type();
    auto union_key = std::make_shared<c::AttributeReference>("u", union_type);
    cspark::CatalystExpressionCompiler union_compiler(connection, c::AttributeSeq({union_key}));
    auto union_map = std::make_shared<c::CreateMap>(c::Expression::Children{lit(union_value), integer(7)});
    check(!union_compiler.map_lookup_rewrite_keys_safe(*union_map, union_key), "UNION key cannot use ordinary nullable SQL equality");
    d::DataChunk union_input; union_input.Initialize(d::Allocator::DefaultAllocator(), {union_type}); union_input.SetChildCardinality(1); union_input.data[0].SetValue(0, union_value);
    auto union_original = std::make_shared<c::GetMapValue>(union_map, union_key);
    auto union_case = c::CaseKeyWhen::apply(union_key, union_map->children(), [&](const Expr &l, const Expr &r) {
        return std::dynamic_pointer_cast<const c::EqualTo>(union_compiler.bind_comparison(std::make_shared<c::EqualTo>(l, r)));
    });
    auto union_before = evaluate(union_compiler, connection, union_original, union_input);
    auto union_after = evaluate(union_compiler, connection, union_case, union_input);
    check(union_before[0] == d::Value::INTEGER(7) && union_after[0].IsNull(), "native execution confirms active-NULL UNION map search and SQL CASE differ");
    // Compare raw map search and SQL equality for a MAP key containing INTERVAL.
    auto interval_evidence = connection.Query("WITH t AS (SELECT map([1],[INTERVAL '1 day']) AS k, map([1],[INTERVAL '24 hours']) AS q) SELECT map_extract_value(map([k],[7]),q), CASE WHEN q=k THEN 7 ELSE NULL END FROM t");
    if (interval_evidence->HasError()) throw std::runtime_error(interval_evidence->GetError());
    auto interval_rows = interval_evidence->Fetch();
    check(interval_rows && interval_rows->GetValue(0, 0).IsNull() && interval_rows->GetValue(1, 0) == d::Value::INTEGER(7),
        "native SQL confirms nested INTERVAL raw sort-key search differs from normalized equality");
    const auto interval_key_type = d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTERVAL);
    auto interval_key = std::make_shared<c::AttributeReference>("i", interval_key_type);
    cspark::CatalystExpressionCompiler interval_compiler(connection, c::AttributeSeq({interval_key}));
    auto interval_key_value = d::Value::MAP(d::LogicalType::INTEGER, d::LogicalType::INTERVAL,
        {d::Value::INTEGER(1)}, {d::Value::INTERVAL(0, 1, 0)});
    auto interval_map = std::make_shared<c::CreateMap>(c::Expression::Children{lit(interval_key_value), integer(7)});
    check(!interval_compiler.map_lookup_rewrite_keys_safe(*interval_map, interval_key), "nested INTERVAL is outside the equality proof");
    auto alias_type = list_type.WithAlias("local_list_alias");
    auto alias_key = std::make_shared<c::AttributeReference>("aliased", alias_type);
    cspark::CatalystExpressionCompiler alias_compiler(connection, c::AttributeSeq({alias_key}));
    auto alias_map = std::make_shared<c::CreateMap>(c::Expression::Children{lit(list1.WithType(alias_type)), integer(1)});
    check(!alias_compiler.map_lookup_rewrite_keys_safe(*alias_map, alias_key), "original container alias is rejected before engine binding");
    auto setting = connection.Query("SET default_collation='nocase'"); check(!setting->HasError(), "set native collation fixture");
    auto varchar_key = std::make_shared<c::AttributeReference>("s", d::LogicalType::VARCHAR);
    cspark::CatalystExpressionCompiler default_collation(connection, c::AttributeSeq({varchar_key}));
    auto varchar_map = std::make_shared<c::CreateMap>(c::Expression::Children{lit(d::Value("a")), integer(1)});
    check(!default_collation.map_lookup_rewrite_keys_safe(*varchar_map, varchar_key), "native comparison preparation detects session default collation too");
}
}
int main() { try { source_shapes_and_failures(); map_proofs(); std::cout << "SimplifyExtractValueOps source cases and native validation boundaries passed\n"; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
