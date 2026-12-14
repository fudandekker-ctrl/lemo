#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <limits>
#include <iostream>
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr;
template<class T, class... Args> auto make(Args &&...args) { return lemo::test::planning_node<T>(std::forward<Args>(args)...); }
template<class T, class U> auto cast(const c::PlanningBorrow<U> &value) { return lemo::test::planning_cast<T>(value); }
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected: " + message);
}
Expr lit(d::Value value) { return make<c::Literal>(std::move(value)); }
Expr integer(int value) { return lit(d::Value::INTEGER(value)); }
Plan project(Expr e) { return make<c::Project>(c::Project::ProjectList{make<c::Alias>(e, "out")}, make<c::OneRowRelation>()); }
Expr result(Plan p) { return cast<const c::Alias>(cast<const c::Project>(p)->project_list()[0])->child(); }
class VolatileFixture final : public c::UnaryExpression {
    struct GCArgs { PreparedOrigin origin; c::UnaryLike<c::Expression>::PreparedChildren children; };
    friend struct lemo::catalyst::NodeFactory<VolatileFixture>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Expr child) {
        auto origin = capture_origin();
        return {std::move(origin), prepare_children(access, {std::move(child)})};
    }
public:
    VolatileFixture(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)) {}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "VolatileExtractionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return make<VolatileFixture>(children.at(0)); }
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs { std::tuple<c::CollapseProjectOptionsStored, bool> fields; };
    friend struct lemo::catalyst::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::CollapseProjectOptions options, bool enabled = true) {
        return {{c::FieldCodec<c::CollapseProjectOptions>::store(access, std::move(options)), enabled}};
    }
public:
    Executor(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : RuleExecutor(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor); fields_.Trace(visitor); }
protected:
    std::string name() const override { return "SimplifyExtractValueBatchFixture"; }
    std::vector<Batch> batches() const override {
        auto access = c::CurrentAccess::get();
        auto options = c::FieldRead<c::CollapseProjectOptionsStored>::read(access, fields_.get<0>());
        const auto enabled = fields_.get<1>();
        std::vector<c::PlanningBorrow<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled) {
            rules.push_back(make<c::SimplifyExtractValueOps>(options.equality, options.map_keys));
            rules.push_back(make<c::ConstantFolding>(options.constant_evaluator));
            rules.push_back(make<c::SimplifyConditionals>(options.null_safe_equality));
        }
        return {{"SimplifyExtractValueExecutor", fixed_point(10), std::move(rules)}};
    }
private:
    c::PlanningFields<c::CollapseProjectOptionsStored, bool> fields_;
};
c::CollapseProjectOptions services(const lemo::NativePlanningConnection &lease, c::LogicalPlan::Attributes attributes) {
    auto access = c::CurrentAccess::get();
    using Captures = std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>, c::LogicalPlan::Attributes>;
    const Captures captures{c::qualify_native(lease), std::move(attributes)};
    c::CollapseProjectOptions options;
    options.constant_evaluator = decltype(options.constant_evaluator)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &values, const Expr &e) {
            return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).evaluate_for_folding(e);
        });
    options.equality = decltype(options.equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &values, const Expr &l, const Expr &r) {
            return access.cast<const c::EqualTo>(lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).bind_comparison(make<c::EqualTo>(l, r)));
        });
    options.null_safe_equality = decltype(options.null_safe_equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &values, const Expr &l, const Expr &r) {
            return access.cast<const c::EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).bind_comparison(make<c::EqualNullSafe>(l, r)));
        });
    options.map_keys = decltype(options.map_keys)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &values, const c::CreateMap &map, const Expr &key) {
            return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).map_lookup_rewrite_keys_safe(map, key);
        });
    return options;
}
auto rule(const c::CollapseProjectOptions &options) { return make<c::SimplifyExtractValueOps>(options.equality, options.map_keys); }

std::vector<d::Value> evaluate(lemo::CatalystExpressionCompiler &compiler, d::Connection &connection, const Expr &expression, d::DataChunk &input) {
    auto native = compiler.compile(expression); d::Vector output(expression->data_type());
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    std::vector<d::Value> values; for (d::idx_t i = 0; i < input.size(); ++i) values.push_back(output.GetValue(i)); return values;
}
void check_native_expected(lemo::CatalystExpressionCompiler &compiler, d::Connection &connection, const Expr &before, const Expr &after, d::DataChunk &input,const std::vector<d::Value> &expected) {
    for(const auto &expression:{before,after}) {
        const auto actual=evaluate(compiler,connection,expression,input);
        check(actual.size()==expected.size(),"native extraction exact cardinality");
        for(size_t i=0;i<expected.size();++i)
            check(actual[i].type().EqualsIncludingCollation(expected[i].type())&&d::Value::NotDistinctFrom(actual[i],expected[i]),
                "native extraction before/after matches fixed typed values including NULL");
    }
}
auto source_shapes_and_failures(d::DuckDB &database) {
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *lease.get();
    auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a}));
    auto options = services(lease, {a});
    auto executor = make<Executor>(options);
    auto simplify = [&](const Expr &e) { return result(rule(options)->apply(project(e))); };
    auto named = compiler.bind_named_struct(make<c::CreateNamedStruct>(c::Expression::Children{lit(d::Value("a")), a, lit(d::Value("b")), integer(2)}));
    check(simplify(make<c::GetStructField>(named, 0)) == a, "source named-struct ordinal elimination");
    auto array = make<c::CreateArray>(c::Expression::Children{a, integer(4)}, true);
    auto first = make<c::GetArrayItem>(array, integer(0), true);
    check(simplify(first) == a, "valid strict literal index returns selected member");
    auto wide = make<c::GetArrayItem>(array, lit(d::Value::BIGINT(0)), false);
    check(simplify(wide) == wide, "source IntegerLiteral extractor does not cast wider integral literals");
    auto lenient = make<c::GetArrayItem>(array, integer(-1), false);
    check(cast<const c::Literal>(simplify(lenient)) && simplify(lenient)->nullable(), "lenient out-of-range access produces typed NULL");
    auto strict = make<c::GetArrayItem>(array, integer(3), true);
    check(simplify(strict) == strict, "strict out-of-range access retains native error");
    auto bad = compiler.bind_cast(make<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto eager_array = make<c::CreateArray>(c::Expression::Children{a, bad});
    auto discarded_error = make<c::GetArrayItem>(eager_array, integer(0), true);
    check(simplify(discarded_error) == discarded_error, "unselected eager throwing array element cannot disappear");
    auto eager_struct = compiler.bind_named_struct(make<c::CreateNamedStruct>(c::Expression::Children{lit(d::Value("a")), a, lit(d::Value("b")), bad}));
    auto struct_error = make<c::GetStructField>(eager_struct, 0);
    check(simplify(struct_error) == struct_error, "unselected eager throwing struct field cannot disappear");
    auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}, {"y", d::LogicalType::INTEGER}});
    auto s = make<c::AttributeReference>("s", struct_type);
    auto updated = compiler.bind_update_fields(make<c::UpdateFields>(s, c::UpdateFields::Operations{make<c::WithField>("z", integer(3))}));
    auto existing = make<c::GetStructField>(updated, 0);
    auto existing_after = cast<const c::GetStructField>(simplify(existing));
    check(existing_after && existing_after->child() == s, "same-source field avoids redundant NULL wrapper");
    auto added = make<c::GetStructField>(updated, 2);
    auto guarded = cast<const c::If>(simplify(added));
    check(guarded && cast<const c::IsNull>(guarded->predicate()) && guarded->true_value()->nullable(), "added field retains nullable source guard");
    auto nonnull = s->with_nullability(false);
    auto nonnull_update = compiler.bind_update_fields(make<c::UpdateFields>(nonnull, c::UpdateFields::Operations{make<c::WithField>("z", integer(3))}));
    check(simplify(make<c::GetStructField>(nonnull_update, 2))->semantic_equals(*integer(3)), "nonnull source needs no guard");
    auto nested_update = compiler.bind_update_fields(make<c::UpdateFields>(updated, c::UpdateFields::Operations{make<c::WithField>("w", integer(4))}));
    auto nested_field = make<c::GetStructField>(nested_update, 3);
    check(simplify(nested_field) == nested_field, "source skips directly nested UpdateFields until its optimizing rule");
    auto volatile_member = make<VolatileFixture>(a);
    auto volatile_array = make<c::GetArrayItem>(make<c::CreateArray>(c::Expression::Children{a, volatile_member}), integer(0));
    check(simplify(volatile_array) == volatile_array, "unselected volatile evaluation cannot disappear");
    auto structs = make<c::CreateArray>(c::Expression::Children{named, named}, true);
    const c::StructField field{"a", d::LogicalType::INTEGER, true, {}, {}};
    auto fields = make<c::GetArrayStructFields>(structs, field, 0, 2, true);
    auto invalid_fields = make<c::GetArrayStructFields>(structs, field, 0, 1, true);
    check(make<c::GetArrayStructFields>(structs, field, 0, 2, false)->check_input_data_types().is_failure(),
        "the fixture cannot discard nullable extracted fields");
    rejects([&] { simplify(invalid_fields); }, "numFields");
    auto fields_after = cast<const c::CreateArray>(simplify(fields));
    check(fields_after && fields_after->use_string_type_when_empty() && cast<const c::GetStructField>(fields_after->children()[0]), "source pushes struct field into each array member and preserves config");
    auto composite = make<c::GetArrayItem>(fields, integer(1), true);
    auto composite_plan = project(composite);
    auto optimized = executor->execute(composite_plan);
    const auto before_alias = cast<const c::Alias>(cast<const c::Project>(composite_plan)->project_list()[0]);
    const auto after_alias = cast<const c::Alias>(cast<const c::Project>(optimized)->project_list()[0]);
    check(result(optimized) == a && after_alias->resolved() && after_alias->expr_id() == before_alias->expr_id(),
        "real source-order batch resolves nested extraction and preserves output identity");
    check(make<Executor>(options, false)->execute(composite_plan) == composite_plan, "independent optimizer exclusion");
    auto eq = [&](const Expr &l, const Expr &r) { return cast<const c::EqualTo>(compiler.bind_comparison(make<c::EqualTo>(l, r))); };
    auto keyed = c::CaseKeyWhen::apply(a, {integer(1), integer(10), integer(2), integer(20), integer(30)}, eq);
    check(keyed->branches().size() == 2 && keyed->else_value()->semantic_equals(*integer(30)), "CaseKeyWhen pairs in order and retains odd trailing else");
    check(c::CaseKeyWhen::apply(a, {}, {})->branches().empty(), "source helper materializes empty cases without forcing type");
    rejects([&] { c::CaseKeyWhen::apply(a, {integer(1), integer(2)}, {}); }, "requires native equality");
    rejects([&] { c::CaseKeyWhen::apply(a, {integer(1), integer(2)}, [](const Expr &l, const Expr &r) { return make<c::EqualTo>(l, r); }); }, "invalid native equality");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(1)); input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER)); input.data[0].SetValue(2, d::Value::INTEGER(9));
    const auto ni=d::Value(d::LogicalType::INTEGER);
    const std::vector<d::Value> scalar_expected{d::Value::INTEGER(1),ni,d::Value::INTEGER(9)};
    const std::vector<std::pair<Expr,std::vector<d::Value>>> native_cases{
        {first,scalar_expected},{lenient,{ni,ni,ni}},{make<c::GetStructField>(named,0),scalar_expected},
        {fields,{d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(1)}),
                 d::Value::LIST(d::LogicalType::INTEGER,{ni,ni}),
                 d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(9),d::Value::INTEGER(9)})}},
        {composite,scalar_expected}};
    for(const auto &entry:native_cases)
        check_native_expected(compiler,connection,entry.first,result(executor->execute(project(entry.first))),input,entry.second);
    rejects([&] { evaluate(compiler, connection, strict, input); }, "INVALID_ARRAY_INDEX");
    rejects([&] { evaluate(compiler, connection, discarded_error, input); }, "Could not convert");
    rejects([&] { evaluate(compiler, connection, struct_error, input); }, "Could not convert");
    auto no_op = project(a); check(rule(options)->apply(no_op) == no_op, "pattern pruning returns exact plan");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] { rejects([&] { rule(options)->apply(composite_plan); }, "transform method called in Analyzer"); });
    return executor;
}
void map_domain(const lemo::NativePlanningConnection &lease, const d::LogicalType &type, const std::vector<d::Value> &keys, const std::vector<d::Value> &lookups,const std::vector<d::Value> &expected) {
    auto &connection = *lease.get();
    auto key = make<c::AttributeReference>("key", type);
    auto options = services(lease, {key});
    auto executor = make<Executor>(options);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({key}));
    c::Expression::Children pairs;
    for (size_t i = 0; i < keys.size(); ++i) { pairs.push_back(lit(keys[i])); pairs.push_back(integer(10 + static_cast<int>(i))); }
    auto map = make<c::CreateMap>(pairs);
    auto lookup = make<c::GetMapValue>(map, key);
    check(compiler.map_lookup_rewrite_keys_safe(*map, key), "native map key/equality proof rejects supported domain");
    auto after = result(rule(options)->apply(project(lookup)));
    check(cast<const c::CaseWhen>(after) != nullptr, "source map pattern emits CaseKeyWhen");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type}); input.SetChildCardinality(lookups.size());
    for (size_t i = 0; i < lookups.size(); ++i) input.data[0].SetValue(i, lookups[i]);
    check_native_expected(compiler, connection, lookup, after, input,expected);
    check_native_expected(compiler, connection, lookup, result(executor->execute(project(lookup))), input,expected);
}
void map_proofs(d::DuckDB &database) {
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *lease.get();
    map_domain(lease, d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value::INTEGER(2)}, {d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value::INTEGER(3), d::Value(d::LogicalType::INTEGER)},{d::Value::INTEGER(10),d::Value::INTEGER(11),d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)});
    map_domain(lease, d::LogicalType::VARCHAR, {d::Value("a"), d::Value("b")}, {d::Value("a"), d::Value("b"), d::Value("A"), d::Value(d::LogicalType::VARCHAR)},{d::Value::INTEGER(10),d::Value::INTEGER(11),d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)});
    const auto nan = d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    map_domain(lease, d::LogicalType::DOUBLE, {d::Value::DOUBLE(0), nan}, {d::Value::DOUBLE(0), d::Value::DOUBLE(-0.0), nan, d::Value::DOUBLE(std::numeric_limits<double>::infinity()), d::Value(d::LogicalType::DOUBLE)},{d::Value::INTEGER(10),d::Value::INTEGER(10),d::Value::INTEGER(11),d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)});
    const auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto list1 = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)});
    const auto list2 = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(2)});
    map_domain(lease, list_type, {list1, list2}, {list1, list2, d::Value::LIST(d::LogicalType::INTEGER, {}), d::Value(list_type)},{d::Value::INTEGER(10),d::Value::INTEGER(11),d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)});
    const auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    const auto struct1 = d::Value::STRUCT(struct_type, {d::Value(d::LogicalType::INTEGER)}), struct2 = d::Value::STRUCT(struct_type, {d::Value::INTEGER(2)});
    map_domain(lease, struct_type, {struct1, struct2}, {struct1, struct2, d::Value::STRUCT(struct_type, {d::Value::INTEGER(3)}), d::Value(struct_type)},{d::Value::INTEGER(10),d::Value::INTEGER(11),d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)});
    auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({key}));
    auto options = services(lease, {key});
    auto executor = make<Executor>(options);
    auto dynamic = make<c::CreateMap>(c::Expression::Children{key, integer(1)});
    auto dynamic_lookup = make<c::GetMapValue>(dynamic, key);
    check(result(rule(options)->apply(project(dynamic_lookup))) == dynamic_lookup, "dynamic key NULL/duplicate validation retains original native map");
    for (const auto &map : {make<c::CreateMap>(c::Expression::Children{integer(1), integer(2), integer(1), integer(3)}),
            make<c::CreateMap>(c::Expression::Children{lit(d::Value(d::LogicalType::INTEGER)), integer(1)})}) {
        auto expression = make<c::GetMapValue>(map, key);
        check(result(rule(options)->apply(project(expression))) == expression, "invalid constant map keys do not lose native validation");
    }
    auto bad = compiler.bind_cast(make<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto eager = make<c::GetMapValue>(make<c::CreateMap>(c::Expression::Children{integer(1), integer(10), integer(2), bad}), key);
    check(result(rule(options)->apply(project(eager))) == eager, "unselected eager map error cannot be skipped by lazy CASE");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(1); input.data[0].SetValue(0, d::Value::INTEGER(1));
    rejects([&] { evaluate(compiler, connection, eager, input); }, "Could not convert");
    auto volatile_lookup = make<c::GetMapValue>(make<c::CreateMap>(c::Expression::Children{integer(1), integer(2)}),
        make<VolatileFixture>(key));
    check(result(rule(options)->apply(project(volatile_lookup))) == volatile_lookup, "volatile lookup cannot be repeated by CASE branches");
    auto valid_map = make<c::CreateMap>(c::Expression::Children{integer(1), integer(2)});
    rejects([&] { make<c::SimplifyExtractValueOps>()->apply(project(make<c::GetMapValue>(valid_map, key))); }, "requires native map key proof");
    auto collated_type = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto collated_key = make<c::AttributeReference>("c", collated_type);
    lemo::CatalystExpressionCompiler collated_compiler(connection, c::AttributeSeq({collated_key}));
    auto collated_literal = make<c::Literal>(d::Value("a").WithType(collated_type));
    auto collated_map = make<c::CreateMap>(c::Expression::Children{collated_literal, integer(1)});
    check(!collated_compiler.map_lookup_rewrite_keys_safe(*collated_map, collated_key), "collated lookup cannot assume raw map comparison equals SQL collation");
    // Verify the review's UNION counterexample against actual native execution.
    const auto union_value = d::Value::UNION({{"i", d::LogicalType::INTEGER}}, 0, d::Value(d::LogicalType::INTEGER));
    const auto union_type = union_value.type();
    auto union_key = make<c::AttributeReference>("u", union_type);
    lemo::CatalystExpressionCompiler union_compiler(connection, c::AttributeSeq({union_key}));
    auto union_map = make<c::CreateMap>(c::Expression::Children{lit(union_value), integer(7)});
    check(!union_compiler.map_lookup_rewrite_keys_safe(*union_map, union_key), "UNION key cannot use ordinary nullable SQL equality");
    d::DataChunk union_input; union_input.Initialize(d::Allocator::DefaultAllocator(), {union_type}); union_input.SetChildCardinality(1); union_input.data[0].SetValue(0, union_value);
    auto union_original = make<c::GetMapValue>(union_map, union_key);
    auto union_case = c::CaseKeyWhen::apply(union_key, union_map->children().to_vector(), [&](const Expr &l, const Expr &r) {
        return cast<const c::EqualTo>(union_compiler.bind_comparison(make<c::EqualTo>(l, r)));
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
    auto interval_key = make<c::AttributeReference>("i", interval_key_type);
    lemo::CatalystExpressionCompiler interval_compiler(connection, c::AttributeSeq({interval_key}));
    auto interval_key_value = d::Value::MAP(d::LogicalType::INTEGER, d::LogicalType::INTERVAL,
        {d::Value::INTEGER(1)}, {d::Value::INTERVAL(0, 1, 0)});
    auto interval_map = make<c::CreateMap>(c::Expression::Children{lit(interval_key_value), integer(7)});
    check(!interval_compiler.map_lookup_rewrite_keys_safe(*interval_map, interval_key), "nested INTERVAL is outside the equality proof");
    auto alias_type = list_type.WithAlias("local_list_alias");
    auto alias_key = make<c::AttributeReference>("aliased", alias_type);
    lemo::CatalystExpressionCompiler alias_compiler(connection, c::AttributeSeq({alias_key}));
    auto alias_map = make<c::CreateMap>(c::Expression::Children{lit(list1.WithType(alias_type)), integer(1)});
    check(!alias_compiler.map_lookup_rewrite_keys_safe(*alias_map, alias_key), "original container alias is rejected before engine binding");
    d::DuckDB collated_database(nullptr);
    d::Connection collated(collated_database);
    auto setting = collated.Query("SET default_collation='nocase'"); check(!setting->HasError(), "set native collation fixture");
    auto varchar_key = make<c::AttributeReference>("s", d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler default_collation(collated, c::AttributeSeq({varchar_key}));
    auto varchar_map = make<c::CreateMap>(c::Expression::Children{lit(d::Value("a")), integer(1)});
    check(!default_collation.map_lookup_rewrite_keys_safe(*varchar_map, varchar_key), "native comparison preparation detects session default collation too");
}
}
int main() {
    try {
        d::DuckDB database(nullptr);
        lemo::execution::PlanningHeapHost host;
        auto root = host.export_root([&](c::PlanningOwnerAccess &) { auto executor = source_shapes_and_failures(database); map_proofs(database); return executor; });
        host.collect();
        host.invoke([&](c::PlanningOwnerAccess &access) {
            auto plan = project(make<c::GetMapValue>(make<c::CreateMap>(c::Expression::Children{integer(1), integer(2)}), integer(1)));
            auto output = cast<const c::Literal>(result(access.borrow(root)->execute(plan)));
            check(output && output->value() == d::Value::INTEGER(2), "Root retains actual executor and native services across frames");
        });
        std::cout << "SimplifyExtractValueOps source cases and native validation boundaries passed\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
