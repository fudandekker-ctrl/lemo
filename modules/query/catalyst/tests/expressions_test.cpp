#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/expressions_evaluator.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/pretty_function_expression.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <atomic>
#include <type_traits>
#include <iostream>
#include <thread>
#include <set>
#include <limits>

namespace {
using namespace lemo::catalyst;
using Ptr = Expression::Ptr;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
// Planning-property fixtures; they perform no SQL value calculation.
class PropertyLeaf final : public LeafExpression {
    using Fields = PlanningFields<bool, bool, bool>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct lemo::catalyst::NodeFactory<PropertyLeaf>;
    static GCArgs prepare(PlanningOwnerAccess &access, bool deterministic = true, bool stateful = false, bool throwable = false) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(deterministic, stateful, throwable))};
    }
public:
    PropertyLeaf(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ~PropertyLeaf() noexcept override { ++destroyed_; }
    static size_t destroyed() { return destroyed_.load(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); fields_.Trace(visitor); }
    bool deterministic() const override { return fields_.get<0>(); }
    bool stateful() const override { return fields_.get<1>(); }
    bool throwable() const override { return fields_.get<2>(); }
    bool nullable() const override { return false; }
    bool foldable() const override { return fields_.get<0>(); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "PropertyLeaf"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &expression) const override {
        const auto &other = dynamic_cast<const PropertyLeaf &>(expression);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>();
    }
    size_t parameter_hash() const override { return fields_.get<0>() + 2 * fields_.get<1>() + 4 * fields_.get<2>(); }
    Ptr copy_with_children(Children) const override { return planning_node<PropertyLeaf>(fields_.get<0>(), fields_.get<1>(), fields_.get<2>()); }
private:
    const Fields fields_;
    inline static std::atomic<size_t> destroyed_{0};
};
class Pair final : public BinaryExpression {
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; PlanningFields<bool> fields; };
    friend struct lemo::catalyst::NodeFactory<Pair>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr a, Ptr b, bool valid = true) {
        Children raw{std::move(a), std::move(b)};
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, std::move(raw));
        return {std::move(origin), std::move(children), PlanningFields<bool>(std::make_tuple(valid))};
    }
public:
    Pair(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BinaryExpression::Trace(visitor); fields_.Trace(visitor); }
    duckdb::LogicalType data_type() const override { return left()->data_type(); }
    TypeCheckResult check_input_data_types() const override { return fields_.get<0>() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch, "fixture mismatch", {{"parameter", "left"}}}; }
    std::string node_name() const override { return "Pair"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return left()->as_code() + ',' + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", "0"}, {"right", "1"}}; }
protected:
    bool same_parameters(const Expression &other) const override { return fields_.get<0>() == dynamic_cast<const Pair &>(other).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
    Ptr copy_with_children(Children children) const override { return planning_node<Pair>(children.at(0), children.at(1), fields_.get<0>()); }
private:
    const PlanningFields<bool> fields_;
};
auto attribute(std::string name, int64_t id) { return planning_node<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER, true, Metadata{}, ExprId(id)); }
class TestGenerator final : public Generator {
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; };
    friend struct lemo::catalyst::NodeFactory<TestGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {capture_origin()}; }
public:
    TestGenerator(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Generator(access, std::move(args.origin)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(children_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Generator::Trace(visitor); children_.Trace(visitor); }
    duckdb::LogicalType element_schema() const override {
        return duckdb::LogicalType::STRUCT({{"column", duckdb::LogicalType::INTEGER}});
    }
    std::string node_name() const override { return "TestGenerator"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return planning_node<TestGenerator>(); }
private:
    const PlanningFields<StoredChildren> children_{std::tuple<StoredChildren>{}};
};
void identity_and_names() {
    auto id = ExprId::new_expr_id(), next = ExprId::new_expr_id();
    check(next.id == id.id + 1 && id.process_id == next.process_id, "process identity/counter");
    auto foreign = id.process_id; foreign[0] ^= 1;
    check(ExprId(id.id, foreign) != id && ExprId(id.id, foreign).hash_code() == id.hash_code(), "full UUID equality / numeric hash");
    std::vector<std::vector<int64_t>> ids(4);
    std::vector<std::thread> threads;
    for (size_t i = 0; i < ids.size(); ++i) threads.emplace_back([&, i] { for (int j = 0; j < 100; ++j) ids[i].push_back(ExprId::new_expr_id().id); });
    for (auto &thread : threads) thread.join();
    std::set<int64_t> unique;
    for (const auto &values : ids) unique.insert(values.begin(), values.end());
    check(unique.size() == 400, "parallel ExprId allocation");
    auto upper = attribute("A", 1), lower = attribute("a", 1), fake = attribute("a", 3);
    check(!upper->fast_equals(*lower) && upper->same_ref(*lower), "structure must not collapse cosmetic attributes");
    check(upper->semantic_equals(*lower) && !upper->semantic_equals(*fake), "canonical attribute identity");
    auto renamed = upper->with_name("a")->with_nullability(false)->with_qualifier({"db", "t.x"});
    check(renamed->expr_id() == upper->expr_id() && renamed->qualified_name() == "db.`t.x`.a", "cosmetic copy identity/quoting");
    check(upper->with_name("A") == upper && upper->with_expr_id(ExprId(1)) == upper, "no-op attribute copy");
    check(upper->new_instance()->expr_id() != upper->expr_id() && upper->clone()->fast_equals(*upper), "newInstance vs clone");
    auto alias = planning_node<Alias>(upper, "out", ExprId(20), std::vector<std::string>{"q"});
    check(!alias->foldable() && alias->resolved() && alias->to_attribute()->expr_id() == ExprId(20) && alias->references().contains(*upper), "Alias output vs input references");
    auto alias_copy = planning_cast<const Alias>(alias->with_new_children({fake}));
    check(alias_copy->expr_id() == alias->expr_id() && alias_copy->qualifier() == alias->qualifier() && alias_copy->child() == fake, "Alias otherCopyArgs");
    check(alias->new_instance()->expr_id() != alias->expr_id() && alias->with_name("other")->expr_id() == alias->expr_id(), "Alias newInstance/rename");
    auto generator = planning_node<TestGenerator>();
    check(generator->resolved() && !planning_node<Alias>(generator, "generated")->resolved(), "Generator Alias requires Generate lowering");
    auto unresolved = planning_node<UnresolvedAttribute>(std::vector<std::string>{"x.y"});
    auto unresolved_alias = planning_node<Alias>(unresolved, "a.b");
    check(!unresolved_alias->resolved() && !unresolved_alias->to_attribute()->resolved() &&
        dynamic_cast<const UnresolvedAttribute &>(*unresolved_alias->to_attribute()).name_parts() == std::vector<std::string>{"a.b"}, "unresolved alias must retain one quoted part");
    rejects([&] { unresolved->data_type(); }, "unresolved attribute");
    check(unresolved->new_instance() == unresolved && AttributeSet(unresolved).contains(*unresolved), "unresolved structural set fallback");
    auto outer = planning_node<OuterReference>(upper);
    check(outer->references().empty() && outer->children().empty() && outer->to_attribute()->expr_id() == upper->expr_id(), "outer reference must not appear as local child/reference");
    auto outer_clone = planning_cast<const OuterReference>(outer->clone());
    check(outer_clone->expression() == upper && outer->new_instance()->expr_id() != upper->expr_id(), "outer non-child clone/new identity");
    check(alias->tree_pattern_bits().contains_all_patterns({TreePattern::ALIAS, TreePattern::ATTRIBUTE_REFERENCE}), "expression pattern union");
}
void attribute_containers() {
    auto upper = attribute("A", 1), lower = attribute("a", 1), b = attribute("B", 2), fake = attribute("a", 3);
    AttributeSet a(upper), bs(b);
    check(a.contains(*lower) && !a.contains(*fake) && !a.contains(*b), "set id membership");
    check(a.added(lower).size() == 1 && a.united(bs).size() == 2, "set dedup/union");
    check(a.subset_of(a.united(bs)) && !a.united(bs).subset_of(a) && a == AttributeSet(lower), "set equality/subset");
    const auto unresolved = planning_node<UnresolvedAttribute>(std::vector<std::string>{"field"});
    const auto equivalent = planning_node<UnresolvedAttribute>(std::vector<std::string>{"field"});
    const auto different = planning_node<UnresolvedAttribute>(std::vector<std::string>{"other"});
    check(AttributeSet(unresolved).subset_of(AttributeSet(equivalent)) &&
        !AttributeSet(unresolved).subset_of(AttributeSet(different)), "subset uses structural equality for unresolved attributes");
    const auto ordered = bs.added(upper).added(unresolved);
    const auto matching = AttributeSet(equivalent).added(lower);
    check(ordered.intersect(matching).iterator() == std::vector<AttributePtr>{upper, unresolved} &&
        ordered.difference(matching).iterator() == std::vector<AttributePtr>{b},
        "intersection and difference retain left representatives and insertion order");
    auto pair = planning_node<Pair>(upper, planning_node<Alias>(b, "out"));
    check(AttributeSet::from_expressions({pair}) == a.united(bs), "recursive references must include Alias child");
    auto both = a.united(bs);
    check(both.difference(bs) == a && both.intersect(bs) == bs && both.removed(lower) == bs, "set difference/intersection");
    check(both.iterator().at(0) == upper && both.iterator().at(1) == b && both.hash_code() == bs.united(a).hash_code(), "insertion iteration/order-independent hash");
    auto c1 = attribute("c", 1098), c2 = attribute("c", 107), c3 = attribute("c", 389);
    auto sorted = AttributeSet(c1).added(c2).added(c3).to_seq();
    check(sorted == std::vector<AttributePtr>{c2, c3, c1}, "SPARK-18394 deterministic toSeq");
    AttributeMap<int> map({{upper, 10}});
    check(map.get(*lower) == 10 && !map.contains(*fake), "map lookup by full ExprId");
    bool fallback = false;
    check(map.get_or_else(*lower, [&] { fallback = true; return 0; }) == 10 && !fallback, "lazy getOrElse");
    check(map.added(lower, 20).get(*upper) == 20 && map.get(*upper) == 10, "persistent map add");
    check(map.concat(AttributeMap<int>({{lower, 30}, {b, 40}})).size() == 2, "map concat");
    check(map.updated(lower, 20).size() == 2 && map.removed(*lower).size() == 1 && map.removed(*upper).empty(), "ordinary structural updated/removed distinction");
    auto process = ExprId::current_process_id(); process[0] ^= 1;
    auto other_process = planning_node<AttributeReference>("A", duckdb::LogicalType::INTEGER, true, Metadata{}, ExprId(1, process));
    check(!a.contains(*other_process) && !map.contains(*other_process), "container must not drop UUID from identity");
}
class EvaluatorDefinitionProbe final : public ExpressionsEvaluator {
public:
    using ExpressionsEvaluator::prepare_expressions;
    using ExpressionsEvaluator::initialize_exprs;
    EvaluatorDefinitionProbe() = default;
    mutable int runtime_calls = 0;
protected:
    RuntimePtr runtime() const override { ++runtime_calls; return ExpressionsEvaluator::runtime(); }
};
void evaluator_definition() {
    EvaluatorDefinitionProbe evaluator;
    auto pure = planning_node<PropertyLeaf>();
    auto stateful = planning_node<PropertyLeaf>(true, true, false);
    auto input = planning_node<Pair>(pure, stateful);
    auto cleaned = evaluator.prepare_expressions({pure, input, input}, false);
    check(cleaned.size() == 3 && cleaned[0] == pure && cleaned[1] != input && cleaned[2] != input && cleaned[1] != cleaned[2] &&
        cleaned[1]->fast_equals(*input) && cleaned[1]->children()[0] == pure && cleaned[1]->children()[1] != stateful &&
        cleaned[1]->children()[1] != cleaned[2]->children()[1] && evaluator.runtime_calls == 0,
        "prepareExpressions freshens each stateful occurrence independently before optional runtime use");
    check(evaluator.prepare_expressions({}, false).empty(), "empty disabled expression preparation needs no runtime");
    evaluator.initialize(-1); evaluator.initialize_exprs({pure, input}, 7);
    check(evaluator.runtime_calls == 0, "default initialize is a no-op; initializeExprs uses the Nondeterministic role rather than stateful flag alone");
    auto random = planning_node<Rand>(planning_node<Literal>(duckdb::Value::BIGINT(1)));
    auto random_parent = planning_node<Pair>(pure, random);
    rejects([&] { evaluator.initialize_exprs({random_parent}, 0); }, "native partition initialization is not implemented");
    rejects([&] { evaluator.prepare_expressions({input}, true); }, "SubExprEvaluationRuntime is not implemented");
    rejects([&] { evaluator.prepare_expressions({}, true); }, "SubExprEvaluationRuntime is not implemented");
    check(evaluator.runtime_calls == 2, "enabled preparation forces the lazy runtime even for empty input; unavailable runtime failures are not a successful cache");
}
void properties_and_fresh_copy() {
    static_assert(std::is_base_of_v<Unevaluable, PrettyFunctionExpression>);
    static_assert(!std::is_base_of_v<AggregateFunction, PrettyFunctionExpression>);
    auto input = attribute("input", 701), replacement = attribute("replacement", 702);
    auto inner = planning_node<PrettyFunctionExpression>("inner", AnnotatedType(duckdb::LogicalType::INTEGER), Expression::Children{input});
    auto display = planning_node<PrettyFunctionExpression>("outer", AnnotatedType(duckdb::LogicalType::INTEGER), Expression::Children{inner, input});
    check(display->sql() == "outer(inner(input), input)" && !display->foldable(),
        "function display recursively removes attribute IDs without an aggregate or execution role");
    auto display_copy = display->clone();
    check(display_copy->fast_equals(*display) && display_copy->hash_code() == display->hash_code(),
        "function display clone retains name, annotated type and ordered arguments");
    auto rewritten_display = display->with_new_children({inner, replacement});
    check(rewritten_display->sql() == "outer(inner(input), replacement)" &&
        rewritten_display->data_type() == display->data_type() && !rewritten_display->fast_equals(*display),
        "function display rewrite retains type and renders actual replacement arguments");
    auto leaf = planning_node<PropertyLeaf>(), random = planning_node<PropertyLeaf>(false, true, true);
    auto pure = planning_node<Pair>(leaf, leaf);
    auto mixed = planning_node<Pair>(leaf, random);
    check(pure->foldable() && pure->deterministic() && pure->resolved() && !pure->throwable(), "default child properties");
    check(!mixed->foldable() && !mixed->deterministic() && mixed->throwable() && !random->semantic_equals(*random), "nondeterminism must prohibit semantic equality");
    check(!planning_node<Pair>(leaf, leaf, false)->resolved(), "type check participates in resolution");
    check(pure->fresh_copy_if_contains_stateful_expression() == pure, "stateless freshness preserves identity");
    Origin source; source.line = 1; source.start_position = 1;
    Ptr root = CurrentOrigin::with_origin(source, [&] { return planning_node<Pair>(leaf, mixed); });
    TreeNodeTag<std::string> tag{"fresh"}; root->set_tag_value(tag, std::string("retained"));
    auto after = root->fresh_copy_if_contains_stateful_expression();
    check(root->fast_equals(*after) && root != after && after->origin().line == 1 && after->get_tag_value(tag) == "retained", "fresh-copy structural equality/origin/tags");
    check(after->children()[0] == leaf && after->children()[1]->children()[1] != random, "fresh-copy stateful descendants only");
    root->set_tag_value(TreeNodeTag<std::string>{"functionAliasName"}, std::string("sql_alias"));
    check(root->pretty_name() == "sql_alias", "function alias tag");
    auto temporary = planning_node<PropertyLeaf>();
    check(temporary->canonicalized() == temporary, "canonical self retains actual identity as a traced edge");
    temporary->references();
}
void prepared_named_real_entry() {
    static_assert(std::is_nothrow_move_constructible_v<duckdb::LogicalType>);
    static_assert(std::is_nothrow_move_constructible_v<Metadata>);
    static_assert(std::is_nothrow_copy_constructible_v<ExprId>);
    static_assert(std::is_nothrow_move_constructible_v<std::optional<Metadata>>);
    static_assert(!std::is_nothrow_constructible_v<AttributeReference, std::string, duckdb::LogicalType>);
    static_assert(!std::is_nothrow_constructible_v<Alias, Ptr, std::string>);
    const auto list_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    const auto metadata = MetadataBuilder().put("keep", std::string("source")).put("drop", int64_t(7)).build();
    // Ingress now owns a value-equivalent annotation snapshot, not the caller's
    // shared control block; expression identity and ExprIds remain exact.
    const auto annotations = TypeAnnotations::collection(list_type, false);
    Origin origin;
    origin.line = 57;
    origin.object_name = std::u16string(1024, u'a');
    auto input = CurrentOrigin::with_origin(origin, [&] {
        return planning_node<AttributeReference>("items", list_type, false, metadata, ExprId(701),
            std::vector<std::string>{"db", "source"}, annotations);
    });
    origin.object_name = u"caller changed";
    check(input->origin().line == 57 && input->origin().object_name == std::u16string(1024, u'a') &&
        same_type_annotations(input->type_annotations(), annotations) && input->metadata() == metadata && !input->nullable() && input->children().empty(),
        "AttributeReference real entry retains prepared Origin, explicit annotations, metadata and leaf shape");
    auto native_annotations = planning_node<AttributeReference>("native", list_type);
    auto unknown_annotations = planning_node<AttributeReference>("unknown", list_type, true, Metadata{}, ExprId(702),
        std::vector<std::string>{}, TypeAnnotationsPtr{});
    check(native_annotations->type_annotations() && native_annotations->type_annotations()->contains_null() == true &&
        !unknown_annotations->type_annotations(), "absent annotations create native schema facts while explicit nullptr remains unknown");
    const auto tag = TreeNodeTag<std::string>{"prepared-named-clone"};
    input->set_tag_value(tag, std::string("kept"));
    const auto copy = planning_cast<const AttributeReference>(input->clone());
    check(copy && copy != input && copy->fast_equals(*input) && copy->origin().object_name == input->origin().object_name &&
        copy->get_tag_value(tag) == "kept" && same_type_annotations(copy->type_annotations(), annotations),
        "AttributeReference clone preserves ExprId, annotations, Origin and tags through the ordinary constructor");
    const auto canonical = planning_cast<const AttributeReference>(input->canonicalized());
    check(canonical && canonical == input->canonicalized() && canonical->name() == "none" && canonical->nullable() &&
        canonical->qualifier().empty() && canonical->metadata().empty() && canonical->expr_id() == input->expr_id() &&
        same_type_annotations(canonical->type_annotations(), annotations), "AttributeReference canonical cache keeps identity while clearing cosmetic fields");
    check(input->with_nullability(false) == input && input->with_name("items") == input &&
        input->with_qualifier(input->qualifier()) == input && input->with_expr_id(input->expr_id()) == input,
        "no-op AttributeReference with methods preserve original object identity");
    const auto cosmetic = input->with_name("renamed")->with_nullability(true)->with_qualifier({"other"});
    check(cosmetic->expr_id() == input->expr_id() && cosmetic->metadata() == metadata &&
        same_type_annotations(cosmetic->type_annotations(), annotations) && cosmetic->nullable(), "cosmetic attribute changes preserve explicit identity and native annotations");
    const auto changed_type = input->with_data_type(duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
    check(changed_type->expr_id() == input->expr_id() && !changed_type->type_annotations() && changed_type->metadata() == metadata,
        "with_data_type keeps ExprId but explicitly drops incompatible annotation facts");
    const auto before_attribute = ExprId::new_expr_id();
    const auto generated = planning_node<AttributeReference>("generated", duckdb::LogicalType::INTEGER);
    const auto after_attribute = ExprId::new_expr_id();
    check(generated->expr_id().id == before_attribute.id + 1 && after_attribute.id == before_attribute.id + 2,
        "AttributeReference public default ExprId is evaluated exactly once across preparation");
    const auto before_alias = ExprId::new_expr_id();
    const auto generated_alias = planning_node<Alias>(input, "generated alias");
    check(generated_alias->expr_id().id == before_alias.id + 1 && ExprId::new_expr_id().id == before_alias.id + 2,
        "Alias public default ExprId is evaluated exactly once across preparation");
    auto alias = planning_node<Alias>(input, "out", ExprId(705), std::vector<std::string>{"scope"},
        std::nullopt, std::vector<std::string>{"drop"});
    check(alias->child() == input && alias->metadata().contains("keep") && !alias->metadata().contains("drop"),
        "Alias preserves its exact child identity and inherited metadata exclusions");
    auto explicit_empty = planning_node<Alias>(input, "empty", ExprId(703), std::vector<std::string>{}, Metadata{});
    check(explicit_empty->explicit_metadata().has_value() && explicit_empty->metadata().empty(),
        "Alias explicit empty metadata continues to override inherited metadata");
    const auto output = alias->to_attribute();
    check(output->expr_id() == alias->expr_id() && output->name() == "out" && output->qualifier() == alias->qualifier() &&
        same_type_annotations(output->type_annotations(), annotations) && output->metadata() == alias->metadata(),
        "Alias to_attribute forwards actual identity, type annotations, qualifier and metadata");
    Origin call_origin; call_origin.line = 61;
    const auto fresh = CurrentOrigin::with_origin(call_origin, [&] { return input->new_instance(); });
    const auto renamed = CurrentOrigin::with_origin(call_origin, [&] { return alias->with_name("renamed alias"); });
    check(fresh->expr_id() != input->expr_id() && fresh->metadata() == metadata && fresh->origin().line == 61 &&
        renamed->expr_id() == alias->expr_id() && renamed->origin().line == 61,
        "new_instance and with_name keep their original caller-Origin and new/preserved ExprId contracts");
    auto origin_alias = CurrentOrigin::with_origin(origin, [&] { return planning_node<Alias>(input, "origin alias"); });
    origin_alias->set_tag_value(tag, std::string("alias kept"));
    const auto alias_copy = planning_cast<const Alias>(origin_alias->clone());
    check(alias_copy && alias_copy != origin_alias && alias_copy->fast_equals(*origin_alias) &&
        alias_copy->origin().object_name == origin_alias->origin().object_name && alias_copy->get_tag_value(tag) == "alias kept" &&
        alias_copy->explicit_metadata() == origin_alias->explicit_metadata(),
        "Alias clone reconstructs through preparation without losing Origin, tags or other copy arguments");
    rejects([&] { planning_node<AttributeReference>("bad", duckdb::LogicalType::INTEGER, true, metadata, ExprId(704),
        std::vector<std::string>{}, annotations); }, "annotations differ from native type");
    const auto before_bad_alias = ExprId::new_expr_id();
    rejects([&] { planning_node<Alias>(Ptr{}, "bad"); }, "null Alias child");
    check(ExprId::new_expr_id().id == before_bad_alias.id + 2,
        "failed Alias preparation still evaluates the public default ExprId only once");
    auto unresolved = planning_node<Alias>(UnresolvedAttribute::quoted("still_unbound"), "future");
    check(!unresolved->resolved() && !unresolved->to_attribute()->resolved() &&
        planning_node<Alias>(input, "after failure")->to_attribute()->resolved(),
        "preparation does not add eager child type checks and later ordinary named construction remains usable");
}

void prepared_and_real_entry() {
    // Public construction remains fallible and continues to own legacy shared
    // children. No reusable public prepared token can bypass child validation.
    static_assert(!std::is_nothrow_constructible_v<And, Ptr, Ptr>);
    auto left = Literal::true_literal(), right = Literal::false_literal();
    rejects([&] { planning_node<And>(Ptr{}, right); }, "null Catalyst child");
    rejects([&] { planning_node<And>(left, Ptr{}); }, "null Catalyst child");
    auto unresolved = planning_node<And>(UnresolvedAttribute::quoted("not_yet_bound"), left);
    check(!unresolved->resolved(), "And preparation validates children without eagerly requiring resolution or Boolean input types");
    auto integers = planning_node<And>(planning_node<Literal>(duckdb::Value::INTEGER(1)), left);
    check(integers->check_input_data_types().is_failure(), "And still constructs ill-typed descriptions for the normal analyzer to reject");
    Origin origin;
    origin.line = 29;
    origin.object_type = std::u16string(512, u't');
    origin.object_name = std::u16string(512, u'n');
    origin.foreign_error_context = std::make_pair(std::u16string(512, u'f'), std::u16string(512, u'c'));
    auto actual = CurrentOrigin::with_origin(origin, [&] { return planning_node<And>(left, right); });
    origin.object_name = u"caller changed";
    check(actual->left() == left && actual->right() == right && actual->origin().line == 29 &&
        actual->origin().object_name == std::u16string(512, u'n') &&
        actual->origin().foreign_error_context.value().second == std::u16string(512, u'c'),
        "And real constructor owns its prepared Origin snapshot and exact input child identities");
    const TreeNodeTag<std::string> tag{"prepared-and-clone"};
    actual->set_tag_value(tag, std::string("kept"));
    const auto cloned = actual->clone();
    check(cloned != actual && cloned->fast_equals(*actual) && cloned->origin().line == 29 &&
        cloned->origin().object_name == actual->origin().object_name && cloned->get_tag_value(tag) == "kept",
        "real And clone delegates through preparation while preserving Origin, tags and structure");
    const auto canonical = actual->canonicalized();
    check(canonical == actual->canonicalized() &&
        canonical->fast_equals(*planning_node<And>(right, left)->canonicalized()),
        "real And canonical builder uses the ordinary prepared constructor and retains commutative identity");
}

void metadata_and_expression_set() {
    Metadata metadata = MetadataBuilder().put("keep", std::string("yes")).put("drop", int64_t(10))
        .put("array", std::vector<int64_t>{1, 2}).put("nested", MetadataBuilder().put("flag", true).build()).build();
    auto base = planning_node<AttributeReference>("a", duckdb::LogicalType::DECIMAL(18, 3), false, metadata);
    auto inherited = planning_node<Alias>(base, "a", ExprId(30), std::vector<std::string>{}, std::nullopt, std::vector<std::string>{"drop"});
    check(!inherited->metadata().contains("drop") && inherited->metadata().get<std::string>("keep") == "yes" &&
        inherited->data_type() == duckdb::LogicalType::DECIMAL(18, 3), "DuckDB type / inherited metadata");
    auto explicit_metadata = MetadataBuilder().put("drop", int64_t(20)).build();
    auto overridden = planning_node<Alias>(base, "a", ExprId(30), std::vector<std::string>{}, explicit_metadata, std::vector<std::string>{"drop"});
    check(overridden->metadata() == explicit_metadata && overridden->metadata().get<int64_t>("drop") == 20, "explicit metadata wins exclusions");
    auto snapshot = MetadataBuilder().with_metadata(metadata).build();
    check(snapshot == metadata && snapshot.hash_code() == metadata.hash_code() &&
        snapshot.get<Metadata>("nested").get<bool>("flag"), "metadata typed equality/hash");
    auto nan_array = MetadataBuilder().put("double", std::vector<double>{std::numeric_limits<double>::quiet_NaN()}).build();
    auto other_nan = MetadataBuilder().put("double", std::vector<double>{std::numeric_limits<double>::signaling_NaN()}).build();
    check(nan_array == other_nan && nan_array.hash_code() == other_nan.hash_code(), "Java double-array canonical NaN equality/hash");
    check(MetadataBuilder().put("double", std::vector<double>{0.0}).build() !=
        MetadataBuilder().put("double", std::vector<double>{-0.0}).build(), "Java double-array signed zero distinction");
    auto upper = attribute("A", 1), lower = attribute("a", 1), b = attribute("b", 2);
    auto random = planning_node<PropertyLeaf>(false, true);
    ExpressionSet set({upper, lower, b, random, random});
    check(set.size() == 4 && set.contains(lower) && !set.contains(random), "ExpressionSet canonical determinism");
    check(set.removed(lower).size() == 3 && set.removed(random).size() == 4 && set.added(random).size() == 5, "ExpressionSet nondeterministic multiplicity/removal");
    check(set == ExpressionSet({b, upper}) && set.hash_code() == ExpressionSet({b, upper}).hash_code(), "ExpressionSet equality compares deterministic base only");
    bool saw_canonical = false;
    auto filtered = ExpressionSet({upper}).filter([&](const Ptr &e) { saw_canonical = dynamic_cast<const AttributeReference &>(*e).name() == "none"; return true; });
    check(saw_canonical && filtered.iterator().at(0) == upper, "filter uses canonical values but retains originals");
    check(ExpressionSet({upper}).map([&](const Ptr &) -> Ptr { return b; }).contains(b), "ExpressionSet map");
    check(ExpressionSet({upper}).flat_map([&](const Ptr &) { return std::vector<Ptr>{b, b}; }).size() == 1, "ExpressionSet flatMap dedup");
}
// A real managed field owner exercises each production container codec/Trace.
class StoredCollections final : public lemo::execution::PlanningHeapObject {
    using Map = AttributeMap<AttributePtr>;
    using Fields = PlanningFields<AttributeSetStored, ExpressionSetStored, AttributeMapStored<AttributePtr>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<StoredCollections>;
    static GCArgs prepare(PlanningOwnerAccess &access, const AttributeSet &attributes,
                          const ExpressionSet &expressions, const Map &map) {
        return {Fields(std::make_tuple(FieldCodec<AttributeSet>::store(access, attributes),
            FieldCodec<ExpressionSet>::store(access, expressions), FieldCodec<Map>::store(access, map)))};
    }
public:
    StoredCollections(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    AttributeSet attributes() const { auto access = lemo::execution::CurrentAccess::get(); return FieldRead<AttributeSetStored>::read(access, fields_.get<0>()); }
    ExpressionSet expressions() const { auto access = lemo::execution::CurrentAccess::get(); return FieldRead<ExpressionSetStored>::read(access, fields_.get<1>()); }
    Map map() const { auto access = lemo::execution::CurrentAccess::get(); return FieldRead<AttributeMapStored<AttributePtr>>::read(access, fields_.get<2>()); }
private:
    const Fields fields_;
};
void stored_collection_fields_survive_collection() {
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const StoredCollections> root;
    const auto destroyed_before = PropertyLeaf::destroyed();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto key = attribute("key", 9901), value = attribute("value", 9902);
        auto expression = planning_node<PropertyLeaf>();
        root = access.export_root(planning_node<StoredCollections>(AttributeSet(key),
            ExpressionSet(std::vector<Ptr>{expression}), AttributeMap<AttributePtr>({{key, value}})));
    });
    host.collect();
    check(PropertyLeaf::destroyed() == destroyed_before, "Stored ExpressionSet traces its representative and canonical graph");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto owner = access.borrow(root);
        auto attributes = owner->attributes();
        auto entries = owner->map().iterator();
        check(attributes.size() == 1 && entries.size() == 1 && attributes.contains(*entries[0].first) &&
            entries[0].first->expr_id() == ExprId(9901) && entries[0].second->expr_id() == ExprId(9902),
            "stored AttributeSet and AttributeMap trace both keys and graph values across frames");
        auto expressions = owner->expressions();
        auto representatives = expressions.iterator();
        check(representatives.size() == 1 && expressions.contains(representatives[0]),
            "Stored ExpressionSet reads a pinned local value preserving semantic lookup");
    });
    root.reset();
    host.collect();
    check(PropertyLeaf::destroyed() == destroyed_before + 1, "dropping the stored-container owner releases its canonical graph");
    host.close();
}
void real_heap_lifetime_and_frame_boundaries() {
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const Alias> retained;
    lemo::execution::PlanningBorrow<const Alias> expired;
    std::optional<AttributeSet> expired_set;
    const auto destroyed_before = PropertyLeaf::destroyed();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto child = planning_node<PropertyLeaf>();
        auto alias = planning_node<Alias>(child, "retained");
        check(child->canonicalized() == child, "real self canonical edge is traced");
        (void)alias->canonicalized();
        retained = access.export_root(alias);
        expired = alias;
        expired_set.emplace(attribute("frame_only", 9001));
    });
    host.collect();
    check(PropertyLeaf::destroyed() == destroyed_before, "retained real Alias keeps its child across atomic GC");
    rejects([&] { host.close(); }, "external roots");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto alias = access.borrow(retained);
        check(alias->name() == "retained" && alias->child()->canonicalized() == alias->child(),
            "exported root reborrows the same canonical child in a new frame");
        rejects([&] { (void)expired->name(); }, "scope");
        rejects([&] { (void)expired_set->size(); }, "frame");
        rejects([&] { AttributeSet copy(*expired_set); (void)copy; }, "frame");
        check(AttributeSet().subset_of(*expired_set), "empty subset does not read the right-hand frame");
        const AttributeSet live(attribute("live", 9002));
        rejects([&] { (void)live.subset_of(*expired_set); }, "frame");
        rejects([&] { (void)expired_set->subset_of(AttributeSet()); }, "frame");
    });
    retained.reset();
    host.collect();
    check(PropertyLeaf::destroyed() == destroyed_before + 1,
        "dropping the last root collects the real canonical cycle despite expired native copies");
    host.close();
    expired.reset();
    expired_set.reset();
}
void dynamic_pruning_contracts() {
    auto child = planning_node<Literal>(duckdb::Value::BOOLEAN(true));
    auto marker = planning_node<DynamicPruningExpression>(child);
    check(marker->data_type() == duckdb::LogicalType::BOOLEAN && marker->foldable() == child->foldable() &&
        marker->nullable() == child->nullable() && marker->deterministic() == child->deterministic(),
        "DPP Predicate and UnaryExpression source properties");
    check(marker->tree_pattern_bits().contains_pattern(TreePattern::DYNAMIC_PRUNING_EXPRESSION),"DPP planned marker pattern");
    auto other = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN));
    auto copied = planning_cast<const DynamicPruningExpression>(marker->with_new_children({other}));
    check(copied && copied->child() == other && copied->nullable(),"DPP copy preserves type and follows new child nullability");
    check(marker->canonicalized()->fast_equals(*planning_node<DynamicPruningExpression>(child)->canonicalized()),
        "DPP canonicalization preserves marker and child structural equality");
}
} // namespace

static void run_contract(int scenario) {
    if(scenario==8) { real_heap_lifetime_and_frame_boundaries();return; }
    if(scenario==9) { stored_collection_fields_survive_collection();return; }
    lemo::execution::PlanningHeapHost host;
    host.invoke([&](PlanningOwnerAccess &) {
        switch(scenario) {
        case 0: dynamic_pruning_contracts();break;
        case 1: evaluator_definition();break;
        case 2: identity_and_names();break;
        case 3: attribute_containers();break;
        case 4: properties_and_fresh_copy();break;
        case 5: prepared_named_real_entry();break;
        case 6: prepared_and_real_entry();break;
        case 7: metadata_and_expression_set();break;
        default: throw std::invalid_argument("unknown expression metadata scenario");
        }
    });
    host.close();
}

TEST(CatalystExpressions, ExpressionDescriptorsAndManagedValueLifetimes) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(CatalystExpressions, EvaluatorDefinition) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(CatalystExpressions, IdentityAndNames) {
    EXPECT_NO_THROW(run_contract(2));
}

TEST(CatalystExpressions, AttributeContainers) {
    EXPECT_NO_THROW(run_contract(3));
}

TEST(CatalystExpressions, PropertiesAndFreshCopy) {
    EXPECT_NO_THROW(run_contract(4));
}

TEST(CatalystExpressions, PreparedNamedRealEntry) {
    EXPECT_NO_THROW(run_contract(5));
}

TEST(CatalystExpressions, PreparedAndRealEntry) {
    EXPECT_NO_THROW(run_contract(6));
}

TEST(CatalystExpressions, MetadataAndExpressionSet) {
    EXPECT_NO_THROW(run_contract(7));
}

TEST(CatalystExpressions, RealHeapLifetimeAndFrameBoundaries) {
    EXPECT_NO_THROW(run_contract(8));
}

TEST(CatalystExpressions, StoredCollectionFieldsSurviveCollection) {
    EXPECT_NO_THROW(run_contract(9));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
