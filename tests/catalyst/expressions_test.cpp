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
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <type_traits>
#include <iostream>
#include <thread>
#include <set>
#include <limits>

namespace {
using namespace cspark::catalyst;
using Ptr = Expression::Ptr;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
// Planning-property fixtures; they perform no SQL value calculation.
class PropertyLeaf final : public LeafExpression {
public:
    PropertyLeaf(bool deterministic = true, bool stateful = false, bool throwable = false)
        : deterministic_(deterministic), stateful_(stateful), throwable_(throwable) {}
    bool deterministic() const override { return deterministic_; }
    bool stateful() const override { return stateful_; }
    bool throwable() const override { return throwable_; }
    bool nullable() const override { return false; }
    bool foldable() const override { return deterministic_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "PropertyLeaf"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &expression) const override {
        const auto &other = dynamic_cast<const PropertyLeaf &>(expression);
        return deterministic_ == other.deterministic_ && stateful_ == other.stateful_ && throwable_ == other.throwable_;
    }
    size_t parameter_hash() const override { return deterministic_ + 2 * stateful_ + 4 * throwable_; }
    Ptr copy_with_children(Children) const override { return std::make_shared<PropertyLeaf>(deterministic_, stateful_, throwable_); }
private:
    const bool deterministic_, stateful_, throwable_;
};
class Pair final : public BinaryExpression {
public:
    Pair(Ptr a, Ptr b, bool valid = true) : BinaryExpression(std::move(a), std::move(b)), valid_(valid) {}
    duckdb::LogicalType data_type() const override { return left()->data_type(); }
    TypeCheckResult check_input_data_types() const override { return valid_ ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch, "fixture mismatch", {{"parameter", "left"}}}; }
    std::string node_name() const override { return "Pair"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return left()->as_code() + ',' + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", "0"}, {"right", "1"}}; }
protected:
    bool same_parameters(const Expression &other) const override { return valid_ == dynamic_cast<const Pair &>(other).valid_; }
    size_t parameter_hash() const override { return valid_; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Pair>(children[0], children[1], valid_); }
private:
    const bool valid_;
};
auto attribute(std::string name, int64_t id) { return std::make_shared<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER, true, Metadata{}, ExprId(id)); }
class TestGenerator final : public Generator {
public:
    const Children &children() const override { return children_; }
    duckdb::LogicalType element_schema() const override {
        return duckdb::LogicalType::STRUCT({{"column", duckdb::LogicalType::INTEGER}});
    }
    std::string node_name() const override { return "TestGenerator"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<TestGenerator>(); }
private:
    const Children children_;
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
    check(upper->with_name("A").get() == upper.get() && upper->with_expr_id(ExprId(1)).get() == upper.get(), "no-op attribute copy");
    check(upper->new_instance()->expr_id() != upper->expr_id() && upper->clone()->fast_equals(*upper), "newInstance vs clone");
    auto alias = std::make_shared<Alias>(upper, "out", ExprId(20), std::vector<std::string>{"q"});
    check(!alias->foldable() && alias->resolved() && alias->to_attribute()->expr_id() == ExprId(20) && alias->references().contains(*upper), "Alias output vs input references");
    auto alias_copy = std::dynamic_pointer_cast<const Alias>(alias->with_new_children({fake}));
    check(alias_copy->expr_id() == alias->expr_id() && alias_copy->qualifier() == alias->qualifier() && alias_copy->child() == fake, "Alias otherCopyArgs");
    check(alias->new_instance()->expr_id() != alias->expr_id() && alias->with_name("other")->expr_id() == alias->expr_id(), "Alias newInstance/rename");
    auto generator = std::make_shared<TestGenerator>();
    check(generator->resolved() && !std::make_shared<Alias>(generator, "generated")->resolved(), "Generator Alias requires Generate lowering");
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x.y"});
    auto unresolved_alias = std::make_shared<Alias>(unresolved, "a.b");
    check(!unresolved_alias->resolved() && !unresolved_alias->to_attribute()->resolved() &&
        dynamic_cast<const UnresolvedAttribute &>(*unresolved_alias->to_attribute()).name_parts() == std::vector<std::string>{"a.b"}, "unresolved alias must retain one quoted part");
    rejects([&] { unresolved->data_type(); }, "unresolved attribute");
    check(unresolved->new_instance().get() == unresolved.get() && AttributeSet(unresolved).contains(*unresolved), "unresolved structural set fallback");
    auto outer = std::make_shared<OuterReference>(upper);
    check(outer->references().empty() && outer->children().empty() && outer->to_attribute()->expr_id() == upper->expr_id(), "outer reference must not appear as local child/reference");
    auto outer_clone = std::dynamic_pointer_cast<const OuterReference>(outer->clone());
    check(outer_clone->expression() == upper && outer->new_instance()->expr_id() != upper->expr_id(), "outer non-child clone/new identity");
    check(alias->tree_pattern_bits().contains_all_patterns({TreePattern::ALIAS, TreePattern::ATTRIBUTE_REFERENCE}), "expression pattern union");
}
void attribute_containers() {
    auto upper = attribute("A", 1), lower = attribute("a", 1), b = attribute("B", 2), fake = attribute("a", 3);
    AttributeSet a(upper), bs(b);
    check(a.contains(*lower) && !a.contains(*fake) && !a.contains(*b), "set id membership");
    check(a.added(lower).size() == 1 && a.united(bs).size() == 2, "set dedup/union");
    check(a.subset_of(a.united(bs)) && !a.united(bs).subset_of(a) && a == AttributeSet(lower), "set equality/subset");
    auto pair = std::make_shared<Pair>(upper, std::make_shared<Alias>(b, "out"));
    check(AttributeSet::from_expressions({pair}) == a.united(bs), "recursive references must include Alias child");
    auto both = a.united(bs);
    check(both.difference(bs) == a && both.intersect(bs) == bs && both.removed(lower) == bs, "set difference/intersection");
    check(both.iterator()[0] == upper && both.iterator()[1] == b && both.hash_code() == bs.united(a).hash_code(), "insertion iteration/order-independent hash");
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
    auto other_process = std::make_shared<AttributeReference>("A", duckdb::LogicalType::INTEGER, true, Metadata{}, ExprId(1, process));
    check(!a.contains(*other_process) && !map.contains(*other_process), "container must not drop UUID from identity");
}
void properties_and_fresh_copy() {
    auto leaf = std::make_shared<PropertyLeaf>(), random = std::make_shared<PropertyLeaf>(false, true, true);
    auto pure = std::make_shared<Pair>(leaf, leaf);
    auto mixed = std::make_shared<Pair>(leaf, random);
    check(pure->foldable() && pure->deterministic() && pure->resolved() && !pure->throwable(), "default child properties");
    check(!mixed->foldable() && !mixed->deterministic() && mixed->throwable() && !random->semantic_equals(*random), "nondeterminism must prohibit semantic equality");
    check(!std::make_shared<Pair>(leaf, leaf, false)->resolved(), "type check participates in resolution");
    check(pure->fresh_copy_if_contains_stateful_expression().get() == pure.get(), "stateless freshness preserves identity");
    Origin source; source.line = 1; source.start_position = 1;
    Ptr root = CurrentOrigin::with_origin(source, [&] { return std::make_shared<Pair>(leaf, mixed); });
    TreeNodeTag<std::string> tag{"fresh"}; root->set_tag_value(tag, std::string("retained"));
    auto after = root->fresh_copy_if_contains_stateful_expression();
    check(root->fast_equals(*after) && root.get() != after.get() && after->origin().line == 1 && after->get_tag_value(tag) == "retained", "fresh-copy structural equality/origin/tags");
    check(after->children()[0] == leaf && after->children()[1]->children()[1] != random, "fresh-copy stateful descendants only");
    root->set_tag_value(TreeNodeTag<std::string>{"functionAliasName"}, std::string("sql_alias"));
    check(root->pretty_name() == "sql_alias", "function alias tag");
    std::weak_ptr<const Expression> weak;
    { auto temporary = std::make_shared<PropertyLeaf>(); weak = temporary; temporary->canonicalized(); temporary->references(); }
    check(weak.expired(), "self-canonicalization shared_ptr cycle");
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
    const auto annotations = TypeAnnotations::collection(list_type, false);
    Origin origin;
    origin.line = 57;
    origin.object_name = std::u16string(1024, u'a');
    auto input = CurrentOrigin::with_origin(origin, [&] {
        return std::make_shared<AttributeReference>("items", list_type, false, metadata, ExprId(701),
            std::vector<std::string>{"db", "source"}, annotations);
    });
    origin.object_name = u"caller changed";
    check(input->origin().line == 57 && input->origin().object_name == std::u16string(1024, u'a') &&
        input->type_annotations() == annotations && input->metadata() == metadata && !input->nullable() && input->children().empty(),
        "AttributeReference real entry retains prepared Origin, explicit annotations, metadata and leaf shape");
    auto native_annotations = std::make_shared<AttributeReference>("native", list_type);
    auto unknown_annotations = std::make_shared<AttributeReference>("unknown", list_type, true, Metadata{}, ExprId(702),
        std::vector<std::string>{}, TypeAnnotationsPtr{});
    check(native_annotations->type_annotations() && native_annotations->type_annotations()->contains_null() == true &&
        !unknown_annotations->type_annotations(), "absent annotations create native schema facts while explicit nullptr remains unknown");
    const auto tag = TreeNodeTag<std::string>{"prepared-named-clone"};
    input->set_tag_value(tag, std::string("kept"));
    const auto copy = std::dynamic_pointer_cast<const AttributeReference>(input->clone());
    check(copy && copy != input && copy->fast_equals(*input) && copy->origin().object_name == input->origin().object_name &&
        copy->get_tag_value(tag) == "kept" && copy->type_annotations() == annotations,
        "AttributeReference clone preserves ExprId, annotations, Origin and tags through the ordinary constructor");
    const auto canonical = std::dynamic_pointer_cast<const AttributeReference>(input->canonicalized());
    check(canonical && canonical == input->canonicalized() && canonical->name() == "none" && canonical->nullable() &&
        canonical->qualifier().empty() && canonical->metadata().empty() && canonical->expr_id() == input->expr_id() &&
        canonical->type_annotations() == annotations, "AttributeReference canonical cache keeps identity while clearing cosmetic fields");
    check(input->with_nullability(false).get() == input.get() && input->with_name("items").get() == input.get() &&
        input->with_qualifier(input->qualifier()).get() == input.get() && input->with_expr_id(input->expr_id()).get() == input.get(),
        "no-op AttributeReference with methods preserve original shared identity");
    const auto cosmetic = input->with_name("renamed")->with_nullability(true)->with_qualifier({"other"});
    check(cosmetic->expr_id() == input->expr_id() && cosmetic->metadata() == metadata &&
        cosmetic->type_annotations() == annotations && cosmetic->nullable(), "cosmetic attribute changes preserve explicit identity and native annotations");
    const auto changed_type = input->with_data_type(duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
    check(changed_type->expr_id() == input->expr_id() && !changed_type->type_annotations() && changed_type->metadata() == metadata,
        "with_data_type keeps ExprId but explicitly drops incompatible annotation facts");
    const auto before_attribute = ExprId::new_expr_id();
    const auto generated = std::make_shared<AttributeReference>("generated", duckdb::LogicalType::INTEGER);
    const auto after_attribute = ExprId::new_expr_id();
    check(generated->expr_id().id == before_attribute.id + 1 && after_attribute.id == before_attribute.id + 2,
        "AttributeReference public default ExprId is evaluated exactly once across preparation");
    const auto before_alias = ExprId::new_expr_id();
    const auto generated_alias = std::make_shared<Alias>(input, "generated alias");
    check(generated_alias->expr_id().id == before_alias.id + 1 && ExprId::new_expr_id().id == before_alias.id + 2,
        "Alias public default ExprId is evaluated exactly once across preparation");
    auto alias = std::make_shared<Alias>(input, "out", ExprId(705), std::vector<std::string>{"scope"},
        std::nullopt, std::vector<std::string>{"drop"});
    check(alias->child() == input && alias->metadata().contains("keep") && !alias->metadata().contains("drop"),
        "Alias preserves its exact shared child and inherited metadata exclusions");
    auto explicit_empty = std::make_shared<Alias>(input, "empty", ExprId(703), std::vector<std::string>{}, Metadata{});
    check(explicit_empty->explicit_metadata().has_value() && explicit_empty->metadata().empty(),
        "Alias explicit empty metadata continues to override inherited metadata");
    const auto output = alias->to_attribute();
    check(output->expr_id() == alias->expr_id() && output->name() == "out" && output->qualifier() == alias->qualifier() &&
        output->type_annotations() == annotations && output->metadata() == alias->metadata(),
        "Alias to_attribute forwards actual identity, type annotations, qualifier and metadata");
    Origin call_origin; call_origin.line = 61;
    const auto fresh = CurrentOrigin::with_origin(call_origin, [&] { return input->new_instance(); });
    const auto renamed = CurrentOrigin::with_origin(call_origin, [&] { return alias->with_name("renamed alias"); });
    check(fresh->expr_id() != input->expr_id() && fresh->metadata() == metadata && fresh->origin().line == 61 &&
        renamed->expr_id() == alias->expr_id() && renamed->origin().line == 61,
        "new_instance and with_name keep their original caller-Origin and new/preserved ExprId contracts");
    auto origin_alias = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<Alias>(input, "origin alias"); });
    origin_alias->set_tag_value(tag, std::string("alias kept"));
    const auto alias_copy = std::dynamic_pointer_cast<const Alias>(origin_alias->clone());
    check(alias_copy && alias_copy != origin_alias && alias_copy->fast_equals(*origin_alias) &&
        alias_copy->origin().object_name == origin_alias->origin().object_name && alias_copy->get_tag_value(tag) == "alias kept" &&
        alias_copy->explicit_metadata() == origin_alias->explicit_metadata(),
        "Alias clone reconstructs through preparation without losing Origin, tags or other copy arguments");
    rejects([&] { std::make_shared<AttributeReference>("bad", duckdb::LogicalType::INTEGER, true, metadata, ExprId(704),
        std::vector<std::string>{}, annotations); }, "annotations differ from native type");
    const auto before_bad_alias = ExprId::new_expr_id();
    rejects([&] { std::make_shared<Alias>(Ptr{}, "bad"); }, "null Alias child");
    check(ExprId::new_expr_id().id == before_bad_alias.id + 2,
        "failed Alias preparation still evaluates the public default ExprId only once");
    auto unresolved = std::make_shared<Alias>(UnresolvedAttribute::quoted("still_unbound"), "future");
    check(!unresolved->resolved() && !unresolved->to_attribute()->resolved() &&
        std::make_shared<Alias>(input, "after failure")->to_attribute()->resolved(),
        "preparation does not add eager child type checks and later ordinary named construction remains usable");
}

void prepared_and_real_entry() {
    // Public construction remains fallible and continues to own legacy shared
    // children. No reusable public prepared token can bypass child validation.
    static_assert(!std::is_nothrow_constructible_v<And, Ptr, Ptr>);
    auto left = Literal::true_literal(), right = Literal::false_literal();
    rejects([&] { std::make_shared<And>(Ptr{}, right); }, "null Catalyst child");
    rejects([&] { std::make_shared<And>(left, Ptr{}); }, "null Catalyst child");
    auto unresolved = std::make_shared<And>(UnresolvedAttribute::quoted("not_yet_bound"), left);
    check(!unresolved->resolved(), "And preparation validates children without eagerly requiring resolution or Boolean input types");
    auto integers = std::make_shared<And>(std::make_shared<Literal>(duckdb::Value::INTEGER(1)), left);
    check(integers->check_input_data_types().is_failure(), "And still constructs ill-typed descriptions for the normal analyzer to reject");
    Origin origin;
    origin.line = 29;
    origin.object_type = std::u16string(512, u't');
    origin.object_name = std::u16string(512, u'n');
    origin.foreign_error_context = std::make_pair(std::u16string(512, u'f'), std::u16string(512, u'c'));
    auto actual = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<And>(left, right); });
    origin.object_name = u"caller changed";
    check(actual->left() == left && actual->right() == right && actual->origin().line == 29 &&
        actual->origin().object_name == std::u16string(512, u'n') &&
        actual->origin().foreign_error_context->second == std::u16string(512, u'c'),
        "And real constructor owns its prepared Origin snapshot and exact input child identities");
    const TreeNodeTag<std::string> tag{"prepared-and-clone"};
    actual->set_tag_value(tag, std::string("kept"));
    const auto cloned = actual->clone();
    check(cloned != actual && cloned->fast_equals(*actual) && cloned->origin().line == 29 &&
        cloned->origin().object_name == actual->origin().object_name && cloned->get_tag_value(tag) == "kept",
        "real And clone delegates through preparation while preserving Origin, tags and structure");
    const auto canonical = actual->canonicalized();
    check(canonical == actual->canonicalized() &&
        canonical->fast_equals(*std::make_shared<And>(right, left)->canonicalized()),
        "real And canonical builder uses the ordinary prepared constructor and retains commutative identity");
}

void metadata_and_expression_set() {
    Metadata metadata = MetadataBuilder().put("keep", std::string("yes")).put("drop", int64_t(10))
        .put("array", std::vector<int64_t>{1, 2}).put("nested", MetadataBuilder().put("flag", true).build()).build();
    auto base = std::make_shared<AttributeReference>("a", duckdb::LogicalType::DECIMAL(18, 3), false, metadata);
    auto inherited = std::make_shared<Alias>(base, "a", ExprId(30), std::vector<std::string>{}, std::nullopt, std::vector<std::string>{"drop"});
    check(!inherited->metadata().contains("drop") && inherited->metadata().get<std::string>("keep") == "yes" &&
        inherited->data_type() == duckdb::LogicalType::DECIMAL(18, 3), "DuckDB type / inherited metadata");
    auto explicit_metadata = MetadataBuilder().put("drop", int64_t(20)).build();
    auto overridden = std::make_shared<Alias>(base, "a", ExprId(30), std::vector<std::string>{}, explicit_metadata, std::vector<std::string>{"drop"});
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
    auto random = std::make_shared<PropertyLeaf>(false, true);
    ExpressionSet set({upper, lower, b, random, random});
    check(set.size() == 4 && set.contains(lower) && !set.contains(random), "ExpressionSet canonical determinism");
    check(set.removed(lower).size() == 3 && set.removed(random).size() == 4 && set.added(random).size() == 5, "ExpressionSet nondeterministic multiplicity/removal");
    check(set == ExpressionSet({b, upper}) && set.hash_code() == ExpressionSet({b, upper}).hash_code(), "ExpressionSet equality compares deterministic base only");
    bool saw_canonical = false;
    auto filtered = ExpressionSet({upper}).filter([&](const Ptr &e) { saw_canonical = dynamic_cast<const AttributeReference &>(*e).name() == "none"; return true; });
    check(saw_canonical && filtered.iterator()[0] == upper, "filter uses canonical values but retains originals");
    check(ExpressionSet({upper}).map([&](const Ptr &) -> Ptr { return b; }).contains(b), "ExpressionSet map");
    check(ExpressionSet({upper}).flat_map([&](const Ptr &) { return std::vector<Ptr>{b, b}; }).size() == 1, "ExpressionSet flatMap dedup");
}
} // namespace
int main() {
    try { identity_and_names(); attribute_containers(); properties_and_fresh_copy(); prepared_named_real_entry(); prepared_and_real_entry(); metadata_and_expression_set(); std::cout << "Catalyst expression contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
