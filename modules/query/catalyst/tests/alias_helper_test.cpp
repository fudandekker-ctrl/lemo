#include "gtest_runner.hpp"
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
#include "lemo/catalyst/expressions/alias_helper.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
struct Helper : AliasHelper {
    using AliasHelper::get_alias_map;
    using AliasHelper::trim_aliases;
    using AliasHelper::trim_non_top_level_aliases;
    using AliasHelper::replace_alias;
    using AliasHelper::replace_alias_but_keep_name;
};
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
// Metadata-only functions: no aggregate state update or scalar evaluation.
class AggregateFixture final : public AggregateFunction {
    using Fields=PlanningFields<std::vector<cppgc::Member<const Expression>>,bool>;
    struct GCArgs{PreparedOrigin origin;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<AggregateFixture>;
    static GCArgs prepare(Access &,bool ready=true){
        auto origin=capture_origin();
        return {std::move(origin),Fields(std::make_tuple(std::vector<cppgc::Member<const Expression>>{},ready))};
    }
public:
    AggregateFixture(Access &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor)const override{AggregateFunction::Trace(visitor);fields_.Trace(visitor);}
    bool resolved() const override { return ready(); }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { if (!ready()) throw std::logic_error("unbound aggregate type"); return duckdb::LogicalType::BOOLEAN; }
    duckdb::LogicalType agg_buffer_schema() const override { return duckdb::LogicalType::STRUCT({}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "AliasAggregateMetadataFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return ready() == static_cast<const AggregateFixture &>(e).ready(); }
    size_t parameter_hash() const override { return ready(); }
    Ptr copy_with_children(Children) const override { return planning_node<AggregateFixture>(ready()); }
private:
    bool ready()const{return fields_.get<1>();}
    Fields fields_;
};
class VolatileUdf final : public LeafExpression, public UserDefinedExpression {
    using Fields=PlanningFields<std::string>;
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<VolatileUdf>;
    static GCArgs prepare(Access &access){
        auto origin=capture_origin();auto children=LeafLike<Expression>::prepare_children(access,Children{});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(std::string("native_udf")))};
    }
public:
    VolatileUdf(Access &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);fields_.Trace(visitor);}
    const std::string &name() const override { return fields_.get<0>(); }
    bool deterministic() const override { return false; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "AliasNativeUdfMetadataFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return planning_node<VolatileUdf>(); }
private:
    Fields fields_;
};
void logical_overloads() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto leaf = planning_node<LocalRelation>(LogicalPlan::Attributes{a});
    auto scalar = planning_node<Alias>(planning_node<IsNull>(a), "scalar");
    auto aggregate_expression = planning_node<AggregateFixture>()->to_aggregate_expression();
    auto aggregation = planning_node<Alias>(aggregate_expression, "aggregation");
    auto nested = planning_node<Alias>(planning_node<IsNull>(aggregate_expression), "nested");
    auto volatile_alias = planning_node<Alias>(planning_node<VolatileUdf>(), "volatile");
    auto inner_aggregate = planning_node<Aggregate>(Expression::Children{}, Aggregate::AggregateList{aggregation}, leaf);
    auto subquery = planning_node<Alias>(planning_node<ScalarSubquery>(inner_aggregate), "subquery");
    auto unbound_aggregate = planning_node<Alias>(planning_node<AggregateFixture>(false)->to_aggregate_expression(), "unbound");
    auto plan = planning_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a, scalar, aggregation, nested, volatile_alias, subquery, unbound_aggregate}, leaf);
    auto map = Helper::get_alias_map(*plan);
    check(map.size() == 3 && map.contains(*scalar->to_attribute()) && map.contains(*volatile_alias->to_attribute()) && map.contains(*subquery->to_attribute()),
          "aggregate overload retains scalar, volatile UDF and expression-held subquery aliases");
    check(!map.contains(*aggregation->to_attribute()) && !map.contains(*nested->to_attribute()), "actual aggregate expressions are excluded through ordinary descendants");
    auto project = planning_node<Project>(Project::ProjectList{a, scalar, aggregation}, leaf);
    auto projection_map = Helper::get_alias_map(*project);
    check(projection_map.size() == 2 && projection_map.contains(*aggregation->to_attribute()), "project overload delegates all alias outputs without aggregate filtering");
    auto duplicate = planning_node<Alias>(planning_node<IsNotNull>(a), "last", scalar->expr_id());
    auto duplicates = planning_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{scalar, duplicate}, leaf);
    check(*Helper::get_alias_map(*duplicates).get(*scalar->to_attribute()) == duplicate, "aggregate overload keeps last full ExprId definition");
}
void collection_and_output_name() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto plain = planning_node<AttributeReference>("plain", duckdb::LogicalType::BOOLEAN);
    auto metadata = MetadataBuilder().put("key", int64_t(1)).build();
    auto alias = planning_node<Alias>(planning_node<IsNotNull>(a), "c", ExprId::new_expr_id(),
        std::vector<std::string>{"definition"}, metadata, std::vector<std::string>{"key"});
    auto map = Helper::get_alias_map({plain, alias});
    check(map.size() == 1 && !map.contains(*plain) && *map.get(*alias->to_attribute()) == alias, "only alias outputs collected");
    auto output = alias->to_attribute()->with_name("C")->with_qualifier({"consumer"});
    auto result = Helper::replace_alias_but_keep_name(output, map);
    auto expanded = planning_cast<const Alias>(result);
    check(expanded && expanded->child() == alias->child() && expanded->name() == "C", "replace top-level attribute but preserve consumer name");
    check(expanded->expr_id() == alias->expr_id() && expanded->qualifier() == alias->qualifier() && expanded->explicit_metadata() == alias->explicit_metadata() &&
        expanded->non_inheritable_metadata_keys() == alias->non_inheritable_metadata_keys(), "source alias identity, qualifier and metadata retained");
    check(Helper::replace_alias_but_keep_name(plain, map) == plain, "unmatched attribute identity retained");
    auto expanded_filter = Helper::replace_alias(planning_node<IsNull>(output), map);
    check(expanded_filter->semantic_equals(*planning_node<IsNull>(alias->child())), "ordinary predicate substitution drops inserted naming wrappers");
    auto self_definition = planning_node<Alias>(planning_node<IsNull>(a), "self", a->expr_id());
    auto finite = Helper::replace_alias(a, Helper::get_alias_map({self_definition}));
    check(finite->semantic_equals(*self_definition->child()), "transformUp replacement does not recursively expand a redefined ExprId");
    auto duplicate = planning_node<Alias>(planning_node<IsNull>(a), "last", alias->expr_id());
    auto duplicates = Helper::get_alias_map({alias, duplicate});
    check(duplicates.size() == 1 && *duplicates.get(*alias->to_attribute()) == duplicate, "duplicate full ExprId uses final alias definition");
    auto unrelated = planning_node<AttributeReference>("c", duckdb::LogicalType::BOOLEAN);
    check(Helper::replace_alias_but_keep_name(unrelated, map) == unrelated, "same spelling is not the same output identity");
    auto unresolved = planning_node<Alias>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"missing"}), "missing");
    bool rejected = false;
    try { Helper::get_alias_map({unresolved}); } catch (const std::logic_error &) { rejected = true; }
    check(rejected, "unbound alias output identity must not be fabricated");
}
void nested_replacement_and_one_pass() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto defined = planning_node<Alias>(planning_node<IsNull>(a), "c");
    auto attr = defined->to_attribute();
    auto inner = planning_node<IsNotNull>(attr);
    auto metadata = MetadataBuilder().put("outer", int64_t(2)).build();
    auto outer = planning_node<Alias>(inner, "output", ExprId::new_expr_id(), std::vector<std::string>{"q"}, metadata);
    auto result = planning_cast<const Alias>(Helper::replace_alias_but_keep_name(outer, Helper::get_alias_map({defined})));
    check(result && result->expr_id() == outer->expr_id() && result->name() == "output" && result->metadata() == metadata && result->qualifier() == outer->qualifier(),
        "outer NamedExpression retains its identity and annotations");
    check(dynamic_cast<const IsNotNull *>(result->child().operator->()) && result->child()->children()[0] == defined->child(), "nested attributes expand to alias child, not an extra Alias wrapper");
    auto self_alias = planning_node<Alias>(planning_node<IsNull>(a), "self", a->expr_id());
    auto self_map = Helper::get_alias_map({self_alias});
    auto recursive_consumer = planning_node<Alias>(planning_node<IsNotNull>(a), "recursive");
    auto finite = planning_cast<const Alias>(Helper::replace_alias_but_keep_name(recursive_consumer, self_map));
    check(finite->child()->children()[0] == self_alias->child() && finite->child()->children()[0]->children()[0] == a,
        "replacement's self-referencing ExprId is not recursively revisited");
    auto top = planning_cast<const Alias>(Helper::replace_alias_but_keep_name(a, self_map));
    check(top && top->child() == self_alias->child() && top->name() == a->name(), "top-level self-referencing alias also finite");
    auto c = planning_node<AttributeReference>("c", duckdb::LogicalType::BOOLEAN);
    auto b_alias = planning_node<Alias>(c, "b");
    auto c_alias = planning_node<Alias>(a, "c", c->expr_id());
    auto chain_map = Helper::get_alias_map({b_alias, c_alias});
    auto consumer = planning_node<Alias>(planning_node<IsNull>(b_alias->to_attribute()), "consumer");
    auto once = planning_cast<const Alias>(Helper::replace_alias_but_keep_name(consumer, chain_map));
    check(once->child()->children()[0] == c, "one pass does not transitively expand newly inserted attribute");
    auto outer_reference = planning_node<OuterReference>(attr);
    check(Helper::replace_alias_but_keep_name(outer_reference, Helper::get_alias_map({defined})) == outer_reference,
        "outer references are separate named leaves, not local Attributes");
}
void trimming_contracts() {
    auto value = planning_node<AttributeReference>("v", duckdb::LogicalType::INTEGER, false,
        MetadataBuilder().put("keep", true).put("drop", true).build());
    auto inner = planning_node<Alias>(value, "inner");
    auto outer = planning_node<Alias>(inner, "outer", ExprId::new_expr_id(), std::vector<std::string>{"q"}, std::nullopt, std::vector<std::string>{"drop"});
    check(Helper::trim_aliases(outer) == value, "trim all nested aliases");
    auto top = planning_cast<const Alias>(Helper::trim_non_top_level_aliases(outer));
    check(top && top->child() == value && top->expr_id() == outer->expr_id() && top->qualifier() == outer->qualifier() && top->name() == outer->name(), "top alias retains output identity");
    check(top->explicit_metadata() && top->metadata() == outer->metadata() && top->non_inheritable_metadata_keys() == outer->non_inheritable_metadata_keys(), "top alias captures effective metadata before removing child alias");
    auto name = planning_node<Literal>(duckdb::Value("field"));
    auto annotated = planning_node<CreateNamedStruct>(Expression::Children{name, outer});
    auto protected_struct = planning_cast<const CreateNamedStruct>(Helper::trim_aliases(annotated));
    auto retained = planning_cast<const Alias>(protected_struct->val_exprs()[0]);
    check(retained && retained == outer && retained->metadata() == outer->metadata(), "struct immediate metadata alias retains its complete subtree as in source");
    auto empty = planning_node<Alias>(planning_node<Literal>(duckdb::Value(1)), "empty", ExprId::new_expr_id(), std::vector<std::string>{}, Metadata{});
    auto plain = planning_node<CreateNamedStruct>(Expression::Children{name, empty});
    check(planning_cast<const CreateNamedStruct>(Helper::trim_aliases(plain))->val_exprs()[0] == empty->child(), "empty metadata struct aliases trim");
    auto multi = planning_node<MultiAlias>(outer, std::vector<std::string>{"a", "b"});
    check(Helper::trim_aliases(multi) == value, "ordinary MultiAlias removed");
    auto top_multi = planning_cast<const MultiAlias>(Helper::trim_non_top_level_aliases(multi));
    check(top_multi && top_multi->child() == value && top_multi->names() == multi->names(), "top MultiAlias retained without resolving it");
    auto empty_top = planning_cast<const Alias>(Helper::trim_non_top_level_aliases(empty));
    check(empty_top->explicit_metadata() && empty_top->explicit_metadata()->empty(), "explicit empty effective metadata captured");
    auto relation = planning_node<LocalRelation>(LogicalPlan::Attributes{value});
    auto subquery = planning_node<ScalarSubquery>(planning_node<Project>(Project::ProjectList{outer}, relation));
    check(Helper::trim_aliases(subquery) == subquery, "ordinary expression trim does not traverse held subquery LP");
}

}

TEST(CatalystAliasHelper, TrimmingContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { trimming_contracts(); });
    host.close();
}

TEST(CatalystAliasHelper, LogicalOverloads) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { logical_overloads(); });
    host.close();
}

TEST(CatalystAliasHelper, CollectionAndOutputName) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { collection_and_output_name(); });
    host.close();
}

TEST(CatalystAliasHelper, NestedReplacementAndOnePass) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { nested_replacement_and_one_pass(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
