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
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Names = std::vector<LogicalPlan::Named>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto attr(const char *name = "a") { return make_node<AttributeReference>(name, d::LogicalType::INTEGER); }
auto relation(AttributePtr a) { return make_node<LocalRelation>(LogicalPlan::Attributes{a}); }
auto join(Plan left, Plan right) { return make_node<Join>(left, right, JoinType::parse("inner")); }
auto dedup(Plan p) { return make_node<DeduplicateRelations>()->apply(p); }
void renewal() {
    auto a = attr(); auto input = relation(a);
    auto result = CurrentAccess::get().cast<const Join>(dedup(join(input, input)));
    check(result->duplicate_resolved() && result->left() == input && result->right()->output().at(0)->expr_id() != a->expr_id(),
          "self join renews right relation and retains left identity");
    auto alias = make_node<Alias>(a, "x");
    auto project = make_node<Project>(Names{alias, alias}, input);
    TreeNodeTag<int> tag{"dataset_id"}; project->set_tag_value(tag, 42);
    result = CurrentAccess::get().cast<const Join>(dedup(join(project, project)));
    check(result->duplicate_resolved() && result->right()->output().at(0)->expr_id() == result->right()->output().at(1)->expr_id(),
          "duplicate Project aliases map to one new identity");
    check(result->right()->get_tag_value(tag) == 42, "renewal retains source tags");
    auto aggregate = make_node<Aggregate>(Expression::Children{}, Names{alias, alias}, input);
    result = CurrentAccess::get().cast<const Join>(dedup(join(aggregate, aggregate)));
    check(result->duplicate_resolved() && result->right()->output().at(0)->expr_id() == result->right()->output().at(1)->expr_id(),
          "duplicate Aggregate aliases retain shared identity");
    // These named fields test LP identity only, not an executable window function.
    auto window = make_node<Window>(Names{alias, alias}, Expression::Children{}, SortOrder::Ordering{}, input);
    result = CurrentAccess::get().cast<const Join>(dedup(join(window, window)));
    check(result->duplicate_resolved(), "Window outputs and child outputs are renewed");
    auto three = CurrentAccess::get().cast<const Union>(dedup(make_node<Union>(LogicalPlan::Children{input,input,input})));
    check(three->duplicate_resolved(), "three repeated relations have distinct identities");
    check(dedup(input) == input, "single relation remains identical");
}
void collector() {
    auto a = attr(); auto input = relation(a); auto x = make_node<Alias>(a, "x");
    // Different producer classes avoid first-pass class-bucket renewal, forcing the collector.
    std::vector<Plan> producers{
        make_node<Project>(Names{x,x}, input),
        make_node<Aggregate>(Expression::Children{}, Names{x,x}, input),
        make_node<SerializeFromObject>(Names{x}, input),
        make_node<Window>(Names{x}, Expression::Children{}, SortOrder::Ordering{}, input),
        make_node<AttachDistributedSequence>(x->to_attribute(), input),
        make_node<ScriptTransformation>("cat", LogicalPlan::Attributes{x->to_attribute()}, input, ScriptInputOutputSchema{}),
        make_node<Expand>(Expand::Projections{{a,make_node<Literal>(d::Value(1))}}, LogicalPlan::Attributes{a,x->to_attribute()}, input)
    };
    for (const auto &right : producers) {
        auto result = CurrentAccess::get().cast<const Join>(dedup(join(relation(x->to_attribute()), right)));
        check(result->duplicate_resolved(), "collector renews conflicting output producer");
        check(result->right()->node_name() == right->node_name(), "collector preserves producer node kind");
        if (CurrentAccess::get().cast<const Expand>(right))
            check(result->right()->output().at(0)->expr_id() == a->expr_id(), "Expand collector preserves inherited output");
    }
    auto outer = make_node<OuterReference>(a);
    auto generator = make_node<Explode>(make_node<Literal>(d::Value::LIST(d::LogicalType::INTEGER,{d::Value(1)})));
    auto generated = make_node<Generate>(generator,std::vector<int32_t>{},false,std::nullopt,LogicalPlan::Attributes{a},make_node<OneRowRelation>());
    auto generated_join = CurrentAccess::get().cast<const Join>(dedup(join(input,generated)));
    check(generated_join->duplicate_resolved(), "Generate collector renews generated attributes");
    auto projected = make_node<Project>(Names{outer}, make_node<OneRowRelation>());
    auto result = CurrentAccess::get().cast<const Join>(dedup(join(input,projected)));
    check(result->duplicate_resolved() && CurrentAccess::get().cast<const Alias>(result->right()->expressions()[0]),
          "conflicting projected OuterReference gets source Alias wrapper");
    for (bool all : {false,true}) {
        auto i = CurrentAccess::get().cast<const Intersect>(dedup(make_node<Intersect>(input,input,all)));
        auto e = CurrentAccess::get().cast<const Except>(dedup(make_node<Except>(input,input,all)));
        check(i->duplicate_resolved() && e->duplicate_resolved() && i->is_all()==all && e->is_all()==all,
              "set operations renew right and preserve ALL flag");
    }
    auto stream = make_node<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, true);
    auto u = CurrentAccess::get().cast<const Union>(dedup(make_node<Union>(LogicalPlan::Children{stream,stream})));
    auto p = CurrentAccess::get().cast<const Project>(u->children()[1]);
    check(u->duplicate_resolved() && u->children()[0] == stream && p && p->child() == stream,
          "streaming Union uses source projection while retaining shared child");
    auto by_name = make_node<Union>(LogicalPlan::Children{stream,stream},true);
    check(dedup(by_name)==by_name, "by-name Union waits for its own resolution");
}
void complete_type_mapping() {
    auto integer = d::LogicalType::INTEGER;
    auto nested_type = d::LogicalType::STRUCT({{"n",integer}});
    auto metadata = MetadataBuilder().put("field", true).build();
    auto nested = TypeAnnotations::struct_type(nested_type, {{"n",integer,false,metadata,{}}});
    std::vector<std::pair<d::LogicalType,TypeAnnotationsPtr>> types{
        {nested_type,nested},
        {d::LogicalType::LIST(nested_type), TypeAnnotations::collection(d::LogicalType::LIST(nested_type), false,nested)},
        {d::LogicalType::MAP(integer,nested_type), TypeAnnotations::map(d::LogicalType::MAP(integer,nested_type),false,{},nested)}
    };
    for (const auto &[type,facts] : types) {
        auto old = make_node<AttributeReference>("old",type,false,metadata,ExprId::new_expr_id(),std::vector<std::string>{"q"});
        auto target = make_node<AttributeReference>("new",type,true,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},facts);
        auto plan = make_node<Project>(Names{old},relation(old));
        auto mapped = plan->rewrite_attrs(AttributeMap<AttributePtr>({{old,target}}));
        const auto output = mapped->output().at(0);
        check(output->expr_id()==target->expr_id() && output->name()=="old" && !output->nullable() && output->metadata()==metadata && output->qualifier()==old->qualifier(),
              "rewrite uses target identity but retains old top-level properties");
        check(same_type_annotations(output->type_annotations(),facts), "rewrite preserves complete target nested type");
        auto inner = make_node<Project>(Names{make_node<OuterReference>(old)},make_node<OneRowRelation>());
        auto filter = make_node<Filter>(make_node<Exists>(inner),relation(old));
        auto rewritten = CurrentAccess::get().cast<const Filter>(filter->rewrite_attrs(AttributeMap<AttributePtr>({{old,target}})));
        auto subquery = CurrentAccess::get().cast<const Exists>(rewritten->condition());
        const auto out = subquery->plan()->output().at(0);
        check(out->expr_id()==target->expr_id() && same_type_annotations(out->type_annotations(),facts), "subquery OuterReference retains full target type");
        auto annotated = relation(target);
        auto self = CurrentAccess::get().cast<const Join>(dedup(join(annotated,make_node<Project>(Names{target},annotated))));
        check(self->duplicate_resolved() && same_type_annotations(self->right()->output().at(0)->type_annotations(),facts),
              "actual relation renewal propagates nested facts through Project");
    }
}
void subqueries() {
    auto a = attr(); auto input = relation(a);
    auto inner = make_node<Project>(Names{make_node<OuterReference>(a)},input);
    auto filter = make_node<Filter>(make_node<Exists>(inner),input);
    auto result = CurrentAccess::get().cast<const Filter>(dedup(filter));
    auto exists = CurrentAccess::get().cast<const Exists>(result->condition());
    check(exists->plan()->children()[0]->output().at(0)->expr_id()!=a->expr_id(), "embedded plan shares renewal map with outer child");
    check(exists->plan()->output().at(0)->expr_id()==a->expr_id(),
          "inner relation renewal leaves outer reference attached to outer scope");
}
void merge_source_renewal() {
    const auto a = attr();
    const auto target = make_node<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, true);
    const auto source = relation(a);
    const auto condition = make_node<Literal>(duckdb::Value::BOOLEAN(true));
    const auto action = make_node<DeleteAction>(std::optional<Expression::Ptr>{});
    const MergeIntoTable::Actions matched{action}, empty;
    const auto merge = make_node<MergeIntoTable>(target, source, condition, matched, empty, empty, false);

    const auto renewed = CurrentAccess::get().cast<const MergeIntoTable>(dedup(merge));
    check(renewed->duplicate_resolved() && renewed->target_table() == target &&
          renewed->source_table()->output().at(0)->expr_id() != a->expr_id(),
          "second-pass MERGE deduplication refreshes only the source output identity");
    check(renewed->merge_condition() == condition && renewed->matched_actions() == matched,
          "MERGE deduplication preserves condition and actions");

    const auto broken = make_node<Project>(Names{a}, relation(attr("b")));
    const auto pending = make_node<MergeIntoTable>(target, broken, condition, matched, empty, empty, false);
    check(dedup(pending) == pending, "MERGE keeps a source with missing input for later analysis");
}
void guards() {
    auto a = attr(); auto b = attr("b");
    auto streaming = make_node<LocalRelation>(LogicalPlan::Attributes{a},nullptr,true);
    auto broken = make_node<Project>(Names{a},relation(b));
    auto result = CurrentAccess::get().cast<const Join>(dedup(join(streaming,broken)));
    check(!result->duplicate_resolved() && result->right()==broken, "missingInput guard leaves conflict for checking");
    auto opaque = make_node<DeserializeToObject>(b,a,relation(b));
    result = CurrentAccess::get().cast<const Join>(dedup(join(streaming,opaque)));
    check(!result->duplicate_resolved() && result->right()==opaque, "empty source collector does not manufacture success");
    auto lateral = make_node<LateralJoin>(relation(a),make_node<LateralSubquery>(relation(a)),JoinType::parse("inner"),std::nullopt);
    auto resolved = CurrentAccess::get().cast<const LateralJoin>(dedup(lateral));
    check(resolved->duplicate_resolved(), "LateralSubquery output participates in common renewal map");
}

}

TEST(CatalystDeduplicateRelations, Renewal) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { renewal(); });
}

TEST(CatalystDeduplicateRelations, Collector) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { collector(); });
}

TEST(CatalystDeduplicateRelations, CompleteTypeMapping) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { complete_type_mapping(); });
}

TEST(CatalystDeduplicateRelations, Subqueries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subqueries(); });
}

TEST(CatalystDeduplicateRelations, MergeSourceRenewal) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { merge_source_renewal(); });
}

TEST(CatalystDeduplicateRelations, Guards) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { guards(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
