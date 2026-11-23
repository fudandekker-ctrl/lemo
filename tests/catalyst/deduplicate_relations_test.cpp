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
#include "cspark/catalyst/analysis/deduplicate_relations.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
#include "cspark/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "cspark/catalyst/plans/logical/script_transformation.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Names = std::vector<LogicalPlan::Named>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto attr(const char *name = "a") { return std::make_shared<AttributeReference>(name, d::LogicalType::INTEGER); }
auto relation(AttributePtr a) { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); }
auto join(Plan left, Plan right) { return std::make_shared<Join>(left, right, JoinType::parse("inner")); }
auto dedup(Plan p) { return DeduplicateRelations().apply(p); }
void renewal() {
    auto a = attr(); auto input = relation(a);
    auto result = std::dynamic_pointer_cast<const Join>(dedup(join(input, input)));
    check(result->duplicate_resolved() && result->left() == input && result->right()->output()[0]->expr_id() != a->expr_id(),
          "self join renews right relation and retains left identity");
    auto alias = std::make_shared<Alias>(a, "x");
    auto project = std::make_shared<Project>(Names{alias, alias}, input);
    TreeNodeTag<int> tag{"dataset_id"}; project->set_tag_value(tag, 42);
    result = std::dynamic_pointer_cast<const Join>(dedup(join(project, project)));
    check(result->duplicate_resolved() && result->right()->output()[0]->expr_id() == result->right()->output()[1]->expr_id(),
          "duplicate Project aliases map to one new identity");
    check(result->right()->get_tag_value(tag) == 42, "renewal retains source tags");
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{}, Names{alias, alias}, input);
    result = std::dynamic_pointer_cast<const Join>(dedup(join(aggregate, aggregate)));
    check(result->duplicate_resolved() && result->right()->output()[0]->expr_id() == result->right()->output()[1]->expr_id(),
          "duplicate Aggregate aliases retain shared identity");
    // These named fields test LP identity only, not an executable window function.
    auto window = std::make_shared<Window>(Names{alias, alias}, Expression::Children{}, SortOrder::Ordering{}, input);
    result = std::dynamic_pointer_cast<const Join>(dedup(join(window, window)));
    check(result->duplicate_resolved(), "Window outputs and child outputs are renewed");
    auto three = std::dynamic_pointer_cast<const Union>(dedup(std::make_shared<Union>(LogicalPlan::Children{input,input,input})));
    check(three->duplicate_resolved(), "three repeated relations have distinct identities");
    check(dedup(input) == input, "single relation remains identical");
}
void collector() {
    auto a = attr(); auto input = relation(a); auto x = std::make_shared<Alias>(a, "x");
    // Different producer classes avoid first-pass class-bucket renewal, forcing the collector.
    std::vector<Plan> producers{
        std::make_shared<Project>(Names{x,x}, input),
        std::make_shared<Aggregate>(Expression::Children{}, Names{x,x}, input),
        std::make_shared<SerializeFromObject>(Names{x}, input),
        std::make_shared<Window>(Names{x}, Expression::Children{}, SortOrder::Ordering{}, input),
        std::make_shared<AttachDistributedSequence>(x->to_attribute(), input),
        std::make_shared<ScriptTransformation>("cat", LogicalPlan::Attributes{x->to_attribute()}, input, ScriptInputOutputSchema{}),
        std::make_shared<Expand>(Expand::Projections{{a,std::make_shared<Literal>(d::Value(1))}}, LogicalPlan::Attributes{a,x->to_attribute()}, input)
    };
    for (const auto &right : producers) {
        auto result = std::dynamic_pointer_cast<const Join>(dedup(join(relation(x->to_attribute()), right)));
        check(result->duplicate_resolved(), "collector renews conflicting output producer");
        check(result->right()->node_name() == right->node_name(), "collector preserves producer node kind");
        if (dynamic_cast<const Expand *>(right.get()))
            check(result->right()->output()[0]->expr_id() == a->expr_id(), "Expand collector preserves inherited output");
    }
    auto outer = std::make_shared<OuterReference>(a);
    auto generator = std::make_shared<Explode>(std::make_shared<Literal>(d::Value::LIST(d::LogicalType::INTEGER,{d::Value(1)})));
    auto generated = std::make_shared<Generate>(generator,std::vector<int32_t>{},false,std::nullopt,LogicalPlan::Attributes{a},std::make_shared<OneRowRelation>());
    auto generated_join = std::dynamic_pointer_cast<const Join>(dedup(join(input,generated)));
    check(generated_join->duplicate_resolved(), "Generate collector renews generated attributes");
    auto projected = std::make_shared<Project>(Names{outer}, std::make_shared<OneRowRelation>());
    auto result = std::dynamic_pointer_cast<const Join>(dedup(join(input,projected)));
    check(result->duplicate_resolved() && dynamic_cast<const Alias *>(result->right()->expressions()[0].get()),
          "conflicting projected OuterReference gets source Alias wrapper");
    for (bool all : {false,true}) {
        auto i = std::dynamic_pointer_cast<const Intersect>(dedup(std::make_shared<Intersect>(input,input,all)));
        auto e = std::dynamic_pointer_cast<const Except>(dedup(std::make_shared<Except>(input,input,all)));
        check(i->duplicate_resolved() && e->duplicate_resolved() && i->is_all()==all && e->is_all()==all,
              "set operations renew right and preserve ALL flag");
    }
    auto stream = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, true);
    auto u = std::dynamic_pointer_cast<const Union>(dedup(std::make_shared<Union>(LogicalPlan::Children{stream,stream})));
    auto p = std::dynamic_pointer_cast<const Project>(u->children()[1]);
    check(u->duplicate_resolved() && u->children()[0] == stream && p && p->child() == stream,
          "streaming Union uses source projection while retaining shared child");
    auto by_name = std::make_shared<Union>(LogicalPlan::Children{stream,stream},true);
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
        auto old = std::make_shared<AttributeReference>("old",type,false,metadata,ExprId::new_expr_id(),std::vector<std::string>{"q"});
        auto target = std::make_shared<AttributeReference>("new",type,true,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},facts);
        auto plan = std::make_shared<Project>(Names{old},relation(old));
        auto mapped = plan->rewrite_attrs(AttributeMap<AttributePtr>({{old,target}}));
        const auto output = mapped->output()[0];
        check(output->expr_id()==target->expr_id() && output->name()=="old" && !output->nullable() && output->metadata()==metadata && output->qualifier()==old->qualifier(),
              "rewrite uses target identity but retains old top-level properties");
        check(same_type_annotations(output->type_annotations(),facts), "rewrite preserves complete target nested type");
        auto inner = std::make_shared<Project>(Names{std::make_shared<OuterReference>(old)},std::make_shared<OneRowRelation>());
        auto filter = std::make_shared<Filter>(std::make_shared<Exists>(inner),relation(old));
        auto rewritten = std::dynamic_pointer_cast<const Filter>(filter->rewrite_attrs(AttributeMap<AttributePtr>({{old,target}})));
        auto subquery = std::dynamic_pointer_cast<const Exists>(rewritten->condition());
        const auto out = subquery->plan()->output()[0];
        check(out->expr_id()==target->expr_id() && same_type_annotations(out->type_annotations(),facts), "subquery OuterReference retains full target type");
        auto annotated = relation(target);
        auto self = std::dynamic_pointer_cast<const Join>(dedup(join(annotated,std::make_shared<Project>(Names{target},annotated))));
        check(self->duplicate_resolved() && same_type_annotations(self->right()->output()[0]->type_annotations(),facts),
              "actual relation renewal propagates nested facts through Project");
    }
}
void subqueries() {
    auto a = attr(); auto input = relation(a);
    auto inner = std::make_shared<Project>(Names{std::make_shared<OuterReference>(a)},input);
    auto filter = std::make_shared<Filter>(std::make_shared<Exists>(inner),input);
    auto result = std::dynamic_pointer_cast<const Filter>(dedup(filter));
    auto exists = std::dynamic_pointer_cast<const Exists>(result->condition());
    check(exists->plan()->children()[0]->output()[0]->expr_id()!=a->expr_id(), "embedded plan shares renewal map with outer child");
    check(exists->plan()->output()[0]->expr_id()==a->expr_id(),
          "inner relation renewal leaves outer reference attached to outer scope");
}
void guards() {
    auto a = attr(); auto b = attr("b");
    auto streaming = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a},nullptr,true);
    auto broken = std::make_shared<Project>(Names{a},relation(b));
    auto result = std::dynamic_pointer_cast<const Join>(dedup(join(streaming,broken)));
    check(!result->duplicate_resolved() && result->right()==broken, "missingInput guard leaves conflict for checking");
    auto opaque = std::make_shared<DeserializeToObject>(b,a,relation(b));
    result = std::dynamic_pointer_cast<const Join>(dedup(join(streaming,opaque)));
    check(!result->duplicate_resolved() && result->right()==opaque, "empty source collector does not manufacture success");
    auto lateral = std::make_shared<LateralJoin>(relation(a),std::make_shared<LateralSubquery>(relation(a)),JoinType::parse("inner"),std::nullopt);
    auto resolved = std::dynamic_pointer_cast<const LateralJoin>(dedup(lateral));
    check(resolved->duplicate_resolved(), "LateralSubquery output participates in common renewal map");
}

}
int main() {
    try { renewal(); collector(); complete_type_mapping(); subqueries(); guards(); std::cout << "deduplicate relations contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
