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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/aggregate_support_adapter.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"

namespace lemo::catalyst {
namespace {
const AggregateSupportAdapter &require_support(const AggregateSupportAdapter *adapter) {
    if (!adapter) throw UnsupportedMetadataOperation("Aggregate companion requires qualified backend layout/binary/imperative facts");
    return *adapter;
}
bool binary_stable(const LogicalPlan::Expressions &keys, const AggregateSupportAdapter *adapter) {
    for (const auto &key : keys) {
        if (!key) throw std::invalid_argument("null Aggregate grouping expression");
        const auto native_type = key->data_type();
        const AnnotatedType type(native_type, key->type_annotations());
        if (!require_support(adapter).is_binary_stable(type)) return false;
    }
    return true;
}
std::string hint_identity(PlanningBorrow<const AggregateHint> hint) {
    return hint ? std::to_string(CurrentAccess::get().identity_hash(hint)) : "null";
}
}
bool Aggregate::is_aggregate_buffer_mutable(const PlanSchema &schema, const AggregateSupportAdapter *adapter) {
    for (const auto &field : schema.fields) {
        const AnnotatedType type(field.data_type, field.type_annotations);
        if (!require_support(adapter).is_mutable_buffer_type(type)) return false;
    }
    return true;
}
bool Aggregate::supports_hash_aggregate(const Attributes &attributes, const Expressions &grouping, const AggregateSupportAdapter *adapter) {
    // Source fromAttributes builds the complete schema before either forall.
    PlanSchema schema;
    for (const auto &attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null Aggregate buffer attribute");
        schema.fields.push_back({attribute->name(), attribute->data_type(), attribute->nullable(), attribute->metadata(), attribute->type_annotations()});
    }
    return is_aggregate_buffer_mutable(schema, adapter) && binary_stable(grouping, adapter);
}
bool Aggregate::supports_object_hash_aggregate(const std::vector<PlanningBorrow<const AggregateExpression>> &expressions,
        const Expressions &grouping, const AggregateSupportAdapter *adapter) {
    if (!binary_stable(grouping, adapter)) return false;
    // Source map(_.aggregateFunction) is eager; exists then short-circuits.
    std::vector<PlanningBorrow<const AggregateFunction>> functions;
    for (const auto &expression : expressions) {
        if (!expression) throw std::invalid_argument("null AggregateExpression");
        functions.push_back(expression->aggregate_function());
    }
    for (const auto &function : functions) if (require_support(adapter).is_typed_imperative(function)) return true;
    return false;
}
Aggregate::GCArgs Aggregate::prepare(PlanningOwnerAccess &access,Expressions grouping,AggregateList aggregates,
        Ptr child,PlanningBorrow<const AggregateHint> hint) {
    Children raw_children{std::move(child)};auto origin=capture_origin();
    auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    for(const auto &e:grouping)if(!e)throw std::invalid_argument("null Aggregate grouping expression");
    for(const auto &e:aggregates)if(!e)throw std::invalid_argument("null Aggregate output expression");
    StoredGroups groups;groups.reserve(grouping.size());for(const auto &e:grouping)groups.push_back(access.member(e));
    StoredAggregates outputs;outputs.reserve(aggregates.size());for(const auto &e:aggregates)outputs.push_back(access.member(e));
    return {std::move(origin),std::move(children),{std::move(groups),std::move(outputs),access.member(hint),std::nullopt}};
}
Aggregate::Aggregate(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Attributes Aggregate::output() const { Attributes result;for(const auto &e:aggregate_expressions())result.push_back(e->to_attribute());return result; }
LogicalPlan::Expressions Aggregate::expression_arguments() const {
    auto result=grouping_expressions();const auto outputs=aggregate_expressions();result.insert(result.end(),outputs.begin(),outputs.end());return result;
}
bool Aggregate::resolved() const {
    auto &cached=fields_.get<3>();
    if(!cached) {
        auto access=CurrentAccess::get();bool window=false;
        for(const auto &e:aggregate_expressions()) {
            if(e->exists([&](const Expression::Ptr &node){return bool(access.cast<const WindowExpression>(node));})) {window=true;break;}
        }
        const auto all=expressions();
        const bool result=std::all_of(all.begin(),all.end(),[](const Expression::Ptr &e){return e->resolved();})&&children_resolved()&&!window;
        cached.emplace(result);
    }
    return *cached;
}
ExpressionSet Aggregate::compute_valid_constraints(const ConstraintOptions &options) const {
    AggregateList non_aggregate;for(const auto &e:aggregate_expressions())if(!AggregateExpression::contains_aggregate(*e))non_aggregate.push_back(e);
    return get_all_valid_constraints(non_aggregate,options,options.null_safe_equality);
}
bool Aggregate::group_only() const {
    if(fields_.get<0>().empty())return false;
    auto access=CurrentAccess::get();const auto grouping=grouping_expressions();const auto outputs=aggregate_expressions();
    return std::all_of(outputs.begin(),outputs.end(),[&](const Named &e){
        auto alias=access.cast<const Alias>(e);Expression::Ptr expression=alias?alias->child():Expression::Ptr(e);
        return expression->foldable()||std::any_of(grouping.begin(),grouping.end(),[&](const Expression::Ptr &g){return expression->semantic_equals(*g);});
    });
}
LogicalPlan::Ptr Aggregate::copy_with_children(Children children) const { auto access=CurrentAccess::get();return NodeFactory<Aggregate>::make(access,grouping_expressions(),aggregate_expressions(),children.at(0),hint()); }
LogicalPlan::Ptr Aggregate::copy_with_expressions(Expressions expressions) const {
    const auto count=fields_.get<0>().size();if(expressions.size()!=count+fields_.get<1>().size())throw std::invalid_argument("Aggregate expression field arity");
    auto access=CurrentAccess::get();Expressions grouping(expressions.begin(),expressions.begin()+count);AggregateList aggregates;
    for(auto it=expressions.begin()+count;it!=expressions.end();++it){auto named=access.cast<const NamedExpression>(*it);if(!named)throw std::invalid_argument("Aggregate requires NamedExpression outputs");aggregates.push_back(std::move(named));}
    return NodeFactory<Aggregate>::make(access,std::move(grouping),std::move(aggregates),child(),hint());
}
bool Aggregate::same_parameters(const LogicalPlan &other) const {
    const auto &aggregate=static_cast<const Aggregate &>(other);auto access=CurrentAccess::get();
    if(!access.same_identity(hint(),aggregate.hint())||fields_.get<0>().size()!=aggregate.fields_.get<0>().size()||fields_.get<1>().size()!=aggregate.fields_.get<1>().size())return false;
    const auto groups=grouping_expressions(),other_groups=aggregate.grouping_expressions();const auto outputs=aggregate_expressions(),other_outputs=aggregate.aggregate_expressions();
    for(size_t i=0;i<groups.size();++i)if(!groups[i]->fast_equals(*other_groups[i]))return false;
    for(size_t i=0;i<outputs.size();++i)if(!outputs[i]->fast_equals(*other_outputs[i]))return false;
    return true;
}
size_t Aggregate::parameter_hash() const {
    auto access=CurrentAccess::get();size_t hash=access.identity_hash(hint())^fields_.get<0>().size();
    for(const auto &e:expression_arguments())hash^=e->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);return hash;
}
std::string Aggregate::arg_string(int32_t fields) const {
    const auto grouping=grouping_expressions();const auto outputs=aggregate_expressions();
    const auto list = [fields](const auto &items) {
        const auto count = std::min(diagnostic_field_count(fields), items.size());
        std::string text = "[";
        for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += items[i]->simple_string(fields); }
        if (count < items.size()) { if (count) text += ", "; text += "... " + std::to_string(items.size() - count) + " more fields"; }
        return text + ']';
    };
    std::string result;
    if (!grouping.empty()) result = list(grouping);
    if (!outputs.empty()) { if (!result.empty()) result += ", "; result += list(outputs); }
    if (hint()) { if (!result.empty()) result += ", "; result += "AggregateHint(identity=" + hint_identity(hint()) + ')'; }
    return result;
}
std::string Aggregate::code_arguments() const {
    const auto encode = [](const auto &items) {
        std::string result = "Seq(";
        for (size_t i = 0; i < items.size(); ++i) { if (i) result += ','; result += items[i]->as_code(); }
        return result + ')';
    };
    return encode(grouping_expressions()) + ',' + encode(aggregate_expressions()) + ',' + child()->as_code() + ',' +
        (hint() ? "Some(AggregateHint(identity=" + hint_identity(hint()) + "))" : "None");
}
AnyTreeNode::JsonFields Aggregate::json_fields() const {
    auto encode=[](const auto &items){std::string result="[";for(size_t i=0;i<items.size();++i){if(i)result+=',';result+=items[i]->to_json();}return result+']';};
    return {{"groupingExpressions",encode(grouping_expressions())},{"aggregateExpressions",encode(aggregate_expressions())},{"child",child()->to_json()},
        {"hint",hint()?"{\"class\":\"AggregateHint\",\"identity\":"+hint_identity(hint())+'}':"null"}};
}
} // namespace lemo::catalyst
