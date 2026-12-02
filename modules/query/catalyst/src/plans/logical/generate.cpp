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
#include <unordered_set>
#include <limits>
namespace lemo::catalyst {
Generate::GCArgs Generate::prepare(PlanningOwnerAccess &access,PlanningBorrow<const Generator> generator,std::vector<int32_t> unrequired,
        bool outer,std::optional<std::string> qualifier,Attributes generated,Ptr child) {
    Children raw_children{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    if(!generator)throw std::invalid_argument("null Generate generator");for(const auto &attribute:generated)if(!attribute)throw std::invalid_argument("null Generate output attribute");
    StoredOutput output;output.reserve(generated.size());for(const auto &attribute:generated)output.push_back(access.member(attribute));
    return {std::move(origin),std::move(children),{access.member(generator),std::move(unrequired),outer,std::move(qualifier),std::move(output),std::nullopt,std::nullopt}};
}
Generate::Generate(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Attributes Generate::required_child_output() const {
    auto access=CurrentAccess::get();auto &cached=fields_.get<5>();
    if(!cached){
        const auto &indices=unrequired_child_index();const std::unordered_set<int32_t> unrequired(indices.begin(),indices.end());
        const auto output=child()->output();StoredOutput required;
        for(size_t i=0;i<output.size();++i)if(i>static_cast<size_t>(std::numeric_limits<int32_t>::max())||!unrequired.count(static_cast<int32_t>(i)))required.push_back(access.member(output[i]));
        cached.emplace(std::move(required));
    }
    return FieldRead<StoredOutput>::read(access,*cached);
}
bool Generate::resolved() const {
    auto &cached=fields_.get<6>();
    if(!cached){
        const auto compute=[&](){
            if(!generator()->resolved()||!children_resolved())return false;
            const auto schema=generator()->element_schema();if(!duckdb::StructType::IsStruct(schema))throw std::logic_error("Generator element schema must be STRUCT/TUPLE");
            if(duckdb::StructType::GetChildCount(schema)!=fields_.get<4>().size())return false;
            const auto generated=generator_output();return std::all_of(generated.begin(),generated.end(),[](const auto &a){return a->resolved();});
        };
        cached.emplace(compute());
    }
    return *cached;
}
LogicalPlan::Attributes Generate::nullable_output() const {
    Attributes result;
    for (const auto &attribute : generator_output()) result.push_back(attribute->with_nullability(outer() || attribute->nullable()));
    return result;
}
LogicalPlan::Attributes Generate::qualified_generator_output() const {
    auto result = nullable_output();
    if (qualifier()) for (auto &attribute : result) attribute = attribute->with_qualifier({*qualifier()});
    return result;
}
LogicalPlan::Attributes Generate::output() const {
    auto result = required_child_output(); auto generated = qualified_generator_output();
    result.insert(result.end(), generated.begin(), generated.end()); return result;
}
AttributeSet Generate::produced_attributes() const {
    const auto attrs=generator_output();return AttributeSet::from_expressions(Expressions(attrs.begin(),attrs.end()));
}
LogicalPlan::Expressions Generate::expression_arguments() const {
    Expressions result{generator()};const auto attrs=generator_output();result.insert(result.end(),attrs.begin(),attrs.end()); return result;
}
LogicalPlan::Ptr Generate::copy_with_expressions(Expressions expressions) const {
    auto access=CurrentAccess::get();
    if (expressions.size() != fields_.get<4>().size() + 1) throw std::invalid_argument("Generate expression field arity");
    auto generator = access.cast<const Generator>(expressions[0]);
    if (!generator) throw std::invalid_argument("Generate requires Generator expression");
    Attributes generated;
    for (size_t i = 1; i < expressions.size(); ++i) {
        auto attribute = access.cast<const Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("Generate output requires Attributes");
        generated.push_back(std::move(attribute));
    }
    return NodeFactory<Generate>::make(access, std::move(generator), unrequired_child_index(), outer(), qualifier(), std::move(generated), child());
}
bool Generate::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Generate &>(plan);
    if (unrequired_child_index() != other.unrequired_child_index() || outer() != other.outer() || qualifier() != other.qualifier() ||
        fields_.get<4>().size() != other.fields_.get<4>().size() || !generator()->fast_equals(*other.generator())) return false;
    const auto values=generator_output(),other_values=other.generator_output();
    for(size_t i=0;i<values.size();++i)if(!values[i]->fast_equals(*other_values[i]))return false;
    return true;
}
size_t Generate::parameter_hash() const {
    size_t hash = generator()->hash_code();
    auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (int32_t index : unrequired_child_index()) add(std::hash<int32_t>{}(index));
    add(outer()); add(qualifier().has_value()); if (qualifier()) add(std::hash<std::string>{}(*qualifier()));
    for (const auto &a : generator_output()) add(a->hash_code()); return hash;
}
std::string Generate::arg_string(int32_t fields) const {
    std::string result = generator()->simple_string(fields) + ",[";
    for (size_t i = 0; i < unrequired_child_index().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) { if (i) result += ','; result += std::to_string(unrequired_child_index()[i]); }
    if (unrequired_child_index().size() > lemo::catalyst::diagnostic_field_count(fields)) result += "...";
    result += "],outer=" + std::string(outer() ? "true" : "false");
    if (qualifier()) result += ",qualifier=" + *qualifier();
    result += ",generatorOutput=[";
    const auto output = generator_output();
    for (size_t i = 0; i < output.size() && i < diagnostic_field_count(fields); ++i) { if (i) result += ','; result += output[i]->simple_string(fields); }
    if (output.size() > diagnostic_field_count(fields)) result += "...";
    return result + ']';
}
namespace {
std::string generate_indices(const std::vector<int32_t> &indices) {
    std::string text = "["; for (const auto index : indices) { if (text.size() > 1) text += ','; text += std::to_string(index); } return text + ']';
}
std::string generate_output(const LogicalPlan::Attributes &output, bool code) {
    std::string text = "["; for (const auto &attribute : output) { if (text.size() > 1) text += ','; text += code ? attribute->as_code() : attribute->to_json(); } return text + ']';
}
}
std::string Generate::code_arguments() const {
    return generator()->as_code() + ',' + generate_indices(unrequired_child_index()) + ',' + (outer() ? "true" : "false") + ',' +
        (qualifier() ? quote_json(*qualifier()) : "null") + ',' + generate_output(generator_output(), true) + ',' + child()->as_code();
}
Generate::JsonFields Generate::json_fields() const {
    return {{"generator", generator()->to_json()}, {"unrequiredChildIndex", generate_indices(unrequired_child_index())},
        {"outer", outer() ? "true" : "false"}, {"qualifier", qualifier() ? quote_json(*qualifier()) : "null"},
        {"generatorOutput", generate_output(generator_output(), false)}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
