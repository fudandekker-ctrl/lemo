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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <unordered_set>
#include <limits>
namespace cspark::catalyst {
Generate::Generate(std::shared_ptr<const Generator> generator, std::vector<int32_t> unrequired, bool outer,
    std::optional<std::string> qualifier, Attributes generated, Ptr child)
    : UnaryNode(std::move(child)), generator_(std::move(generator)), unrequired_(std::move(unrequired)),
      outer_(outer), qualifier_(std::move(qualifier)), generated_(std::move(generated)) {
    if (!generator_) throw std::invalid_argument("null Generate generator");
    for (const auto &attribute : generated_) if (!attribute) throw std::invalid_argument("null Generate output attribute");
}
const LogicalPlan::Attributes &Generate::required_child_output() const {
    std::call_once(required_once_, [&] {
        const std::unordered_set<int32_t> unrequired(unrequired_.begin(), unrequired_.end());
        const auto output = child()->output(); Attributes required;
        for (size_t i = 0; i < output.size(); ++i) {
            if (i > static_cast<size_t>(std::numeric_limits<int32_t>::max()) || !unrequired.count(static_cast<int32_t>(i)))
                required.push_back(output[i]);
        }
        required_ = std::move(required);
    });
    return required_;
}
bool Generate::resolved() const {
    std::call_once(resolved_once_, [&] {
        if (!generator_->resolved() || !children_resolved()) { generate_resolved_ = false; return; }
        const auto schema = generator_->element_schema();
        if (!duckdb::StructType::IsStruct(schema))
            throw std::logic_error("Generator element schema must be STRUCT/TUPLE");
        if (duckdb::StructType::GetChildCount(schema) != generated_.size()) { generate_resolved_ = false; return; }
        generate_resolved_ = std::all_of(generated_.begin(), generated_.end(), [](const auto &a) { return a->resolved(); });
    });
    return generate_resolved_;
}
LogicalPlan::Attributes Generate::nullable_output() const {
    Attributes result;
    for (const auto &attribute : generated_) result.push_back(attribute->with_nullability(outer_ || attribute->nullable()));
    return result;
}
LogicalPlan::Attributes Generate::qualified_generator_output() const {
    auto result = nullable_output();
    if (qualifier_) for (auto &attribute : result) attribute = attribute->with_qualifier({*qualifier_});
    return result;
}
LogicalPlan::Attributes Generate::output() const {
    auto result = required_child_output(); auto generated = qualified_generator_output();
    result.insert(result.end(), generated.begin(), generated.end()); return result;
}
AttributeSet Generate::produced_attributes() const {
    return AttributeSet::from_expressions(Expressions(generated_.begin(), generated_.end()));
}
LogicalPlan::Expressions Generate::expression_arguments() const {
    Expressions result{generator_}; result.insert(result.end(), generated_.begin(), generated_.end()); return result;
}
LogicalPlan::Ptr Generate::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != generated_.size() + 1) throw std::invalid_argument("Generate expression field arity");
    auto generator = std::dynamic_pointer_cast<const Generator>(expressions[0]);
    if (!generator) throw std::invalid_argument("Generate requires Generator expression");
    Attributes generated;
    for (size_t i = 1; i < expressions.size(); ++i) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("Generate output requires Attributes");
        generated.push_back(std::move(attribute));
    }
    return std::make_shared<Generate>(std::move(generator), unrequired_, outer_, qualifier_, std::move(generated), child());
}
bool Generate::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Generate &>(plan);
    if (unrequired_ != other.unrequired_ || outer_ != other.outer_ || qualifier_ != other.qualifier_ ||
        generated_.size() != other.generated_.size() || !generator_->fast_equals(*other.generator_)) return false;
    for (size_t i = 0; i < generated_.size(); ++i) if (!generated_[i]->fast_equals(*other.generated_[i])) return false;
    return true;
}
size_t Generate::parameter_hash() const {
    size_t hash = generator_->hash_code();
    auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (int32_t index : unrequired_) add(std::hash<int32_t>{}(index));
    add(outer_); add(qualifier_.has_value()); if (qualifier_) add(std::hash<std::string>{}(*qualifier_));
    for (const auto &a : generated_) add(a->hash_code()); return hash;
}
std::string Generate::arg_string(size_t fields) const {
    std::string result = generator_->simple_string(fields) + ",[";
    for (size_t i = 0; i < unrequired_.size() && i < fields; ++i) { if (i) result += ','; result += std::to_string(unrequired_[i]); }
    if (unrequired_.size() > fields) result += "...";
    result += "],outer=" + std::string(outer_ ? "true" : "false");
    if (qualifier_) result += ",qualifier=" + *qualifier_;
    return result;
}
Generate::JsonFields Generate::json_fields() const {
    return {{"outer", outer_ ? "true" : "false"}, {"qualifier", qualifier_ ? quote_json(*qualifier_) : "null"},
            {"generatorOutputCount", std::to_string(generated_.size())}};
}
} // namespace cspark::catalyst
