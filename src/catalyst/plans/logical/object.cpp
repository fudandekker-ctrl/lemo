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
#include "cspark/catalyst/plans/logical/object.hpp"
namespace cspark::catalyst {
DeserializeToObject::DeserializeToObject(Expression::Ptr deserializer, AttributePtr output, Ptr child)
    : ObjectProducingNode<UnaryNode>(std::move(child)), deserializer_(std::move(deserializer)), output_(std::move(output)) {
    if (!deserializer_ || !output_) throw std::invalid_argument("missing DeserializeToObject expression/output");
}
LogicalPlan::Ptr DeserializeToObject::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 2) throw std::invalid_argument("DeserializeToObject expression arity");
    auto output = std::dynamic_pointer_cast<const Attribute>(expressions[1]);
    if (!output) throw std::invalid_argument("DeserializeToObject output requires Attribute");
    return std::make_shared<DeserializeToObject>(expressions[0], std::move(output), child());
}
LogicalPlan::Ptr DeserializeToObject::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DeserializeToObject child arity");
    return std::make_shared<DeserializeToObject>(deserializer_, output_, children[0]);
}
bool DeserializeToObject::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DeserializeToObject &>(plan);
    return deserializer_->fast_equals(*other.deserializer_) && output_->fast_equals(*other.output_);
}
size_t DeserializeToObject::parameter_hash() const { return deserializer_->hash_code() ^ (output_->hash_code() << 1); }
std::string DeserializeToObject::arg_string(size_t fields) const { return deserializer_->simple_string(fields) + ", " + output_->simple_string(fields); }
DeserializeToObject::JsonFields DeserializeToObject::json_fields() const {
    return {{"deserializer", deserializer_->to_json()}, {"outputObjAttr", output_->to_json()}, {"child", child()->to_json()}};
}
SerializeFromObject::SerializeFromObject(Serializer serializer, Ptr child)
    : ObjectConsumer(std::move(child)), serializer_(std::move(serializer)) {
    for (const auto &expression : serializer_) if (!expression) throw std::invalid_argument("null object serializer expression");
}
LogicalPlan::Attributes SerializeFromObject::output() const {
    Attributes result; for (const auto &expression : serializer_) result.push_back(expression->to_attribute()); return result;
}
LogicalPlan::Ptr SerializeFromObject::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != serializer_.size()) throw std::invalid_argument("SerializeFromObject expression arity");
    Serializer serializer;
    for (const auto &expression : expressions) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(expression);
        if (!named) throw std::invalid_argument("SerializeFromObject requires NamedExpression");
        serializer.push_back(std::move(named));
    }
    return std::make_shared<SerializeFromObject>(std::move(serializer), child());
}
LogicalPlan::Ptr SerializeFromObject::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SerializeFromObject child arity");
    return std::make_shared<SerializeFromObject>(serializer_, children[0]);
}
bool SerializeFromObject::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const SerializeFromObject &>(plan);
    if (serializer_.size() != other.serializer_.size()) return false;
    for (size_t i = 0; i < serializer_.size(); ++i) if (!serializer_[i]->fast_equals(*other.serializer_[i])) return false;
    return true;
}
size_t SerializeFromObject::parameter_hash() const {
    size_t hash = serializer_.size(); for (const auto &expression : serializer_) hash ^= expression->hash_code() + (hash << 6) + (hash >> 2); return hash;
}
SerializeFromObject::JsonFields SerializeFromObject::json_fields() const {
    std::string serializer = "[";
    for (size_t i = 0; i < serializer_.size(); ++i) { if (i) serializer += ','; serializer += serializer_[i]->to_json(); }
    return {{"serializer", serializer + ']'}, {"child", child()->to_json()}};
}
std::string SerializeFromObject::arg_string(size_t fields) const {
    std::string text; size_t index = 0;
    for (const auto &expression : serializer_) { if (index++ == fields) { text += ", ..."; break; } if (index > 1) text += ", "; text += expression->simple_string(fields); }
    return text;
}
AppendColumns::AppendColumns(NativeCallablePtr func, duckdb::LogicalType argument_class, PlanSchema argument_schema,
    Expression::Ptr deserializer, Serializer serializer, Ptr child)
    : UnaryNode(std::move(child)), func_(std::move(func)), argument_class_(std::move(argument_class)), argument_schema_(std::move(argument_schema)),
      deserializer_(std::move(deserializer)), serializer_(std::move(serializer)) {
    if (!func_ || !deserializer_) throw std::invalid_argument("missing AppendColumns callable/deserializer");
    for (const auto &expression : serializer_) if (!expression) throw std::invalid_argument("null AppendColumns serializer");
}
LogicalPlan::Attributes AppendColumns::new_columns() const {
    Attributes result;
    for (const auto &expression : serializer_) result.push_back(expression->to_attribute());
    return result;
}
LogicalPlan::Attributes AppendColumns::output() const {
    auto result = child()->output();
    auto columns = new_columns();
    result.insert(result.end(), columns.begin(), columns.end());
    return result;
}
LogicalPlan::Expressions AppendColumns::expression_arguments() const {
    Expressions result{deserializer_};
    result.insert(result.end(), serializer_.begin(), serializer_.end());
    return result;
}
LogicalPlan::Ptr AppendColumns::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != serializer_.size() + 1) throw std::invalid_argument("AppendColumns expression arity");
    Serializer serializer;
    for (size_t i = 1; i < expressions.size(); ++i) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(expressions[i]);
        if (!named) throw std::invalid_argument("AppendColumns serializer requires NamedExpression");
        serializer.push_back(std::move(named));
    }
    return std::make_shared<AppendColumns>(func_, argument_class_, argument_schema_, expressions[0], std::move(serializer), child());
}
LogicalPlan::Ptr AppendColumns::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AppendColumns child arity");
    return std::make_shared<AppendColumns>(func_, argument_class_, argument_schema_, deserializer_, serializer_, children[0]);
}
bool AppendColumns::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const AppendColumns &>(plan);
    if (!func_->equals(*other.func_) || !argument_class_.EqualsIncludingCollation(other.argument_class_) ||
        argument_schema_.fields != other.argument_schema_.fields || serializer_.size() != other.serializer_.size() ||
        !deserializer_->fast_equals(*other.deserializer_)) return false;
    for (size_t i = 0; i < serializer_.size(); ++i) {
        if (!serializer_[i]->fast_equals(*other.serializer_[i])) return false;
    }
    return true;
}
size_t AppendColumns::parameter_hash() const {
    size_t hash = func_->hash_code() ^ argument_class_.Hash();
    const auto combine = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (const auto &field : argument_schema_.fields) combine(field.hash_code());
    combine(deserializer_->hash_code());
    for (const auto &expression : serializer_) combine(expression->hash_code());
    return hash;
}
std::string AppendColumns::arg_string(size_t fields) const {
    return func_->debug_name() + ", " + argument_class_.ToString() + ", " + deserializer_->simple_string(fields);
}
AppendColumns::JsonFields AppendColumns::json_fields() const {
    return {{"function", quote_json(func_->debug_name())}, {"argumentClass", quote_json(argument_class_.ToString())},
        {"serializerCount", std::to_string(serializer_.size())}};
}
} // namespace cspark::catalyst
