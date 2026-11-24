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
DeserializeToObject::GCArgs DeserializeToObject::prepare(PlanningOwnerAccess &access,
        Expression::Ptr deserializer, AttributePtr output, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!deserializer || !output) throw std::invalid_argument("missing DeserializeToObject expression/output");
    return {std::move(origin), std::move(children), {access.member(deserializer), access.member(output)}};
}
DeserializeToObject::DeserializeToObject(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ObjectProducingNode<UnaryNode>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr DeserializeToObject::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != 2) throw std::invalid_argument("DeserializeToObject expression arity");
    auto output = access.cast<const Attribute>(expressions[1]);
    if (!output) throw std::invalid_argument("DeserializeToObject output requires Attribute");
    return NodeFactory<DeserializeToObject>::make(access, expressions[0], std::move(output), child());
}
LogicalPlan::Ptr DeserializeToObject::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("DeserializeToObject child arity");
    return NodeFactory<DeserializeToObject>::make(access, deserializer(), output_obj_attr(), children[0]);
}
bool DeserializeToObject::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DeserializeToObject &>(plan);
    return deserializer()->fast_equals(*other.deserializer()) && output_obj_attr()->fast_equals(*other.output_obj_attr());
}
size_t DeserializeToObject::parameter_hash() const { return deserializer()->hash_code() ^ (output_obj_attr()->hash_code() << 1); }
std::string DeserializeToObject::arg_string(size_t fields) const { return deserializer()->simple_string(fields) + ", " + output_obj_attr()->simple_string(fields); }
DeserializeToObject::JsonFields DeserializeToObject::json_fields() const {
    return {{"deserializer", deserializer()->to_json()}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}};
}
SerializeFromObject::GCArgs SerializeFromObject::prepare(PlanningOwnerAccess &access, Serializer serializer, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = ObjectConsumer::prepare_children(access, std::move(raw_children));
    for (const auto &expression : serializer) if (!expression) throw std::invalid_argument("null object serializer expression");
    StoredSerializer stored;
    stored.reserve(serializer.size());
    for (const auto &expression : serializer) stored.push_back(access.member(expression));
    return {std::move(origin), std::move(children), {std::move(stored)}};
}
SerializeFromObject::SerializeFromObject(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ObjectConsumer(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes SerializeFromObject::output() const {
    Attributes result; for (const auto &expression : serializer()) result.push_back(expression->to_attribute()); return result;
}
LogicalPlan::Ptr SerializeFromObject::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != fields_.get<0>().size()) throw std::invalid_argument("SerializeFromObject expression arity");
    Serializer serializer;
    for (const auto &expression : expressions) {
        auto named = access.cast<const NamedExpression>(expression);
        if (!named) throw std::invalid_argument("SerializeFromObject requires NamedExpression");
        serializer.push_back(std::move(named));
    }
    return NodeFactory<SerializeFromObject>::make(access, std::move(serializer), child());
}
LogicalPlan::Ptr SerializeFromObject::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("SerializeFromObject child arity");
    return NodeFactory<SerializeFromObject>::make(access, serializer(), children[0]);
}
bool SerializeFromObject::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const SerializeFromObject &>(plan);
    if (fields_.get<0>().size() != other.fields_.get<0>().size()) return false;
    const auto values = serializer(), other_values = other.serializer();
    for (size_t i = 0; i < values.size(); ++i) if (!values[i]->fast_equals(*other_values[i])) return false;
    return true;
}
size_t SerializeFromObject::parameter_hash() const {
    size_t hash = fields_.get<0>().size(); for (const auto &expression : serializer()) hash ^= expression->hash_code() + (hash << 6) + (hash >> 2); return hash;
}
SerializeFromObject::JsonFields SerializeFromObject::json_fields() const {
    const auto values = serializer();
    std::string text = "[";
    for (size_t i = 0; i < values.size(); ++i) { if (i) text += ','; text += values[i]->to_json(); }
    return {{"serializer", text + ']'}, {"child", child()->to_json()}};
}
std::string SerializeFromObject::arg_string(size_t fields) const {
    std::string text; size_t index = 0;
    for (const auto &expression : serializer()) { if (index++ == fields) { text += ", ..."; break; } if (index > 1) text += ", "; text += expression->simple_string(fields); }
    return text;
}
AppendColumns::GCArgs AppendColumns::prepare(PlanningOwnerAccess &access, NativeCallablePtr func,
        duckdb::LogicalType argument_class, PlanSchema argument_schema, Expression::Ptr deserializer, Serializer serializer, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!func || !deserializer) throw std::invalid_argument("missing AppendColumns callable/deserializer");
    for (const auto &expression : serializer) if (!expression) throw std::invalid_argument("null AppendColumns serializer");
    StoredSerializer stored;
    stored.reserve(serializer.size());
    for (const auto &expression : serializer) stored.push_back(access.member(expression));
    return {std::move(origin), std::move(children), {access.member(func), qualify_native(std::move(argument_class)),
        qualify_native(std::move(argument_schema)), access.member(deserializer), std::move(stored)}};
}
AppendColumns::AppendColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes AppendColumns::new_columns() const {
    Attributes result;
    for (const auto &expression : serializer()) result.push_back(expression->to_attribute());
    return result;
}
LogicalPlan::Attributes AppendColumns::output() const {
    auto result = child()->output();
    auto columns = new_columns();
    result.insert(result.end(), columns.begin(), columns.end());
    return result;
}
LogicalPlan::Expressions AppendColumns::expression_arguments() const {
    Expressions result{deserializer()};
    const auto values = serializer();
    result.insert(result.end(), values.begin(), values.end());
    return result;
}
LogicalPlan::Ptr AppendColumns::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != fields_.get<4>().size() + 1) throw std::invalid_argument("AppendColumns expression arity");
    Serializer serializer;
    for (size_t i = 1; i < expressions.size(); ++i) {
        auto named = access.cast<const NamedExpression>(expressions[i]);
        if (!named) throw std::invalid_argument("AppendColumns serializer requires NamedExpression");
        serializer.push_back(std::move(named));
    }
    return NodeFactory<AppendColumns>::make(access, func(), argument_class(), argument_schema(), expressions[0], std::move(serializer), child());
}
LogicalPlan::Ptr AppendColumns::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("AppendColumns child arity");
    return NodeFactory<AppendColumns>::make(access, func(), argument_class(), argument_schema(), deserializer(), serializer(), children[0]);
}
bool AppendColumns::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const AppendColumns &>(plan);
    if (!func()->equals(*other.func()) || !argument_class().EqualsIncludingCollation(other.argument_class()) ||
        argument_schema().fields != other.argument_schema().fields || fields_.get<4>().size() != other.fields_.get<4>().size() ||
        !deserializer()->fast_equals(*other.deserializer())) return false;
    const auto values = serializer(), other_values = other.serializer();
    for (size_t i = 0; i < values.size(); ++i) {
        if (!values[i]->fast_equals(*other_values[i])) return false;
    }
    return true;
}
size_t AppendColumns::parameter_hash() const {
    size_t hash = func()->hash_code() ^ argument_class().Hash();
    const auto combine = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (const auto &field : argument_schema().fields) combine(field.hash_code());
    combine(deserializer()->hash_code());
    for (const auto &expression : serializer()) combine(expression->hash_code());
    return hash;
}
std::string AppendColumns::arg_string(size_t fields) const {
    return func()->debug_name() + ", " + argument_class().ToString() + ", " + deserializer()->simple_string(fields);
}
AppendColumns::JsonFields AppendColumns::json_fields() const {
    return {{"function", quote_json(func()->debug_name())}, {"argumentClass", quote_json(argument_class().ToString())},
        {"serializerCount", std::to_string(fields_.get<4>().size())}};
}
} // namespace cspark::catalyst
