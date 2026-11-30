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
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
namespace lemo::catalyst {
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
std::string DeserializeToObject::arg_string(int32_t fields) const { return deserializer()->simple_string(fields) + ", " + output_obj_attr()->simple_string(fields); }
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
std::string SerializeFromObject::arg_string(int32_t fields) const {
    std::string text; size_t index = 0;
    for (const auto &expression : serializer()) { if (index++ == lemo::catalyst::diagnostic_field_count(fields)) { text += ", ..."; break; } if (index > 1) text += ", "; text += expression->simple_string(fields); }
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
std::string AppendColumns::arg_string(int32_t fields) const {
    return func()->debug_name() + ", " + argument_class().ToString() + ", " + deserializer()->simple_string(fields);
}
AppendColumns::JsonFields AppendColumns::json_fields() const {
    return {{"function", quote_json(func()->debug_name())}, {"argumentClass", quote_json(argument_class().ToString())},
        {"serializerCount", std::to_string(fields_.get<4>().size())}};
}

TypedFilter::GCArgs TypedFilter::prepare(PlanningOwnerAccess &access, NativeCallablePtr func,
        duckdb::LogicalType argument_class, PlanSchema argument_schema, Expression::Ptr deserializer, Ptr child) {
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, Children{std::move(child)});
    if (!func || !deserializer || func->result_type().native_type != duckdb::LogicalType::BOOLEAN ||
        !func->argument_type().native_type.EqualsIncludingCollation(deserializer->data_type()) ||
        !argument_class.EqualsIncludingCollation(deserializer->data_type()))
        throw std::invalid_argument("TypedFilter requires a matching native Boolean callable");
    return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(func),
        qualify_native(std::move(argument_class)), qualify_native(std::move(argument_schema)), access.member(deserializer)))};
}
Expression::Ptr TypedFilter::typed_condition(Expression::Ptr input) const {
    if (!input || !input->data_type().EqualsIncludingCollation(func()->argument_type().native_type) ||
        !same_type_annotations(input->type_annotations(), func()->argument_type().annotations))
        throw std::invalid_argument("TypedFilter object input requires native rebinding");
    auto access = CurrentAccess::get();
    return NodeFactory<ApplyFunctionExpression>::make(access, func(), Expression::Children{std::move(input)});
}
LogicalPlan::Ptr TypedFilter::with_object_producer_child(Ptr object) const {
    if (!object || object->output().size() != 1) throw std::invalid_argument("TypedFilter requires one object output");
    auto access = CurrentAccess::get();
    const auto condition = typed_condition(object->output()[0]);
    return NodeFactory<Filter>::make(access, condition, std::move(object));
}
LogicalPlan::Ptr TypedFilter::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 1) throw std::invalid_argument("TypedFilter expression arity");
    auto access = CurrentAccess::get();
    return NodeFactory<TypedFilter>::make(access, func(), argument_class(), argument_schema(), expressions[0], child());
}
LogicalPlan::Ptr TypedFilter::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("TypedFilter child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<TypedFilter>::make(access, func(), argument_class(), argument_schema(), deserializer(), children[0]);
}
bool TypedFilter::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const TypedFilter &>(plan);
    return func()->equals(*other.func()) && argument_class().EqualsIncludingCollation(other.argument_class()) &&
        argument_schema().fields == other.argument_schema().fields && deserializer()->fast_equals(*other.deserializer());
}
size_t TypedFilter::parameter_hash() const {
    size_t hash = func()->hash_code() ^ argument_class().Hash() ^ deserializer()->hash_code();
    for (const auto &field : argument_schema().fields) hash ^= field.hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
AppendColumnsWithObject::GCArgs AppendColumnsWithObject::prepare(PlanningOwnerAccess &access, NativeCallablePtr func,
        Serializer child_serializer, Serializer new_columns_serializer, Ptr child) {
    if (!func) throw std::invalid_argument("AppendColumnsWithObject requires a native callable");
    auto origin = capture_origin();
    auto children = ObjectConsumer::prepare_children(access, Children{std::move(child)});
    const auto store = [&](const Serializer &values) {
        StoredSerializer result;
        for (const auto &value : values) {
            if (!value) throw std::invalid_argument("null AppendColumnsWithObject serializer");
            result.push_back(access.member(value));
        }
        return result;
    };
    return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(func),
        store(child_serializer), store(new_columns_serializer)))};
}
LogicalPlan::Expressions AppendColumnsWithObject::expression_arguments() const {
    const auto old = child_serializer(), added = new_columns_serializer();
    Expressions result(old.begin(), old.end());
    result.insert(result.end(), added.begin(), added.end());
    return result;
}
LogicalPlan::Attributes AppendColumnsWithObject::output() const {
    Attributes result;
    for (const auto &item : child_serializer()) result.push_back(item->to_attribute());
    for (const auto &item : new_columns_serializer()) result.push_back(item->to_attribute());
    return result;
}
LogicalPlan::Ptr AppendColumnsWithObject::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != fields_.get<1>().size() + fields_.get<2>().size())
        throw std::invalid_argument("AppendColumnsWithObject expression arity");
    auto access = CurrentAccess::get();
    Serializer old, added;
    for (size_t i = 0; i < expressions.size(); ++i) {
        const auto item = access.cast<const NamedExpression>(expressions[i]);
        if (!item) throw std::invalid_argument("AppendColumnsWithObject requires named serializers");
        (i < fields_.get<1>().size() ? old : added).push_back(item);
    }
    return NodeFactory<AppendColumnsWithObject>::make(access, func(), std::move(old), std::move(added), child());
}
LogicalPlan::Ptr AppendColumnsWithObject::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AppendColumnsWithObject child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<AppendColumnsWithObject>::make(access, func(), child_serializer(), new_columns_serializer(), children[0]);
}
bool AppendColumnsWithObject::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const AppendColumnsWithObject &>(plan);
    if (!func()->equals(*other.func()) || fields_.get<1>().size() != other.fields_.get<1>().size() ||
        fields_.get<2>().size() != other.fields_.get<2>().size()) return false;
    const auto lhs = expression_arguments(), rhs = other.expression_arguments();
    for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
    return true;
}
size_t AppendColumnsWithObject::parameter_hash() const {
    size_t hash = func()->hash_code();
    for (const auto &item : expression_arguments()) hash ^= item->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace lemo::catalyst
