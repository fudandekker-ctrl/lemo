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
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/analysis/unresolved_deserializer.hpp"
namespace lemo::catalyst {
namespace object_tail_description {
template<class T> std::string list(const std::vector<T> &values, bool json) {
    std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']';
}
template<class T> inline std::string identity(PlanningBorrow<const T> function) { return "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(function)) + '}'; }
}
namespace {
// A qualified adapter for existing native scalar callers. Generic source
// Class references stay opaque, with their own identity and primitive fact.
class NativeArgumentClassDescription final : public ObjectClassDescription {
    using Fields = PlanningFields<QualifiedNative<duckdb::LogicalType>>;
    struct GCArgs { Fields fields; }; friend struct lemo::catalyst::NodeFactory<NativeArgumentClassDescription>;
    static GCArgs prepare(PlanningOwnerAccess &, duckdb::LogicalType type) { return {Fields({qualify_native(std::move(type))})}; }
public:
    NativeArgumentClassDescription(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ObjectClassDescription(access), fields_(std::move(args.fields)) {}
    bool is_primitive() const override { throw UnsupportedMetadataOperation("native computational type alone does not identify an object primitive class"); }
    const duckdb::LogicalType &native_type() const { return fields_.get<0>().get(); }
    bool equals(const ObjectClassDescription &other) const override {
        const auto native = dynamic_cast<const NativeArgumentClassDescription *>(&other);
        return native && native_type().EqualsIncludingCollation(native->native_type());
    }
    size_t hash_code() const override { return native_type().Hash(); }
    void Trace(cppgc::Visitor *v) const override { ObjectClassDescription::Trace(v); fields_.Trace(v); }
private: Fields fields_;
};
std::string function_name(ObjectFunctionPtr function) {
    if (const auto scalar = CurrentAccess::get().cast<const NativeScalarFunction>(function)) return scalar->debug_name();
    return object_tail_description::identity(function);
}
std::string class_text(ObjectArgumentClassPtr cls) {
    if (const auto native = CurrentAccess::get().cast<const NativeArgumentClassDescription>(cls)) return AnyTreeNode::quote_json(native->native_type().ToString());
    return object_tail_description::identity(cls);
}
std::string argument_schema_text(const PlanSchema &argument_schema, int32_t limit) {
    // StructType extends Seq[StructField]: TreeNode.argString omits the empty
    // sequence and truncates nonempty fields, rather than calling its toString.
    const auto &fields = argument_schema.fields;
    if (fields.empty()) return {};
    const auto count = std::min(diagnostic_field_count(limit), fields.size());
    std::string schema = "[";
    for (size_t i = 0; i < count; ++i) {
        if (i) schema += ", ";
        // StructField.toString excludes metadata; native names/types are adapted.
        schema += "StructField(" + AnyTreeNode::quote_json(fields[i].name) + ',' + fields[i].data_type.ToString() + ',' +
            (fields[i].nullable ? "true" : "false") + ')';
    }
    if (count < fields.size()) { if (count) schema += ", "; schema += "... " + std::to_string(fields.size() - count) + " more fields"; }
    return schema + ']';
}
bool function_deterministic(ObjectFunctionPtr function) {
    const auto scalar = CurrentAccess::get().cast<const NativeScalarFunction>(function);
    return scalar && scalar->deterministic();
}
}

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
    const auto values = serializer();
    if (values.empty()) return {};
    const auto count = std::min(diagnostic_field_count(fields), values.size());
    std::string text = "[";
    for (size_t i = 0; i < count; ++i) {
        if (i) text += ", ";
        text += values[i]->simple_string(fields);
    }
    if (count < values.size()) {
        if (count) text += ", ";
        text += "... " + std::to_string(values.size() - count) + " more fields";
    }
    return text + ']';
}
AppendColumns::GCArgs AppendColumns::prepare(PlanningOwnerAccess &access, ObjectFunctionPtr func,
        ObjectArgumentClassPtr argument_class, PlanSchema argument_schema, Expression::Ptr deserializer, Serializer serializer, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!func || !argument_class || !deserializer) throw std::invalid_argument("missing AppendColumns function/class/deserializer");
    for (const auto &expression : serializer) if (!expression) throw std::invalid_argument("null AppendColumns serializer");
    StoredSerializer stored;
    stored.reserve(serializer.size());
    for (const auto &expression : serializer) stored.push_back(access.member(expression));
    return {std::move(origin), std::move(children), {access.member(func), access.member(argument_class),
        qualify_native(std::move(argument_schema)), access.member(deserializer), std::move(stored)}};
}
AppendColumns::GCArgs AppendColumns::prepare(PlanningOwnerAccess &access, NativeCallablePtr function, duckdb::LogicalType argument_class,
        PlanSchema schema, Expression::Ptr deserializer, Serializer serializer, Ptr child) {
    return prepare(access, ObjectFunctionPtr(function), NodeFactory<NativeArgumentClassDescription>::make(access, std::move(argument_class)), std::move(schema), deserializer, std::move(serializer), child);
}
AppendColumns::AppendColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
PlanningBorrow<const AppendColumns> AppendColumns::from_encoders(PlanningOwnerAccess &access, ObjectFunctionPtr function,
        PlanningBorrow<const ObjectEncoderPlan> input, PlanningBorrow<const ObjectEncoderPlan> output, Ptr child, Attributes attributes) {
    if (!input || !output) throw std::invalid_argument("missing AppendColumns input/output encoder AST");
    // All three source companion forms observe input Class/schema/decoder,
    // validate explicit input bindings, then request the output serializer.
    const auto argument_class = input->runtime_class();
    const auto argument_schema = input->schema();
    const auto expression = input->deserializer();
    const auto deserializer = NodeFactory<UnresolvedDeserializer>::make(access, expression, std::move(attributes));
    const auto serializer = output->named_expressions();
    return NodeFactory<AppendColumns>::make(access, function, argument_class, argument_schema, deserializer, serializer, child);
}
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
    if (!func()->equals(*other.func()) || !argument_class()->equals(*other.argument_class()) ||
        argument_schema().fields != other.argument_schema().fields || fields_.get<4>().size() != other.fields_.get<4>().size() ||
        !deserializer()->fast_equals(*other.deserializer())) return false;
    const auto values = serializer(), other_values = other.serializer();
    for (size_t i = 0; i < values.size(); ++i) {
        if (!values[i]->fast_equals(*other_values[i])) return false;
    }
    return true;
}
size_t AppendColumns::parameter_hash() const {
    size_t hash = func()->hash_code() ^ argument_class()->hash_code();
    const auto combine = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (const auto &field : argument_schema().fields) combine(field.hash_code());
    combine(deserializer()->hash_code());
    for (const auto &expression : serializer()) combine(expression->hash_code());
    return hash;
}
std::string AppendColumns::arg_string(int32_t fields) const {
    std::string text = function_name(func()) + ", " + class_text(argument_class());
    const auto schema = argument_schema_text(argument_schema(), fields);
    if (!schema.empty()) text += ", " + schema;
    text += ", " + deserializer()->simple_string(fields);
    const auto values = serializer();
    if (!values.empty()) {
        const auto count = std::min(diagnostic_field_count(fields), values.size());
        text += ", [";
        for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += values[i]->simple_string(fields); }
        if (count < values.size()) { if (count) text += ", "; text += "... " + std::to_string(values.size() - count) + " more fields"; }
        text += ']';
    }
    return text;
}
std::string DeserializeToObject::code_arguments() const { return deserializer()->as_code() + ',' + output_obj_attr()->as_code() + ',' + child()->as_code(); }
std::string SerializeFromObject::code_arguments() const { return object_tail_description::list(serializer(), false) + ',' + child()->as_code(); }
std::string AppendColumns::code_arguments() const {
    return object_tail_description::identity(func()) + ',' + class_text(argument_class()) + ',' + object_plan_description::schema_fields_text(argument_schema().fields) + ',' +
        deserializer()->as_code() + ',' + object_tail_description::list(serializer(), false) + ',' + child()->as_code();
}
AppendColumns::JsonFields AppendColumns::json_fields() const {
    return {{"func", object_tail_description::identity(func())}, {"argumentClass", class_text(argument_class())}, {"argumentSchema", object_plan_description::schema_fields_text(argument_schema().fields)},
        {"deserializer", deserializer()->to_json()}, {"serializer", object_tail_description::list(serializer(), true)}, {"child", child()->to_json()}};
}

TypedFilter::GCArgs TypedFilter::prepare(PlanningOwnerAccess &access, ObjectFunctionPtr func,
        ObjectArgumentClassPtr argument_class, PlanSchema argument_schema, Expression::Ptr deserializer, Ptr child) {
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, Children{std::move(child)});
    if (!func || !argument_class || !deserializer) throw std::invalid_argument("missing TypedFilter function/class/deserializer");
    // Source descriptors may retain UnresolvedDeserializer. Native binding is
    // checked when typed_condition constructs its actual callable expression.
    return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(func),
        access.member(argument_class), qualify_native(std::move(argument_schema)), access.member(deserializer)))};
}
TypedFilter::GCArgs TypedFilter::prepare(PlanningOwnerAccess &access, NativeCallablePtr function, duckdb::LogicalType argument_class,
        PlanSchema schema, Expression::Ptr deserializer, Ptr child) {
    return prepare(access, ObjectFunctionPtr(function), NodeFactory<NativeArgumentClassDescription>::make(access, std::move(argument_class)), std::move(schema), deserializer, child);
}
PlanningBorrow<const TypedFilter> TypedFilter::from_encoder(PlanningOwnerAccess &access, ObjectFunctionPtr function,
        PlanningBorrow<const ObjectEncoderPlan> encoder, Ptr child) {
    if (!encoder) throw std::invalid_argument("missing TypedFilter encoder AST");
    // Source companion arguments are observed left to right: Class, schema, AST.
    // Sequencing outside the C++ call also preserves the first provider error.
    const auto argument_class = encoder->runtime_class();
    const auto argument_schema = encoder->schema();
    const auto deserializer = encoder->deserializer();
    const auto unresolved = NodeFactory<UnresolvedDeserializer>::make(access, deserializer, Attributes{});
    return NodeFactory<TypedFilter>::make(access, function, argument_class, argument_schema, unresolved, child);
}
std::string TypedFilter::code_arguments() const {
    return object_tail_description::identity(func()) + ',' + class_text(argument_class()) + ',' + object_plan_description::schema_fields_text(argument_schema().fields) + ',' + deserializer()->as_code() + ',' + child()->as_code();
}
TypedFilter::JsonFields TypedFilter::json_fields() const {
    return {{"func", object_tail_description::identity(func())}, {"argumentClass", class_text(argument_class())}, {"argumentSchema", object_plan_description::schema_fields_text(argument_schema().fields)},
        {"deserializer", deserializer()->to_json()}, {"child", child()->to_json()}};
}
Expression::Ptr TypedFilter::typed_condition(Expression::Ptr input) const {
    const auto native = CurrentAccess::get().cast<const NativeScalarCallable>(func());
    if (!native) throw UnsupportedMetadataOperation("TypedFilter object function has no native callable binding");
    if (!input || native->result_type().native_type != duckdb::LogicalType::BOOLEAN || !input->data_type().EqualsIncludingCollation(native->argument_type().native_type) ||
        !same_type_annotations(input->type_annotations(), native->argument_type().annotations))
        throw std::invalid_argument("TypedFilter object input requires native rebinding");
    auto access = CurrentAccess::get();
    return NodeFactory<ApplyFunctionExpression>::make(access, native, Expression::Children{std::move(input)});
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
    return func()->equals(*other.func()) && argument_class()->equals(*other.argument_class()) &&
        argument_schema().fields == other.argument_schema().fields && deserializer()->fast_equals(*other.deserializer());
}
size_t TypedFilter::parameter_hash() const {
    size_t hash = func()->hash_code() ^ argument_class()->hash_code() ^ deserializer()->hash_code();
    for (const auto &field : argument_schema().fields) hash ^= field.hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
AppendColumnsWithObject::GCArgs AppendColumnsWithObject::prepare(PlanningOwnerAccess &access, ObjectFunctionPtr func,
        Serializer child_serializer, Serializer new_columns_serializer, Ptr child) {
    if (!func) throw std::invalid_argument("AppendColumnsWithObject requires function metadata");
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
std::string AppendColumnsWithObject::code_arguments() const {
    return object_tail_description::identity(func()) + ',' + object_tail_description::list(child_serializer(), false) + ',' + object_tail_description::list(new_columns_serializer(), false) + ',' + child()->as_code();
}
AppendColumnsWithObject::JsonFields AppendColumnsWithObject::json_fields() const {
    return {{"func", object_tail_description::identity(func())}, {"childSerializer", object_tail_description::list(child_serializer(), true)}, {"newColumnsSerializer", object_tail_description::list(new_columns_serializer(), true)}, {"child", child()->to_json()}};
}
bool AppendColumns::deterministic() const { return function_deterministic(func()) && UnaryNode::deterministic(); }
bool TypedFilter::deterministic() const { return function_deterministic(func()) && UnaryNode::deterministic(); }
bool AppendColumnsWithObject::deterministic() const { return function_deterministic(func()) && ObjectConsumer::deterministic(); }
std::string TypedFilter::arg_string(int32_t limit) const {
    std::string text = function_name(func()) + ", " + class_text(argument_class());
    const auto schema = argument_schema_text(argument_schema(), limit);
    if (!schema.empty()) text += ", " + schema;
    return text + ", " + deserializer()->simple_string(limit);
}
std::string AppendColumnsWithObject::arg_string(int32_t fields) const {
    std::string text = function_name(func());
    for (const auto &values : {child_serializer(), new_columns_serializer()}) {
        if (values.empty()) continue;
        const auto count = std::min(diagnostic_field_count(fields), values.size());
        text += ", [";
        for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += values[i]->simple_string(fields); }
        if (count < values.size()) { if (count) text += ", "; text += "... " + std::to_string(values.size() - count) + " more fields"; }
        text += ']';
    }
    return text;
}
} // namespace lemo::catalyst
