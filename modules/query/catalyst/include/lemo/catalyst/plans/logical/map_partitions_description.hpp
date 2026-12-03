// Apache Spark 4.0.1 object.scala:32–54/99–125; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/object_description_roles.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/analysis/unresolved_deserializer.hpp"
#include "lemo/catalyst/plans/logical/column_definition.hpp"
namespace lemo::catalyst {
namespace object_plan_description {
inline std::string schema_fields_text(const std::vector<StructField> &);
inline std::string annotations_text(const TypeAnnotationsPtr &facts) {
    if (!facts) return "null";
    std::string children = "[";
    for (const auto &child : facts->children()) { if (children.size() > 1) children += ','; children += annotations_text(child); }
    return "{\"fields\":" + schema_fields_text(facts->fields()) + ",\"containsNull\":" + (facts->contains_null() ? (*facts->contains_null() ? "true" : "false") : "null") + ",\"children\":" + children + "]}";
}
inline std::string schema_fields_text(const std::vector<StructField> &fields) {
    std::string text = "[";
    for (const auto &field : fields) {
        if (text.size() > 1) text += ',';
        text += "{\"name\":" + AnyTreeNode::quote_json(field.name) + ",\"dataType\":" + AnyTreeNode::quote_json(field.data_type.ToString()) +
            ",\"nullable\":" + (field.nullable ? "true" : "false") + ",\"metadata\":" + column_definition_detail::metadata_json(field.metadata) + ",\"annotations\":" + annotations_text(field.type_annotations) + '}';
    }
    return text + ']';
}
inline AttributePtr generate_object_attribute(PlanningOwnerAccess &access, PlanningBorrow<const ObjectEncoderPlan> encoder) {
    if (!encoder) throw std::invalid_argument("missing object encoder plan metadata");
    const auto expression = encoder->deserializer();
    if (!expression) throw std::invalid_argument("missing object encoder deserializer");
    // Source generateObjAttr reads dataType before clsTag.runtimeClass.isPrimitive.
    // Keep these observations sequenced; C++ function arguments have no such order.
    const auto type = expression->data_type();
    const auto runtime_class = encoder->runtime_class();
    if (!runtime_class) throw std::invalid_argument("missing object encoder runtime class");
    const auto nullable = !runtime_class->is_primitive();
    const auto annotations = expression->type_annotations();
    return NodeFactory<AttributeReference>::make(access, "obj", type, nullable,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
}
inline LogicalPlan::Ptr deserialize(PlanningOwnerAccess &access, LogicalPlan::Ptr child, PlanningBorrow<const ObjectEncoderPlan> encoder) {
    if (!encoder) throw std::invalid_argument("missing input object encoder plan");
    const auto expression = NodeFactory<UnresolvedDeserializer>::make(access, encoder->deserializer());
    return NodeFactory<DeserializeToObject>::make(access, expression, generate_object_attribute(access, encoder), std::move(child));
}
inline LogicalPlan::Ptr serialize(PlanningOwnerAccess &access, LogicalPlan::Ptr child, PlanningBorrow<const ObjectEncoderPlan> encoder) {
    if (!encoder) throw std::invalid_argument("missing output object encoder plan");
    return NodeFactory<SerializeFromObject>::make(access, encoder->named_expressions(), std::move(child));
}
}
class MapPartitions final : public ObjectProducingNode<ObjectConsumer> {
    using Base = ObjectProducingNode<ObjectConsumer>;
    using Function = PlanningBorrow<const IteratorMappingFunctionDescription>;
    struct GCArgs { PreparedOrigin origin; ObjectConsumer::PreparedChildren children; std::tuple<cppgc::Member<const IteratorMappingFunctionDescription>, cppgc::Member<const Attribute>> fields; };
    friend struct NodeFactory<MapPartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Function function, AttributePtr output, Ptr child) {
        if (!function || !output) throw std::invalid_argument("MapPartitions requires function and output object attribute");
        return {capture_origin(), ObjectConsumer::prepare_children(access, {std::move(child)}), {access.member(function), access.member(output)}};
    }
public:
    MapPartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Function func() const { return CurrentAccess::get().local(fields_.get<0>()); }
    AttributePtr output_obj_attr() const override { return CurrentAccess::get().local(fields_.get<1>()); }
    static Ptr apply(PlanningOwnerAccess &access, Function function, Ptr child, PlanningBorrow<const ObjectEncoderPlan> input, PlanningBorrow<const ObjectEncoderPlan> output) {
        const auto deserialized = object_plan_description::deserialize(access, std::move(child), input);
        const auto mapped = NodeFactory<MapPartitions>::make(access, function, object_plan_description::generate_object_attribute(access, output), deserialized);
        return object_plan_description::serialize(access, mapped, output);
    }
    std::string node_name() const override { return "MapPartitions"; }
    std::string arg_string(int32_t limit) const override { return output_obj_attr()->simple_string(limit); }
    std::string code_arguments() const override { return function_text() + ',' + output_obj_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", function_text()}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("MapPartitions requires one child"); auto access = CurrentAccess::get(); return NodeFactory<MapPartitions>::make(access, func(), output_obj_attr(), children.front()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        if (expressions.size() != 1 || !access.cast<const Attribute>(expressions.front())) throw std::invalid_argument("MapPartitions output requires one Attribute");
        return NodeFactory<MapPartitions>::make(access, func(), access.cast<const Attribute>(expressions.front()), child());
    }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const MapPartitions &>(plan); return func() == other.func() && output_obj_attr()->fast_equals(*other.output_obj_attr()); }
    size_t parameter_hash() const override { return CurrentAccess::get().identity_hash(func()) ^ output_obj_attr()->hash_code(); }
private:
    std::string function_text() const { return "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(func())) + '}'; }
    PlanningFields<cppgc::Member<const IteratorMappingFunctionDescription>, cppgc::Member<const Attribute>> fields_;
};
// Source object.scala:205–230. Class and function retain reference identity.
class MapElements final : public ObjectProducingNode<ObjectConsumer> {
    using Base = ObjectProducingNode<ObjectConsumer>;
    using Function = PlanningBorrow<const ElementMappingFunctionDescription>;
    using Class = PlanningBorrow<const ObjectClassDescription>;
    using Fields = PlanningFields<cppgc::Member<const ElementMappingFunctionDescription>, cppgc::Member<const ObjectClassDescription>, QualifiedNative<PlanSchema>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; ObjectConsumer::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MapElements>;
    static GCArgs prepare(PlanningOwnerAccess &access, Function function, Class argument_class, PlanSchema schema, AttributePtr output, Ptr child) {
        if (!function || !argument_class || !output) throw std::invalid_argument("MapElements requires function, argument class and output object attribute");
        return {capture_origin(), ObjectConsumer::prepare_children(access, {std::move(child)}), Fields({access.member(function), access.member(argument_class), qualify_native(std::move(schema)), access.member(output)})};
    }
public:
    MapElements(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Function func() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Class argument_class() const { return CurrentAccess::get().local(fields_.get<1>()); }
    const PlanSchema &argument_schema() const { return fields_.get<2>().get(); }
    AttributePtr output_obj_attr() const override { return CurrentAccess::get().local(fields_.get<3>()); }
    static Ptr apply(PlanningOwnerAccess &access, Function function, Ptr child, PlanningBorrow<const ObjectEncoderPlan> input, PlanningBorrow<const ObjectEncoderPlan> output) {
        const auto deserialized = object_plan_description::deserialize(access, std::move(child), input);
        const auto mapped = NodeFactory<MapElements>::make(access, function, input->runtime_class(), input->schema(), object_plan_description::generate_object_attribute(access, output), deserialized);
        return object_plan_description::serialize(access, mapped, output);
    }
    std::string node_name() const override { return "MapElements"; }
    std::string arg_string(int32_t limit) const override { return output_obj_attr()->simple_string(limit); }
    std::string code_arguments() const override { return identity(func()) + ',' + identity(argument_class()) + ',' + object_plan_description::schema_fields_text(argument_schema().fields) + ',' + output_obj_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", identity(func())}, {"argumentClass", identity(argument_class())}, {"argumentSchema", object_plan_description::schema_fields_text(argument_schema().fields)}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapElements requires one child");
        auto access = CurrentAccess::get(); return NodeFactory<MapElements>::make(access, func(), argument_class(), argument_schema(), output_obj_attr(), children.front());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        if (expressions.size() != 1 || !access.cast<const Attribute>(expressions.front())) throw std::invalid_argument("MapElements output requires one Attribute");
        return NodeFactory<MapElements>::make(access, func(), argument_class(), argument_schema(), access.cast<const Attribute>(expressions.front()), child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapElements &>(plan);
        return func() == other.func() && argument_class()->equals(*other.argument_class()) && argument_schema().fields == other.argument_schema().fields && output_obj_attr()->fast_equals(*other.output_obj_attr());
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get();
        size_t hash = access.identity_hash(func()) ^ argument_class()->hash_code() ^ output_obj_attr()->hash_code();
        for (const auto &field : argument_schema().fields) hash = hash * 31U + field.hash_code();
        return hash;
    }
private:
    template<class T> static std::string identity(PlanningBorrow<const T> reference) { return "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(reference)) + '}'; }
    Fields fields_;
};
} // namespace lemo::catalyst
