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

// Source object.scala:205–230. Class and function retain reference identity.

} // namespace lemo::catalyst
