// Spark 4.0.1 ProjectionOverSchema.scala; Apache-2.0.
#include "lemo/catalyst/expressions/projection_over_schema.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/element_at.hpp"
#include "schema_pruning_detail.hpp"

namespace lemo::catalyst {
namespace pruning = schema_pruning_detail;

ProjectionOverSchema::GCArgs ProjectionOverSchema::prepare(PlanningOwnerAccess &access,
        AnnotatedType schema, AttributeSet output) {
    if (!pruning::is_struct(schema.native_type)) throw std::invalid_argument("ProjectionOverSchema requires a STRUCT schema");
    return {Fields({qualify_native(std::move(schema)), FieldCodec<AttributeSet>::store(access, output)})};
}

std::optional<Expression::Ptr> ProjectionOverSchema::unapply(Expression::Ptr expression) const {
    auto projected = project(std::move(expression));
    return projected ? std::optional<Expression::Ptr>(projected) : std::nullopt;
}

Expression::Ptr ProjectionOverSchema::project(Expression::Ptr expression) const {
    auto access = CurrentAccess::get();
    if (auto attribute = access.cast<const AttributeReference>(expression)) {
        const auto output = FieldRead<AttributeSetStored>::read(access, fields_.get<1>());
        if (!output.contains(*attribute)) return {};
        for (const auto &field : pruning::struct_fields(fields_.get<0>().get())) {
            if (field.name != attribute->name()) continue;
            return NodeFactory<AttributeReference>::make(access, attribute->name(), field.data_type,
                attribute->nullable(), attribute->metadata(), attribute->expr_id(), attribute->qualifier(), field.type_annotations);
        }
        return {};
    }
    if (auto array = access.cast<const GetArrayItem>(expression)) {
        auto child = project(array->child());
        return child ? NodeFactory<GetArrayItem>::make(access, child, array->ordinal(), array->fail_on_error()) : Expression::Ptr{};
    }
    if (auto array = access.cast<const GetArrayStructFields>(expression)) {
        auto child = project(array->child());
        if (!child) return {};
        const auto original = pruning::struct_fields(pruning::array_element(pruning::type_of(*array->child())));
        const auto selected_name = original.at(size_t(array->ordinal())).name;
        const auto fields = pruning::struct_fields(pruning::array_element(pruning::type_of(*child)));
        const auto ordinal = pruning::field_index(fields, selected_name);
        auto field = fields.at(ordinal);
        field.name = array->field().name;
        return NodeFactory<GetArrayStructFields>::make(access, child, std::move(field), int32_t(ordinal),
            int32_t(fields.size()), array->contains_null());
    }
    if (auto keys = access.cast<const MapKeys>(expression)) {
        auto child = project(keys->child());
        return child ? NodeFactory<MapKeys>::make(access, child) : Expression::Ptr{};
    }
    if (auto values = access.cast<const MapValues>(expression)) {
        auto child = project(values->child());
        return child ? NodeFactory<MapValues>::make(access, child) : Expression::Ptr{};
    }
    if (auto map = access.cast<const GetMapValue>(expression)) {
        auto child = project(map->child());
        return child ? NodeFactory<GetMapValue>::make(access, child, map->key()) : Expression::Ptr{};
    }
    if (auto field = access.cast<const GetStructField>(expression)) {
        auto child = project(field->child());
        if (!child) return {};
        const auto original = pruning::struct_fields(pruning::type_of(*field->child()));
        const auto selected_name = original.at(size_t(field->ordinal())).name;
        const auto fields = pruning::struct_fields(pruning::type_of(*child));
        return NodeFactory<GetStructField>::make(access, child, int32_t(pruning::field_index(fields, selected_name)));
    }
    if (auto element = access.cast<const ElementAt>(expression); element && element->right()->foldable()) {
        auto child = project(element->left());
        return child ? NodeFactory<ElementAt>::make(access, child, element->right(),
            element->default_value(), element->fail_on_error()) : Expression::Ptr{};
    }
    return {};
}

} // namespace lemo::catalyst
