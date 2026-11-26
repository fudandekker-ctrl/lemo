// Spark 4.0.1 SelectedField.scala; Apache-2.0.
#include "lemo/catalyst/expressions/selected_field.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/element_at.hpp"
#include "schema_pruning_detail.hpp"

namespace lemo::catalyst {
namespace pruning = schema_pruning_detail;

std::optional<StructField> SelectedField::unapply(Expression::Ptr expression) {
    auto access = CurrentAccess::get();
    if (auto alias = access.cast<const Alias>(expression)) expression = alias->child();
    std::optional<AnnotatedType> selected;
    while (true) {
        if (auto attribute = access.cast<const Attribute>(expression)) {
            if (!selected) return {};
            return StructField{attribute->name(), selected->native_type, attribute->nullable(), {}, selected->annotations};
        }
        if (auto field = access.cast<const GetStructField>(expression)) {
            const auto fields = pruning::struct_fields(pruning::type_of(*field->child()));
            const auto &original = fields.at(size_t(field->ordinal()));
            auto pruned = selected ? pruning::with_type(original, *selected) : original;
            selected.emplace(pruning::make_struct({std::move(pruned)}));
            expression = field->child();
            continue;
        }
        if (auto field = access.cast<const GetArrayStructFields>(expression)) {
            const auto fields = pruning::struct_fields(pruning::array_element(pruning::type_of(*field->child())));
            const auto &original = fields.at(size_t(field->ordinal()));
            auto type = selected ? pruning::array_element(*selected) : pruning::field_type(original);
            StructField pruned{original.name, type.native_type, original.nullable, {}, type.annotations};
            const auto child_type = field->child()->data_type();
            selected.emplace(pruning::make_array(pruning::make_struct({std::move(pruned)}), field->contains_null(), &child_type));
            expression = field->child();
            continue;
        }
        if (auto map = access.cast<const GetMapValue>(expression); map && map->key()->foldable()) {
            auto type = pruning::type_of(*map->child());
            if (selected) selected.emplace(pruning::make_map(pruning::map_key(type), *selected, pruning::contains_null(type)));
            expression = map->child();
            continue;
        }
        if (auto values = access.cast<const MapValues>(expression)) {
            const auto type = pruning::type_of(*values->child());
            if (selected) {
                selected.emplace(pruning::make_map(pruning::map_key(type), pruning::array_element(*selected), pruning::contains_null(type)));
            }
            expression = values->child();
            continue;
        }
        if (auto keys = access.cast<const MapKeys>(expression)) {
            const auto type = pruning::type_of(*keys->child());
            if (selected) {
                selected.emplace(pruning::make_map(pruning::array_element(*selected), pruning::map_value(type), pruning::contains_null(type)));
            }
            expression = keys->child();
            continue;
        }
        if (auto array = access.cast<const GetArrayItem>(expression); array && array->ordinal()->foldable()) {
            const auto type = pruning::type_of(*array->child());
            if (selected) selected.emplace(pruning::make_array(*selected, pruning::contains_null(type), &type.native_type));
            expression = array->child();
            continue;
        }
        if (auto element = access.cast<const ElementAt>(expression); element && element->right()->foldable()) {
            const auto type = pruning::type_of(*element->left());
            if (pruning::is_array(type.native_type)) {
                if (selected) selected.emplace(pruning::make_array(*selected, pruning::contains_null(type), &type.native_type));
            } else if (type.native_type.id() == duckdb::LogicalTypeId::MAP) {
                if (selected) selected.emplace(pruning::make_map(pruning::map_key(type), *selected, pruning::contains_null(type)));
            } else {
                throw std::invalid_argument("unmatched ElementAt child schema in SelectedField");
            }
            expression = element->left();
            continue;
        }
        return {};
    }
}

} // namespace lemo::catalyst
