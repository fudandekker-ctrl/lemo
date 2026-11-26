// Spark 4.0.1 catalyst/expressions/SchemaPruning.scala; Apache-2.0.
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/catalyst/expressions/selected_field.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "schema_pruning_detail.hpp"
#include <algorithm>
#include <iterator>

namespace lemo::catalyst {
namespace pruning = schema_pruning_detail;
namespace {

AnnotatedType merge_types(const AnnotatedType &left, const AnnotatedType &right, bool sensitive) {
    if (pruning::is_struct(left.native_type) && pruning::is_struct(right.native_type)) {
        return pruning::make_struct(SchemaPruning::merge_schemas(pruning::struct_fields(left),
            pruning::struct_fields(right), sensitive), left.native_type.id() == duckdb::LogicalTypeId::TUPLE);
    }
    if (pruning::is_array(left.native_type) && pruning::is_array(right.native_type)) {
        return pruning::make_array(merge_types(pruning::array_element(left), pruning::array_element(right), sensitive),
            pruning::contains_null(left) || pruning::contains_null(right), &left.native_type);
    }
    if (left.native_type.id() == duckdb::LogicalTypeId::MAP && right.native_type.id() == duckdb::LogicalTypeId::MAP) {
        return pruning::make_map(merge_types(pruning::map_key(left), pruning::map_key(right), sensitive),
            merge_types(pruning::map_value(left), pruning::map_value(right), sensitive),
            pruning::contains_null(left) || pruning::contains_null(right));
    }
    if (!left.native_type.EqualsIncludingCollation(right.native_type)) {
        throw std::invalid_argument("cannot merge incompatible requested schema field types");
    }
    return left;
}

AnnotatedType sort_left_fields_by_right(const AnnotatedType &left, const AnnotatedType &right, bool sensitive) {
    if (left == right) return left;
    if (pruning::is_array(left.native_type) && pruning::is_array(right.native_type)) {
        return pruning::make_array(sort_left_fields_by_right(pruning::array_element(left), pruning::array_element(right), sensitive),
            pruning::contains_null(left), &left.native_type);
    }
    if (left.native_type.id() == duckdb::LogicalTypeId::MAP && right.native_type.id() == duckdb::LogicalTypeId::MAP) {
        return pruning::make_map(sort_left_fields_by_right(pruning::map_key(left), pruning::map_key(right), sensitive),
            sort_left_fields_by_right(pruning::map_value(left), pruning::map_value(right), sensitive),
            pruning::contains_null(left));
    }
    if (pruning::is_struct(left.native_type) && pruning::is_struct(right.native_type)) {
        const auto left_fields = pruning::struct_fields(left);
        std::vector<StructField> sorted;
        for (const auto &right_field : pruning::struct_fields(right)) {
            // Source HashMap keeps the last duplicate normalized field name.
            const StructField *selected = nullptr;
            for (const auto &left_field : left_fields) {
                if (pruning::names_equal(left_field.name, right_field.name, sensitive)) selected = &left_field;
            }
            if (selected) {
                auto field = pruning::with_type(*selected, sort_left_fields_by_right(
                    pruning::field_type(*selected), pruning::field_type(right_field), sensitive));
                field.name = right_field.name;
                sorted.push_back(std::move(field));
            }
        }
        return pruning::make_struct(std::move(sorted), left.native_type.id() == duckdb::LogicalTypeId::TUPLE);
    }
    return left;
}

void append(std::vector<SchemaPruning::RootField> &destination, std::vector<SchemaPruning::RootField> source) {
    destination.insert(destination.end(), std::make_move_iterator(source.begin()), std::make_move_iterator(source.end()));
}

} // namespace

SchemaPruning::Schema SchemaPruning::merge_schemas(const Schema &left, const Schema &right, bool sensitive) {
    Schema merged = left;
    for (const auto &field : right) {
        auto found = std::find_if(merged.begin(), merged.end(), [&](const auto &candidate) {
            return pruning::names_equal(candidate.name, field.name, sensitive);
        });
        if (found == merged.end()) {
            merged.push_back(field);
        } else {
            auto combined = pruning::with_type(*found, merge_types(pruning::field_type(*found), pruning::field_type(field), sensitive));
            combined.nullable = found->nullable || field.nullable;
            *found = std::move(combined);
        }
    }
    return merged;
}

AnnotatedType SchemaPruning::schema_type(const Schema &schema) {
    return pruning::make_struct(schema);
}

SchemaPruning::Schema SchemaPruning::prune_schema(const Schema &schema,
        const std::vector<RootField> &requested, bool sensitive) {
    if (requested.empty()) throw std::invalid_argument("pruneSchema requires requested root fields");
    Schema merged{requested.front().field};
    for (size_t i = 1; i < requested.size(); ++i) merged = merge_schemas(merged, {requested[i].field});
    Schema selected;
    for (const auto &original : schema) {
        auto found = std::find_if(merged.begin(), merged.end(), [&](const auto &candidate) {
            return pruning::names_equal(candidate.name, original.name, sensitive);
        });
        selected.push_back(found == merged.end() ? original : *found);
    }
    return pruning::struct_fields(sort_left_fields_by_right(schema_type(selected), schema_type(schema), sensitive));
}

std::vector<SchemaPruning::RootField> SchemaPruning::get_root_fields(Expression::Ptr expression) {
    auto access = CurrentAccess::get();
    if (auto attribute = access.cast<const Attribute>(expression)) {
        return {{{attribute->name(), attribute->data_type(), attribute->nullable(),
            attribute->metadata(), attribute->type_annotations()}, true, false}};
    }
    if (auto selected = SelectedField::unapply(expression)) return {{*selected, false, false}};
    const auto is_null = access.cast<const IsNull>(expression);
    const auto is_not_null = access.cast<const IsNotNull>(expression);
    if (is_null || is_not_null) {
        auto child = is_null ? is_null->child() : is_not_null->child();
        if (auto selected = SelectedField::unapply(child)) return {{*selected, false, true}};
        if (access.cast<const Attribute>(child)) {
            auto fields = get_root_fields(child);
            for (auto &field : fields) field.pruned_if_any_child_accessed = true;
            return fields;
        }
    }
    if (dynamic_cast<const SubqueryExpressionMarker *>(&*expression)) {
        std::vector<RootField> result;
        for (auto reference : expression->references().iterator()) append(result, get_root_fields(reference));
        return result;
    }
    std::vector<RootField> result;
    for (auto child : expression->children()) append(result, get_root_fields(child));
    return result;
}

std::vector<SchemaPruning::RootField> SchemaPruning::identify_root_fields(
        const std::vector<NamedExpressionPtr> &projects, const Expression::Children &filters, bool sensitive) {
    std::vector<RootField> all;
    for (auto project : projects) append(all, get_root_fields(project));
    for (auto filter : filters) append(all, get_root_fields(filter));
    std::vector<RootField> required, optional, distinct;
    for (const auto &field : all) {
        if (std::find(distinct.begin(), distinct.end(), field) != distinct.end()) continue;
        distinct.push_back(field);
        (field.pruned_if_any_child_accessed ? optional : required).push_back(field);
    }
    std::vector<RootField> result;
    for (const auto &candidate : optional) {
        const bool covered = std::any_of(required.begin(), required.end(), [&](const auto &root) {
            if (candidate.field.name != root.field.name) return false;
            const auto merged = schema_type(merge_schemas({candidate.field}, {root.field}));
            const auto original = schema_type({candidate.field});
            return same_type_ignoring_nullability_and_metadata(merged.native_type, merged.annotations,
                original.native_type, original.annotations, [sensitive](const auto &left, const auto &right) {
                    return pruning::names_equal(left, right, sensitive);
                });
        });
        if (!covered) result.push_back(candidate);
    }
    result.insert(result.end(), required.begin(), required.end());
    return result;
}

} // namespace lemo::catalyst
