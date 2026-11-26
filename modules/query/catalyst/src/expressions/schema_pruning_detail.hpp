// Native type/annotation traversal shared by the three fixed schema helpers.
#pragma once
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include <duckdb/common/string_util.hpp>

namespace lemo::catalyst::schema_pruning_detail {

inline AnnotatedType type_of(const Expression &expression) {
    return {expression.data_type(), expression.type_annotations()};
}

inline TypeAnnotationsPtr facts(const AnnotatedType &type) {
    return type.annotations ? type.annotations : TypeAnnotations::native_empty(type.native_type);
}

inline bool is_struct(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::STRUCT || type.id() == duckdb::LogicalTypeId::TUPLE;
}

inline bool is_array(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY;
}

inline bool names_equal(const std::string &left, const std::string &right, bool sensitive) {
    return sensitive ? left == right : duckdb::StringUtil::Lower(left) == duckdb::StringUtil::Lower(right);
}

inline std::vector<StructField> struct_fields(const AnnotatedType &type) {
    if (!is_struct(type.native_type)) throw std::invalid_argument("schema pruning expected a STRUCT type");
    return facts(type)->fields();
}

inline AnnotatedType make_struct(std::vector<StructField> fields, bool tuple = false) {
    duckdb::LogicalType type;
    if (tuple) {
        duckdb::vector<duckdb::LogicalType> children;
        for (const auto &field : fields) children.push_back(field.data_type);
        type = duckdb::LogicalType::TUPLE(std::move(children));
    } else {
        duckdb::child_list_t<duckdb::LogicalType> children;
        for (const auto &field : fields) children.emplace_back(field.name, field.data_type);
        type = duckdb::LogicalType::STRUCT(std::move(children));
    }
    return {type, TypeAnnotations::struct_type(type, std::move(fields))};
}

inline bool contains_null(const AnnotatedType &type) {
    return facts(type)->contains_null().value_or(true);
}

inline AnnotatedType array_element(const AnnotatedType &type) {
    if (!is_array(type.native_type))
        throw std::invalid_argument("schema pruning expected an ARRAY type");
    auto metadata = facts(type);
    const auto element = type.native_type.id() == duckdb::LogicalTypeId::ARRAY ?
        duckdb::ArrayType::GetChildType(type.native_type) : duckdb::ListType::GetChildType(type.native_type);
    return {element, metadata->children().at(0)};
}

inline AnnotatedType map_key(const AnnotatedType &type) {
    if (type.native_type.id() != duckdb::LogicalTypeId::MAP)
        throw std::invalid_argument("schema pruning expected a MAP type");
    auto metadata = facts(type);
    return {duckdb::MapType::KeyType(type.native_type), metadata->children().at(0)};
}

inline AnnotatedType map_value(const AnnotatedType &type) {
    if (type.native_type.id() != duckdb::LogicalTypeId::MAP)
        throw std::invalid_argument("schema pruning expected a MAP type");
    auto metadata = facts(type);
    return {duckdb::MapType::ValueType(type.native_type), metadata->children().at(1)};
}

inline AnnotatedType make_array(const AnnotatedType &element, bool nullable,
        const duckdb::LogicalType *original = nullptr) {
    auto type = original && original->id() == duckdb::LogicalTypeId::ARRAY ?
        duckdb::LogicalType::ARRAY(element.native_type, duckdb::ArrayType::GetSize(*original)) :
        duckdb::LogicalType::LIST(element.native_type);
    return {type, TypeAnnotations::collection(type, nullable, element.annotations)};
}

inline AnnotatedType make_map(const AnnotatedType &key, const AnnotatedType &value, bool nullable) {
    auto type = duckdb::LogicalType::MAP(key.native_type, value.native_type);
    return {type, TypeAnnotations::map(type, nullable, key.annotations, value.annotations)};
}

inline StructField with_type(StructField field, const AnnotatedType &type) {
    field.data_type = type.native_type;
    field.type_annotations = type.annotations;
    return field;
}

inline AnnotatedType field_type(const StructField &field) {
    return {field.data_type, field.type_annotations};
}

inline size_t field_index(const std::vector<StructField> &fields, const std::string &name) {
    for (size_t i = 0; i < fields.size(); ++i) if (fields[i].name == name) return i;
    throw std::invalid_argument("pruned schema does not contain field " + name);
}

} // namespace lemo::catalyst::schema_pruning_detail
