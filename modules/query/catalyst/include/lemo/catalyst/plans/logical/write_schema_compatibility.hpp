// Spark 4.0.1 DataType.scala:424-449, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/set_operation_type_comparison.hpp"
namespace lemo::catalyst::write_schema_description {
// Existing native type/annotation compatibility only. No cast, parser,
// expression evaluation, second type algebra or retained runtime state.
inline bool compatible_type(const duckdb::LogicalType &input, const duckdb::LogicalType &output,
        TypeAnnotationsPtr in, TypeAnnotationsPtr out) {
    // Same shape/leaf types and exact nested names, independently of native
    // Identifier's case rules. NULL compatibility is directional below.
    if (!set_operation_description::same_type(input, in, output, out,
            [](const std::string &a, const std::string &b) { return a == b; })) return false;
    using T = duckdb::LogicalTypeId;
    if (duckdb::StructType::IsStruct(input)) {
        const auto count = duckdb::StructType::GetChildCount(input);
        for (size_t i = 0; i < count; ++i) {
            const StructField *a = in && i < in->fields().size() ? &in->fields()[i] : nullptr;
            const StructField *b = out && i < out->fields().size() ? &out->fields()[i] : nullptr;
            if (b && !b->nullable && (!a || a->nullable)) return false;
            if (!compatible_type(duckdb::StructType::GetChildType(input, i),
                    duckdb::StructType::GetChildType(output, i), a ? a->type_annotations : TypeAnnotationsPtr{},
                    b ? b->type_annotations : TypeAnnotationsPtr{})) return false;
        }
    } else if (input.id() == T::LIST || input.id() == T::ARRAY || input.id() == T::MAP) {
        if (out && out->contains_null() == std::optional<bool>(false) &&
                (!in || in->contains_null() != std::optional<bool>(false))) return false;
        const auto annotation = [](TypeAnnotationsPtr value, size_t index) {
            return value && index < value->children().size() ? value->children()[index] : TypeAnnotationsPtr{};
        };
        if (input.id() == T::LIST) {
            return compatible_type(duckdb::ListType::GetChildType(input), duckdb::ListType::GetChildType(output),
                annotation(in, 0), annotation(out, 0));
        }
        if (input.id() == T::ARRAY) {
            return compatible_type(duckdb::ArrayType::GetChildType(input), duckdb::ArrayType::GetChildType(output),
                annotation(in, 0), annotation(out, 0));
        }
        return compatible_type(duckdb::MapType::KeyType(input), duckdb::MapType::KeyType(output),
                annotation(in, 0), annotation(out, 0)) &&
            compatible_type(duckdb::MapType::ValueType(input), duckdb::MapType::ValueType(output),
                annotation(in, 1), annotation(out, 1));
    }
    return true;
}
} // namespace lemo::catalyst::write_schema_description
