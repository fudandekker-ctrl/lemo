// Spark 4.0.1 VariantGet metadata/type contract, fixed 29434ea; Apache 2.0.
#include "lemo/catalyst/expressions/variant/variant_get.hpp"
namespace lemo::catalyst::variant {
VariantGet::GCArgs VariantGet::prepare(PlanningOwnerAccess &access, Ptr child, Ptr path,
        AnnotatedType target, bool fail_on_error, std::optional<std::string> zone) {
    const AnnotatedType nullable(target.native_type, target.annotations ? target.annotations->as_nullable() : nullptr);
    auto origin = capture_origin();
    auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(child), std::move(path)});
    return {std::move(origin), std::move(children), Fields({qualify_native(nullable), fail_on_error, std::move(zone)})};
}
bool VariantGet::check_data_type(const duckdb::LogicalType &type, bool complex) {
    using I = duckdb::LogicalTypeId;
    switch (type.id()) {
    case I::TINYINT: case I::SMALLINT: case I::INTEGER: case I::BIGINT: case I::HUGEINT:
    case I::FLOAT: case I::DOUBLE: case I::DECIMAL: case I::BOOLEAN: case I::VARCHAR:
    case I::BLOB: case I::DATE: case I::TIMESTAMP: case I::TIMESTAMP_SEC: case I::TIMESTAMP_MS:
    case I::TIMESTAMP_NS: case I::TIMESTAMP_TZ: case I::TIMESTAMP_TZ_NS: case I::VARIANT:
        return true;
    case I::LIST: return check_data_type(duckdb::ListType::GetChildType(type), complex);
    case I::ARRAY: return check_data_type(duckdb::ArrayType::GetChildType(type), complex);
    case I::MAP:
        return complex && duckdb::MapType::KeyType(type).id() == I::VARCHAR && check_data_type(duckdb::MapType::ValueType(type), complex);
    case I::STRUCT: case I::TUPLE:
        if (!complex) return false;
        for (const auto &field : duckdb::StructType::GetChildTypes(type)) if (!check_data_type(field.second, complex)) return false;
        return true;
    default: return false;
    }
}
TypeCheckResult VariantGet::check_input_data_types() const {
    if (child()->data_type().id() != duckdb::LogicalTypeId::VARIANT || path()->data_type().id() != duckdb::LogicalTypeId::VARCHAR)
        return {TypeCheckResult::Kind::DataTypeMismatch, "VariantGet requires VARIANT and string inputs", {}};
    if (!check_data_type(data_type())) return {TypeCheckResult::Kind::DataTypeMismatch, "CAST_WITHOUT_SUGGESTION",
        {{"srcType", child()->data_type().ToString()}, {"targetType", data_type().ToString()}}};
    return {};
}
PlanningBorrow<const VariantGet> VariantGet::with_time_zone(std::string zone) const {
    auto access = CurrentAccess::get();
    return NodeFactory<VariantGet>::make(access, child(), path(), target_type(), fail_on_error(), std::optional<std::string>(std::move(zone)));
}
VariantGet::Ptr VariantGet::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("VariantGet requires two children");
    auto access = CurrentAccess::get();
    return NodeFactory<VariantGet>::make(access, children[0], children[1], target_type(), fail_on_error(), time_zone_id());
}
bool VariantGet::same_parameters(const Expression &other) const {
    const auto &get = static_cast<const VariantGet &>(other);
    return target_type() == get.target_type() && fail_on_error() == get.fail_on_error() && time_zone_id() == get.time_zone_id();
}
size_t VariantGet::parameter_hash() const {
    return data_type().Hash() ^ type_annotations_hash(type_annotations()) ^ size_t(fail_on_error()) ^
        (time_zone_id() ? std::hash<std::string>{}(*time_zone_id()) : 0);
}
std::string VariantGet::arg_string(int32_t fields) const {
    return child()->simple_string(fields) + ", " + path()->simple_string(fields) + ", " + data_type().ToString() +
        ", " + (fail_on_error() ? "true" : "false") + ", " + time_zone_id().value_or("None");
}
} // namespace lemo::catalyst::variant
