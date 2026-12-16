// Apache Spark 4.0.1 PythonUDF.scala (scalar expression portion), fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
namespace lemo::catalyst {
NativeScalarUDF::GCArgs NativeScalarUDF::prepare(PlanningOwnerAccess &access, std::string name,
        PlanningBorrow<const NativeScalarFunction> function, AnnotatedType type,
        Children children, bool deterministic, ExprId id) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null NativeScalarUDF argument");
        stored.push_back(access.member(child));
    }
    return {std::move(origin), Fields({std::move(name), access.member(function),
        qualify_native(std::move(type)), std::move(stored), deterministic, id})};
}
bool NativeScalarUDF::deterministic() const {
    if (!udf_deterministic()) return false;
    for (auto child : children()) if (!child->deterministic()) return false;
    return true;
}
bool NativeScalarUDF::is_native_scalar_udf(const Expression::Ptr &expression) {
    const auto udf = CurrentAccess::get().cast<const NativeScalarUDF>(expression);
    return bool(udf);
}
AttributePtr NativeScalarUDF::result_attribute() const {
    auto access = CurrentAccess::get();
    return NodeFactory<AttributeReference>::make(access, sql(), data_type(), true,
        Metadata{}, result_id(), std::vector<std::string>{}, type_annotations());
}
std::string NativeScalarUDF::simple_string(int32_t fields) const {
    std::string result = name() + "(";
    bool first = true;
    for (auto child : children()) {
        if (!first) result += ", ";
        result += child->simple_string(fields); first = false;
    }
    return result + ")#" + std::to_string(result_id().id);
}
std::string NativeScalarUDF::sql() const {
    std::string result = name() + "(";
    bool first = true;
    for (auto child : children()) {
        if (!first) result += ", ";
        result += to_pretty_sql(child); first = false;
    }
    return result + ")";
}
Expression::Ptr NativeScalarUDF::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<NativeScalarUDF>::make(access, name(), scalar_function(), result_type(),
        std::move(children), udf_deterministic(), result_id());
}
Expression::Ptr NativeScalarUDF::compute_canonicalized() const {
    Children canonical;
    for (auto child : children()) canonical.push_back(child->canonicalized());
    auto access = CurrentAccess::get();
    return NodeFactory<NativeScalarUDF>::make(access, name(), scalar_function(), result_type(),
        std::move(canonical), udf_deterministic(), ExprId(-1));
}
bool NativeScalarUDF::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const NativeScalarUDF &>(expression);
    const auto left = function(), right = other.function();
    return name() == other.name() && result_type() == other.result_type() &&
        udf_deterministic() == other.udf_deterministic() &&
        result_id() == other.result_id() &&
        ((!left && !right) || (left && right && left->equals(*right)));
}
size_t NativeScalarUDF::parameter_hash() const {
    const auto descriptor = function();
    return std::hash<std::string>{}(name()) ^ data_type().Hash() ^
        type_annotations_hash(type_annotations()) ^
        size_t(udf_deterministic()) ^ result_id().hash_code() ^
        (descriptor ? descriptor->hash_code() : 0);
}
} // namespace lemo::catalyst
