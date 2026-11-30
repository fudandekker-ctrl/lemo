// Apache Spark 4.0.1 PythonUDF.scala:UnresolvedPolymorphicPythonUDTF.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache 2.0.
#include "lemo/catalyst/expressions/unresolved_polymorphic_python_udtf.hpp"
#include "lemo/catalyst/expressions/python_udtf_analyze_result.hpp"
namespace lemo::catalyst {
UnresolvedPolymorphicPythonUDTF::GCArgs UnresolvedPolymorphicPythonUDTF::prepare(
        PlanningOwnerAccess &access, std::string name, PlanningBorrow<const NativeTableFunction> function,
        Children children, int32_t eval_type, bool deterministic, ResolveElementMetadata resolver, ExprId id) {
    auto origin = capture_origin();
    if (!function || !resolver) throw std::invalid_argument("polymorphic UDTF requires definition and metadata resolver");
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null polymorphic UDTF argument");
        stored.push_back(access.member(child));
    }
    auto stored_resolver = FieldCodec<ResolveElementMetadata>::store(access, resolver);
    return {std::move(origin), Fields({std::move(name), access.member(function), std::move(stored),
        eval_type, deterministic, std::move(stored_resolver), id})};
}
bool UnresolvedPolymorphicPythonUDTF::deterministic() const {
    if (!udf_deterministic()) return false;
    for (auto child : children()) if (!child->deterministic()) return false;
    return true;
}
std::string UnresolvedPolymorphicPythonUDTF::arg_string(int32_t fields) const {
    std::string result = name() + "(";
    bool first = true;
    for (auto child : children()) {
        if (!first) result += ", ";
        result += child->simple_string(fields);
        first = false;
    }
    return result + ")#" + std::to_string(result_id().id);
}
Expression::Ptr UnresolvedPolymorphicPythonUDTF::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedPolymorphicPythonUDTF>::make(access, name(), table_function(),
        std::move(children), eval_type(), udf_deterministic(), resolve_element_metadata(), result_id());
}
bool UnresolvedPolymorphicPythonUDTF::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const UnresolvedPolymorphicPythonUDTF &>(expression);
    auto access = CurrentAccess::get();
    return name() == other.name() && table_function()->equals(*other.table_function()) &&
        eval_type() == other.eval_type() && udf_deterministic() == other.udf_deterministic() &&
        result_id() == other.result_id() &&
        access.same_identity(resolve_element_metadata().state(), other.resolve_element_metadata().state());
}
size_t UnresolvedPolymorphicPythonUDTF::parameter_hash() const {
    return std::hash<std::string>{}(name()) ^ table_function()->hash_code() ^ size_t(eval_type()) ^
        size_t(udf_deterministic()) ^ result_id().hash_code() ^
        CurrentAccess::get().identity_hash(resolve_element_metadata().state());
}
} // namespace lemo::catalyst
