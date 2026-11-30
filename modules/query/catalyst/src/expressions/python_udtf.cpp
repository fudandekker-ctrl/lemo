// Apache Spark 4.0.1 PythonUDF.scala:PythonUDTF, fixed 29434ea; Apache 2.0.
#include "lemo/catalyst/expressions/python_udtf.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
namespace lemo::catalyst {
PythonUDTF::GCArgs PythonUDTF::prepare(PlanningOwnerAccess &access, std::string name,
        PlanningBorrow<const NativeTableFunction> function, AnnotatedType schema,
        AnalyzeResult analyze, Children children, int32_t eval_type, bool deterministic,
        ExprId id, PartitionColumnIndexes indexes) {
    auto origin = capture_origin();
    if (!duckdb::StructType::IsStruct(schema.native_type) || !schema.annotations)
        throw std::invalid_argument("PythonUDTF requires an annotated STRUCT element schema");
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null PythonUDTF argument");
        stored.push_back(access.member(child));
    }
    return {std::move(origin), Fields({std::move(name), access.member(function), qualify_native(std::move(schema)),
        std::move(analyze), std::move(stored), eval_type, deterministic, id, std::move(indexes)})};
}
bool PythonUDTF::deterministic() const {
    if (!udf_deterministic()) return false;
    for (auto child : children()) if (!child->deterministic()) return false;
    return true;
}
std::string PythonUDTF::simple_string(int32_t fields) const {
    std::string result = name() + "("; bool first = true;
    for (auto child : children()) { if (!first) result += ", "; result += child->simple_string(fields); first = false; }
    return result + ")#" + std::to_string(result_id().id);
}
std::string PythonUDTF::sql() const {
    std::string result = name() + "("; bool first = true;
    for (auto child : children()) { if (!first) result += ", "; result += to_pretty_sql(child); first = false; }
    return result + ")";
}
Expression::Ptr PythonUDTF::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PythonUDTF>::make(access, name(), table_function(), schema(), pickled_analyze_result(),
        std::move(children), eval_type(), udf_deterministic(), result_id(), partition_column_indexes());
}
Expression::Ptr PythonUDTF::compute_canonicalized() const {
    Children canonical;
    for (auto child : children()) canonical.push_back(child->canonicalized());
    auto access = CurrentAccess::get();
    return NodeFactory<PythonUDTF>::make(access, name(), table_function(), schema(), pickled_analyze_result(),
        std::move(canonical), eval_type(), udf_deterministic(), ExprId(-1), partition_column_indexes());
}
bool PythonUDTF::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PythonUDTF &>(expression);
    const auto left = function(), right = other.function();
    return name() == other.name() && schema() == other.schema() &&
        pickled_analyze_result() == other.pickled_analyze_result() && eval_type() == other.eval_type() &&
        udf_deterministic() == other.udf_deterministic() && result_id() == other.result_id() &&
        partition_column_indexes() == other.partition_column_indexes() &&
        ((!left && !right) || (left && right && left->equals(*right)));
}
size_t PythonUDTF::parameter_hash() const {
    const auto definition = function();
    size_t hash = std::hash<std::string>{}(name()) ^ element_schema().Hash() ^
        type_annotations_hash(element_schema_annotations()) ^ result_id().hash_code() ^
        size_t(eval_type()) ^ size_t(udf_deterministic()) ^ (definition ? definition->hash_code() : 0);
    if (const auto &analyze = pickled_analyze_result()) {
        hash = hash * 31 + 1;
        for (auto byte : *analyze) hash = hash * 31 + byte;
    }
    if (const auto &indexes = partition_column_indexes()) {
        hash = hash * 31 + 1;
        for (auto index : *indexes) hash = hash * 31 + std::hash<int32_t>{}(index);
    }
    return hash;
}
} // namespace lemo::catalyst
