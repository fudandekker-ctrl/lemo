// Fixed Spark 4.0.1 PythonUDF.scala:PythonUDTFAnalyzeResult; Apache 2.0.
#include "lemo/catalyst/expressions/python_udtf_analyze_result.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
namespace {
template<class T> std::vector<cppgc::Member<const T>> store_properties(PlanningOwnerAccess &access,
        const std::vector<PlanningBorrow<const T>> &properties) {
    std::vector<cppgc::Member<const T>> result;
    for (auto property : properties) {
        if (!property) throw std::invalid_argument("null UDTF analyze property");
        result.push_back(access.member(property));
    }
    return result;
}
}
PythonUDTFAnalyzeResult::GCArgs PythonUDTFAnalyzeResult::prepare(PlanningOwnerAccess &access,
        AnnotatedType schema, bool single, Expression::Children partition, SortOrder::Ordering order,
        Selected selected, std::vector<uint8_t> analyze) {
    if (!duckdb::StructType::IsStruct(schema.native_type) || !schema.annotations)
        throw std::invalid_argument("UDTF analyze result requires an annotated STRUCT schema");
    auto partitions = store_properties(access, partition);
    auto orders = store_properties(access, order);
    auto selections = store_properties(access, selected);
    return {Fields({qualify_native(std::move(schema)), single, std::move(partitions), std::move(orders),
        std::move(selections), std::move(analyze)})};
}
Expression::Children PythonUDTFAnalyzeResult::partition_by_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, fields_.get<2>());
}
SortOrder::Ordering PythonUDTFAnalyzeResult::order_by_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<3>());
}
PythonUDTFAnalyzeResult::Selected PythonUDTFAnalyzeResult::selected_input_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const PythonUDTFSelectedExpression>>>::read(access, fields_.get<4>());
}
PlanningBorrow<const FunctionTableSubqueryArgumentExpression> PythonUDTFAnalyzeResult::apply_to_table_argument(
        const std::string &name, PlanningBorrow<const FunctionTableSubqueryArgumentExpression> argument) const {
    if (!argument) throw std::invalid_argument("null UDTF TABLE argument");
    const auto partition = partition_by_expressions(); const auto order = order_by_expressions();
    const auto invalid = [&](const std::string &reason) {
        throw AnalysisException("TABLE_VALUED_FUNCTION_REQUIRED_METADATA_INVALID", "",
            {{"functionName", name}, {"reason", reason}}, argument->origin(), reason);
    };
    if (with_single_partition() && !partition.empty())
        invalid("the 'with_single_partition' field cannot be assigned to true if the 'partition_by' list is non-empty");
    if (!order.empty() && !with_single_partition() && partition.empty())
        invalid("the 'order_by' field cannot be non-empty unless the 'with_single_partition' field is set to true or the 'partition_by' list is non-empty");
    if ((with_single_partition() || !partition.empty()) && argument->has_repartitioning())
        throw AnalysisException("TABLE_VALUED_FUNCTION_REQUIRED_METADATA_INCOMPATIBLE_WITH_CALL", "",
            {{"functionName", name}, {"requestedMetadata", "specified its own required partitioning of the input table"},
             {"invalidFunctionCallProperty", "specified the WITH SINGLE PARTITION or PARTITION BY clause; please remove these clauses and retry the query again."}},
            argument->origin(), "UDTF requested partitioning conflicts with the TABLE argument call");
    return argument->with_properties(partition.empty() ? argument->partition_by_expressions() : partition,
        with_single_partition() ? true : argument->with_single_partition(),
        order.empty() ? argument->order_by_expressions() : order,
        fields_.get<4>().empty() ? argument->selected_input_expressions() : selected_input_expressions());
}
} // namespace lemo::catalyst
