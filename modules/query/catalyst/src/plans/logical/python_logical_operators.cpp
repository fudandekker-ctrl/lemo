// Apache Spark 4.0.1 pythonLogicalOperators.scala:233-314, fixed 29434ea; Apache 2.0.
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
namespace lemo::catalyst {
BaseEvalPython::EvalArgs BaseEvalPython::prepare_eval(PlanningOwnerAccess &access,
        UDFs udfs, Attributes attributes, Ptr child) {
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, {child});
    std::vector<cppgc::Member<const PythonUDF>> stored_udfs;
    std::vector<cppgc::Member<const Attribute>> stored_attributes;
    for (auto udf : udfs) {
        if (!udf) throw std::invalid_argument("null EvalPython UDF");
        stored_udfs.push_back(access.member(udf));
    }
    for (auto attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null EvalPython result attribute");
        stored_attributes.push_back(access.member(attribute));
    }
    return {std::move(origin), std::move(children), Fields({std::move(stored_udfs), std::move(stored_attributes)})};
}
LogicalPlan::Expressions BaseEvalPython::expression_arguments() const {
    Expressions expressions;
    for (auto udf : udfs()) expressions.push_back(udf);
    for (auto attribute : result_attrs()) expressions.push_back(attribute);
    return expressions;
}
LogicalPlan::Ptr BaseEvalPython::copy_with_expressions(Expressions expressions) const {
    const auto udf_count = udfs().size();
    if (expressions.size() != udf_count + result_attrs().size()) throw std::invalid_argument("EvalPython expression arity");
    auto access = CurrentAccess::get(); UDFs functions; Attributes attributes;
    for (size_t i = 0; i < expressions.size(); ++i) {
        if (i < udf_count) {
            const auto udf = access.cast<const PythonUDF>(expressions[i]);
            if (!udf) throw std::invalid_argument("EvalPython requires PythonUDF expressions");
            functions.push_back(udf);
        } else {
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("EvalPython requires Attribute results");
            attributes.push_back(attribute);
        }
    }
    return rebuild(std::move(functions), std::move(attributes), child());
}
bool BaseEvalPython::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const BaseEvalPython &>(plan);
    const auto left = expression_arguments(), right = other.expression_arguments();
    if (eval_type() != other.eval_type() || udfs().size() != other.udfs().size() || left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t BaseEvalPython::parameter_hash() const {
    size_t hash = size_t(eval_type()) ^ udfs().size();
    for (auto expression : expression_arguments()) hash = hash * 31 + expression->hash_code();
    return hash;
}
std::string BaseEvalPython::arg_string(int32_t max_fields) const {
    std::string result = "["; bool first = true;
    for (auto udf : udfs()) { if (!first) result += ", "; result += udf->simple_string(max_fields); first = false; }
    result += "], ["; first = true;
    for (auto attribute : result_attrs()) { if (!first) result += ", "; result += attribute->simple_string(max_fields); first = false; }
    return result + "], " + std::to_string(eval_type());
}
} // namespace lemo::catalyst
