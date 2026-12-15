// Fixed Spark 4.0.1 29434ea: EvalPythonExec, EvalPythonEvaluatorFactory,
// EvalPythonUDTFExec and concrete node metadata. Apache 2.0.
#include "lemo/execution/python/native_scalar_eval_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <limits>
namespace lemo::execution::python {
namespace c = catalyst;
namespace {
std::vector<cppgc::Member<const c::Attribute>> store_attrs(PlanningOwnerAccess &access, const SparkPlan::Attributes &attributes) {
    std::vector<cppgc::Member<const c::Attribute>> stored;
    for (auto attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null Python Eval result attribute");
        stored.push_back(access.member(attribute));
    }
    return stored;
}
std::vector<ArgumentMetadata> collect_arguments(EvalInputLayout &layout, const c::Expression::Children &arguments) {
    std::vector<ArgumentMetadata> result;
    auto access = c::CurrentAccess::get();
    for (auto argument : arguments) {
        std::optional<std::string> name;
        if (const auto named = access.cast<const c::NamedArgumentExpression>(argument)) {
            name = named->key(); argument = named->value();
        }
        size_t offset = 0;
        while (offset < layout.inputs.size() && !layout.inputs[offset]->semantic_equals(*argument)) ++offset;
        if (offset > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("Python Eval argument offset exceeds source Int domain");
        if (offset == layout.inputs.size()) layout.inputs.push_back(argument);
        result.push_back({int32_t(offset), std::move(name)});
    }
    return result;
}
bool equal_expressions(const SparkPlan::Expressions &left, const SparkPlan::Expressions &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t hash_expressions(const SparkPlan::Expressions &expressions, size_t hash) {
    for (auto expression : expressions) hash = hash * 31 + expression->hash_code();
    return hash;
}
}
NativeScalarEvalExec::EvalArgs NativeScalarEvalExec::prepare_eval(PlanningOwnerAccess &access, UDFs udfs, Attributes results, Ptr child) {
    auto base = UnaryExecNode::prepare_base(access, child);
    std::vector<cppgc::Member<const c::PythonUDF>> stored;
    for (auto udf : udfs) {
        if (!udf) throw std::invalid_argument("null Python Eval UDF");
        stored.push_back(access.member(udf));
    }
    auto attributes = store_attrs(access, results);
    return {std::move(base), Fields({std::move(stored), std::move(attributes)})};
}
NativeScalarEvalExec::UDFs NativeScalarEvalExec::udfs() const {
    auto access = c::CurrentAccess::get();
    return c::FieldRead<std::vector<cppgc::Member<const c::PythonUDF>>>::read(access, fields_.get<0>());
}
SparkPlan::Attributes NativeScalarEvalExec::result_attrs() const {
    auto access = c::CurrentAccess::get();
    return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access, fields_.get<1>());
}
SparkPlan::Attributes NativeScalarEvalExec::output() const {
    auto result = child()->output(); const auto attributes = result_attrs();
    result.insert(result.end(), attributes.begin(), attributes.end()); return result;
}
c::AttributeSet NativeScalarEvalExec::produced_attributes() const {
    const auto attributes = result_attrs(); return c::AttributeSet::from_expressions({attributes.begin(), attributes.end()});
}
SparkPlan::Expressions NativeScalarEvalExec::expression_arguments() const {
    Expressions result;
    for (auto udf : udfs()) result.push_back(udf);
    for (auto attribute : result_attrs()) result.push_back(attribute);
    return result;
}
SparkPlan::Ptr NativeScalarEvalExec::copy_with_expressions(Expressions expressions) const {
    const auto count = udfs().size();
    if (expressions.size() != count + result_attrs().size()) throw std::invalid_argument("Python Eval expression arity");
    auto access = c::CurrentAccess::get(); UDFs functions; Attributes attributes;
    for (size_t i = 0; i < expressions.size(); ++i) {
        if (i < count) {
            const auto udf = access.cast<const c::PythonUDF>(expressions[i]);
            if (!udf) throw std::invalid_argument("Python Eval requires PythonUDF expressions");
            functions.push_back(udf);
        } else {
            const auto attribute = access.cast<const c::Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("Python Eval requires Attribute results");
            attributes.push_back(attribute);
        }
    }
    return rebuild(std::move(functions), std::move(attributes), child());
}
bool NativeScalarEvalExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const NativeScalarEvalExec &>(plan);
    return eval_type() == other.eval_type() && udfs().size() == other.udfs().size() &&
        equal_expressions(expression_arguments(), other.expression_arguments());
}
size_t NativeScalarEvalExec::parameter_hash() const { return hash_expressions(expression_arguments(), size_t(eval_type()) ^ udfs().size()); }
std::string NativeScalarEvalExec::arg_string(int32_t fields) const {
    std::string result; for (auto udf : udfs()) { if (!result.empty()) result += ", "; result += udf->simple_string(fields); }
    return result + ", " + std::to_string(eval_type());
}
EvalInputLayout NativeScalarEvalExec::input_layout() const {
    EvalInputLayout result;
    auto access = c::CurrentAccess::get();
    for (auto udf : udfs()) {
        EvalInputLayout::FunctionChain chain{{}, udf->result_id()};
        auto current = udf;
        c::Expression::Children inputs;
        for (;;) {
            chain.functions.insert(chain.functions.begin(), current->function());
            const auto children = current->children();
            if (children.size() == 1) {
                if (const auto nested = access.cast<const c::PythonUDF>(children.front())) { current = nested; continue; }
            }
            for (auto input : children) {
                if (input->exists([&](const c::Expression::Ptr &expression) { return bool(access.cast<const c::PythonUDF>(expression)); }))
                    throw c::CatalystInternalError("Python Eval arguments contain an unextracted PythonUDF", input->origin());
                inputs.push_back(input);
            }
            break;
        }
        result.chains.push_back(std::move(chain));
        result.arguments.push_back(collect_arguments(result, inputs));
    }
    return result;
}
PlanningRDD::Ptr NativeScalarEvalExec::do_execute() const {
    const auto result = rdd_backend()->eval_native_scalar(local_self<NativeScalarEvalExec>(), child()->execute());
    if (!result) throw std::logic_error("Python scalar Eval native backend returned no RDD");
    return result;
}
EvalPythonUDTFExec::EvalArgs EvalPythonUDTFExec::prepare_eval(PlanningOwnerAccess &access,
        PlanningBorrow<const c::PythonUDTF> function, Attributes required, Attributes results, Ptr child) {
    auto base = UnaryExecNode::prepare_base(access, child);
    if (!function) throw std::invalid_argument("null Python Eval UDTF");
    auto required_fields = store_attrs(access, required), result_fields = store_attrs(access, results);
    return {std::move(base), Fields({access.member(function), std::move(required_fields), std::move(result_fields)})};
}
PlanningBorrow<const c::PythonUDTF> EvalPythonUDTFExec::udtf() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
SparkPlan::Attributes EvalPythonUDTFExec::required_child_output() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access, fields_.get<1>());
}
SparkPlan::Attributes EvalPythonUDTFExec::result_attrs() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access, fields_.get<2>());
}
SparkPlan::Attributes EvalPythonUDTFExec::output() const {
    auto result = required_child_output(); const auto attributes = result_attrs();
    result.insert(result.end(), attributes.begin(), attributes.end()); return result;
}
c::AttributeSet EvalPythonUDTFExec::produced_attributes() const {
    const auto attributes = result_attrs(); return c::AttributeSet::from_expressions({attributes.begin(), attributes.end()});
}
SparkPlan::Expressions EvalPythonUDTFExec::expression_arguments() const {
    Expressions result{udtf()};
    for (auto attribute : required_child_output()) result.push_back(attribute);
    for (auto attribute : result_attrs()) result.push_back(attribute);
    return result;
}
SparkPlan::Ptr EvalPythonUDTFExec::copy_with_expressions(Expressions expressions) const {
    const auto required_count = required_child_output().size();
    if (expressions.size() != 1 + required_count + result_attrs().size()) throw std::invalid_argument("Python UDTF Eval expression arity");
    auto access = c::CurrentAccess::get();
    const auto function = access.cast<const c::PythonUDTF>(expressions.front());
    if (!function) throw std::invalid_argument("Python UDTF Eval requires PythonUDTF");
    Attributes required, results;
    for (size_t i = 1; i < expressions.size(); ++i) {
        const auto attribute = access.cast<const c::Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("Python UDTF Eval requires Attribute fields");
        (i <= required_count ? required : results).push_back(attribute);
    }
    return rebuild(function, std::move(required), std::move(results), child());
}
bool EvalPythonUDTFExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const EvalPythonUDTFExec &>(plan);
    return eval_type() == other.eval_type() && required_child_output().size() == other.required_child_output().size() &&
        equal_expressions(expression_arguments(), other.expression_arguments());
}
size_t EvalPythonUDTFExec::parameter_hash() const { return hash_expressions(expression_arguments(), size_t(eval_type()) ^ required_child_output().size()); }
std::string EvalPythonUDTFExec::arg_string(int32_t fields) const { return udtf()->simple_string(fields) + ", " + std::to_string(eval_type()); }
EvalInputLayout EvalPythonUDTFExec::input_layout() const {
    EvalInputLayout result;
    const auto function = udtf();
    result.chains.push_back({{function->function()}, function->result_id()});
    c::Expression::Children inputs;
    for (auto input : function->children()) inputs.push_back(input);
    result.arguments.push_back(collect_arguments(result, inputs));
    return result;
}
PlanningRDD::Ptr EvalPythonUDTFExec::do_execute() const {
    const auto result = rdd_backend()->eval_python_udtf(local_self<EvalPythonUDTFExec>(), child()->execute());
    if (!result) throw std::logic_error("Python UDTF Eval native backend returned no RDD");
    return result;
}
} // namespace lemo::execution::python
