// Native computation adaptation of Spark 4.0.1 EvalPythonExec, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/python/native_scalar_eval_exec.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/spark_task/unary.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
bool is_native_projection(const e::SparkPlan::Ptr &plan) {
    auto access = e::CurrentAccess::get();
    return bool(access.cast<const e::ProjectExec>(plan)) ||
        bool(access.cast<const e::python::NativeBatchScalarEvalExec>(plan)) ||
        bool(access.cast<const e::python::NativeArrowScalarEvalExec>(plan));
}
e::PlanningBorrow<const e::ProjectExec> native_project_view(const e::SparkPlan::Ptr &plan) {
    auto access = e::CurrentAccess::get();
    if (const auto project = access.cast<const e::ProjectExec>(plan)) return project;
    if (!is_native_projection(plan)) return {};
    const auto eval = access.cast<const e::python::NativeScalarEvalExec>(plan);
    if (!eval || !eval->child()) throw std::invalid_argument("native scalar Eval requires its actual child");
    const auto functions = eval->udfs(); const auto results = eval->result_attrs();
    if (functions.size() != results.size()) throw std::invalid_argument("native scalar Eval UDF/result arity differs");
    e::ProjectExec::NamedList expressions;
    for (auto attribute : eval->child()->output()) expressions.push_back(attribute);
    for (size_t i = 0; i < functions.size(); ++i) {
        const auto udf = functions[i];
        if (!c::PythonUDF::is_scalar_python_udf(udf))
            throw std::invalid_argument("native scalar Eval requires scalar UDF classifications");
        udf->foreach([&](const c::Expression::Ptr &expression) {
            if (const auto nested = access.cast<const c::PythonUDF>(expression)) qualify_native_scalar_udf(*nested);
        });
        const auto result = results[i];
        if (!result || !udf->data_type().EqualsIncludingCollation(result->data_type()) ||
                !c::same_type_annotations(udf->type_annotations(), result->type_annotations()) || result->nullable() != udf->nullable())
            throw std::invalid_argument("native scalar Eval result attribute differs from its actual UDF");
        expressions.push_back(c::NodeFactory<c::Alias>::make(access, udf, result->name(),
            result->expr_id(), result->qualifier(), result->metadata()));
    }
    const auto view = c::NodeFactory<e::ProjectExec>::make(access, std::move(expressions), eval->child());
    const auto output = view->output(), actual = eval->output();
    if (output.size() != actual.size()) throw std::logic_error("native scalar Eval projection output arity differs");
    for (size_t i = 0; i < output.size(); ++i)
        if (!output[i]->fast_equals(*actual[i])) throw std::invalid_argument("native scalar Eval projection lost original output identity");
    return view;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_scalar_eval(duckdb::Connection &connection,
        e::PlanningBorrow<const e::python::NativeScalarEvalExec> eval_view, duckdb::unique_ptr<duckdb::LogicalOperator> input,
        const std::function<duckdb::TableIndex()> &allocate) {
    namespace d = duckdb;
    if (!eval_view || !input || !allocate) throw std::invalid_argument("native scalar Eval requires actual input and index allocator");
    // Validate the complete field and definition contract before lowering.
    (void)native_project_view(eval_view);
    const auto &eval = *eval_view;
    input->ResolveOperatorTypes();
    const auto child_output = eval.child()->output();
    if (input->types.size() != child_output.size()) throw std::invalid_argument("native scalar Eval child width differs");
    for (size_t i = 0; i < child_output.size(); ++i)
        if (!input->types[i].EqualsIncludingCollation(child_output[i]->data_type()))
            throw std::invalid_argument("native scalar Eval child type differs");
    const auto layout = eval.input_layout();
    const auto functions = eval.udfs();
    if (layout.chains.size() != functions.size() || layout.arguments.size() != functions.size())
        throw std::logic_error("native scalar Eval function layout differs");
    // Keep all input slots in each layer. Arguments are computed once before
    // any UDF; a native function body may reference one argument more than once.
    // Replacing each body reference with a copied argument tree would evaluate
    // volatile arguments repeatedly and violate the source projection boundary.
    const auto passthrough = [](d::LogicalOperator &source) {
        d::vector<d::unique_ptr<d::Expression>> expressions;
        const auto bindings = source.GetColumnBindings();
        for (size_t i = 0; i < source.types.size(); ++i)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(source.types[i], bindings.at(i)));
        return expressions;
    };
    const auto project = [&](d::vector<d::unique_ptr<d::Expression>> expressions) {
        auto next = d::make_uniq<d::LogicalProjection>(allocate(), std::move(expressions));
        next->children.push_back(std::move(input)); next->ResolveOperatorTypes(); input = std::move(next);
    };
    if (!layout.inputs.empty()) {
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(child_output));
        auto expressions = passthrough(*input);
        const auto bindings = input->GetColumnBindings();
        for (auto argument : layout.inputs) {
            auto native = compiler.compile(argument);
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,
                [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                    if (reference.Index() >= bindings.size()) throw std::invalid_argument("native scalar Eval input slot outside child");
                    node = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
                });
            expressions.push_back(std::move(native));
        }
        project(std::move(expressions));
    }
    std::vector<size_t> result_slots;
    auto access = e::CurrentAccess::get();
    for (size_t i = 0; i < layout.chains.size(); ++i) {
        std::vector<size_t> arguments;
        for (const auto &argument : layout.arguments[i]) {
            if (argument.name) throw std::invalid_argument("native scalar Eval named argument mapping is not qualified");
            if (argument.offset < 0 || size_t(argument.offset) >= layout.inputs.size())
                throw std::invalid_argument("native scalar Eval argument offset outside projection");
            arguments.push_back(child_output.size() + size_t(argument.offset));
        }
        if (layout.chains[i].functions.empty()) throw std::logic_error("native scalar Eval has an empty function chain");
        size_t result_slot = 0;
        for (auto definition : layout.chains[i].functions) {
            const auto function = access.cast<const c::NativeScalarFunction>(definition);
            if (!function) throw std::invalid_argument("native scalar Eval chain requires a bound scalar definition");
            const auto types = function->input_types();
            if (types.size() != arguments.size()) throw std::invalid_argument("native scalar Eval function chain arity differs");
            auto native = restore_native_scalar_function(connection, *function);
            // Source Python functions consume their arguments eagerly. A type-
            // only binder can instead return a literal/rewrite that drops a
            // parameter; that requires a separate qualified semantic mapping.
            if (native->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION)
                throw std::invalid_argument("native scalar Eval requires an actual eager scalar function binding");
            const auto bindings = input->GetColumnBindings();
            std::vector<bool> used(arguments.size(), false);
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,
                [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                    if (reference.Index() >= arguments.size()) throw std::invalid_argument("native scalar Eval function slot outside arguments");
                    const auto index = arguments[reference.Index()];
                    if (index >= input->types.size() || !reference.GetReturnType().EqualsIncludingCollation(input->types[index]))
                        throw std::invalid_argument("native scalar Eval function argument type differs");
                    used[reference.Index()] = true;
                    node = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings.at(index));
                });
            for (auto consumed : used) if (!consumed)
                throw std::invalid_argument("native scalar Eval function binding drops an eager argument");
            if (!native->GetReturnType().EqualsIncludingCollation(function->result_type().native_type))
                throw std::invalid_argument("native scalar Eval restored result type differs");
            auto expressions = passthrough(*input);
            result_slot = expressions.size(); expressions.push_back(std::move(native));
            project(std::move(expressions));
            arguments = {result_slot};
        }
        if (!input->types[result_slot].EqualsIncludingCollation(functions[i]->data_type()))
            throw std::invalid_argument("native scalar Eval chain result type differs");
        result_slots.push_back(result_slot);
    }
    // Only the original child columns and one final result per UDF escape.
    // Parameter/intermediate columns stay inside this single native Task body.
    d::vector<d::unique_ptr<d::Expression>> output;
    const auto bindings = input->GetColumnBindings();
    for (size_t i = 0; i < child_output.size(); ++i)
        output.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[i], bindings.at(i)));
    for (auto index : result_slots)
        output.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[index], bindings.at(index)));
    project(std::move(output));
    return input;
}
} // namespace lemo
