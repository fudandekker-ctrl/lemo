// C++ adaptation of Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e, higherOrderFunctions.scala:974-1009.
// Definition and lambda binding only; native execution is owned by DuckDB.
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include <stdexcept>

namespace cspark::catalyst {
namespace {
duckdb::LogicalType require_map(const Expression::Ptr &argument) {
    const auto type = argument->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP)
        throw std::invalid_argument("TransformValues requires native MAP");
    validate_type_annotations(type, argument->type_annotations());
    return type;
}
} // namespace

duckdb::LogicalType TransformValues::data_type() const {
    const auto &type = require_map(argument());
    return duckdb::LogicalType::MAP(duckdb::MapType::KeyType(type), function()->data_type());
}
TypeAnnotationsPtr TransformValues::type_annotations() const {
    const auto &type = require_map(argument());
    const auto facts = argument()->type_annotations();
    return TypeAnnotations::map(data_type(), function()->nullable(),
        facts ? facts->children().at(0) : TypeAnnotationsPtr{}, function()->type_annotations());
}
PlanningBorrow<const HigherOrderFunction> TransformValues::bind_internal(const BindFunction &binder) const {
    auto access = execution::CurrentAccess::get();
    const auto &type = require_map(argument());
    const auto facts = argument()->type_annotations();
    const auto key_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    const auto value_facts = facts ? facts->children().at(1) : TypeAnnotationsPtr{};
    const bool value_contains_null = !facts || facts->contains_null().value_or(true);
    ArgumentTypes arguments{
        {AnnotatedType(duckdb::MapType::KeyType(type), key_facts), false},
        {AnnotatedType(duckdb::MapType::ValueType(type), value_facts), value_contains_null}};
    auto bound = binder(function(), arguments);
    if (!bound) throw std::logic_error("TransformValues lambda binder returned null");
    auto result = NodeFactory<TransformValues>::make(access, argument(), std::move(bound));
    // Source's destructuring contract is exactly two NamedLambdaVariables.
    result->initialize_variables();
    return result;
}
void TransformValues::initialize_variables() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(variables_once_, [&] {
        const auto *lambda = dynamic_cast<const LambdaFunction *>(function().operator->());
        if (!lambda || lambda->arguments().size() != 2)
            throw std::logic_error("TransformValues requires exactly two lambda variables");
        auto key = access.cast<const NamedLambdaVariable>(lambda->arguments()[0]);
        auto value = access.cast<const NamedLambdaVariable>(lambda->arguments()[1]);
        if (!key || !value)
            throw std::logic_error("TransformValues requires NamedLambdaVariable key and value");
        variables_.get<0>() = key ? access.member(key) : cppgc::Member<const NamedLambdaVariable>();
        variables_.get<1>() = value ? access.member(value) : cppgc::Member<const NamedLambdaVariable>();
    });
}
PlanningBorrow<const NamedLambdaVariable> TransformValues::key_variable() const {
    initialize_variables(); auto access = execution::CurrentAccess::get(); return access.local(variables_.get<0>());
}
PlanningBorrow<const NamedLambdaVariable> TransformValues::value_variable() const {
    initialize_variables(); auto access = execution::CurrentAccess::get(); return access.local(variables_.get<1>());
}
Expression::Ptr TransformValues::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("TransformValues child arity");
    return NodeFactory<TransformValues>::make(access, children[0], children[1]);
}
std::string TransformValues::arg_string(size_t fields) const {
    return argument()->simple_string(fields) + ", " + function()->simple_string(fields);
}
std::string TransformValues::code_arguments() const {
    return argument()->as_code() + ", " + function()->as_code();
}
TransformValues::JsonFields TransformValues::json_fields() const {
    return {{"argument", argument()->to_json()}, {"function", function()->to_json()}};
}
} // namespace cspark::catalyst
