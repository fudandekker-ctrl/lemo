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
std::shared_ptr<const HigherOrderFunction> TransformValues::bind_internal(const BindFunction &binder) const {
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
    auto result = std::make_shared<TransformValues>(argument(), std::move(bound));
    // Source's destructuring contract is exactly two NamedLambdaVariables.
    result->initialize_variables();
    return result;
}
void TransformValues::initialize_variables() const {
    std::call_once(variables_once_, [&] {
        const auto *lambda = dynamic_cast<const LambdaFunction *>(function().get());
        if (!lambda || lambda->arguments().size() != 2)
            throw std::logic_error("TransformValues requires exactly two lambda variables");
        auto key = std::dynamic_pointer_cast<const NamedLambdaVariable>(lambda->arguments()[0]);
        auto value = std::dynamic_pointer_cast<const NamedLambdaVariable>(lambda->arguments()[1]);
        if (!key || !value)
            throw std::logic_error("TransformValues requires NamedLambdaVariable key and value");
        key_ = std::move(key);
        value_ = std::move(value);
    });
}
std::shared_ptr<const NamedLambdaVariable> TransformValues::key_variable() const {
    initialize_variables(); return key_;
}
std::shared_ptr<const NamedLambdaVariable> TransformValues::value_variable() const {
    initialize_variables(); return value_;
}
Expression::Ptr TransformValues::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("TransformValues child arity");
    return std::make_shared<TransformValues>(children[0], children[1]);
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
