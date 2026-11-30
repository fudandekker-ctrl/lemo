/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include <unordered_map>
#include <duckdb/common/type_visitor.hpp>

namespace lemo::catalyst {
ExpectsInputTypes::InputTypes HigherOrderFunction::input_types() const {
    auto result = argument_types();
    for (const auto &function : function_types()) result.push_back(function);
    return result;
}
bool HigherOrderFunction::nullable() const {
    const auto values = arguments();
    return std::any_of(values.begin(), values.end(), [](const Ptr &value) { return value->nullable(); });
}
bool HigherOrderFunction::arguments_resolved() const {
    std::call_once(arguments_once_, [&] {
        const auto values = arguments();
        state_.get<0>() = std::all_of(values.begin(), values.end(), [](const Ptr &value) { return value->resolved(); });
    });
    return state_.get<0>();
}
TypeCheckResult HigherOrderFunction::check_argument_data_types() const {
    return ExpectsInputTypes::check_input_data_types(arguments(), argument_types());
}
bool HigherOrderFunction::resolved() const {
    std::call_once(resolved_once_, [&] {
        if (!arguments_resolved()) return;
        const auto values = functions();
        state_.get<1>() = std::all_of(values.begin(), values.end(), [](const Ptr &value) {
            const auto *lambda = dynamic_cast<const LambdaFunction *>(value.operator->());
            return lambda && lambda->resolved();
        });
    });
    return state_.get<1>();
}
PlanningBorrow<const HigherOrderFunction> HigherOrderFunction::bind(const BindFunction &function) const {
    if (!function) throw std::invalid_argument("missing higher-order lambda binder");
    auto result = CurrentOrigin::with_origin(origin(), [&] { return bind_internal(function); });
    if (!result) throw std::logic_error("higher-order binder returned null");
    result->copy_tags_from(*this);
    return result;
}
PlanningChildrenView<const Expression> HigherOrderFunction::functions_for_eval() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(functions_once_, [&] {
        Children result;
        for (const auto &expression : functions()) {
            const auto *lambda = dynamic_cast<const LambdaFunction *>(expression.operator->());
            if (!lambda) throw std::logic_error("higher-order function requires LambdaFunction for evaluation binding");
            std::unordered_map<ExprId, Ptr, ExprIdHash> arguments;
            for (const auto &argument : lambda->arguments()) arguments.insert_or_assign(argument->expr_id(), argument);
            result.push_back(lambda->function()->transform_up([&](const Ptr &e) -> std::optional<Ptr> {
                if (const auto *variable = dynamic_cast<const NamedLambdaVariable *>(e.operator->())) {
                    const auto found = arguments.find(variable->expr_id());
                    if (found != arguments.end()) return found->second;
                }
                return {};
            }));
        }
        std::vector<cppgc::Member<const Expression>> stored;
        stored.reserve(result.size());
        for (const auto &value : result) stored.push_back(access.member(value));
        state_.get<2>() = std::move(stored);
    });
    return member_view(state_.get<2>());
}
Expression::Ptr HigherOrderFunction::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    int64_t next = -1;
    std::unordered_map<ExprId, int64_t, ExprIdHash> arguments;
    for (const auto &function : functions()) function->foreach([&](const Ptr &e) {
        if (const auto *variable = dynamic_cast<const NamedLambdaVariable *>(e.operator->()))
            arguments.insert_or_assign(variable->expr_id(), ++next);
    });
    const auto cleaned = transform_up([&](const Ptr &e) -> std::optional<Ptr> {
        if (const auto *variable = dynamic_cast<const NamedLambdaVariable *>(e.operator->())) {
            const auto found = arguments.find(variable->expr_id());
            if (found != arguments.end()) return NodeFactory<NamedLambdaVariable>::make(access, "none", variable->data_type(), variable->nullable(),
                ExprId(found->second), NamedLambdaVariable::Identity{}, variable->type_annotations());
        }
        return {};
    });
    Children children;
    for (const auto &child : cleaned->children()) children.push_back(child->canonicalized());
    return with_new_children(std::move(children));
}
PlanningBorrow<const HigherOrderFunction> ArrayTransform::bind_internal(const BindFunction &binder) const {
    auto access = execution::CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("ArrayTransform requires native LIST/ARRAY");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    const auto nested = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    const bool contains_null = !facts || facts->contains_null().value_or(true);
    ArgumentTypes arguments{{AnnotatedType(element, nested), contains_null}};
    const auto *lambda = dynamic_cast<const LambdaFunction *>(function().operator->());
    if (lambda && lambda->arguments().size() == 2) arguments.emplace_back(AnnotatedType(duckdb::LogicalType::INTEGER), false);
    auto bound = binder(function(), arguments);
    if (!bound) throw std::logic_error("native lambda binder returned null");
    return NodeFactory<ArrayTransform>::make(access, argument(), std::move(bound));
}
void ArrayTransform::initialize_variables() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(variables_once_, [&] {
        const auto *lambda = dynamic_cast<const LambdaFunction *>(function().operator->());
        if (!lambda) throw std::logic_error("ArrayTransform variable binding requires LambdaFunction");
        auto element = access.cast<const NamedLambdaVariable>(lambda->arguments()[0]);
        if (!element) throw std::logic_error("ArrayTransform element binding requires NamedLambdaVariable");
        PlanningBorrow<const NamedLambdaVariable> index;
        if (lambda->arguments().size() > 1) {
            index = access.cast<const NamedLambdaVariable>(lambda->arguments()[1]);
            if (!index) throw std::logic_error("ArrayTransform index binding requires NamedLambdaVariable");
        }
        variables_.get<0>() = element ? access.member(element) : cppgc::Member<const NamedLambdaVariable>();
        variables_.get<1>() = index ? access.member(index) : cppgc::Member<const NamedLambdaVariable>();
    });
}
PlanningBorrow<const NamedLambdaVariable> ArrayTransform::element_variable() const { initialize_variables(); auto access = execution::CurrentAccess::get(); return access.local(variables_.get<0>()); }
PlanningBorrow<const NamedLambdaVariable> ArrayTransform::index_variable() const { initialize_variables(); auto access = execution::CurrentAccess::get(); return access.local(variables_.get<1>()); }
Expression::Ptr ArrayTransform::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("ArrayTransform child arity");
    return NodeFactory<ArrayTransform>::make(access, children[0], children[1]);
}
PlanningBorrow<const HigherOrderFunction> ArrayFilter::bind_internal(const BindFunction &binder) const {
    auto access = CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("array predicate requires native LIST/ARRAY");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    ArgumentTypes arguments{{AnnotatedType(element, facts ? facts->children().at(0) : TypeAnnotationsPtr{}),
        !facts || facts->contains_null().value_or(true)}};
    if (const auto lambda = access.cast<const LambdaFunction>(function()); lambda && lambda->arguments().size() == 2)
        arguments.emplace_back(AnnotatedType(duckdb::LogicalType::INTEGER), false);
    auto bound = binder(function(), arguments);
    if (!bound) throw std::logic_error("native predicate lambda binder returned null");
    return NodeFactory<ArrayFilter>::make(access, argument(), bound);
}
PlanningBorrow<const HigherOrderFunction> ArrayExists::bind_internal(const BindFunction &binder) const {
    auto access = CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("array predicate requires native LIST/ARRAY");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    ArgumentTypes arguments{{AnnotatedType(element, facts ? facts->children().at(0) : TypeAnnotationsPtr{}),
        !facts || facts->contains_null().value_or(true)}};
    auto bound = binder(function(), arguments);
    if (!bound) throw std::logic_error("native predicate lambda binder returned null");
    return NodeFactory<ArrayExists>::make(access, argument(), bound, follow_three_valued_logic());
}
PlanningBorrow<const HigherOrderFunction> ArrayForAll::bind_internal(const BindFunction &binder) const {
    auto access = CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("array predicate requires native LIST/ARRAY");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    auto bound = binder(function(), {{AnnotatedType(element, facts ? facts->children().at(0) : TypeAnnotationsPtr{}),
        !facts || facts->contains_null().value_or(true)}});
    if (!bound) throw std::logic_error("native predicate lambda binder returned null");
    return NodeFactory<ArrayForAll>::make(access, argument(), bound);
}
namespace {
// DataType.equalsStructurally(ignoreNullability=true): field positions and
// leaf types matter; STRUCT field names and NULL annotations do not.
bool fold_type_matches(const duckdb::LogicalType &left, const duckdb::LogicalType &right) {
    if (left.EqualsIncludingCollation(right)) return true;
    if (left.HasAlias() || right.HasAlias() || left.HasExtensionInfo() || right.HasExtensionInfo()) return false;
    if (duckdb::StructType::IsStruct(left) && duckdb::StructType::IsStruct(right)) {
        const auto count = duckdb::StructType::GetChildCount(left);
        if (count != duckdb::StructType::GetChildCount(right)) return false;
        for (size_t i = 0; i < count; ++i)
            if (!fold_type_matches(duckdb::StructType::GetChildType(left, i), duckdb::StructType::GetChildType(right, i))) return false;
        return true;
    }
    if (left.id() != right.id()) return false;
    if (left.id() == duckdb::LogicalTypeId::LIST)
        return fold_type_matches(duckdb::ListType::GetChildType(left), duckdb::ListType::GetChildType(right));
    if (left.id() == duckdb::LogicalTypeId::ARRAY)
        return duckdb::ArrayType::GetSize(left) == duckdb::ArrayType::GetSize(right) &&
            fold_type_matches(duckdb::ArrayType::GetChildType(left), duckdb::ArrayType::GetChildType(right));
    if (left.id() == duckdb::LogicalTypeId::MAP)
        return fold_type_matches(duckdb::MapType::KeyType(left), duckdb::MapType::KeyType(right)) &&
            fold_type_matches(duckdb::MapType::ValueType(left), duckdb::MapType::ValueType(right));
    return false;
}
}
TypeCheckResult ArrayAggregate::check_input_data_types() const {
    const auto arguments = check_argument_data_types();
    if (arguments.is_failure()) return arguments;
    if (!fold_type_matches(zero()->data_type(), merge()->data_type()))
        return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE",
            {{"paramIndex", "third"}, {"requiredType", zero()->data_type().ToString()},
             {"inputSql", merge()->sql()}, {"inputType", merge()->data_type().ToString()}}};
    return {};
}
PlanningBorrow<const HigherOrderFunction> ArrayAggregate::bind_internal(const BindFunction &binder) const {
    auto access = CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("array aggregate requires native LIST/ARRAY");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    const auto accumulator = AnnotatedType(zero()->data_type(), zero()->type_annotations());
    auto merged = binder(merge(), {{accumulator, true},
        {AnnotatedType(element, facts ? facts->children().at(0) : TypeAnnotationsPtr{}),
         !facts || facts->contains_null().value_or(true)}});
    auto finished = binder(finish(), {{accumulator, true}});
    if (!merged || !finished) throw std::logic_error("native array aggregate lambda binder returned null");
    return NodeFactory<ArrayAggregate>::make(access, argument(), zero(), merged, finished);
}
std::string ArrayAggregate::arg_string(int32_t limit) const {
    return argument()->simple_string(limit) + ", " + zero()->simple_string(limit) + ", " +
        merge()->simple_string(limit) + ", " + finish()->simple_string(limit);
}
std::string ArrayAggregate::code_arguments() const {
    return argument()->as_code() + ", " + zero()->as_code() + ", " + merge()->as_code() + ", " + finish()->as_code();
}
ArrayAggregate::JsonFields ArrayAggregate::json_fields() const {
    return {{"argument", argument()->to_json()}, {"zero", zero()->to_json()},
        {"merge", merge()->to_json()}, {"finish", finish()->to_json()}};
}
PlanningBorrow<const HigherOrderFunction> ArraySort::bind_internal(const BindFunction &binder) const {
    const auto type = argument()->data_type();
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
        throw std::invalid_argument("ArraySort requires native LIST/ARRAY input");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    const auto parameter = std::make_pair(AnnotatedType(element,
        facts ? facts->children().at(0) : TypeAnnotationsPtr{}), !facts || facts->contains_null().value_or(true));
    auto bound = binder(function(), {parameter, parameter});
    if (!bound) throw std::logic_error("ArraySort lambda binder returned null");
    auto access = CurrentAccess::get();
    return NodeFactory<ArraySort>::make(access, argument(), bound, allow_null_comparison_result());
}
PlanningBorrow<const HigherOrderFunction> ZipWith::bind_internal(const BindFunction &binder) const {
    ArgumentTypes parameters;
    for (const auto &argument : arguments()) {
        const auto type = argument->data_type();
        const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
            type.id() == duckdb::LogicalTypeId::ARRAY ? duckdb::ArrayType::GetChildType(type) :
            throw std::invalid_argument("ZipWith requires native LIST/ARRAY inputs");
        const auto facts = argument->type_annotations();
        validate_type_annotations(type, facts);
        parameters.emplace_back(AnnotatedType(element, facts ? facts->children().at(0) : TypeAnnotationsPtr{}), true);
    }
    auto bound = binder(function(), parameters);
    if (!bound) throw std::logic_error("native ZipWith lambda binder returned null");
    auto access = CurrentAccess::get();
    return NodeFactory<ZipWith>::make(access, left(), right(), bound);
}
TypeCheckResult MapZipWith::check_input_data_types() const {
    const auto check = check_argument_data_types();
    if (check.is_failure()) return check;
    if (!duckdb::MapType::KeyType(left()->data_type()).EqualsIncludingCollation(
            duckdb::MapType::KeyType(right()->data_type())))
        return {TypeCheckResult::Kind::Failure, "MapZipWith requires identically typed prepared keys", {}};
    return {};
}
AnnotatedType MapZipWith::key_type() const {
    const auto check = check_input_data_types();
    if (check.is_failure()) throw std::invalid_argument(check.message);
    std::vector<AnnotatedType> keys;
    for (const auto &argument : arguments()) {
        const auto type = argument->data_type();
        const auto facts = argument->type_annotations();
        validate_type_annotations(type, facts);
        keys.emplace_back(duckdb::MapType::KeyType(type), facts ? facts->children().at(0) : TypeAnnotationsPtr{});
    }
    // Native key representation is identical; only nested NULL facts merge.
    return AnnotatedType(keys[0].native_type, merge_common_type_annotations(keys[0].native_type, keys));
}
duckdb::LogicalType MapZipWith::data_type() const {
    return duckdb::LogicalType::MAP(key_type().native_type, function()->data_type());
}
TypeAnnotationsPtr MapZipWith::type_annotations() const {
    return TypeAnnotations::map(data_type(), function()->nullable(), key_type().annotations, function()->type_annotations());
}
PlanningBorrow<const HigherOrderFunction> MapZipWith::bind_internal(const BindFunction &binder) const {
    ArgumentTypes parameters{{key_type(), false}};
    for (const auto &argument : arguments()) {
        const auto facts = argument->type_annotations();
        parameters.emplace_back(AnnotatedType(duckdb::MapType::ValueType(argument->data_type()),
            facts ? facts->children().at(1) : TypeAnnotationsPtr{}), true);
    }
    auto bound = binder(function(), parameters);
    if (!bound) throw std::logic_error("MapZipWith lambda binder returned null");
    auto access = CurrentAccess::get();
    return NodeFactory<MapZipWith>::make(access, left(), right(), bound);
}
duckdb::LogicalType TransformKeys::data_type() const {
    const auto type = argument()->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP)
        throw std::invalid_argument("TransformKeys requires native MAP input");
    return duckdb::LogicalType::MAP(function()->data_type(), duckdb::MapType::ValueType(type));
}
TypeAnnotationsPtr TransformKeys::type_annotations() const {
    const auto type = argument()->data_type();
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    return TypeAnnotations::map(data_type(), !facts || facts->contains_null().value_or(true),
        function()->type_annotations(), facts ? facts->children().at(1) : TypeAnnotationsPtr{});
}
TypeCheckResult TransformKeys::check_input_data_types() const {
    const auto check = check_argument_data_types();
    if (check.is_failure()) return check;
    if (duckdb::TypeVisitor::Contains(function()->data_type(), [](const duckdb::LogicalType &type) {
            return type.id() == duckdb::LogicalTypeId::MAP || type.id() == duckdb::LogicalTypeId::VARIANT;
        }))
        return {TypeCheckResult::Kind::DataTypeMismatch, "INVALID_MAP_KEY_TYPE",
            {{"keyType", function()->data_type().ToString()}}};
    return {};
}
PlanningBorrow<const HigherOrderFunction> TransformKeys::bind_internal(const BindFunction &binder) const {
    const auto type = argument()->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP)
        throw std::invalid_argument("TransformKeys requires native MAP input");
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    ArgumentTypes parameters{
        {AnnotatedType(duckdb::MapType::KeyType(type), facts ? facts->children().at(0) : TypeAnnotationsPtr{}), false},
        {AnnotatedType(duckdb::MapType::ValueType(type), facts ? facts->children().at(1) : TypeAnnotationsPtr{}),
            !facts || facts->contains_null().value_or(true)}};
    auto bound = binder(function(), parameters);
    if (!bound) throw std::logic_error("TransformKeys lambda binder returned null");
    auto access = CurrentAccess::get();
    return NodeFactory<TransformKeys>::make(access, argument(), bound, last_win());
}
PlanningBorrow<const HigherOrderFunction> MapFilter::bind_internal(const BindFunction &binder) const {
    auto access = CurrentAccess::get();
    const auto type = argument()->data_type();
    const auto facts = argument()->type_annotations();
    validate_type_annotations(type, facts);
    const auto key = duckdb::MapType::KeyType(type), value = duckdb::MapType::ValueType(type);
    ArgumentTypes arguments{{AnnotatedType(key, facts ? facts->children().at(0) : TypeAnnotationsPtr{}), false},
        {AnnotatedType(value, facts ? facts->children().at(1) : TypeAnnotationsPtr{}), !facts || facts->contains_null().value_or(true)}};
    auto bound = binder(function(), arguments);
    if (!bound) throw std::logic_error("native predicate lambda binder returned null");
    return NodeFactory<MapFilter>::make(access, argument(), bound);
}
} // namespace lemo::catalyst
