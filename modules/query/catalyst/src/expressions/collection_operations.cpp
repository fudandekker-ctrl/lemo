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
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include <duckdb/common/type_visitor.hpp>
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
namespace {
TypeCheckResult check_array_search(const duckdb::LogicalType &type, const duckdb::LogicalType &value_type,
        bool null_element = false) {
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "array search requires a prepared array", {}};
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
    if ((!null_element && value_type.id() == duckdb::LogicalTypeId::SQLNULL) ||
        !element.EqualsIncludingCollation(value_type))
        return {TypeCheckResult::Kind::Failure, "array search requires identical prepared element/value types", {}};
    if (duckdb::TypeVisitor::Contains(element, [](const duckdb::LogicalType &child) {
            return child.id() == duckdb::LogicalTypeId::MAP || child.id() == duckdb::LogicalTypeId::UNION;
        })) return {TypeCheckResult::Kind::Failure, "array search requires orderable non-MAP element types", {}};
    return {};
}
duckdb::LogicalType set_array_type(const duckdb::LogicalType &type) {
    if (type.id() == duckdb::LogicalTypeId::LIST) return type;
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::LogicalType::LIST(duckdb::ArrayType::GetChildType(type));
    throw std::invalid_argument("array set operation requires prepared arrays");
}
TypeCheckResult check_array_insert(const duckdb::LogicalType &array, const duckdb::LogicalType &item,
        const duckdb::LogicalType *position = nullptr) {
    if (array.id() != duckdb::LogicalTypeId::LIST && array.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "array insertion requires a prepared array", {}};
    if (position && !position->EqualsIncludingCollation(duckdb::LogicalType::INTEGER))
        return {TypeCheckResult::Kind::Failure, "array insertion requires a prepared INTEGER position", {}};
    if (!duckdb::ListType::GetChildType(set_array_type(array)).EqualsIncludingCollation(item))
        return {TypeCheckResult::Kind::Failure, "array insertion requires identical prepared element/item types", {}};
    return {};
}
TypeAnnotationsPtr array_insert_annotations(const Expression::Ptr &array) {
    const auto facts = array->type_annotations();
    const auto element = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    // Source ArrayInsert.dataType is first.dataType.asNullable at every depth.
    return TypeAnnotations::collection(set_array_type(array->data_type()), true,
        element ? element->as_nullable() : TypeAnnotationsPtr{});
}
TypeCheckResult check_array_set(const duckdb::LogicalType &type, const duckdb::LogicalType *other = nullptr) {
    const auto array = [](const duckdb::LogicalType &t) {
        return t.id() == duckdb::LogicalTypeId::LIST || t.id() == duckdb::LogicalTypeId::ARRAY;
    };
    if (!array(type) || (other && !array(*other)))
        return {TypeCheckResult::Kind::Failure, "array set operation requires prepared arrays", {}};
    const auto output = set_array_type(type);
    if (other && !output.EqualsIncludingCollation(set_array_type(*other)))
        return {TypeCheckResult::Kind::Failure, "array set operation requires identical prepared element types", {}};
    if (duckdb::TypeVisitor::Contains(duckdb::ListType::GetChildType(output), [](const duckdb::LogicalType &part) {
        return part.id() == duckdb::LogicalTypeId::MAP || part.id() == duckdb::LogicalTypeId::UNION ||
            part.id() == duckdb::LogicalTypeId::VARIANT;
    })) return {TypeCheckResult::Kind::Failure, "array set operation requires source-orderable elements", {}};
    return {};
}
TypeAnnotationsPtr set_array_annotations(const Expression::Ptr &left, const Expression::Ptr &right,
        const duckdb::LogicalType &output, bool intersect) {
    const auto l = left->type_annotations();
    const auto r = right ? right->type_annotations() : TypeAnnotationsPtr{};
    const bool ln = !l || l->contains_null().value_or(true), rn = !r || r->contains_null().value_or(true);
    const auto element = duckdb::ListType::GetChildType(output);
    const auto lf = l ? l->children().at(0) : TypeAnnotationsPtr{};
    auto facts = lf;
    if (right) facts = merge_common_type_annotations(element, {
        AnnotatedType(element, lf), AnnotatedType(element, r ? r->children().at(0) : TypeAnnotationsPtr{})});
    return TypeAnnotations::collection(output, right ? (intersect ? ln && rn : ln || rn) : ln, facts);
}
duckdb::LogicalType map_part_type(const Expression::Ptr &child, bool keys) {
    const auto type = child->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP) throw std::invalid_argument("MapKeys/MapValues requires MAP input");
    return duckdb::LogicalType::LIST(keys ? duckdb::MapType::KeyType(type) : duckdb::MapType::ValueType(type));
}
TypeAnnotationsPtr map_part_annotations(const Expression::Ptr &child, const duckdb::LogicalType &result, size_t ordinal) {
    const auto annotations = child->type_annotations();
    // Source ArrayType(keyType/valueType) uses its default containsNull=true,
    // independently of MAP key validity or valueContainsNull proofs.
    return TypeAnnotations::collection(result, true, annotations ? annotations->children().at(ordinal) : TypeAnnotationsPtr{});
}
}
MapFromEntries::GCArgs MapFromEntries::prepare(PlanningOwnerAccess &access, Ptr child,
        std::optional<bool> last_win, std::optional<bool> normalize_keys) {
    const auto conf = sql::internal::SQLConf::get();
    return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child}),
        Fields(std::make_tuple(last_win.value_or(conf->map_key_dedup_policy() == "LAST_WIN"),
            normalize_keys.value_or(!conf->legacy_disable_map_key_normalization())))};
}
TypeCheckResult MapFromEntries::check_input_data_types() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "MapFromEntries requires a prepared array of entry pairs", {}};
    const auto entry = duckdb::ListType::GetChildType(set_array_type(type));
    if (!duckdb::StructType::IsStruct(entry) || duckdb::StructType::GetChildCount(entry) != 2)
        return {TypeCheckResult::Kind::Failure, "MapFromEntries requires exactly two entry fields", {}};
    if (duckdb::TypeVisitor::Contains(duckdb::StructType::GetChildType(entry, 0), [](const duckdb::LogicalType &part) {
        return part.id() == duckdb::LogicalTypeId::MAP || part.id() == duckdb::LogicalTypeId::UNION ||
            part.id() == duckdb::LogicalTypeId::VARIANT;
    })) return {TypeCheckResult::Kind::Failure, "MapFromEntries requires source-compatible map keys", {}};
    return {};
}
duckdb::LogicalType MapFromEntries::data_type() const {
    const auto check = check_input_data_types();
    if (!check.is_success()) throw std::invalid_argument(check.message);
    const auto entry = duckdb::ListType::GetChildType(set_array_type(child()->data_type()));
    const auto key = duckdb::StructType::GetChildType(entry, 0);
    const auto policy = !normalize_keys() && (key.id() == duckdb::LogicalTypeId::FLOAT || key.id() == duckdb::LogicalTypeId::DOUBLE)
        ? duckdb::MapKeyPolicy::SparkLegacyFloat : duckdb::MapKeyPolicy::Native;
    return duckdb::LogicalType::MAP(key, duckdb::StructType::GetChildType(entry, 1), policy);
}
TypeAnnotationsPtr MapFromEntries::type_annotations() const {
    const auto facts = child()->type_annotations();
    const auto entry = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    return TypeAnnotations::map(data_type(), !entry || entry->fields().at(1).nullable,
        entry ? entry->fields().at(0).type_annotations : TypeAnnotationsPtr{},
        entry ? entry->fields().at(1).type_annotations : TypeAnnotationsPtr{});
}
bool MapFromEntries::nullable() const {
    const auto facts = child()->type_annotations();
    return child()->nullable() || !facts || facts->contains_null().value_or(true);
}
TypeCheckResult MapEntries::check_input_data_types() const {
    if (child()->data_type().id() != duckdb::LogicalTypeId::MAP)
        return {TypeCheckResult::Kind::Failure, "MapEntries requires a prepared MAP", {}};
    return {};
}
duckdb::LogicalType MapEntries::data_type() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP) throw std::invalid_argument("MapEntries requires a prepared MAP");
    return duckdb::LogicalType::LIST(duckdb::LogicalType::STRUCT({
        {"key", duckdb::MapType::KeyType(type)}, {"value", duckdb::MapType::ValueType(type)}}));
}
TypeAnnotationsPtr MapEntries::type_annotations() const {
    const auto input = child()->data_type(), output = data_type();
    const auto facts = child()->type_annotations();
    const bool value_nullable = !facts || facts->contains_null().value_or(true);
    const auto key_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    const auto value_facts = facts ? facts->children().at(1) : TypeAnnotationsPtr{};
    auto entry = TypeAnnotations::struct_type(duckdb::ListType::GetChildType(output), {
        {"key", duckdb::MapType::KeyType(input), false, {}, key_facts},
        {"value", duckdb::MapType::ValueType(input), value_nullable, {}, value_facts}});
    return TypeAnnotations::collection(output, false, std::move(entry));
}
MapContainsKey::InputTypes MapContainsKey::input_types() const {
    const auto type = left()->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP) return {};
    return {NativeInputType::map(), NativeInputType::exact(duckdb::MapType::KeyType(type))};
}
TypeCheckResult MapContainsKey::check_input_data_types() const {
    const auto map = left()->data_type(), key = right()->data_type();
    if (key.id() == duckdb::LogicalTypeId::SQLNULL)
        return {TypeCheckResult::Kind::DataTypeMismatch, "NULL_TYPE", {{"functionName", "`map_contains_key`"}}};
    if (map.id() != duckdb::LogicalTypeId::MAP || !duckdb::MapType::KeyType(map).EqualsIncludingCollation(key))
        return {TypeCheckResult::Kind::DataTypeMismatch, "MAP_FUNCTION_DIFF_TYPES",
            {{"functionName", "`map_contains_key`"}, {"dataType", "MAP"},
             {"leftType", map.ToString()}, {"rightType", key.ToString()}}};
    return check_array_set(duckdb::LogicalType::LIST(key));
}
SortArray::GCArgs SortArray::prepare(PlanningOwnerAccess &access, Ptr array, Ptr ascending) {
    if (!ascending) ascending = NodeFactory<Literal>::make(access, duckdb::Value::BOOLEAN(true));
    return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, ascending})};
}
TypeCheckResult SortArray::check_input_data_types() const {
    auto check = check_array_set(left()->data_type());
    if (!check.is_success()) return check;
    if (!right()->foldable()) return {TypeCheckResult::Kind::DataTypeMismatch, "NON_FOLDABLE_INPUT",
        {{"inputName", "`ascendingOrder`"}, {"inputType", right()->data_type().ToString()}, {"inputExpr", right()->sql()}}};
    if (!right()->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN))
        return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE",
            {{"paramIndex", "second"}, {"requiredType", "BOOLEAN"}, {"inputSql", right()->sql()},
             {"inputType", right()->data_type().ToString()}}};
    return {};
}
ArrayCompact::GCArgs ArrayCompact::prepare(PlanningOwnerAccess &access, Ptr child) {
    return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
}
TypeCheckResult ArrayCompact::check_input_data_types() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "ArrayCompact requires a prepared array", {}};
    return {};
}
duckdb::LogicalType ArrayCompact::data_type() const { return set_array_type(child()->data_type()); }
TypeAnnotationsPtr ArrayCompact::type_annotations() const {
    const auto facts = child()->type_annotations();
    return TypeAnnotations::collection(data_type(), false, facts ? facts->children().at(0) : TypeAnnotationsPtr{});
}
ArrayInsert::GCArgs ArrayInsert::prepare(PlanningOwnerAccess &access, Ptr array, Ptr position, Ptr item, std::optional<bool> legacy) {
    return {capture_origin(), prepare_query_context(true), TernaryLike<Expression>::prepare_children(access, {array, position, item}), Fields(std::make_tuple(legacy ? *legacy : sql::internal::SQLConf::get()->legacy_negative_index_in_array_insert()))};
}
ArrayInsert::InputTypes ArrayInsert::input_types() const {
    const auto type = first()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY) return {};
    return {NativeInputType::array(), NativeInputType::exact(duckdb::LogicalType::INTEGER), NativeInputType::exact(duckdb::ListType::GetChildType(set_array_type(type)))};
}
TypeCheckResult ArrayInsert::check_input_data_types() const {
    const auto position = second()->data_type();
    return check_array_insert(first()->data_type(), third()->data_type(), &position);
}
duckdb::LogicalType ArrayInsert::data_type() const { return set_array_type(first()->data_type()); }
TypeAnnotationsPtr ArrayInsert::type_annotations() const { return array_insert_annotations(first()); }
bool ArrayInsert::same_parameters(const Expression &other) const {
    return legacy_negative_index() == static_cast<const ArrayInsert &>(other).legacy_negative_index();
}
size_t ArrayInsert::parameter_hash() const { return size_t(legacy_negative_index()); }
std::shared_ptr<const QueryContext> ArrayInsert::init_query_context() const { return origin().context(); }
ArrayAppend::GCArgs ArrayAppend::prepare(PlanningOwnerAccess &access, Ptr array, Ptr item, std::optional<bool> legacy) {
    return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, item}), Fields(std::make_tuple(legacy ? *legacy : sql::internal::SQLConf::get()->legacy_negative_index_in_array_insert()))};
}
ArrayAppend::InputTypes ArrayAppend::input_types() const {
    const auto type = left()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY) return {};
    return {NativeInputType::array(), NativeInputType::exact(duckdb::ListType::GetChildType(set_array_type(type)))};
}
TypeCheckResult ArrayAppend::check_input_data_types() const {
    return check_array_insert(left()->data_type(), right()->data_type());
}
duckdb::LogicalType ArrayAppend::data_type() const { return set_array_type(left()->data_type()); }
TypeAnnotationsPtr ArrayAppend::type_annotations() const { return array_insert_annotations(left()); }
bool ArrayAppend::same_parameters(const Expression &other) const {
    return legacy_negative_index() == static_cast<const ArrayAppend &>(other).legacy_negative_index();
}
size_t ArrayAppend::parameter_hash() const { return size_t(legacy_negative_index()); }
ArrayPrepend::GCArgs ArrayPrepend::prepare(PlanningOwnerAccess &access, Ptr array, Ptr item) {
    return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, item})};
}
ArrayPrepend::InputTypes ArrayPrepend::input_types() const {
    const auto type = left()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY) return {};
    return {NativeInputType::array(), NativeInputType::exact(duckdb::ListType::GetChildType(set_array_type(type)))};
}
TypeCheckResult ArrayPrepend::check_input_data_types() const {
    return check_array_insert(left()->data_type(), right()->data_type());
}
duckdb::LogicalType ArrayPrepend::data_type() const { return set_array_type(left()->data_type()); }
TypeAnnotationsPtr ArrayPrepend::type_annotations() const { return array_insert_annotations(left()); }
TypeCheckResult ArrayDistinct::check_input_data_types() const {
    return check_array_set(child()->data_type());
}
duckdb::LogicalType ArrayDistinct::data_type() const { return set_array_type(child()->data_type()); }
TypeAnnotationsPtr ArrayDistinct::type_annotations() const {
    return set_array_annotations(child(), Ptr{}, data_type(), false);
}
TypeCheckResult ArrayUnion::check_input_data_types() const {
    const auto right_type = right()->data_type();
    return check_array_set(left()->data_type(), &right_type);
}
duckdb::LogicalType ArrayUnion::data_type() const { return set_array_type(left()->data_type()); }
TypeAnnotationsPtr ArrayUnion::type_annotations() const {
    return set_array_annotations(left(), right(), data_type(), false);
}
TypeCheckResult ArrayIntersect::check_input_data_types() const {
    const auto right_type = right()->data_type();
    return check_array_set(left()->data_type(), &right_type);
}
duckdb::LogicalType ArrayIntersect::data_type() const { return set_array_type(left()->data_type()); }
TypeAnnotationsPtr ArrayIntersect::type_annotations() const {
    return set_array_annotations(left(), right(), data_type(), true);
}
TypeCheckResult ArrayExcept::check_input_data_types() const {
    const auto right_type = right()->data_type();
    return check_array_set(left()->data_type(), &right_type);
}
duckdb::LogicalType ArrayExcept::data_type() const { return set_array_type(left()->data_type()); }
TypeAnnotationsPtr ArrayExcept::type_annotations() const {
    return set_array_annotations(left(), Ptr{}, data_type(), false);
}
ArrayJoin::Prepared ArrayJoin::prepare(PlanningOwnerAccess &access, Ptr array, Ptr delimiter, Ptr replacement) {
    if (!array || !delimiter) throw std::invalid_argument("ArrayJoin requires array and delimiter expressions");
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> stored{access.member(array), access.member(delimiter)};
    if (replacement) stored.push_back(access.member(replacement));
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored)))}};
}
ArrayJoin::InputTypes ArrayJoin::input_types() const {
    InputTypes result{NativeInputType::array(), NativeInputType::string()};
    if (null_replacement()) result.push_back(NativeInputType::string());
    return result;
}
TypeCheckResult ArrayJoin::check_input_data_types() const {
    const auto type = array()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "ArrayJoin requires a prepared string array", {}};
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
    if (element.id() != duckdb::LogicalTypeId::VARCHAR || delimiter()->data_type().id() != duckdb::LogicalTypeId::VARCHAR ||
        (null_replacement() && null_replacement()->data_type().id() != duckdb::LogicalTypeId::VARCHAR))
        return {TypeCheckResult::Kind::Failure, "ArrayJoin requires prepared string elements and controls", {}};
    return {};
}
duckdb::LogicalType ArrayJoin::data_type() const {
    const auto type = array()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("ArrayJoin requires a prepared string array");
}
TypeAnnotationsPtr ArrayJoin::type_annotations() const {
    const auto facts = array()->type_annotations();
    return facts ? facts->children().at(0) : TypeAnnotationsPtr{};
}
bool ArrayJoin::nullable() const { const auto values = children(); return std::any_of(values.begin(), values.end(), [](const auto &value) { return value->nullable(); }); }
bool ArrayJoin::foldable() const { const auto values = children(); return std::all_of(values.begin(), values.end(), [](const auto &value) { return value->foldable(); }); }
std::string ArrayJoin::arg_string(int32_t fields) const {
    auto result = array()->simple_string(fields) + ", " + delimiter()->simple_string(fields);
    if (null_replacement()) result += ", " + null_replacement()->simple_string(fields);
    return result;
}
std::string ArrayJoin::code_arguments() const {
    auto result = array()->as_code() + "," + delimiter()->as_code();
    if (null_replacement()) result += "," + null_replacement()->as_code();
    return result;
}
AnyTreeNode::JsonFields ArrayJoin::json_fields() const {
    JsonFields result{{"array", array()->to_json()}, {"delimiter", delimiter()->to_json()}};
    if (null_replacement()) result.emplace_back("nullReplacement", null_replacement()->to_json());
    return result;
}
Expression::Ptr ArrayJoin::copy_with_children(Children values) const {
    if (values.size() != children().size()) throw std::invalid_argument("ArrayJoin child arity changed");
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ArrayJoin>::make(access, values[0], values[1], values.size() == 3 ? values[2] : Ptr{});
}
TypeCheckResult ArrayRemove::check_input_data_types() const {
    return check_array_search(left()->data_type(), right()->data_type(), true);
}
duckdb::LogicalType ArrayRemove::data_type() const {
    const auto type = left()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return type;
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::LogicalType::LIST(duckdb::ArrayType::GetChildType(type));
    throw std::invalid_argument("ArrayRemove requires a prepared array");
}
TypeAnnotationsPtr ArrayRemove::type_annotations() const {
    const auto facts = left()->type_annotations();
    return TypeAnnotations::collection(data_type(), !facts || facts->contains_null().value_or(true),
        facts ? facts->children().at(0) : TypeAnnotationsPtr{});
}
duckdb::LogicalType Slice::data_type() const {
    const auto type = x()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return type;
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::LogicalType::LIST(duckdb::ArrayType::GetChildType(type));
    throw std::invalid_argument("Slice requires a prepared array");
}
TypeAnnotationsPtr Slice::type_annotations() const {
    const auto facts = x()->type_annotations();
    return TypeAnnotations::collection(data_type(), !facts || facts->contains_null().value_or(true),
        facts ? facts->children().at(0) : TypeAnnotationsPtr{});
}
duckdb::LogicalType ArrayMin::data_type() const {
    const auto type = child()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("ArrayMin requires a prepared array");
}
TypeCheckResult ArrayMin::check_input_data_types() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "ArrayMin requires a prepared array", {}};
    return check_array_search(type, data_type(), true);
}
duckdb::LogicalType ArrayMax::data_type() const {
    const auto type = child()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("ArrayMax requires a prepared array");
}
TypeCheckResult ArrayMax::check_input_data_types() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "ArrayMax requires a prepared array", {}};
    return check_array_search(type, data_type(), true);
}
bool Reverse::binding_matches_input() const {
    return function() && child()->resolved() &&
        function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}} &&
        function()->result_type()==AnnotatedType{child()->data_type(),child()->type_annotations()};
}
TypeCheckResult Reverse::check_input_data_types() const {
    if(function() && !binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_REVERSE_BINDING_CHANGED",{}};
    const auto id = child()->data_type().id();
    if (id != duckdb::LogicalTypeId::VARCHAR && id != duckdb::LogicalTypeId::LIST && id != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "Reverse requires a prepared string or array", {}};
    return {};
}
TypeCheckResult Flatten::check_input_data_types() const {
    const auto type = child()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY) {
        const auto inner = type.id() == duckdb::LogicalTypeId::LIST ?
            duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        if (inner.id() == duckdb::LogicalTypeId::LIST || inner.id() == duckdb::LogicalTypeId::ARRAY) return {};
    }
    return {TypeCheckResult::Kind::Failure, "Flatten requires a prepared array of arrays", {}};
}
duckdb::LogicalType Flatten::data_type() const {
    const auto type = child()->data_type();
    if (!check_input_data_types().is_success()) throw std::invalid_argument("Flatten requires an array of arrays");
    const auto inner = type.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
    // Concatenating fixed-width inner arrays has variable total cardinality.
    return duckdb::LogicalType::LIST(inner.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(inner) : duckdb::ArrayType::GetChildType(inner));
}
TypeAnnotationsPtr Flatten::type_annotations() const {
    const auto facts = child()->type_annotations();
    const auto inner = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    return TypeAnnotations::collection(data_type(), !inner || inner->contains_null().value_or(true),
        inner ? inner->children().at(0) : TypeAnnotationsPtr{});
}
bool Flatten::nullable() const {
    const auto facts = child()->type_annotations();
    return child()->nullable() || !facts || facts->contains_null().value_or(true);
}
TypeCheckResult ArraysOverlap::check_input_data_types() const {
    const auto right_type = right()->data_type();
    if (right_type.id() != duckdb::LogicalTypeId::LIST && right_type.id() != duckdb::LogicalTypeId::ARRAY)
        return {TypeCheckResult::Kind::Failure, "arrays_overlap requires two prepared arrays", {}};
    const auto element = right_type.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(right_type) : duckdb::ArrayType::GetChildType(right_type);
    return check_array_search(left()->data_type(), element, true);
}
bool ArraysOverlap::nullable() const {
    const auto left_facts = left()->type_annotations(), right_facts = right()->type_annotations();
    return left()->nullable() || right()->nullable() ||
        !left_facts || left_facts->contains_null().value_or(true) ||
        !right_facts || right_facts->contains_null().value_or(true);
}
TypeCheckResult ArrayContains::check_input_data_types() const { return check_array_search(left()->data_type(), right()->data_type()); }
TypeCheckResult ArrayPosition::check_input_data_types() const { return check_array_search(left()->data_type(), right()->data_type()); }
bool ArrayContains::nullable() const {
    const auto facts = left()->type_annotations();
    return left()->nullable() || right()->nullable() || !facts || facts->contains_null().value_or(true);
}
bool ArrayPosition::nullable() const { return left()->nullable() || right()->nullable(); }
duckdb::LogicalType MapKeys::data_type() const { return map_part_type(child(), true); }
duckdb::LogicalType MapValues::data_type() const { return map_part_type(child(), false); }
TypeAnnotationsPtr MapKeys::type_annotations() const { return map_part_annotations(child(), data_type(), 0); }
TypeAnnotationsPtr MapValues::type_annotations() const { return map_part_annotations(child(), data_type(), 1); }
Concat::Prepared Concat::prepare(PlanningOwnerAccess &access, Children children, Definition function) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null Concat child");
        stored.push_back(access.member(child));
    }
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored), access.member(function)))}};
}
bool Concat::binding_matches_input() const {
    if(!this->function() || !children_resolved())return false;
    const auto arguments=this->function()->input_types();
    if(arguments.size()!=children().size())return false;
    for(size_t i=0;i<children().size();++i)if(!(arguments[i]==AnnotatedType{children()[i]->data_type(),children()[i]->type_annotations()}))return false;
    return true;
}
duckdb::LogicalType Concat::data_type() const {
    if(this->function())return this->function()->result_type().native_type;
    return children().empty()?duckdb::LogicalType::VARCHAR:ComplexTypeMergingExpression<>::data_type();
}
TypeAnnotationsPtr Concat::type_annotations() const {
    if(this->function())return this->function()->result_type().annotations;
    return children().empty()?TypeAnnotationsPtr{}:ComplexTypeMergingExpression<>::type_annotations();
}
TypeCheckResult Concat::check_input_data_types() const {
    for(size_t i=0;i<children().size();++i){
        const auto type=children()[i]->data_type();const auto id=type.id();
        if(id!=duckdb::LogicalTypeId::VARCHAR&&id!=duckdb::LogicalTypeId::BLOB&&id!=duckdb::LogicalTypeId::LIST&&id!=duckdb::LogicalTypeId::ARRAY)
            return {TypeCheckResult::Kind::Failure,"Concat requires string, binary or array input at position "+std::to_string(i+1),{}};
        if(i&&!type.EqualsIncludingCollation(children()[0]->data_type()))return {TypeCheckResult::Kind::Failure,"Concat requires identically typed prepared inputs",{}};
    }
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"Concat requires native binding for current inputs",{}};
    return {};
}
bool Concat::nullable() const {
    if(!binding_matches_input())return true;
    if(this->function()->propagates_any_null())return std::any_of(children().begin(),children().end(),[](const auto &child){return child->nullable();});
    return this->function()->result_nullable();
}
bool Concat::deterministic() const { return binding_matches_input()&&this->function()->deterministic()&&Expression::deterministic(); }
bool Concat::foldable() const { return deterministic()&&std::all_of(children().begin(),children().end(),[](const auto &child){return child->foldable();}); }
bool Concat::throwable() const { return !binding_matches_input()||this->function()->throwable()||Expression::throwable(); }
bool Concat::same_parameters(const Expression &other) const {
    const auto &concat=static_cast<const Concat &>(other);
    return bool(this->function())==bool(concat.function())&&(!this->function()||this->function()->equals(*concat.function()));
}
std::string Concat::arg_string(int32_t fields) const {std::string text;for(const auto &child:children()){if(!text.empty())text+=", ";text+=child->simple_string(fields);}return text;}
std::string Concat::code_arguments() const {std::string text="Seq(";for(size_t i=0;i<children().size();++i){if(i)text+=',';text+=children()[i]->as_code();}return text+')';}
AnyTreeNode::JsonFields Concat::json_fields() const {std::string json="[";for(size_t i=0;i<children().size();++i){if(i)json+=',';json+=children()[i]->to_json();}return {{"children",json+']'},{"nativeBound",binding_matches_input()?"true":"false"}};}
} // namespace lemo::catalyst
