#include "lemo/catalyst/expressions/constraint_expressions.hpp"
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
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/common/string_util.hpp>
#include <limits>
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"

namespace lemo::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); }
Expression::Children make_children(const Expression::Ptr &input, const UpdateFields::Operations &ops) {
    if (!input) throw std::invalid_argument("null UpdateFields struct expression");
    Expression::Children result{input};
    for (const auto &op : ops) {
        if (!op) throw std::invalid_argument("null UpdateFields operation");
        result.push_back(op);
    }
    return result;
}
}
std::string StructFieldsOperation::normalized_name(const std::string &name) const {
    return case_sensitive() ? name : duckdb::StringUtil::Lower(name);
}
bool StructFieldsOperation::name_equal(const std::string &left, const std::string &right) const {
    return normalized_name(left) == normalized_name(right);
}
StructFieldsOperation::FieldExprs WithField::apply(const FieldExprs &values) const {
    const std::pair<StructField, Ptr> replacement{{name(), child()->data_type(), child()->nullable(), {}, child()->type_annotations()}, child()};
    FieldExprs result;
    bool found = false;
    for (const auto &existing : values) {
        if (name_equal(existing.first.name, name())) { found = true; result.push_back(replacement); }
        else result.push_back(existing);
    }
    if (!found) result.push_back(replacement);
    return result;
}
bool WithField::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const WithField &>(expression);
    return name() == other.name() && case_sensitive() == other.case_sensitive();
}
size_t WithField::parameter_hash() const { size_t hash = std::hash<std::string>{}(name()); combine(hash, case_sensitive()); return hash; }
Expression::Ptr WithField::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
 return NodeFactory<WithField>::make(access, name(), children.at(0), case_sensitive()); }
StructFieldsOperation::FieldExprs DropField::apply(const FieldExprs &values) const {
    FieldExprs result;
    for (const auto &existing : values) if (!name_equal(existing.first.name, name())) result.push_back(existing);
    return result;
}
bool DropField::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const DropField &>(expression);
    return name() == other.name() && case_sensitive() == other.case_sensitive();
}
size_t DropField::parameter_hash() const { size_t hash = std::hash<std::string>{}(name()); combine(hash, case_sensitive()); return hash; }
Expression::Ptr DropField::copy_with_children(Children) const {
    auto access = execution::CurrentAccess::get();
 return NodeFactory<DropField>::make(access, name(), case_sensitive()); }
bool NativeUpdateFieldsBinding::operator==(const NativeUpdateFieldsBinding &other) const {
    if (names != other.names || types.size() != other.types.size() || !result_type.EqualsIncludingCollation(other.result_type)) return false;
    for (size_t i = 0; i < types.size(); ++i) if (!types[i].EqualsIncludingCollation(other.types[i])) return false;
    return true;
}
size_t NativeUpdateFieldsBinding::hash_code() const {
    size_t hash = result_type.Hash();
    for (const auto &name : names) combine(hash, std::hash<std::string>{}(name));
    for (const auto &type : types) combine(hash, type.Hash());
    return hash;
}
UpdateFields::Prepared UpdateFields::prepare(PlanningOwnerAccess &access, Ptr input, Operations ops,
        std::optional<NativeUpdateFieldsBinding> binding) {
    auto origin = capture_origin();
    const auto children = make_children(input, ops);
    std::vector<cppgc::Member<const StructFieldsOperation>> operations;
    operations.reserve(ops.size());
    for (const auto &op : ops) operations.push_back(access.member(op));
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) stored.push_back(access.member(child));
    std::optional<QualifiedNative<NativeUpdateFieldsBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    return {{std::move(origin), Fields(std::make_tuple(access.member(input), std::move(operations), std::move(stored),
        std::move(native), std::vector<StoredField>{}, cppgc::Member<const Expression>{}))}};
}
StructFieldsOperation::FieldExprs UpdateFields::new_field_exprs() const {
    auto access = execution::CurrentAccess::get();

    std::call_once(fields_once_, [&] {

        const auto type = struct_expr()->data_type();
        if (!duckdb::StructType::IsStruct(type)) throw std::invalid_argument("UpdateFields requires STRUCT/TUPLE input");
        const auto annotations = struct_expr()->type_annotations();
        validate_type_annotations(type, annotations);
        const auto count = duckdb::StructType::GetChildCount(type);
        if (count > static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::overflow_error("UpdateFields struct ordinal range");
        StructFieldsOperation::FieldExprs fields;
        const auto *named = dynamic_cast<const CreateNamedStruct *>(struct_expr().operator->());
        const auto named_values = named ? named->val_exprs() : Children{};
        for (size_t i = 0; i < count; ++i) {
            StructField field = annotations ? annotations->fields().at(i) : StructField{
                duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(i) : duckdb::StructType::GetChildName(type, i).GetIdentifierName(),
                duckdb::StructType::GetChildType(type, i), true, {}, {}};
            Ptr expression = named ? named_values.at(i) : NodeFactory<GetStructField>::make(access, struct_expr(), static_cast<int32_t>(i));
            fields.emplace_back(std::move(field), std::move(expression));
        }
        for (const auto &op : field_ops()) fields = op->apply(fields);
        std::vector<StoredField> prepared;
        prepared.reserve(fields.size());
        for (auto &field : fields) prepared.emplace_back(qualify_native(std::move(field.first)), access.member(field.second));
        fields_.get<4>() = std::move(prepared);
    });
    StructFieldsOperation::FieldExprs result;
    for (const auto &field : fields_.get<4>()) result.emplace_back(field.first.get(), access.local(field.second));
    return result;
}
std::vector<StructField> UpdateFields::new_fields() const {
    std::vector<StructField> result;
    for (const auto &field : new_field_exprs()) result.push_back(field.first);
    return result;
}
Expression::Children UpdateFields::new_exprs() const {
    Children result;
    for (const auto &field : new_field_exprs()) result.push_back(field.second);
    return result;
}
bool UpdateFields::binding_matches_input() const {
    const auto binding_ = native_binding();
    if (!binding_) return false;
    const auto &fields = new_field_exprs();
    if (fields.size() != binding_->names.size() || fields.size() != binding_->types.size()) return false;
    for (size_t i = 0; i < fields.size(); ++i) {
        if (fields[i].first.name != binding_->names[i] || !fields[i].first.data_type.EqualsIncludingCollation(binding_->types[i])) return false;
    }
    const auto &type = binding_->result_type;
    if (!duckdb::StructType::IsStruct(type) || duckdb::StructType::GetChildCount(type) != fields.size()) return false;
    for (size_t i = 0; i < fields.size(); ++i) {
        if (!duckdb::StructType::GetChildType(type, i).EqualsIncludingCollation(binding_->types[i])) return false;
        if (!duckdb::StructType::IsUnnamed(type) && duckdb::StructType::GetChildName(type, i).GetIdentifierName() != binding_->names[i]) return false;
    }
    return true;
}
TypeCheckResult UpdateFields::check_input_data_types() const {
    const auto binding_ = native_binding();
    const auto type = struct_expr()->data_type();
    if (!duckdb::StructType::IsStruct(type)) return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE",
        {{"paramIndex", "first"}, {"requiredType", "STRUCT"}, {"inputSql", struct_expr()->sql()}, {"inputType", type.ToString()}}};
    if (new_field_exprs().empty()) return {TypeCheckResult::Kind::DataTypeMismatch, "CANNOT_DROP_ALL_FIELDS", {}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_UPDATE_FIELDS_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType UpdateFields::data_type() const {
    const auto binding_ = native_binding();
    const auto check = check_input_data_types();
    if (check.is_failure()) throw std::logic_error(check.message);
    return binding_->result_type;
}
TypeAnnotationsPtr UpdateFields::type_annotations() const {
    const auto type = data_type();
    // A native schema supplies names/types, but does not establish that absent
    // logical metadata is known-empty. Keep missing input proof conservative.
    if (!struct_expr()->type_annotations()) return {};
    return TypeAnnotations::struct_type(type, new_fields());
}
execution::PlanningBorrow<const UpdateFields> UpdateFields::with_native_binding(NativeUpdateFieldsBinding binding) const {
    auto access = execution::CurrentAccess::get();

    auto result = NodeFactory<UpdateFields>::make(access, struct_expr(), field_ops(), std::move(binding));
    result->copy_tags_from(*this);
    return result;
}
Expression::Ptr UpdateFields::eval_expr() const {
    auto access = execution::CurrentAccess::get();

    std::call_once(eval_once_, [&] {

        const auto type = data_type();
        Children children;
        NativeNamedStructBinding binding;
        binding.result_type = type;
        binding.result_annotations.emplace(type_annotations());
        for (const auto &field : new_field_exprs()) {
            auto name = NodeFactory<Literal>::make(access, duckdb::Value(field.first.name));
            Ptr value = field.second;
            // The constructor is reached only after the base NULL guard. Keep
            // that source proof on retained NOT NULL fields, rather than
            // weakening the operation's public schema to parent-nullability.
            if (struct_expr()->nullable() && struct_expr()->deterministic() && !field.first.nullable) {
                if (const auto extracted = access.cast<const GetStructField>(value);
                        extracted && extracted->child()->fast_equals(*struct_expr())) {
                    auto nonnull = NodeFactory<KnownNotNull>::make(access, struct_expr());
                    value = NodeFactory<GetStructField>::make(access, nonnull, extracted->ordinal(), extracted->name());
                }
            }
            children.push_back(name); children.push_back(std::move(value));
            binding.name_expressions.push_back(name); binding.names.emplace_back(field.first.name);
            binding.value_types.push_back(field.first.data_type);
        }
        Ptr constructor = NodeFactory<CreateNamedStruct>::make(access, std::move(children), std::move(binding));
        fields_.get<5>() = access.member( struct_expr()->nullable() ? NodeFactory<If>::make(access, NodeFactory<IsNull>::make(access, struct_expr()),
            NodeFactory<Literal>::make(access, duckdb::Value(type), type_annotations()), constructor) : constructor);
    });
    return access.local(fields_.get<5>());
}
std::string UpdateFields::code_arguments() const {
    std::string result = struct_expr()->as_code() + ",[";
    for (size_t i = 0; i < field_ops().size(); ++i) {
        if (i) result += ',';
        result += field_ops()[i]->as_code();
    }
    return result + ']';
}
bool UpdateFields::same_parameters(const Expression &expression) const {
    const auto binding_ = native_binding();
    return binding_ == static_cast<const UpdateFields &>(expression).native_binding();
}
size_t UpdateFields::parameter_hash() const {
    const auto binding_ = native_binding(); return binding_ ? binding_->hash_code() : 0; }
Expression::Ptr UpdateFields::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();

    const auto binding_ = native_binding();
    Operations ops;
    for (size_t i = 1; i < children.size(); ++i) {
        auto op = access.cast<const StructFieldsOperation>(children[i]);
        if (!op) throw std::invalid_argument("UpdateFields child must be a StructFieldsOperation");
        ops.push_back(std::move(op));
    }
    return NodeFactory<UpdateFields>::make(access, children.at(0), std::move(ops), binding_);
}
namespace {
execution::PlanningBorrow<const UpdateFields> update_path(Expression::Ptr input, const std::vector<std::string> &path,
    size_t position, const Expression::Ptr &value, bool case_sensitive) {
    auto access = execution::CurrentAccess::get();

    if (position == path.size()) throw std::invalid_argument("UpdateFields requires a nonempty decoded field path");
    const auto &name = path[position];
    execution::PlanningBorrow<const StructFieldsOperation> operation;
    if (position + 1 == path.size()) {

        if (value) operation = NodeFactory<WithField>::make(access, name, value, case_sensitive);
        else operation = NodeFactory<DropField>::make(access, name, case_sensitive);
    } else {
        Expression::Ptr extracted;
        auto name_literal = NodeFactory<Literal>::make(access, duckdb::Value(name));
        if (input->resolved()) {
            extracted = ExtractValue::apply(input, name_literal, [case_sensitive](const auto &a, const auto &b) {
                return case_sensitive ? a == b : duckdb::StringUtil::Lower(a) == duckdb::StringUtil::Lower(b);
            });
        } else extracted = NodeFactory<UnresolvedExtractValue>::make(access, input, name_literal);
        operation = NodeFactory<WithField>::make(access, name, update_path(extracted, path, position + 1, value, case_sensitive), case_sensitive);
    }
    return NodeFactory<UpdateFields>::make(access, input, UpdateFields::Operations{operation});
}
}
execution::PlanningBorrow<const UpdateFields> UpdateFields::with_field(Ptr input, const std::vector<std::string> &path, Ptr value, bool case_sensitive) {
    if (!input || !value) throw std::invalid_argument("null UpdateFields path input/value");
    return update_path(input, path, 0, value, case_sensitive);
}
execution::PlanningBorrow<const UpdateFields> UpdateFields::drop_field(Ptr input, const std::vector<std::string> &path, bool case_sensitive) {
    if (!input) throw std::invalid_argument("null UpdateFields path input");
    return update_path(input, path, 0, {}, case_sensitive);
}
} // namespace lemo::catalyst
