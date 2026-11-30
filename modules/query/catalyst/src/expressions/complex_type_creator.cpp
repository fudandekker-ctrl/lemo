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
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
execution::PlanningBorrow<const NamePlaceholder> NamePlaceholder::instance() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<NamePlaceholder>("cspark.catalyst.NamePlaceholder", [](PlanningOwnerAccess &owner) {
        return NodeFactory<NamePlaceholder>::make(owner);
    });
}
Expression::Ptr NamePlaceholder::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("NamePlaceholder has no children");
    return instance();
}
execution::PlanningBorrow<const CreateNamedStruct> CreateStruct::apply(Expression::Children children) {
    auto access = execution::CurrentAccess::get();
    Expression::Children pairs;
    for (size_t i = 0; i < children.size(); ++i) {
        const auto &child = children[i];
        if (!child) throw std::invalid_argument("null CreateStruct child");
        Expression::Ptr name;
        if (const auto *attribute = dynamic_cast<const UnresolvedAttribute *>(child.operator->())) {
            name = NodeFactory<Literal>::make(access, duckdb::Value(attribute->name_parts().at(attribute->name_parts().size() - 1)));
        } else if (const auto *extract = dynamic_cast<const UnresolvedExtractValue *>(child.operator->()); extract &&
                   dynamic_cast<const Literal *>(extract->extraction().operator->()) &&
                   extract->extraction()->data_type().id() == duckdb::LogicalTypeId::VARCHAR) {
            name = extract->extraction();
        } else if (const auto *alias = dynamic_cast<const Alias *>(child.operator->())) {
            name = NodeFactory<Literal>::make(access, duckdb::Value(alias->name()));
        } else if (const auto *named = dynamic_cast<const NamedExpression *>(child.operator->())) {
            name = named->resolved() ? Expression::Ptr(NodeFactory<Literal>::make(access, duckdb::Value(named->name()))) : NamePlaceholder::instance();
        } else if (const auto *field = dynamic_cast<const GetStructField *>(child.operator->()); field && field->name()) {
            name = NodeFactory<Literal>::make(access, duckdb::Value(*field->name()));
        } else {
            name = NodeFactory<Literal>::make(access, duckdb::Value("col" + std::to_string(i + 1)));
        }
        pairs.push_back(std::move(name));
        pairs.push_back(child);
    }
    return NodeFactory<CreateNamedStruct>::make(access, std::move(pairs));
}
execution::PlanningBorrow<const CreateNamedStruct> CreateStruct::create(Expression::Children children) {
    auto result = apply(std::move(children));
    result->set_tag_value(CreateNamedStruct::FUNC_ALIAS, std::string("struct"));
    return result;
}
CreateNamedStruct::Prepared CreateNamedStruct::prepare(PlanningOwnerAccess &access, Children children,
        std::optional<NativeNamedStructBinding> binding) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null named struct child");
        stored.push_back(access.member(child));
    }
    std::optional<StoredBinding> prepared;
    if (binding) {
        std::vector<cppgc::Member<const Expression>> names;
        names.reserve(binding->name_expressions.size());
        for (const auto &name : binding->name_expressions) names.push_back(access.member(name));
        std::vector<QualifiedNative<duckdb::LogicalType>> types;
        types.reserve(binding->value_types.size());
        for (auto &type : binding->value_types) types.push_back(qualify_native(std::move(type)));
        std::optional<QualifiedNative<duckdb::LogicalType>> result;
        if (binding->result_type) result.emplace(qualify_native(std::move(*binding->result_type)));
        std::optional<QualifiedNative<TypeAnnotationsPtr>> annotations;
        if (binding->result_annotations) annotations.emplace(qualify_native(*binding->result_annotations));
        prepared.emplace(std::move(names), std::move(binding->names), std::move(types), std::move(result), std::move(annotations));
    }
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored), std::move(prepared)))}};
}
std::optional<NativeNamedStructBinding> CreateNamedStruct::native_binding() const {
    auto access = execution::CurrentAccess::get();
    const auto &binding = fields_.get<1>();
    if (!binding) return {};
    NativeNamedStructBinding result;
    result.name_expressions = FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, std::get<0>(*binding));
    result.names = std::get<1>(*binding);
    for (const auto &type : std::get<2>(*binding)) result.value_types.push_back(type.get());
    if (std::get<3>(*binding)) result.result_type = std::get<3>(*binding)->get();
    if (std::get<4>(*binding)) result.result_annotations.emplace(std::get<4>(*binding)->get());
    return result;
}
Expression::Children CreateNamedStruct::name_exprs() const {
    if (this->children().size() % 2) throw std::logic_error("named struct requires name/value pairs");
    Children result; for (size_t i = 0; i < this->children().size(); i += 2) result.push_back(this->children()[i]); return result;
}
Expression::Children CreateNamedStruct::val_exprs() const {
    if (this->children().size() % 2) throw std::logic_error("named struct requires name/value pairs");
    Children result; for (size_t i = 1; i < this->children().size(); i += 2) result.push_back(this->children()[i]); return result;
}
bool CreateNamedStruct::foldable() const {
    const auto values = val_exprs(); return std::all_of(values.begin(), values.end(), [](const Ptr &e) { return e->foldable(); });
}
bool CreateNamedStruct::binding_matches_input() const {
    const auto binding_ = native_binding();
    if (!binding_ || this->children().size() % 2 || binding_->names.size() * 2 != this->children().size() ||
        binding_->name_expressions.size() != binding_->names.size() || binding_->value_types.size() != binding_->names.size()) return false;
    for (size_t i = 0; i < binding_->names.size(); ++i) {
        if (!binding_->name_expressions[i] || !this->children()[2*i]->fast_equals(*binding_->name_expressions[i]) ||
            !this->children()[2*i+1]->data_type().EqualsIncludingCollation(binding_->value_types[i])) return false;
    }
    return true;
}
const std::vector<std::optional<std::string>> &CreateNamedStruct::names() const {
    if (!binding_matches_input()) throw std::logic_error("native named struct names are not bound");
    return std::get<1>(*fields_.get<1>());
}
TypeCheckResult CreateNamedStruct::check_input_data_types() const {
    const auto binding_ = native_binding();
    if (this->children().size() % 2) throw AnalysisException("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "42605",
        {{"functionName", "`" + pretty_name() + "`"}, {"expectedNum", "2n (n > 0)"}, {"actualNum", std::to_string(this->children().size())}, {"docroot", "https://spark.apache.org/docs/4.0.1"}}, origin(), "named_struct requires name/value pairs");
    std::string invalid, all;
    for (const auto &name : name_exprs()) {
        if (!all.empty()) all += ", "; all += name->sql();
        if (!name->foldable() || name->data_type().id() != duckdb::LogicalTypeId::VARCHAR) {
            if (!invalid.empty()) invalid += ", "; invalid += name->sql();
        }
    }
    if (!invalid.empty()) return {TypeCheckResult::Kind::DataTypeMismatch, "CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING", {{"inputExprs", "["+invalid+"]"}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_NAMED_STRUCT_NOT_BOUND", {}};
    for (const auto &name : names()) if (!name) return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_NULL", {{"exprName", "["+all+"]"}}};
    if (!binding_->result_type) return {TypeCheckResult::Kind::Failure, "NATIVE_NAMED_STRUCT_TYPE_NOT_BOUND", {}};
    const auto &type = *binding_->result_type;
    if (!duckdb::StructType::IsStruct(type) || duckdb::StructType::GetChildCount(type) != names().size()) throw std::logic_error("native named struct binding shape differs");
    for (size_t i = 0; i < names().size(); ++i) {
        const bool valid_name = duckdb::StructType::IsUnnamed(type) ? true :
            duckdb::StructType::GetChildName(type, i).GetIdentifierName() == *names()[i];
        if (!valid_name || !duckdb::StructType::GetChildType(type, i).EqualsIncludingCollation(binding_->value_types[i])) throw std::logic_error("native named struct binding field differs");
    }
    if (binding_->result_annotations) {
        const auto &annotations = *binding_->result_annotations;
        validate_type_annotations(type, annotations);
        if (annotations) {
            const auto values = val_exprs();
            for (size_t i = 0; i < values.size(); ++i) {
                const auto &field = annotations->fields().at(i);
                if (field.name != *names()[i] || (!field.nullable && values[i]->nullable()) ||
                        !same_type_annotations(field.type_annotations, values[i]->type_annotations()))
                    return {TypeCheckResult::Kind::Failure, "NATIVE_NAMED_STRUCT_OUTPUT_ANNOTATIONS_MISMATCH", {}};
            }
        }
    }
    return {};
}
duckdb::LogicalType CreateNamedStruct::data_type() const {
    const auto binding_ = native_binding();
    const auto result = check_input_data_types(); if (result.is_failure()) throw std::logic_error(result.message); return *binding_->result_type;
}
TypeAnnotationsPtr CreateNamedStruct::type_annotations() const {
    const auto type = data_type();
    const auto binding = native_binding();
    if (binding->result_annotations) return *binding->result_annotations;
    std::vector<StructField> fields; const auto values = val_exprs();
    for (size_t i = 0; i < values.size(); ++i) {
        Metadata metadata;
        if (const auto *named = dynamic_cast<const NamedExpression *>(values[i].operator->())) metadata = named->metadata();
        else if (const auto *field = dynamic_cast<const GetStructField *>(values[i].operator->())) {
            // UpdateFields lowers retained fields into positional extracts.
            // An unknown input attachment does not establish known-empty
            // metadata for those fields or for the reconstructed container.
            if (!field->child()->type_annotations()) return {};
            metadata = field->metadata();
        }
        fields.push_back({*names()[i], values[i]->data_type(), values[i]->nullable(), metadata, values[i]->type_annotations()});
    }
    return TypeAnnotations::struct_type(type, std::move(fields));
}
std::vector<NamedExpressionPtr> CreateNamedStruct::flatten() const {
    auto access = execution::CurrentAccess::get();
    data_type(); std::vector<NamedExpressionPtr> result; const auto values = val_exprs();
    for (size_t i = 0; i < values.size(); ++i) result.push_back(NodeFactory<Alias>::make(access, values[i], *names()[i])); return result;
}
execution::PlanningBorrow<const CreateNamedStruct> CreateNamedStruct::with_native_binding(NativeNamedStructBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = NodeFactory<CreateNamedStruct>::make(access, Children(this->children().begin(), this->children().end()), std::move(binding)); result->copy_tags_from(*this); return result;
}
Expression::Ptr CreateNamedStruct::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    const auto binding_ = native_binding(); return NodeFactory<CreateNamedStruct>::make(access, std::move(children), binding_); }
bool CreateNamedStruct::same_parameters(const Expression &other_expression) const {
    const auto binding_ = native_binding();
    const auto &other = static_cast<const CreateNamedStruct &>(other_expression);
    const auto other_binding = other.native_binding();
    if (binding_.has_value() != other_binding.has_value()) return false;
    if (!binding_) return true;
    const auto &a = *binding_, &b = *other_binding;
    if (a.names != b.names || a.value_types.size() != b.value_types.size() || a.name_expressions.size() != b.name_expressions.size() || a.result_type.has_value() != b.result_type.has_value()) return false;
    if (a.result_type && !a.result_type->EqualsIncludingCollation(*b.result_type)) return false;
    if (a.result_annotations.has_value() != b.result_annotations.has_value() ||
            (a.result_annotations && !same_type_annotations(*a.result_annotations, *b.result_annotations))) return false;
    for (size_t i = 0; i < a.value_types.size(); ++i) if (!a.value_types[i].EqualsIncludingCollation(b.value_types[i])) return false;
    for (size_t i = 0; i < a.name_expressions.size(); ++i) {
        if (bool(a.name_expressions[i]) != bool(b.name_expressions[i])) return false;
        if (a.name_expressions[i] && !a.name_expressions[i]->fast_equals(*b.name_expressions[i])) return false;
    }
    return true;
}
size_t CreateNamedStruct::parameter_hash() const {
    const auto binding_ = native_binding();
    if (!binding_) return 0;
    size_t hash = 1;
    const auto combine = [&](size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); };
    for (const auto &name : binding_->names) combine(name ? std::hash<std::string>{}(*name) : 0);
    for (const auto &name : binding_->name_expressions) combine(name ? name->hash_code() : 0);
    for (const auto &type : binding_->value_types) combine(type.Hash());
    if (binding_->result_type) combine(binding_->result_type->Hash());
    if (binding_->result_annotations) combine(1 + type_annotations_hash(*binding_->result_annotations));
    return hash;
}
std::string CreateNamedStruct::arg_string(int32_t max_fields) const {
    std::string text;
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(max_fields), this->children().size()); ++i) { if (i) text += ", "; text += this->children()[i]->simple_string(max_fields); }
    return text;
}
std::string CreateNamedStruct::pretty_name() const { return get_tag_value(FUNC_ALIAS).value_or("named_struct"); }
std::string CreateNamedStruct::sql() const {
    if (!get_tag_value(FUNC_ALIAS)) return Expression::sql();
    std::string text = pretty_name() + "("; bool first = true;
    for (size_t i = 1; i < this->children().size(); i += 2) { if (!first) text += ", "; first = false; text += this->children()[i]->sql(); } return text + ")";
}
} // namespace lemo::catalyst
