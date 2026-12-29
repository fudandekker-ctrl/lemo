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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
#include "lemo/catalyst/plans/logical/set_operation_type_comparison.hpp"
#include "lemo/sql/internal/sql_conf.hpp"

namespace lemo::catalyst {
namespace {
// Spark StructType.unionLikeMerge: positional schema merge using native types.
// Primitive coercion remains native-owned. Only source equal-scale DECIMAL
// precision and structural field names/NULL facts are merged here.
AnnotatedType merge_types(const AnnotatedType &left, const AnnotatedType &right) {
    using I = duckdb::LogicalTypeId;
    const auto &l = left.native_type, &r = right.native_type;
    if (l.HasAlias() != r.HasAlias() || (l.HasAlias() && l.GetAlias() != r.GetAlias())) throw std::invalid_argument("Union native aliases require matching qualified identities");
    const auto retain_alias = [&](duckdb::LogicalType type) { return l.HasAlias() ? type.WithAlias(l.GetAlias()) : type; };
    const auto child_annotations = [](const auto &facts, size_t i) { return facts ? facts->children().at(i) : TypeAnnotationsPtr{}; };
    if (duckdb::StructType::IsStruct(l) && duckdb::StructType::IsStruct(r)) {
        const auto width = duckdb::StructType::GetChildCount(l);
        if (width != duckdb::StructType::GetChildCount(r)) throw std::invalid_argument("Union structs must have the same number of fields");
        auto fields = (left.annotations ? left.annotations : TypeAnnotations::native_empty(l))->fields();
        const auto right_fields = (right.annotations ? right.annotations : TypeAnnotations::native_empty(r))->fields();
        duckdb::child_list_t<duckdb::LogicalType> native_fields;
        for (size_t i = 0; i < width; ++i) {
            const auto merged = merge_types(AnnotatedType(duckdb::StructType::GetChildType(l, i), fields[i].type_annotations), AnnotatedType(duckdb::StructType::GetChildType(r, i), right_fields[i].type_annotations));
            fields[i].data_type = merged.native_type; fields[i].type_annotations = merged.annotations; fields[i].nullable = fields[i].nullable || right_fields[i].nullable;
            const auto native_name = duckdb::StructType::IsUnnamed(l) ? duckdb::TupleType::GetChildName(i) : duckdb::StructType::GetChildName(l, i).GetIdentifierName();
            native_fields.emplace_back(native_name, merged.native_type);
        }
        const auto type = retain_alias(duckdb::StructType::IsUnnamed(l) ? duckdb::LogicalType::TUPLE(std::move(native_fields)) : duckdb::LogicalType::STRUCT(std::move(native_fields)));
        return AnnotatedType(type, left.annotations ? TypeAnnotations::struct_type(type, std::move(fields)) : TypeAnnotationsPtr{});
    }
    if (l.id() == r.id() && (l.id() == I::LIST || l.id() == I::ARRAY)) {
        if (l.id() == I::ARRAY && duckdb::ArrayType::GetSize(l) != duckdb::ArrayType::GetSize(r)) throw std::invalid_argument("Union native fixed array sizes differ");
        const auto child = [](const auto &type) { return type.id() == I::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type); };
        const auto merged = merge_types(AnnotatedType(child(l), child_annotations(left.annotations, 0)), AnnotatedType(child(r), child_annotations(right.annotations, 0)));
        const auto type = retain_alias(l.id() == I::LIST ? duckdb::LogicalType::LIST(merged.native_type) : duckdb::LogicalType::ARRAY(merged.native_type, duckdb::ArrayType::GetSize(l)));
        const bool nullable = !left.annotations || !right.annotations || *left.annotations->contains_null() || *right.annotations->contains_null();
        return AnnotatedType(type, left.annotations ? TypeAnnotations::collection(type, nullable, merged.annotations) : TypeAnnotationsPtr{});
    }
    if (l.id() == I::MAP && r.id() == I::MAP) {
        const auto key = merge_types(AnnotatedType(duckdb::MapType::KeyType(l), child_annotations(left.annotations, 0)), AnnotatedType(duckdb::MapType::KeyType(r), child_annotations(right.annotations, 0)));
        const auto value = merge_types(AnnotatedType(duckdb::MapType::ValueType(l), child_annotations(left.annotations, 1)), AnnotatedType(duckdb::MapType::ValueType(r), child_annotations(right.annotations, 1)));
        const auto type = retain_alias(duckdb::LogicalType::MAP(key.native_type, value.native_type));
        const bool nullable = !left.annotations || !right.annotations || *left.annotations->contains_null() || *right.annotations->contains_null();
        return AnnotatedType(type, left.annotations ? TypeAnnotations::map(type, nullable, key.annotations, value.annotations) : TypeAnnotationsPtr{});
    }
    if (l.id() == I::DECIMAL && r.id() == I::DECIMAL) {
        if (duckdb::DecimalType::GetScale(l) != duckdb::DecimalType::GetScale(r)) throw std::invalid_argument("Union cannot merge DECIMAL types with incompatible scales");
        return AnnotatedType(retain_alias(duckdb::LogicalType::DECIMAL(std::max(duckdb::DecimalType::GetWidth(l), duckdb::DecimalType::GetWidth(r)), duckdb::DecimalType::GetScale(l))), left.annotations);
    }
    if (!l.EqualsIncludingCollation(r)) throw std::invalid_argument("Union cannot merge incompatible native types");
    return left;
}
ExpressionSet rewrite_constraints(const LogicalPlan::Attributes &reference,const LogicalPlan::Attributes &original,
    const ExpressionSet &constraints) {
    if (reference.size()!=original.size()) throw std::invalid_argument("Union constraint output arity");
    AttributeMap<AttributePtr>::Entries entries;
    for (size_t i=0;i<original.size();++i) entries.emplace_back(original[i],reference[i]);
    const AttributeMap<AttributePtr> mapping(std::move(entries));
    return constraints.map([&](const Expression::Ptr &expression) {
        return expression->transform([&](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            if (const auto *attribute=dynamic_cast<const Attribute *>(&*node)) {
                auto replacement=mapping.get(*attribute);
                if (!replacement) throw std::out_of_range("Union constraint attribute missing from child output");
                return *replacement;
            }
            return {};
        });
    });
}
AttributeMap<Expression::Children> group_single_reference(const ExpressionSet &constraints) {
    AttributeMap<Expression::Children> result;
    for (const auto &expression:constraints.iterator()) {
        const auto references=expression->references();
        if (references.size()!=1) continue;
        const auto attribute=references.iterator().front();
        auto group=result.get(*attribute).value_or(Expression::Children{});
        group.push_back(expression);
        result=result.added(attribute,std::move(group));
    }
    return result;
}
Expression::Ptr conjunction(const Expression::Children &expressions) {
    auto access = CurrentAccess::get();
    auto result=expressions.at(0);
    for (size_t i=1;i<expressions.size();++i) result=NodeFactory<And>::make(access, result,expressions[i]);
    return result;
}
ExpressionSet merge_constraints(const ExpressionSet &a,const ExpressionSet &b) {
    auto access = CurrentAccess::get();
    auto common=a.filter([&](const Expression::Ptr &expression){return b.contains(expression);});
    const auto other_a=group_single_reference(a.difference(common.iterator()));
    const auto other_b=group_single_reference(b.difference(common.iterator()));
    for (const auto &entry:other_a.iterator()) {
        if (const auto right=other_b.get(*entry.first))
            common=common.added(NodeFactory<Or>::make(access, conjunction(entry.second),conjunction(*right)));
    }
    return common;
}
template<class Nodes, class Bound> std::optional<int64_t> sum_bounds(const Nodes &children,Bound bound) {
    BigInt sum=0;
    for (const auto &child:children) {
        const auto value=bound(*child);
        if (!value) return {};
        sum+=*value;
        if (sum<std::numeric_limits<int64_t>::min() || sum>std::numeric_limits<int64_t>::max()) return {};
    }
    return sum.convert_to<int64_t>();
}
}
bool SetOperationOptions::use_lazy_output() const { return use_current_conf ? sql::internal::SQLConf::get()->lazy_set_operator_output() : lazy_output; }
UnionBase::PreparedChildren UnionBase::prepare_children(PlanningOwnerAccess &access, Children children) {
    PreparedChildren stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("Union child is missing");
        stored.push_back(access.member(child));
    }
    return stored;
}
UnionBase::UnionBase(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children, SetOperationOptions options) noexcept
    : LogicalPlan(access, std::move(origin)), fields_(std::tuple<PreparedChildren, std::optional<bool>,
        std::optional<std::vector<cppgc::Member<const Attribute>>>>{std::move(children), options.override_value(), std::nullopt}) {}
LogicalPlan::Attributes Union::merge_child_outputs(const std::vector<Attributes> &outputs) {
    auto access = CurrentAccess::get();
    if (outputs.empty()) return {};
    const auto &first=outputs.front();
    for (const auto &output:outputs) if (output.size()!=first.size()) throw std::invalid_argument("Union output arity mismatch");
    Attributes result;result.reserve(first.size());
    for (size_t i=0;i<first.size();++i) {
        bool nullable = false;
        std::optional<AnnotatedType> merged;
        merged.emplace(first[i]->data_type(), first[i]->type_annotations());
        for (const auto &output : outputs) {
            nullable = nullable || output[i]->nullable();
            const auto next = merge_types(*merged, AnnotatedType(output[i]->data_type(), output[i]->type_annotations()));
            merged.emplace(next);
        }
        if (first[i]->data_type().EqualsIncludingCollation(merged->native_type) && same_type_annotations(merged->annotations, first[i]->type_annotations())) result.push_back(first[i]->with_nullability(nullable));
        else result.push_back(NodeFactory<AttributeReference>::make(access, first[i]->name(), merged->native_type, nullable,
            first[i]->metadata(), first[i]->expr_id(), first[i]->qualifier(), merged->annotations));
    }
    return result;
}
LogicalPlan::Attributes UnionBase::output() const {
    auto compute=[&] {
        std::vector<Attributes> outputs;
        for (const auto &child:children()) outputs.push_back(child->output());
        return Union::merge_child_outputs(outputs);
    };
    if (!options().use_lazy_output()) return compute();
    auto access = CurrentAccess::get();
    auto &slot = fields_.get<2>();
    if (!slot) {
        auto next = compute();
        std::vector<cppgc::Member<const Attribute>> stored;
        stored.reserve(next.size());
        for (const auto &attribute : next) stored.push_back(access.member(attribute));
        if (!slot) slot.emplace(std::move(stored));
    }
    return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, *slot);
}
ExpressionSet UnionBase::compute_valid_constraints(const ConstraintOptions &options) const {
    if (children().empty()) throw std::logic_error("Union constraints require a nonempty child sequence");
    const auto reference=children().front()->output();
    auto result=rewrite_constraints(reference,reference,children().front()->constraints(options));
    for (size_t i=1;i<children().size();++i)
        result=merge_constraints(result,rewrite_constraints(reference,children()[i]->output(),children()[i]->constraints(options)));
    return result;
}
Union::GCArgs Union::prepare(PlanningOwnerAccess &access, Children children, bool by_name, bool allow_missing_col, SetOperationOptions options) {
    auto origin = capture_origin();
    auto stored = UnionBase::prepare_children(access, std::move(children));
    if (allow_missing_col && !by_name) throw std::invalid_argument("allowMissingCol can be true only if byName is true");
    return {std::move(origin), std::move(stored), options, {by_name, allow_missing_col, std::nullopt}};
}
Union::Union(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnionBase(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
bool Union::resolved() const {
    auto &slot = fields_.get<2>();
    if (!slot) {
        auto compute = [&] {
            if (children().size() <= 1 || by_name() || allow_missing_col() || !children_resolved()) return false;
            const auto first = children().front()->output();
            for (size_t i = 1; i < children().size(); ++i) {
                const auto output = children()[i]->output();
                if (output.size() != first.size()) return false;
                for (size_t j = 0; j < first.size(); ++j)
                    if (!set_operation_description::same_type(first[j]->data_type(), first[j]->type_annotations(), output[j]->data_type(), output[j]->type_annotations(), [](const std::string &, const std::string &) { return true; })) return false;
            }
            return true;
        };
        auto next = compute(); if (!slot) slot = next;
    }
    return *slot;
}
AttributeSet Union::incompatible_pushdown_attributes() const {
    if (children().size() < 2) return {};
    // Union can widen a column as it merges branch outputs. Replacing a
    // bound reference by ordinal cannot insert the corresponding cast.
    // Top-level nullability is the OR of the inputs and may safely narrow.
    const auto first = children().front()->output();
    Expression::Children incompatible;
    std::vector<bool> blocked(first.size(), false);
    for (size_t i = 1; i < children().size(); ++i) {
        const auto branch = children()[i]->output();
        if (branch.size() != first.size()) throw std::invalid_argument("Union pushdown output arity mismatch");
        for (size_t j = 0; j < first.size(); ++j) {
            if (blocked[j] || first[j]->same_annotated_type(*branch[j])) continue;
            blocked[j] = true;
            incompatible.push_back(first[j]);
        }
    }
    return AttributeSet::from_expressions(incompatible);
}
bool Union::duplicate_resolved() const {
    size_t total=0;std::vector<AttributeSet> sets;
    for (const auto &child:children()) {auto set=child->output_set();total+=set.size();sets.push_back(std::move(set));}
    return total==AttributeSet::from_attribute_sets(sets).size();
}
std::optional<int64_t> Union::max_rows() const {return sum_bounds(children(),[](const LogicalPlan &child){return child.max_rows();});}
std::optional<int64_t> Union::max_rows_per_partition() const {return sum_bounds(children(),[](const LogicalPlan &child){return child.max_rows_per_partition();});}
LogicalPlan::Ptr Union::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Union has no expression arguments");
    auto values = children();
    return copy_with_children(Children(values.begin(), values.end()));
}
bool Union::same_parameters(const LogicalPlan &other) const {
    const auto &u=static_cast<const Union &>(other);
    return by_name()==u.by_name() && allow_missing_col()==u.allow_missing_col();
}
std::string Union::arg_string(int32_t) const {return std::string(by_name()?"true":"false")+", "+(allow_missing_col()?"true":"false");}
std::string Union::code_arguments() const {
    std::string result="{";
    for (const auto &child:children()) {if (result.size()>1) result+=',';result+=child->as_code();}
    return result+"},"+(by_name()?"true":"false")+','+(allow_missing_col()?"true":"false");
}
AnyTreeNode::JsonFields Union::json_fields() const {
    std::string indices = "[";
    const auto nodes = children();
    for (size_t i = 0; i < nodes.size(); ++i) {
        size_t first = 0; while (first < i && !nodes[first]->fast_equals(*nodes[i])) ++first;
        if (i) indices += ','; indices += std::to_string(first);
    }
    return {{"children", indices + ']'}, {"byName", by_name() ? "true" : "false"}, {"allowMissingCol", allow_missing_col() ? "true" : "false"}};
}
} // namespace lemo::catalyst
