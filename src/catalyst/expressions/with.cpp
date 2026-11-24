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
#include "cspark/catalyst/expressions/with.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include <atomic>
#include <unordered_set>
namespace cspark::catalyst {
namespace {
std::atomic<int64_t> current_common_expression_id{0};
Expression::Children with_children(const Expression::Ptr &child, const With::Definitions &defs) {
    if (!child) throw std::invalid_argument("With requires a child expression");
    Expression::Children children{child};
    for (const auto &definition : defs) {
        if (!definition) throw std::invalid_argument("With contains a null common expression definition");
        children.push_back(definition);
    }
    return children;
}
std::string id_string(const CommonExpressionId &id) {
    return std::to_string(id.id) + (id.canonicalized ? ":canonicalized" : "");
}
}
int64_t CommonExpressionId::new_id() { return current_common_expression_id.fetch_add(1, std::memory_order_relaxed); }
CommonExpressionId CommonExpressionId::canonicalize(const CanonicalizationMap &ids) const {
    const auto found = ids.find(id);
    return found == ids.end() ? *this : CommonExpressionId(found->second, true);
}
std::string CommonExpressionDef::arg_string(size_t fields) const { return child()->simple_string(fields) + ", " + id_string(id()); }
std::string CommonExpressionDef::code_arguments() const {
    return child()->as_code() + ", CommonExpressionId(" + std::to_string(id().id) + "," + (id().canonicalized ? "true" : "false") + ")";
}
AnyTreeNode::JsonFields CommonExpressionDef::json_fields() const {
    return {{"id", std::to_string(id().id)}, {"canonicalized", id().canonicalized ? "true" : "false"}};
}
CommonExpressionRef::Prepared CommonExpressionRef::prepare(PlanningOwnerAccess &access, CommonExpressionId id,
    duckdb::LogicalType type, bool nullable, TypeAnnotationsPtr annotations) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(access, Children{});
    validate_type_annotations(type, annotations);
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(id.id, id.canonicalized,
        qualify_native(std::move(type)), nullable, qualify_native(std::move(annotations))))}};
}
CommonExpressionRef::Prepared CommonExpressionRef::prepare(PlanningOwnerAccess &access, const CommonExpressionDef &definition) {
    auto prepared = prepare(access, definition.id(), definition.data_type(), definition.nullable(), definition.type_annotations());
    if (!definition.resolved()) throw std::invalid_argument("CommonExpressionRef requires a resolved definition");
    return prepared;
}
bool CommonExpressionRef::same_parameters(const Expression &other) const {
    const auto &right = static_cast<const CommonExpressionRef &>(other);
    return id() == right.id() && data_type().EqualsIncludingCollation(right.data_type()) && nullable() == right.nullable() &&
        same_type_annotations(type_annotations(), right.type_annotations());
}
size_t CommonExpressionRef::parameter_hash() const {
    return id().hash_code() ^ static_cast<size_t>(data_type().Hash()) ^ (static_cast<size_t>(nullable()) << 2) ^ type_annotations_hash(type_annotations());
}
Expression::Ptr CommonExpressionRef::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("CommonExpressionRef leaf arity");
    return NodeFactory<CommonExpressionRef>::make(access, id(), data_type(), nullable(), type_annotations());
}
std::string CommonExpressionRef::arg_string(size_t) const {
    return id_string(id()) + ", " + data_type().ToString() + ", " + (nullable() ? "true" : "false");
}
std::string CommonExpressionRef::code_arguments() const {
    return "CommonExpressionId(" + std::to_string(id().id) + "," + (id().canonicalized ? "true" : "false") + "), " +
        quote_json(data_type().ToString()) + ", " + (nullable() ? "true" : "false");
}
AnyTreeNode::JsonFields CommonExpressionRef::json_fields() const {
    return {{"id", std::to_string(id().id)}, {"canonicalized", id().canonicalized ? "true" : "false"},
        {"dataType", quote_json(data_type().ToString())}, {"nullable", nullable() ? "true" : "false"}};
}
With::Prepared With::prepare(PlanningOwnerAccess &access, Ptr child, Definitions defs) {
    auto origin = capture_origin();
    auto children = with_children(child, defs);
    std::unordered_set<CommonExpressionId, CommonExpressionIdHash> ids;
    for (const auto &definition : defs) ids.insert(definition->id());
    const bool invalid = child->exists([&](const Ptr &node) {
        if (!dynamic_cast<const AggregateExpression *>(node.operator->())) return false;
        return node->exists([&](const Ptr &part) {
            const auto *reference = dynamic_cast<const CommonExpressionRef *>(part.operator->());
            return reference && ids.count(reference->id()) != 0;
        });
    });
    if (invalid) throw std::invalid_argument("With aggregate child references a common expression defined in the same scope");
    std::vector<cppgc::Member<const CommonExpressionDef>> definitions;
    std::vector<cppgc::Member<const Expression>> stored_children;
    definitions.reserve(defs.size()); stored_children.reserve(children.size());
    for (const auto &definition : defs) definitions.push_back(access.member(definition));
    for (const auto &entry : children) stored_children.push_back(access.member(entry));
    return {{std::move(origin), Fields(std::make_tuple(access.member(child), std::move(definitions),
        std::move(stored_children), CommonExpressionId::CanonicalizationMap{}))}};
}
PlanningBorrow<const With> With::make(Children common_expressions, const Replaced &replaced) {
    auto access = execution::CurrentAccess::get();
    if (!replaced) throw std::invalid_argument("With requires a replacement constructor");
    Definitions definitions;
    Children references;
    for (auto &expression : common_expressions) {
        if (!expression) throw std::invalid_argument("With contains a null common expression");
        auto definition = NodeFactory<CommonExpressionDef>::make(access, std::move(expression));
        definitions.push_back(definition);
        references.push_back(NodeFactory<CommonExpressionRef>::make(access, *definition));
    }
    return NodeFactory<With>::make(access, replaced(references), std::move(definitions));
}
bool With::child_contains_unsupported_agg_expr(const With &expression) {
    std::unordered_set<CommonExpressionId, CommonExpressionIdHash> ids;
    for (const auto &definition : expression.defs()) ids.insert(definition->id());
    return expression.child()->exists([&](const Ptr &node) {
        if (!dynamic_cast<const AggregateExpression *>(node.operator->())) return false;
        return node->exists([&](const Ptr &part) {
            const auto *reference = dynamic_cast<const CommonExpressionRef *>(part.operator->());
            return reference && ids.count(reference->id()) != 0;
        });
    });
}
Expression::Ptr With::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != defs().size() + 1) throw std::invalid_argument("With child/definition arity changed");
    Definitions definitions;
    for (size_t i = 1; i < children.size(); ++i) {
        auto definition = access.cast<const CommonExpressionDef>(children[i]);
        if (!definition) throw std::invalid_argument("With definition child must remain CommonExpressionDef");
        definitions.push_back(std::move(definition));
    }
    auto body = children.front();
    for (const auto &definition : definitions) {
        if (!definition->resolved()) continue;
        const auto old = std::find_if(defs().begin(), defs().end(), [&](const auto &previous) { return previous->id() == definition->id(); });
        if (old == defs().end()) continue;
        const AnnotatedType old_type((*old)->data_type(), (*old)->type_annotations());
        const AnnotatedType new_type(definition->data_type(), definition->type_annotations());
        if (!(old_type == new_type) || (*old)->nullable() != definition->nullable()) {
            auto replacement = NodeFactory<CommonExpressionRef>::make(access, *definition);
            body = body->transform([&](const Ptr &node) -> std::optional<Ptr> {
                const auto *reference = dynamic_cast<const CommonExpressionRef *>(node.operator->());
                if (reference && reference->id() == replacement->id()) return replacement;
                return {};
            });
        }
    }
    return NodeFactory<With>::make(access, std::move(body), std::move(definitions));
}
const CommonExpressionId::CanonicalizationMap &With::canonicalization_id_map() const {
    std::call_once(canonical_ids_once_, [&] {
        // TreeNode.map in the fixed source visits the complete child tree,
        // including nested With nodes, in pre-order.
        int64_t current_id = 0;
        child()->foreach([&](const Ptr &node) {
            if (const auto *nested = dynamic_cast<const With *>(node.operator->()))
                current_id += static_cast<int64_t>(nested->canonicalization_id_map().size());
        });
        for (const auto &definition : defs()) fields_.get<3>()[definition->id().id] = ++current_id;
    });
    return fields_.get<3>();
}
Expression::Ptr With::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    const auto &ids = canonicalization_id_map();
    auto body = child()->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMON_EXPR_REF);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *reference = dynamic_cast<const CommonExpressionRef *>(node.operator->());
        if (reference && !reference->id().canonicalized)
            return NodeFactory<CommonExpressionRef>::make(access, reference->id().canonicalize(ids), reference->data_type(),
                reference->nullable(), reference->type_annotations());
        return {};
    })->canonicalized();
    Definitions definitions;
    for (const auto &definition : defs()) {
        auto current = definition;
        if (!current->id().canonicalized)
            current = NodeFactory<CommonExpressionDef>::make(access, current->child(), current->id().canonicalize(ids));
        auto canonical = access.cast<const CommonExpressionDef>(current->canonicalized());
        if (!canonical) throw std::logic_error("common expression canonicalization lost definition shape");
        definitions.push_back(std::move(canonical));
    }
    return NodeFactory<With>::make(access, std::move(body), std::move(definitions));
}
std::string With::arg_string(size_t fields) const {
    std::string result = child()->simple_string(fields);
    for (const auto &definition : defs()) result += ", " + definition->simple_string(fields);
    return result;
}
std::string With::code_arguments() const {
    std::string result = child()->as_code() + ", {";
    for (size_t i = 0; i < defs().size(); ++i) { if (i) result += ", "; result += defs()[i]->as_code(); }
    return result + "}";
}
} // namespace cspark::catalyst
