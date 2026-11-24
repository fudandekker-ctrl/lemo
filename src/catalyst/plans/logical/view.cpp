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
#include "cspark/catalyst/plans/logical/view.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark::catalyst {
View::GCArgs View::prepare(PlanningOwnerAccess &access, CatalogTable desc, bool temporary, Ptr body) {
    Children raw_children{body};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (temporary && desc.properties.count(CatalogTable::view_storing_analyzed_plan) && !body->resolved())
        throw std::invalid_argument("temporary view storing analyzed plan requires resolved child");
    return {std::move(origin), std::move(children), {qualify_native(std::move(desc)), temporary}};
}
View::View(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr View::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<View>::make(access, desc(), is_temp_view(), children.at(0));
}
LogicalPlan::Ptr View::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("View has no expression fields");
    auto access = CurrentAccess::get();
    return NodeFactory<View>::make(access, desc(), is_temp_view(), child());
}
LogicalPlan::Ptr View::do_canonicalize() const {
    auto access = CurrentAccess::get();
    if (const auto p = access.cast<const Project>(child()); p && p->resolved()) {
        const auto output = p->child()->output();
        bool removable = p->output().size() == output.size();
        for (size_t i = 0; removable && i < p->project_list().size(); ++i) {
            const auto alias = access.cast<const Alias>(p->project_list()[i]);
            const auto cast = alias ? access.cast<const Cast>(alias->child()) : PlanningBorrow<const Cast>{};
            const auto attr = cast ? access.cast<const AttributeReference>(cast->child()) : PlanningBorrow<const AttributeReference>{};
            removable = attr && AnnotatedType(attr->data_type(),attr->type_annotations()) == AnnotatedType(cast->data_type(),cast->type_annotations()) &&
                attr->name() == alias->name() && output[i]->semantic_equals(*attr);
        }
        if (removable) return p->child()->canonicalized();
    }
    return child()->canonicalized();
}
} // namespace cspark::catalyst
