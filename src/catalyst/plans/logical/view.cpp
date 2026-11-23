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
View::View(CatalogTable desc, bool is_temp_view, Ptr body)
    : UnaryNode(std::move(body)), desc_(std::move(desc)), is_temp_view_(is_temp_view) {
    if (is_temp_view_storing_analyzed_plan() && !child()->resolved())
        throw std::invalid_argument("temporary view storing analyzed plan requires resolved child");
}
LogicalPlan::Ptr View::copy_with_children(Children children) const {
    return std::make_shared<View>(desc_,is_temp_view_,children.at(0));
}
LogicalPlan::Ptr View::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("View has no expression fields");
    return std::make_shared<View>(desc_,is_temp_view_,child());
}
LogicalPlan::Ptr View::do_canonicalize() const {
    if (const auto p = std::dynamic_pointer_cast<const Project>(child()); p && p->resolved()) {
        const auto output = p->child()->output();
        bool removable = p->output().size() == output.size();
        for (size_t i = 0; removable && i < p->project_list().size(); ++i) {
            const auto alias = std::dynamic_pointer_cast<const Alias>(p->project_list()[i]);
            const auto cast = alias ? std::dynamic_pointer_cast<const Cast>(alias->child()) : nullptr;
            const auto attr = cast ? std::dynamic_pointer_cast<const AttributeReference>(cast->child()) : nullptr;
            removable = attr && AnnotatedType(attr->data_type(),attr->type_annotations()) == AnnotatedType(cast->data_type(),cast->type_annotations()) &&
                attr->name() == alias->name() && output[i]->semantic_equals(*attr);
        }
        if (removable) return p->child()->canonicalized();
    }
    return child()->canonicalized();
}
} // namespace cspark::catalyst
