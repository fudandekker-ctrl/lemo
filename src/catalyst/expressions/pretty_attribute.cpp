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
#include "cspark/catalyst/expressions/named_expression.hpp"

namespace cspark::catalyst {
namespace {
[[noreturn]] void unsupported_pretty_attribute() {
    throw std::logic_error("PrettyAttribute is a printing placeholder");
}
}
PrettyAttribute::Prepared PrettyAttribute::prepare(PlanningOwnerAccess &, std::string name, duckdb::LogicalType type) {
    auto origin = capture_origin();
    return {{std::move(origin), Fields(std::make_tuple(std::move(name), qualify_native(std::move(type))))}};
}
PrettyAttribute::Prepared PrettyAttribute::prepare(PlanningOwnerAccess &access, const Attribute &attribute) {
    return prepare(access, attribute.name(),
        dynamic_cast<const AttributeReference *>(&attribute) || dynamic_cast<const PrettyAttribute *>(&attribute)
            ? attribute.data_type() : duckdb::LogicalType::SQLNULL);
}
PrettyAttribute::PrettyAttribute(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : Attribute(access, std::move(prepared.origin)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
ExprId PrettyAttribute::expr_id() const { unsupported_pretty_attribute(); }
const std::vector<std::string> &PrettyAttribute::qualifier() const { unsupported_pretty_attribute(); }
NamedExpressionPtr PrettyAttribute::new_instance() const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_nullability(bool) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_name(std::string) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_qualifier(std::vector<std::string>) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_metadata(Metadata) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_expr_id(ExprId) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_data_type(duckdb::LogicalType) const { unsupported_pretty_attribute(); }
bool PrettyAttribute::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PrettyAttribute &>(expression);
    return stored_name() == other.stored_name() && stored_type().EqualsIncludingCollation(other.stored_type());
}
size_t PrettyAttribute::parameter_hash() const { return std::hash<std::string>{}(stored_name()) ^ stored_type().Hash(); }
Expression::Ptr PrettyAttribute::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("PrettyAttribute child arity");
    auto access = execution::CurrentAccess::get();
    return access.cast<const Expression>(NodeFactory<PrettyAttribute>::make(access, stored_name(), stored_type()));
}
std::string PrettyAttribute::code_arguments() const { return quote_json(stored_name()) + ", " + stored_type().ToString(); }
PrettyAttribute::JsonFields PrettyAttribute::json_fields() const {
    return {{"name", quote_json(stored_name())}, {"dataType", quote_json(stored_type().ToString())}};
}
} // namespace cspark::catalyst
