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
PrettyAttribute::PrettyAttribute(const Attribute &attribute) : name_(attribute.name()),
    type_(dynamic_cast<const AttributeReference *>(&attribute) || dynamic_cast<const PrettyAttribute *>(&attribute)
        ? attribute.data_type() : duckdb::LogicalType::SQLNULL) {}
ExprId PrettyAttribute::expr_id() const { unsupported_pretty_attribute(); }
const std::vector<std::string> &PrettyAttribute::qualifier() const { unsupported_pretty_attribute(); }
std::shared_ptr<const NamedExpression> PrettyAttribute::new_instance() const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_nullability(bool) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_name(std::string) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_qualifier(std::vector<std::string>) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_metadata(Metadata) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_expr_id(ExprId) const { unsupported_pretty_attribute(); }
AttributePtr PrettyAttribute::with_data_type(duckdb::LogicalType) const { unsupported_pretty_attribute(); }
bool PrettyAttribute::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PrettyAttribute &>(expression);
    return name_ == other.name_ && type_.EqualsIncludingCollation(other.type_);
}
size_t PrettyAttribute::parameter_hash() const { return std::hash<std::string>{}(name_) ^ type_.Hash(); }
Expression::Ptr PrettyAttribute::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("PrettyAttribute child arity");
    return std::make_shared<PrettyAttribute>(name_, type_);
}
std::string PrettyAttribute::code_arguments() const { return quote_json(name_) + ", " + type_.ToString(); }
PrettyAttribute::JsonFields PrettyAttribute::json_fields() const {
    return {{"name", quote_json(name_)}, {"dataType", quote_json(type_.ToString())}};
}
} // namespace cspark::catalyst
