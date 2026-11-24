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
#include "cspark/catalyst/expressions/coalesce.hpp"

namespace cspark::catalyst {
TypeCheckResult Coalesce::check_input_data_types() const {
    if (this->children().empty()) throw std::invalid_argument("WRONG_NUM_ARGS.WITHOUT_SUGGESTION: coalesce requires > 0 inputs");
    const auto types = input_types_for_merging();
    for (const auto &type : types) if (!type.EqualsIncludingCollation(types[0])) {
        std::string names = "(";
        for (size_t i = 0; i < types.size(); ++i) { if (i) names += " or "; names += types[i].ToString(); }
        names += ')';
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "coalesce"}, {"dataType", names}}};
    }
    return {};
}
std::string Coalesce::arg_string(size_t fields) const {
    std::string result;
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) result += ", "; result += this->children()[i]->simple_string(fields); }
    return result;
}
std::string Coalesce::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) result += ", "; result += this->children()[i]->as_code(); }
    return result + ']';
}
AnyTreeNode::JsonFields Coalesce::json_fields() const {
    std::string children = "[";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) children += ','; children += this->children()[i]->to_json(); }
    return {{"children", children + ']'}};
}
} // namespace cspark::catalyst
