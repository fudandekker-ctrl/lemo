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
#include "cspark/catalyst/expressions/objects/assert_not_null.hpp"
namespace cspark::catalyst {
std::string AssertNotNull::error_message() const {
    std::string result = "\n";
    for (size_t i = 0; i < walked_type_path().size(); ++i) { if (i) result += '\n'; result += walked_type_path()[i]; }
    return result + '\n';
}
Expression::Ptr AssertNotNull::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AssertNotNull requires one child");
    auto access = execution::CurrentAccess::get();
    return NodeFactory<AssertNotNull>::make(access, children[0], walked_type_path());
}
bool AssertNotNull::same_parameters(const Expression &other) const { return walked_type_path() == static_cast<const AssertNotNull &>(other).walked_type_path(); }
size_t AssertNotNull::parameter_hash() const {
    size_t hash = 0; for (const auto &part : walked_type_path()) hash ^= std::hash<std::string>{}(part) + (hash << 6) + (hash >> 2); return hash;
}
std::string AssertNotNull::code_arguments() const {
    std::string path = "["; for (size_t i = 0; i < walked_type_path().size(); ++i) { if (i) path += ','; path += quote_json(walked_type_path()[i]); }
    return child()->as_code() + "," + path + ']';
}
AnyTreeNode::JsonFields AssertNotNull::json_fields() const {
    std::string path = "["; for (size_t i = 0; i < walked_type_path().size(); ++i) { if (i) path += ','; path += quote_json(walked_type_path()[i]); }
    return {{"walkedTypePath", path + ']'}};
}
} // namespace cspark::catalyst
