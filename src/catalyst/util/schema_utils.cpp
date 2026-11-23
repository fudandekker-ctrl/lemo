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
#include "cspark/catalyst/util/schema_utils.hpp"
namespace cspark::catalyst::schema_utils {
std::vector<std::shared_ptr<const NamedExpression>> restore_original_output_names(
    const std::vector<std::shared_ptr<const NamedExpression>> &list, const std::vector<std::string> &names) {
    std::vector<std::shared_ptr<const NamedExpression>> result;
    for (size_t i = 0; i < std::min(list.size(), names.size()); ++i) {
        if (const auto attribute = std::dynamic_pointer_cast<const Attribute>(list[i])) result.push_back(attribute->with_name(names[i]));
        else if (const auto alias = std::dynamic_pointer_cast<const Alias>(list[i])) result.push_back(alias->with_name(names[i]));
        else result.push_back(list[i]);
    }
    return result;
}
} // namespace cspark::catalyst::schema_utils
