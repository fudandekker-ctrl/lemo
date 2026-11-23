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
#include "cspark/catalyst/util/attribute_name_parser.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"

namespace cspark::catalyst {
std::vector<std::string> AttributeNameParser::parse_attribute_name(const std::string &name) {
    const auto fail = [&] { throw NameResolutionError("INVALID_ATTRIBUTE_NAME_SYNTAX", "42601", {{"name", name}}); };
    std::vector<std::string> parts;
    std::string current;
    bool in_backtick = false;
    for (size_t i = 0; i < name.size(); ++i) {
        const auto c = name[i];
        if (in_backtick) {
            if (c == '`') {
                if (i + 1 < name.size() && name[i + 1] == '`') { current += '`'; ++i; }
                else {
                    in_backtick = false;
                    if (i + 1 < name.size() && name[i + 1] != '.') fail();
                }
            } else current += c;
        } else if (c == '`') {
            if (!current.empty()) fail();
            in_backtick = true;
        } else if (c == '.') {
            if (i == 0 || name[i - 1] == '.' || i == name.size() - 1) fail();
            parts.push_back(std::move(current)); current.clear();
        } else current += c;
    }
    if (in_backtick) fail();
    parts.push_back(std::move(current));
    return parts;
}
} // namespace cspark::catalyst
