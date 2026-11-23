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
#include "cspark/catalyst/analysis/function_registry.hpp"
namespace cspark::catalyst {
const std::map<std::string, FunctionRegistry::Info> &FunctionRegistry::builtin_operators() {
    const auto make_info = [](const std::string &name, const std::string &usage) -> Info {
        return std::make_shared<ExpressionInfo>(std::nullopt, std::nullopt, name, usage, "", "", "", "", "", "", "built-in");
    };
    // Virtual metadata only. These entries have no builder or native binding.
    static const std::map<std::string, Info> operators{
        {"<>", make_info("<>", "expr1 <> expr2 - Returns true if `expr1` is not equal to `expr2`.")},
        {"!=", make_info("!=", "expr1 != expr2 - Returns true if `expr1` is not equal to `expr2`.")},
        {"case", make_info("case", "CASE expr1 WHEN expr2 THEN expr3 [WHEN expr4 THEN expr5]* [ELSE expr6] END "
            "- When `expr1` = `expr2`, returns `expr3`; when `expr1` = `expr4`, return `expr5`; else return `expr6`.")},
        {"||", make_info("||", "expr1 || expr2 - Returns the concatenation of `expr1` and `expr2`.")}};
    return operators;
}
} // namespace cspark::catalyst
