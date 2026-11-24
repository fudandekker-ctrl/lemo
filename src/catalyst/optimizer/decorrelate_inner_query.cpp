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
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
namespace cspark::catalyst {
bool DecorrelateInnerQuery::can_pull_up_over_agg(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("null correlation predicate");
    const auto has_attribute = [](const Expression::Ptr &e) {
        return e->exists([](const Expression::Ptr &node) { return bool(CurrentAccess::get().cast<const Attribute>(node)); });
    };
    const auto supported = [](const Expression::Ptr &e) {
        if (CurrentAccess::get().cast<const Attribute>(e)) return true;
        if (const auto cast = CurrentAccess::get().cast<const Cast>(e); cast && CurrentAccess::get().cast<const Attribute>(cast->child())) {
            if (!cast->binding_matches_input()) throw UnsupportedAnalysisPath("DecorrelateInnerQuery Cast requires current native invertibility binding");
            const auto facts = cast->native_binding();
            return facts->consistent && !facts->volatile_expression && (facts->identity || facts->safe_numeric_widening);
        }
        return false;
    };
    if (const auto equality = Equality::unapply(*expression)) {
        if (supported(equality->first)) return !has_attribute(equality->second);
        if (supported(equality->second)) return !has_attribute(equality->first);
    }
    return !has_attribute(expression);
}
} // namespace cspark::catalyst
