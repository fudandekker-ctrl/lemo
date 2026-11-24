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
#include "cspark/catalyst/analysis/binary_arithmetic_with_datetime_resolver.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
namespace cspark::catalyst {
Expression::Ptr BinaryArithmeticWithDatetimeResolver::resolve(const Expression::Ptr &expression) {
    const auto arithmetic = CurrentAccess::get().cast<const BinaryArithmetic>(expression);
    if (!arithmetic || !arithmetic->children_resolved())
        throw std::invalid_argument("datetime arithmetic resolver requires ready binary arithmetic children");
    auto access = CurrentAccess::get();
    const auto &left = arithmetic->left(), &right = arithmetic->right();
    const auto l = left->data_type(), r = right->data_type();
    using Id = duckdb::LogicalTypeId;
    // DuckDB has one INTERVAL domain. ANSI DAY/YM/DT and Calendar branches
    // require their permanent nodes and an explicit native qualification.
    if (l.id() == Id::INTERVAL || r.id() == Id::INTERVAL)
        throw UnsupportedAnalysisPath("BinaryArithmeticWithDatetimeResolver interval branches unavailable");
    if (CurrentAccess::get().cast<const Add>(arithmetic)) {
        if (l.id() == Id::DATE && r.id() != Id::VARCHAR) return NodeFactory<DateAdd>::make(access, left, right);
        if (r.id() == Id::DATE && l.id() != Id::VARCHAR) return NodeFactory<DateAdd>::make(access, right, left);
    } else if (CurrentAccess::get().cast<const Subtract>(arithmetic)) {
        if (l.id() == Id::TIMESTAMP || l.id() == Id::TIMESTAMP_TZ || l.id() == Id::TIMESTAMP_SEC ||
            l.id() == Id::TIMESTAMP_MS || l.id() == Id::TIMESTAMP_NS || r.id() == Id::TIMESTAMP ||
            r.id() == Id::TIMESTAMP_TZ || r.id() == Id::TIMESTAMP_SEC || r.id() == Id::TIMESTAMP_MS || r.id() == Id::TIMESTAMP_NS)
            throw UnsupportedAnalysisPath("BinaryArithmeticWithDatetimeResolver SubtractTimestamps unavailable");
        if (r.id() == Id::DATE)
            throw UnsupportedAnalysisPath("BinaryArithmeticWithDatetimeResolver SubtractDates unavailable");
        if (l.id() == Id::DATE && r.id() != Id::VARCHAR) return NodeFactory<DateSub>::make(access, left, right);
    }
    return expression;
}
} // namespace cspark::catalyst
