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
#include "cspark/catalyst/analysis/up_cast_resolution.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
UpCastResolution::GCArgs UpCastResolution::prepare(PlanningOwnerAccess &access, NativeBindings bindings, bool loose) {
    if (!bindings.can_up_cast || !bindings.bind_cast)
        throw std::invalid_argument("UpCastResolution requires same-query native qualification and binding");
    return {{FieldCodec<Can>::store(access, std::move(bindings.can_up_cast)),
        FieldCodec<Bind>::store(access, std::move(bindings.bind_cast)), loose}};
}
Expression::Ptr UpCastResolution::resolve(const PlanningBorrow<const UpCast> &upcast) const {
    if (!upcast || !upcast->child()->resolved()) throw std::invalid_argument("UpCastResolution requires resolved child");
    const auto &child = upcast->child();
    if (upcast->general_decimal_target()) {
        if (child->data_type().id() == duckdb::LogicalTypeId::DECIMAL) {
            if (upcast->walked_type_path().empty()) throw std::logic_error("general decimal UpCast requires an object type path");
            return child;
        }
        throw UnsupportedAnalysisPath("UpCastResolution general decimal default native target unavailable");
    }
    if (legacy_loose_upcast() && child->data_type().id() == duckdb::LogicalTypeId::VARCHAR)
        throw UnsupportedAnalysisPath("UpCastResolution legacy loose string/atomic qualification unavailable");
    const auto target = upcast->data_type();
    const auto qualification = bindings().can_up_cast(child->data_type(), target);
    if (!qualification) throw UnsupportedAnalysisPath("UpCastResolution native type domain not qualified");
    if (!*qualification) throw QueryCompilationErrors::up_cast_failure_error(child->sql(), *child, target, upcast->walked_type_path());
    auto bound = bindings().bind_cast([&] { auto access = CurrentAccess::get(); return NodeFactory<Cast>::make(access, child, target); }());
    if (!bound || bound->child() != child || !bound->data_type().EqualsIncludingCollation(target) ||
        bound->mode() != CastMode::Native || !bound->binding_matches_input())
        throw std::logic_error("UpCastResolution native binder changed the qualified cast contract");
    return bound;
}
} // namespace cspark::catalyst
