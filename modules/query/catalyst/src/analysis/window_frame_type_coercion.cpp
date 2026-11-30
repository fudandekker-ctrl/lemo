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
#include "lemo/catalyst/analysis/window_frame_type_coercion.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
namespace lemo::catalyst {
Expression::Ptr WindowFrameTypeCoercion::create_boundary_cast(const Expression::Ptr &boundary, const AnnotatedType &target) const {
    if (CurrentAccess::get().cast<const SpecialFrameBoundary>(boundary)) return boundary;
    // Spark TimestampType is an instant; TimestampNTZType is not exempt.
    // Native TIMESTAMP_TZ and TIMESTAMP retain this distinction.
    if (target.native_type.id() == duckdb::LogicalTypeId::DATE || target.native_type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ) return boundary;
    const AnnotatedType source(boundary->data_type(), boundary->type_annotations());
    if (source == target) return boundary;
    if (!can_cast_value()) throw UnsupportedAnalysisPath("WindowFrameTypeCoercion native cast qualification unavailable");
    const auto allowed = can_cast_value()(source, target);
    if (!allowed) throw UnsupportedAnalysisPath("WindowFrameTypeCoercion native cast domain is not qualified");
    if (!*allowed) return boundary;
    return cast(boundary, target.native_type)->with_target_annotations(target.annotations);
}
Expression::Ptr WindowFrameTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null WindowFrameTypeCoercion expression");
    const auto spec = CurrentAccess::get().cast<const WindowSpecDefinition>(expression);
    if (!spec || spec->order_spec().size() != 1) return expression;
    const auto frame = CurrentAccess::get().cast<const SpecifiedWindowFrame>(spec->frame_specification());
    if (!frame || !(frame->frame_type() == RangeFrame)) return expression;
    // DuckDB binds ORDER +/- each offset independently. Casting its numeric
    // offsets to ORDER here can round away a fractional frame boundary.
    if (frame->native_range_semantics()) return expression;
    const auto order = spec->order_spec()[0];
    const AnnotatedType target(order->data_type(), order->type_annotations());
    auto lower = create_boundary_cast(frame->lower(), target);
    auto upper = create_boundary_cast(frame->upper(), target);
    // Preserve valid native preparation facts when source boundaries did not
    // change. Rebuilding an identical source frame must not erase C++ proofs.
    if (lower == frame->lower() && upper == frame->upper()) return expression;
    auto replacement = [&] { auto access = CurrentAccess::get(); return NodeFactory<SpecifiedWindowFrame>::make(access, RangeFrame, std::move(lower), std::move(upper), std::optional<NativeFrameComparison>{}, false, false, frame->exclusion()); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowSpecDefinition>::make(access, spec->partition_spec().to_vector(), spec->order_spec().to_vector(), std::move(replacement)); }();
}
Expression::Rule WindowFrameCoercion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto spec = CurrentAccess::get().cast<const WindowSpecDefinition>(expression);
            spec && spec->order_spec().size() == 1 && !spec->order_spec()[0]->resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace lemo::catalyst
