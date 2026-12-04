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
// Apache Spark 4.0.1 debug/package.scala:232-305, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/debug/debug_exec.hpp"
#include <limits>
#include <typeinfo>
namespace lemo::execution::debug {
namespace {
int32_t source_int_size(size_t size) {
    if (size > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw std::length_error("Debug output exceeds source Int column count");
    return static_cast<int32_t>(size);
}
}
DebugExec::GCArgs DebugExec::prepare(PlanningOwnerAccess &access, Ptr child) {
    auto base = prepare_base(access, child);
    auto scope = catalyst::NodeFactory<detail::ColumnMetricsScope>::make(access, QueryExecutionSession::active_session());
    auto context = scope->context();
    auto tuples = catalyst::qualify_native(TupleCountLease::create_registered(*context));
    // Source performs two distinct output reads after tupleCount registration.
    // Do not cache the first Seq: legal child overrides can distinguish them.
    const auto num_columns = source_int_size(child->output().size());
    const auto array_size = source_int_size(child->output().size());
    auto columns = catalyst::NodeFactory<DebugColumnStatsArray>::make(access, array_size, scope);
    return {std::move(base), Fields(std::make_tuple(access.member(scope), std::move(tuples), num_columns, access.member(columns)))};
}
DebugExec::ColumnMetrics::Ptr DebugExec::make_column_metrics() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ColumnMetrics>::make(access, scope());
}
CodegenSupport::Ptr DebugExec::child_codegen() const {
    auto role = catalyst::CurrentAccess::get().cast<const CodegenSupport>(child());
    if (!role) throw std::bad_cast();
    return role;
}
CodegenSupport::InputRDDs DebugExec::input_rdds() const { return child_codegen()->input_rdds(); }
std::string DebugExec::do_produce(Context &context) const {
    auto access = catalyst::CurrentAccess::get();
    return child_codegen()->produce(context, access.cast<const CodegenSupport>(self()));
}
std::string DebugExec::do_consume(Context &context, const ExprCodes &input, ExprCode) const {
    // Source ignores the supplied row and uses consume(ctx, input) default row.
    return consume(context, input);
}
std::any DebugExec::do_execute_broadcast() const { return child()->execute_broadcast_payload(); }
PlanningRDD::Ptr DebugExec::do_execute_columnar() const { return child()->execute_columnar(); }
SparkPlan::Ptr DebugExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DebugExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DebugExec>::make(access, children[0]);
}
SparkPlan::Ptr DebugExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DebugExec has no ordinary expression fields");
    return copy_with_children({child()});
}
PlanningRDD::Ptr DebugExec::do_execute() const {
    throw std::logic_error("DebugExec execution is not implemented (definition-only translation)");
}
void DebugExec::dump_stats() const {
    throw std::logic_error("DebugExec dumpStats is not implemented (definition-only translation)");
}
} // namespace lemo::execution::debug
