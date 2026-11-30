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
// Apache Spark 4.0.1 Columnar.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/columnar.hpp"
#include "lemo/rdd/task_context.hpp"

namespace lemo::execution {
ColumnarToRowExec::GCArgs ColumnarToRowExec::prepare(PlanningOwnerAccess &access, Ptr child) {
    return prepare(access, child, CopySession{QueryExecutionSession::active_session()});
}
ColumnarToRowExec::GCArgs ColumnarToRowExec::prepare(PlanningOwnerAccess &access, Ptr child, CopySession captured) {
    // Utils.isInRunningSparkTask is exactly TaskContext.get != null. Preserve
    // short circuit: supportsColumnar must not be called on a task.
    if (!TaskContext::get() && !child->supports_columnar())
        throw std::logic_error("ColumnarToRowExec assertion failed: driver child must support columnar execution");
    return {prepare_base(access, child), Fields(std::make_tuple(access.member(captured.session)))};
}

metric::SQLMetricMap ColumnarToRowExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = metric_session();
    if (!session) throw std::logic_error("ColumnarToRowExec metrics require the captured Session");
    const auto context = [&] {
        auto actual = session->spark_context();
        if (!actual) throw std::logic_error("ColumnarToRowExec metrics require the actual SparkContext");
        return actual;
    };
    metric::SQLMetricMap result{
        {"numOutputRows", metric::SQLMetrics::create_metric(*context(), "number of output rows")},
        {"numInputBatches", metric::SQLMetrics::create_metric(*context(), "number of input batches")}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
CodegenSupport::InputRDDs ColumnarToRowExec::input_rdds() const {
    // Source erases the ColumnarBatch RDD type here. Native PlanningRDD already
    // carries DuckDB batches; this does not perform any row conversion.
    return {child()->execute_columnar()};
}
SparkPlan::Ptr ColumnarToRowExec::copy_with_children(Children replacement) const {
    if (replacement.size() != 1) throw std::invalid_argument("ColumnarToRowExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ColumnarToRowExec>::make(access, replacement[0]);
}
SparkPlan::Ptr ColumnarToRowExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("ColumnarToRowExec has no ordinary expression fields");
    return copy_with_children({child()});
}
PlanningRDD::Ptr ColumnarToRowExec::do_execute() const {
    throw std::logic_error("ColumnarToRowExec execution is not implemented (definition-only translation)");
}
std::string ColumnarToRowExec::do_produce(Context &) const {
    throw std::logic_error("ColumnarToRowExec doProduce is not implemented (definition-only translation)");
}
CodegenSupport::ExprCode ColumnarToRowExec::gen_code_column_vector(Context &, const std::string &, const std::string &,
        const duckdb::LogicalType &, bool) const {
    throw std::logic_error("ColumnarToRowExec genCodeColumnVector is not implemented (definition-only translation)");
}

metric::SQLMetricMap RowToColumnarExec::metrics() const {
    // Source keys: numInputRows / numOutputBatches. Registration requires the
    // query's real SparkContext; this definition-only node has no provider.
    if (!metrics_) throw std::logic_error("RowToColumnarExec metric registration is not implemented");
    return metrics_->get().get();
}
SparkPlan::Ptr RowToColumnarExec::copy_with_children(Children replacement) const {
    if (replacement.size() != 1) throw std::invalid_argument("RowToColumnarExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<RowToColumnarExec>::make(access, replacement[0]);
}
SparkPlan::Ptr RowToColumnarExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("RowToColumnarExec has no ordinary expression fields");
    return copy_with_children({child()});
}
PlanningRDD::Ptr RowToColumnarExec::do_execute() const {
    throw std::logic_error("RowToColumnarExec row execution is not implemented (definition-only translation)");
}
PlanningRDD::Ptr RowToColumnarExec::do_execute_columnar() const {
    throw std::logic_error("RowToColumnarExec columnar execution is not implemented (definition-only translation)");
}
std::any RowToColumnarExec::do_execute_broadcast() const {
    throw std::logic_error("RowToColumnarExec broadcast execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
