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

// Spark 4.0.1 SampleExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/sample_exec.hpp"
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <typeinfo>
namespace lemo::execution {
namespace {
std::string sample_double(double value) {
    std::ostringstream stream; stream.imbue(std::locale::classic());
    stream << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
    return stream.str();
}
}
SampleExec::GCArgs SampleExec::prepare(PlanningOwnerAccess &access, double lower, double upper,
        bool replacement, int64_t seed, Ptr child) {
    return prepare(access, lower, upper, replacement, seed, child, CopySession{QueryExecutionSession::active_session()});
}
SampleExec::GCArgs SampleExec::prepare(PlanningOwnerAccess &access, double lower, double upper,
        bool replacement, int64_t seed, Ptr child, CopySession captured) {
    // The physical case class has no probability-range validation. Inherited
    // SparkPlan Session capture is lazy with respect to SparkContext/metrics.
    return {UnaryExecNode::prepare_base(access, child), Fields(std::make_tuple(lower, upper, replacement, seed, access.member(captured.session)))};
}
SampleExec::CopySession SampleExec::copy_session() const {
    auto captured = metric_session();
    // SparkPlan.makeCopy activates a non-null original Session; for a null
    // Session it delegates without activation and captures the current one.
    return {captured ? captured : QueryExecutionSession::active_session()};
}
CodegenSupport::Ptr SampleExec::child_codegen() const {
    auto access = catalyst::CurrentAccess::get();
    auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::bad_cast();
    return role;
}
CodegenSupport::InputRDDs SampleExec::input_rdds() const { return child_codegen()->input_rdds(); }
bool SampleExec::need_copy_result() const { return child_codegen()->need_copy_result() || with_replacement(); }
std::string SampleExec::do_produce(Context &context) const {
    auto access = catalyst::CurrentAccess::get();
    return child_codegen()->produce(context, access.cast<const CodegenSupport>(self()));
}
metric::SQLMetricMap SampleExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = metric_session();
    if (!session) throw std::logic_error("SampleExec metrics require the captured Session");
    auto context = session->spark_context();
    if (!context) throw std::logic_error("SampleExec metrics require the actual SparkContext");
    metric::SQLMetricMap result{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
SparkPlan::Ptr SampleExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SampleExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SampleExec>::make(access, lower_bound(), upper_bound(), with_replacement(), seed(), children[0], copy_session());
}
SparkPlan::Ptr SampleExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("SampleExec has no ordinary expression fields");
    return copy_with_children({child()});
}
bool SampleExec::same_parameters(const SparkPlan &other) const {
    const auto &sample = static_cast<const SampleExec &>(other);
    return lower_bound() == sample.lower_bound() && upper_bound() == sample.upper_bound() &&
        with_replacement() == sample.with_replacement() && seed() == sample.seed();
}
size_t SampleExec::parameter_hash() const {
    size_t hash = std::hash<double>{}(lower_bound());
    hash = hash * 31U + std::hash<double>{}(upper_bound());
    hash = hash * 31U + std::hash<bool>{}(with_replacement());
    return hash * 31U + std::hash<int64_t>{}(seed());
}
std::string SampleExec::arg_string(size_t) const {
    return sample_double(lower_bound()) + ", " + sample_double(upper_bound()) + ", " +
        (with_replacement() ? "true" : "false") + ", " + std::to_string(seed());
}
SparkPlan::JsonFields SampleExec::json_fields() const {
    return {{"lowerBound", quote_json(sample_double(lower_bound()))}, {"upperBound", quote_json(sample_double(upper_bound()))},
        {"withReplacement", with_replacement() ? "true" : "false"}, {"seed", std::to_string(seed())}};
}
PlanningRDD::Ptr SampleExec::do_execute() const {
    throw std::logic_error("SampleExec execution is not implemented (definition-only translation)");
}
std::string SampleExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("SampleExec doConsume is not implemented (definition-only translation)");
}
} // namespace lemo::execution
