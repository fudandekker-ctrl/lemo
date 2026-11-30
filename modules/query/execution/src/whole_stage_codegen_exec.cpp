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

// Spark 4.0.1 WholeStageCodegenExec.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/whole_stage_codegen_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/types.hpp>
#include <atomic>

namespace lemo::execution {
namespace {
std::atomic<uint64_t> generation_time{0};
int32_t source_int(uint32_t bits) {
    return bits <= uint32_t(INT32_MAX) ? static_cast<int32_t>(bits) :
        INT32_MIN + static_cast<int32_t>(bits - (uint32_t(INT32_MAX) + 1U));
}
int64_t source_long(uint64_t bits) {
    return bits <= uint64_t(INT64_MAX) ? static_cast<int64_t>(bits) :
        INT64_MIN + static_cast<int64_t>(bits - (uint64_t(INT64_MAX) + 1U));
}
uint32_t text_length(const catalyst::codegen::CodeAndComment::Text &text) {
    if (!text) throw std::logic_error("WholeStageCodegenExec source length requires non-null text");
    if (text->size() > static_cast<size_t>(INT32_MAX)) throw std::length_error("source String length exceeds Int domain");
    return static_cast<uint32_t>(text->size());
}
}
WholeStageCodegenExec::GCArgs WholeStageCodegenExec::prepare(PlanningOwnerAccess &access, Ptr child, int32_t stage_id) {
    return {UnaryExecNode::prepare_base(access, std::move(child)),
        Fields(std::make_tuple(stage_id, access.member(QueryExecutionSession::active_session())))};
}
std::shared_ptr<const sql::internal::SQLConf> WholeStageCodegenExec::source_conf() const {
    auto session = captured_session();
    auto conf = session ? session->sql_conf() : sql::internal::SQLConf::get();
    if (!conf) throw std::logic_error("WholeStageCodegenExec requires actual SQLConf");
    return conf;
}
metric::SQLMetricMap WholeStageCodegenExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = captured_session();
    if (!session) throw std::logic_error("WholeStageCodegenExec metrics require the captured Session");
    auto context = session->spark_context();
    if (!context) throw std::logic_error("WholeStageCodegenExec metrics require actual SparkContext");
    metric::SQLMetricMap result{{"pipelineTime", metric::SQLMetrics::create_timing_metric(*context, PIPELINE_DURATION_METRIC)}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
std::string WholeStageCodegenExec::generated_class_name() const {
    return source_conf()->whole_stage_use_id_in_class_name() ?
        "GeneratedIteratorForCodegenStage" + std::to_string(codegen_stage_id()) : "GeneratedIterator";
}
WholeStageCodegenExec::CodegenResult WholeStageCodegenExec::do_code_gen() const {
    throw std::logic_error("WholeStageCodegenExec.doCodeGen is definition-only");
}
PlanningRDD::Ptr WholeStageCodegenExec::do_execute() const {
    // Source first generates code. Never bypass a missing compiler with a
    // nominal empty RDD, or silently select the child's interpreted row path.
    do_code_gen();
    throw std::logic_error("WholeStageCodegenExec compiler/evaluator execution is definition-only");
}
CodegenSupport::InputRDDs WholeStageCodegenExec::input_rdds() const {
    throw std::logic_error("WholeStageCodegenExec.inputRDDs is unsupported by source");
}
std::string WholeStageCodegenExec::do_produce(Context &) const {
    throw std::logic_error("WholeStageCodegenExec.doProduce is unsupported by source");
}
std::string WholeStageCodegenExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("WholeStageCodegenExec.doConsume is definition-only");
}
void WholeStageCodegenExec::generate_tree_string(int32_t depth, LastChildren last, TreeStringAppend append,
        bool verbose, std::string, bool, int32_t fields, bool print_id, int32_t indent) const {
    child()->generate_tree_string(depth, std::move(last), std::move(append), verbose,
        print_id ? "* " : "*(" + std::to_string(codegen_stage_id()) + ") ", false, fields, print_id, indent);
}
WholeStageCodegenExec::BroadcastSource WholeStageCodegenExec::try_broadcast_cleaned_source(CodePtr code) const {
    const bool enabled = source_conf()->broadcast_cleaned_source_threshold() >= 0;
    if (enabled) {
        if (!code) throw std::invalid_argument("WholeStageCodegenExec source code is null");
        uint32_t total = text_length(code->body());
        const auto comments = code->comment();
        if (!comments) throw std::logic_error("WholeStageCodegenExec source comment map is null");
        for (const auto &entry : *comments) total += text_length(entry.first) + text_length(entry.second);
        // Source Int sum/length addition wraps; re-read the configured value
        // at the same point as exceedThreshold, not from an eager snapshot.
        if (source_int(total) > source_conf()->broadcast_cleaned_source_threshold())
            throw std::logic_error("WholeStageCodegenExec cleaned-source broadcast is definition-only");
    }
    return BroadcastSource{std::in_place_index<1>, std::move(code)};
}
PlanningBorrow<const WholeStageCodegenExec> WholeStageCodegenExec::copy(Ptr replacement, int32_t stage_id) const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<WholeStageCodegenExec>::make(access, replacement, stage_id);
}
SparkPlan::Ptr WholeStageCodegenExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WholeStageCodegenExec requires one child");
    return copy(children[0], codegen_stage_id());
}
SparkPlan::Ptr WholeStageCodegenExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("WholeStageCodegenExec has no expression fields");
    return copy(child(), codegen_stage_id());
}
int32_t WholeStageCodegenExec::num_of_nested_fields(const duckdb::LogicalType &type) {
    using Id = duckdb::LogicalTypeId;
    if (type.id() == Id::STRUCT) {
        uint32_t count = 0;
        for (const auto &field : duckdb::StructType::GetChildTypes(type)) count += uint32_t(num_of_nested_fields(field.second));
        return source_int(count);
    }
    if (type.id() == Id::MAP) {
        const auto key = num_of_nested_fields(duckdb::MapType::KeyType(type));
        const auto value = num_of_nested_fields(duckdb::MapType::ValueType(type));
        return source_int(uint32_t(key) + uint32_t(value));
    }
    if (type.id() == Id::LIST) return num_of_nested_fields(duckdb::ListType::GetChildType(type));
    if (type.id() == Id::ARRAY) return num_of_nested_fields(duckdb::ArrayType::GetChildType(type));
    if (type.id() == Id::UNBOUND) throw std::logic_error("WholeStageCodegenExec requires resolved native type descriptors");
    return 1;
}
bool WholeStageCodegenExec::is_too_many_fields(const sql::internal::SQLConf &conf, const duckdb::LogicalType &type) {
    const auto count = num_of_nested_fields(type);
    return count > conf.whole_stage_max_num_fields();
}
void WholeStageCodegenExec::increase_code_gen_time(int64_t time) { generation_time.fetch_add(static_cast<uint64_t>(time)); }
int64_t WholeStageCodegenExec::code_gen_time() { return source_long(generation_time.load()); }
void WholeStageCodegenExec::reset_code_gen_time() { generation_time.store(0); }
} // namespace lemo::execution
