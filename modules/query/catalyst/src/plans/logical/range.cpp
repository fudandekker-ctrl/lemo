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
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include <limits>
#include <algorithm>
#include <cmath>
namespace lemo::catalyst {
namespace {
struct RangeErrorFormatter final : sql::errors::DataTypeErrorsBase {};
std::string parameter_ordinal(int32_t index) {
    switch (index) {
    case 1: return "first";
    case 2: return "second";
    case 3: return "third";
    default: return std::to_string(index) + "th";
    }
}
[[noreturn]] void unexpected_input(Expression::Ptr expression, const duckdb::LogicalType &target, int32_t index) {
    const RangeErrorFormatter formatter;
    throw AnalysisException("UNEXPECTED_INPUT_TYPE", "42K09",
        {{"paramIndex", parameter_ordinal(index)}, {"functionName", formatter.to_sql_id("range")},
         {"requiredType", formatter.to_sql_type(target.ToString())},
         {"inputSql", '"' + to_pretty_sql(expression) + '"'},
         {"inputType", formatter.to_sql_type(expression->data_type().ToString())}},
        CurrentOrigin::get(), "Range UNEXPECTED_INPUT_TYPE: " + parameter_ordinal(index) + " parameter");
}
duckdb::Value cast_and_evaluate(Expression::Ptr expression, const duckdb::LogicalType &target,
        int32_t index, const std::string &name, const RangeExpressionAdapter *adapter) {
    if (!expression) throw std::invalid_argument("Range expression must not be null");
    if (!expression->foldable()) {
        const RangeErrorFormatter formatter;
        throw AnalysisException("NON_FOLDABLE_ARGUMENT", "42K08",
            {{"funcName", formatter.to_sql_id("range")}, {"paramName", formatter.to_sql_id(name)},
             {"paramType", formatter.to_sql_type(target.ToString())}},
            CurrentOrigin::get(), "Range NON_FOLDABLE_ARGUMENT: " + name);
    }
    if (!expression->resolved()) throw UnsupportedMetadataOperation("Range requires a resolved foldable expression");
    std::optional<duckdb::Value> value;
    if (adapter) value = adapter->cast_and_evaluate(expression, target);
    else {
        auto access = CurrentAccess::get();
        const auto literal = access.cast<const Literal>(expression);
        if (!literal || !literal->data_type().EqualsIncludingCollation(target))
            throw UnsupportedMetadataOperation("Range requires a native implicit-cast and constant-evaluation adapter");
        value = literal->value();
    }
    if (!value || value->IsNull()) unexpected_input(expression, target, index);
    if (!value->type().EqualsIncludingCollation(target))
        throw std::invalid_argument("Range adapter returned an incompatible bound control type");
    return *value;
}
BigInt num_elements(int64_t start, int64_t end, int64_t step) {
    if (step == 0) throw std::invalid_argument("Range step cannot be 0");
    const BigInt difference = BigInt(end) - start;
    BigInt count = difference / step;
    if (difference % step != 0 && ((end > start) == (step > 0))) ++count;
    return count;
}
bool valid_long(const BigInt &value) {
    return value >= std::numeric_limits<int64_t>::min() && value <= std::numeric_limits<int64_t>::max();
}
int64_t wrap_long(const BigInt &value) {
    const BigInt modulus = BigInt(1) << 64;
    BigInt result = value % modulus;
    if (result < 0) result += modulus;
    if (result >= (BigInt(1) << 63)) result -= modulus;
    return result.convert_to<int64_t>();
}
int32_t wrap_int(int64_t value) {
    const auto bits=static_cast<uint32_t>(value);
    return bits<=uint32_t(INT32_MAX)?int32_t(bits):INT32_MIN+int32_t(bits-(uint32_t(INT32_MAX)+1));
}
int32_t histogram_index(double percentile) {
    // Source ceil(...).toInt saturates before the INTEGER subtraction wraps.
    const auto rounded=std::ceil(percentile);
    const int32_t narrowed=std::isnan(rounded)?0:rounded>=double(INT32_MAX)?INT32_MAX:
        rounded<=double(INT32_MIN)?INT32_MIN:static_cast<int32_t>(rounded);
    return wrap_int(int64_t(narrowed)-1);
}
Histogram range_histogram(const Range &range,int32_t num_bins) {
    if(num_bins<=1)throw std::invalid_argument("Range histogram numBins must be greater than 1");
    // Spark constructs (0 to numBins).toArray, whose inclusive length must
    // fit INTEGER even though the final histogram contains one fewer entry.
    if(num_bins==INT32_MAX)throw std::invalid_argument("Range histogram percentile array exceeds INTEGER length");
    Histogram result{range.num_elements().convert_to<double>()/double(num_bins),{}};
    result.bins.reserve(size_t(num_bins));
    const auto range_value=[&](int32_t index) {
        BigInt ordinal=index;
        if(range.step()<0)ordinal=BigInt(wrap_long(range.num_elements()))-index-1;
        return wrap_long(BigInt(range.start())+ordinal*range.step());
    };
    double lower_index=0;int64_t lower_value=range_value(0);
    for(int64_t bin=1;bin<=num_bins;++bin) {
        // Multiply each index by height, as in the source percentile array;
        // repeated addition would introduce different floating-point bounds.
        const double upper_index=double(bin)*result.height;
        const int32_t upper_position=histogram_index(upper_index),lower_position=histogram_index(lower_index);
        const int64_t upper_value=range_value(std::max(upper_position,int32_t(0)));
        const int32_t ndv=std::max(wrap_int(int64_t(upper_position)-lower_position),int32_t(1));
        result.bins.push_back({double(lower_value),double(upper_value),ndv});
        lower_index=upper_index;lower_value=upper_value;
    }
    return result;
}

}
int64_t Range::to_long(Expression::Ptr expression, int32_t index, const std::string &name,
        const RangeExpressionAdapter *adapter) {
    return cast_and_evaluate(expression, duckdb::LogicalType::BIGINT, index, name, adapter).GetValue<int64_t>();
}
int32_t Range::to_int(Expression::Ptr expression, int32_t index, const std::string &name,
        const RangeExpressionAdapter *adapter) {
    return cast_and_evaluate(expression, duckdb::LogicalType::INTEGER, index, name, adapter).GetValue<int32_t>();
}
PlanningBorrow<const Range> Range::from_expressions(PlanningOwnerAccess &access, const Expressions &arguments,
        const RangeExpressionAdapter *adapter) {
    if (arguments.empty() || arguments.size() > 4)
        throw std::invalid_argument("Range requires one to four expressions");
    // Match constructor delegation: start/end/step/slices evaluate in order,
    // and only then does numeric construction check step != 0.
    const auto start = arguments.size() == 1 ? int64_t(0) : to_long(arguments[0], 1, "start", adapter);
    const auto end = to_long(arguments[arguments.size() == 1 ? 0 : 1], 2, "end", adapter);
    const auto step = arguments.size() < 3 ? int64_t(1) : to_long(arguments[2], 3, "step", adapter);
    const auto slices = arguments.size() < 4 ? std::optional<int32_t>{} :
        std::optional<int32_t>(to_int(arguments[3], 4, "numSlices", adapter));
    return NodeFactory<Range>::make(access, start, end, step, slices);
}
LogicalPlan::Attributes Range::get_output_attrs() {
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "id", duckdb::LogicalType::BIGINT, false)};
}
Range::GCArgs Range::prepare(PlanningOwnerAccess &access, int64_t start, int64_t end, int64_t step,
        std::optional<int32_t> slices, Attributes output, bool streaming) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    auto count = catalyst::num_elements(start, end, step);
    for (const auto &attribute : output) if (!attribute) throw std::invalid_argument("Range output contains null Attribute");
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {start, end, step, slices, std::move(stored), streaming, qualify_native(std::move(count))}};
}
Range::Range(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
SortOrder::Ordering Range::output_ordering() const {
    auto access = CurrentAccess::get();
    SortOrder::Ordering result;
    const auto direction = step() > 0 ? SortDirection::ascending() : SortDirection::descending();
    for (const auto &attribute : this->output()) result.push_back(NodeFactory<SortOrder>::make(access, attribute, direction));
    return result;
}
LogicalPlan::Ptr Range::new_instance() const {
    auto access = CurrentAccess::get();
    Attributes output;
    for (const auto &attribute : this->output()) {
        auto fresh = access.cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("Range newInstance requires Attributes");
        output.push_back(std::move(fresh));
    }
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), output, is_streaming());
}
std::optional<int64_t> Range::max_rows() const {
    return valid_long(num_elements()) ? std::optional<int64_t>(num_elements().convert_to<int64_t>()) : std::nullopt;
}
std::optional<int64_t> Range::max_rows_per_partition() const {
    if (!num_slices()) return max_rows();
    if (*num_slices() == 0) throw std::domain_error("Range maxRowsPerPartition divides by zero numSlices");
    BigInt rows = num_elements() / *num_slices();
    if (num_elements() % *num_slices() != 0) ++rows;
    return valid_long(rows) ? std::optional<int64_t>(rows.convert_to<int64_t>()) : max_rows();
}
Statistics Range::compute_stats(const StatisticsOptions &options) const {
    if (num_elements() == 0) return Statistics(0, BigInt(0));
    ColumnStat column;
    column.distinct_count = num_elements(); column.null_count = BigInt(0);
    column.avg_len = 8; column.max_len = 8;
    if(options.histogram_enabled)column.histogram=range_histogram(*this,options.histogram_num_bins);
    if (valid_long(num_elements())) {
        const int64_t last = wrap_long(BigInt(start()) + (num_elements() - 1) * step());
        column.min = duckdb::Value::BIGINT(step() > 0 ? start() : last);
        column.max = duckdb::Value::BIGINT(step() > 0 ? last : start());
    }
    return Statistics(BigInt(8) * num_elements(), num_elements(), AttributeMap<ColumnStat>({{this->output().at(0), column}}));
}
std::string Range::to_sql() const {
    // Source Range.toSQL is reconstruction text in Spark SQL dialect. Keep
    // its first-output-name contract; it is never parsed for execution here.
    return "SELECT id AS `"+output().at(0)->name()+"` FROM range("+
        std::to_string(start())+", "+std::to_string(end())+", "+std::to_string(step())+
        (num_slices()?", "+std::to_string(*num_slices()):"")+")";
}
std::string Range::simple_string(int32_t) const {
    return "Range ("+std::to_string(start())+", "+std::to_string(end())+", step="+std::to_string(step())+
        (num_slices()?", splits=Some("+std::to_string(*num_slices())+")":"")+")";
}
std::string Range::arg_string(int32_t) const {
    return std::to_string(start()) + ", " + std::to_string(end()) + ", step=" + std::to_string(step()) +
        (num_slices() ? ", splits=" + std::to_string(*num_slices()) : "");
}
Range::JsonFields Range::json_fields() const {
    std::string attributes = "[";
    const auto output = this->output();
    for (size_t i = 0; i < output.size(); ++i) {
        if (i) attributes += ',';
        attributes += output[i]->to_json();
    }
    attributes += ']';
    return {{"start", std::to_string(start())}, {"end", std::to_string(end())}, {"step", std::to_string(step())},
        {"numSlices", num_slices() ? std::to_string(*num_slices()) : "null"},
        {"output", std::move(attributes)}, {"isStreaming", is_streaming() ? "true" : "false"}};
}
std::string Range::code_arguments() const {
    std::string result = std::to_string(start()) + ',' + std::to_string(end()) + ',' + std::to_string(step()) + ',' +
        (num_slices() ? "Some(" + std::to_string(*num_slices()) + ')' : "None") + ",Seq(";
    const auto attributes = output();
    for (size_t i = 0; i < attributes.size(); ++i) {
        if (i) result += ',';
        result += attributes[i]->as_code();
    }
    return result + ")," + (is_streaming() ? "true" : "false");
}
LogicalPlan::Ptr Range::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("Range is a leaf");
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), this->output(), is_streaming());
}
LogicalPlan::Ptr Range::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != this->output().size()) throw std::invalid_argument("Range output expression arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("Range requires output Attributes");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), output, is_streaming());
}
bool Range::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Range &>(plan);
    if (start() != other.start() || end() != other.end() || step() != other.step() || num_slices() != other.num_slices() ||
        is_streaming() != other.is_streaming() || this->output().size() != other.output().size()) return false;
    for (size_t i = 0; i < this->output().size(); ++i) if (!this->output()[i]->fast_equals(*other.output()[i])) return false;
    return true;
}
size_t Range::parameter_hash() const {
    size_t hash = std::hash<int64_t>{}(start());
    const auto add = [&](size_t value) { hash = hash * 31 + value; };
    add(std::hash<int64_t>{}(end())); add(std::hash<int64_t>{}(step())); add(num_slices().has_value());
    if (num_slices()) add(std::hash<int32_t>{}(*num_slices()));
    add(is_streaming()); for (const auto &attribute : this->output()) add(attribute->hash_code());
    return hash;
}
} // namespace lemo::catalyst
