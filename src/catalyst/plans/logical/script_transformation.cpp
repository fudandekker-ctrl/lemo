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
#include "cspark/catalyst/plans/logical/script_transformation.hpp"
#include <tuple>
namespace cspark::catalyst {
bool ScriptInputOutputSchema::operator==(const ScriptInputOutputSchema &other) const {
    return std::tie(input_row_format, output_row_format, input_serde_class, output_serde_class,
        input_serde_props, output_serde_props, record_reader_class, record_writer_class, schema_less) ==
        std::tie(other.input_row_format, other.output_row_format, other.input_serde_class, other.output_serde_class,
        other.input_serde_props, other.output_serde_props, other.record_reader_class, other.record_writer_class, other.schema_less);
}
size_t ScriptInputOutputSchema::hash_code() const {
    size_t hash = schema_less;
    const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    const auto properties = [&](const Properties &values) { add(values.size()); for (const auto &value : values) { add(std::hash<std::string>{}(value.first)); add(std::hash<std::string>{}(value.second)); } };
    const auto optional = [&](const std::optional<std::string> &value) { add(bool(value)); if (value) add(std::hash<std::string>{}(*value)); };
    properties(input_row_format); properties(output_row_format); optional(input_serde_class); optional(output_serde_class);
    properties(input_serde_props); properties(output_serde_props); optional(record_reader_class); optional(record_writer_class);
    return hash;
}
std::string ScriptInputOutputSchema::to_json() const {
    const auto quote = AnyTreeNode::quote_json;
    const auto optional = [&](const std::optional<std::string> &value) { return value ? quote(*value) : "null"; };
    const auto properties = [&](const Properties &values) {
        std::string result = "[";
        for (size_t i = 0; i < values.size(); ++i) { if (i) result += ','; result += '[' + quote(values[i].first) + ',' + quote(values[i].second) + ']'; }
        return result + ']';
    };
    return "{\"inputRowFormat\":" + properties(input_row_format) + ",\"outputRowFormat\":" + properties(output_row_format) +
        ",\"inputSerdeClass\":" + optional(input_serde_class) + ",\"outputSerdeClass\":" + optional(output_serde_class) +
        ",\"inputSerdeProps\":" + properties(input_serde_props) + ",\"outputSerdeProps\":" + properties(output_serde_props) +
        ",\"recordReaderClass\":" + optional(record_reader_class) + ",\"recordWriterClass\":" + optional(record_writer_class) +
        ",\"schemaLess\":" + (schema_less ? "true}" : "false}");
}
ScriptTransformation::ScriptTransformation(std::string script, Attributes output, Ptr child, ScriptInputOutputSchema ioschema)
    : ReferenceAllColumns<UnaryNode>(std::move(child)), script_(std::move(script)), output_(std::move(output)), ioschema_(std::move(ioschema)) {
    for (const auto &attribute : output_) if (!attribute) throw std::invalid_argument("null ScriptTransformation output");
}
LogicalPlan::Ptr ScriptTransformation::copy_with_children(Children children) const {
    return std::make_shared<ScriptTransformation>(script_, output_, children.at(0), ioschema_);
}
LogicalPlan::Ptr ScriptTransformation::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != output_.size()) throw std::invalid_argument("ScriptTransformation output arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("ScriptTransformation output requires Attribute");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<ScriptTransformation>(script_, std::move(output), child(), ioschema_);
}
bool ScriptTransformation::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const ScriptTransformation &>(node);
    if (script_ != other.script_ || !(ioschema_ == other.ioschema_) || output_.size() != other.output_.size()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t ScriptTransformation::parameter_hash() const {
    size_t hash = std::hash<std::string>{}(script_) ^ ioschema_.hash_code();
    for (const auto &attribute : output_) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
std::string ScriptTransformation::arg_string(size_t) const { return script_ + ", " + ioschema_.to_json(); }
ScriptTransformation::JsonFields ScriptTransformation::json_fields() const {
    std::string output = "[";
    for (size_t i = 0; i < output_.size(); ++i) { if (i) output += ','; output += output_[i]->to_json(); }
    return {{"script", quote_json(script_)}, {"output", output + ']'}, {"ioschema", ioschema_.to_json()}};
}
} // namespace cspark::catalyst
