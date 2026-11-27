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
// Spark 4.0.1 BaseScriptTransformationExec.scala:356-402, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/script_transformation_io_schema.hpp"
namespace lemo::execution {
ScriptRowFormatMap::ScriptRowFormatMap(const catalyst::ScriptInputOutputSchema::Properties &properties) {
    for (const auto &item : properties) entries_[item.first] = item.second;
}
const std::string &ScriptRowFormatMap::apply(const std::string &key) const {
    const auto found = entries_.find(key);
    return found != entries_.end() ? found->second : ScriptTransformationIOSchema::default_format().at(key);
}
std::optional<std::string> ScriptRowFormatMap::get(const std::string &key) const {
    const auto found = entries_.find(key);
    return found == entries_.end() ? std::nullopt : std::optional<std::string>(found->second);
}
ScriptTransformationIOSchema::ScriptTransformationIOSchema(Properties input_format, Properties output_format,
        std::optional<std::string> input_serde, std::optional<std::string> output_serde, Properties input_props,
        Properties output_props, std::optional<std::string> reader, std::optional<std::string> writer, bool schema_less)
    : fields_{std::move(input_format), std::move(output_format), std::move(input_serde), std::move(output_serde),
        std::move(input_props), std::move(output_props), std::move(reader), std::move(writer), schema_less},
      input_row_format_map_(fields_.input_row_format), output_row_format_map_(fields_.output_row_format) {}
const ScriptRowFormatMap::Entries &ScriptTransformationIOSchema::default_format() {
    static const ScriptRowFormatMap::Entries result{{"TOK_TABLEROWFORMATFIELD", "\1"},
        {"TOK_TABLEROWFORMATLINES", "\n"}, {"TOK_TABLEROWFORMATNULL", "\\N"}};
    return result;
}
const ScriptTransformationIOSchema &ScriptTransformationIOSchema::default_io_schema() {
    static const ScriptTransformationIOSchema result({}, {}, {}, {}, {}, {}, {}, {}, false);
    return result;
}
ScriptTransformationIOSchema ScriptTransformationIOSchema::apply(const catalyst::ScriptInputOutputSchema &input) {
    return {input.input_row_format, input.output_row_format, input.input_serde_class, input.output_serde_class,
        input.input_serde_props, input.output_serde_props, input.record_reader_class, input.record_writer_class, input.schema_less};
}
} // namespace lemo::execution
