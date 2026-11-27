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
#pragma once
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
namespace lemo::execution {
class ScriptTransformationIOSchema;
// Immutable-map adaptation of Seq.toMap.withDefault(k => defaultFormat(k)).
// Defaults affect apply only: they are not stored entries or successful get.
class ScriptRowFormatMap final {
public:
    using Entries = std::map<std::string, std::string>;
    explicit ScriptRowFormatMap(const catalyst::ScriptInputOutputSchema::Properties &);
    const std::string &apply(const std::string &) const;
    std::optional<std::string> get(const std::string &) const;
    bool contains(const std::string &key) const { return entries_.count(key) != 0; }
    const Entries &entries() const { return entries_; }
    bool operator==(const ScriptRowFormatMap &other) const { return entries_ == other.entries_; }
private:
    Entries entries_;
};
// A physical metadata type distinct from logical ScriptInputOutputSchema.
// No row values, loaded serde class, process, callback or codec is retained.
class ScriptTransformationIOSchema final {
public:
    using Properties = catalyst::ScriptInputOutputSchema::Properties;
    ScriptTransformationIOSchema(Properties input_row_format, Properties output_row_format,
        std::optional<std::string> input_serde_class, std::optional<std::string> output_serde_class,
        Properties input_serde_props, Properties output_serde_props, std::optional<std::string> record_reader_class,
        std::optional<std::string> record_writer_class, bool schema_less);
    const Properties &input_row_format() const { return fields_.input_row_format; }
    const Properties &output_row_format() const { return fields_.output_row_format; }
    const std::optional<std::string> &input_serde_class() const { return fields_.input_serde_class; }
    const std::optional<std::string> &output_serde_class() const { return fields_.output_serde_class; }
    const Properties &input_serde_props() const { return fields_.input_serde_props; }
    const Properties &output_serde_props() const { return fields_.output_serde_props; }
    const std::optional<std::string> &record_reader_class() const { return fields_.record_reader_class; }
    const std::optional<std::string> &record_writer_class() const { return fields_.record_writer_class; }
    bool schema_less() const { return fields_.schema_less; }
    const ScriptRowFormatMap &input_row_format_map() const { return input_row_format_map_; }
    const ScriptRowFormatMap &output_row_format_map() const { return output_row_format_map_; }
    static const ScriptRowFormatMap::Entries &default_format();
    static const ScriptTransformationIOSchema &default_io_schema();
    static ScriptTransformationIOSchema apply(const catalyst::ScriptInputOutputSchema &);
    bool operator==(const ScriptTransformationIOSchema &other) const { return fields_ == other.fields_; }
    bool operator!=(const ScriptTransformationIOSchema &other) const { return !(*this == other); }
    size_t hash_code() const { return fields_.hash_code(); }
private:
    // Reuse owned nine-field storage and equality, not the logical type itself.
    const catalyst::ScriptInputOutputSchema fields_;
    const ScriptRowFormatMap input_row_format_map_, output_row_format_map_;
};
} // namespace lemo::execution
namespace lemo::catalyst {
template<> struct NativeQualification<execution::ScriptTransformationIOSchema> {
    static execution::ScriptTransformationIOSchema prepare(execution::ScriptTransformationIOSchema value) { return value; }
    static void validate(const execution::ScriptTransformationIOSchema &) noexcept {}
};
} // namespace lemo::catalyst
