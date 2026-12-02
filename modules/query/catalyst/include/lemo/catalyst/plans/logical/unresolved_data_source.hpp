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
#pragma once
#include "lemo/catalyst/analysis/unresolved_plan.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include "lemo/catalyst/plans/logical/column_definition.hpp"
namespace lemo::catalyst {
// UnresolvedDataSource.scala:25-40. Batch declaration only. The existing
// immutable native options adapter preserves Scala CaseInsensitiveMap[String]
// equality/original keys in its qualified ASCII-key domain.
class UnresolvedDataSource final : public UnresolvedLeafNode {
    using NativeSchema = std::optional<QualifiedNative<PlanSchema>>;
    using Fields = PlanningFields<std::string, NativeSchema, QualifiedNative<CaseInsensitiveStringMap>, bool, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<UnresolvedDataSource>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string format, std::optional<PlanSchema> schema,
            CaseInsensitiveStringMap options, bool streaming, std::vector<std::string> paths) {
        if (streaming) throw UnsupportedMetadataOperation("streaming UnresolvedDataSource is outside the batch LP scope");
        NativeSchema stored_schema;
        if (schema) stored_schema.emplace(qualify_native(std::move(*schema)));
        return {capture_origin(), LeafLike<LogicalPlan>::prepare_children(access, {}),
            Fields(std::make_tuple(std::move(format), std::move(stored_schema), qualify_native(std::move(options)), streaming, std::move(paths)))};
    }
public:
    UnresolvedDataSource(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &format() const { return fields_.get<0>(); }
    std::optional<PlanSchema> user_specified_schema() const { return fields_.get<1>() ? std::optional<PlanSchema>(fields_.get<1>()->get()) : std::nullopt; }
    const CaseInsensitiveStringMap &options() const { return fields_.get<2>().get(); }
    bool is_streaming() const override { return fields_.get<3>(); }
    const std::vector<std::string> &paths() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedDataSource"; }
    std::string to_string() const { return "UnresolvedDataSource format: " + format() + ", isStreaming: false, paths: " + std::to_string(paths().size()) + " provided"; }
    std::string simple_string(int32_t = 25) const override { return to_string(); }
    std::string arg_string(int32_t) const override { return to_string(); }
    std::string code_arguments() const override {
        return quote_json(format()) + ',' + schema_json() + ',' + options_json() + ",false," + paths_json();
    }
    JsonFields json_fields() const override { return {{"format", quote_json(format())}, {"userSpecifiedSchema", schema_json()},
        {"options", options_json()}, {"isStreaming", "false"}, {"paths", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedDataSource is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<UnresolvedDataSource>::make(access, format(), user_specified_schema(), options(), false, paths());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedDataSource has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedDataSource &>(plan);
        const auto &schema = fields_.get<1>(), &theirs = other.fields_.get<1>();
        return format() == other.format() && bool(schema) == bool(theirs) && (!schema || schema->get().fields == theirs->get().fields) &&
            options() == other.options() && paths() == other.paths();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(format());
        const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        mix(bool(fields_.get<1>()));
        if (fields_.get<1>()) for (const auto &field : fields_.get<1>()->get().fields) mix(field.hash_code());
        mix(options().hash_code()); for (const auto &path : paths()) mix(std::hash<std::string>{}(path)); return hash;
    }
private:
    // Only compiler schema annotations are rendered here. No SQL values,
    // computation, input discovery, provider loading or Task row codec.
    static std::string annotations_json(const TypeAnnotationsPtr &facts) {
        if (!facts) return "null";
        std::string children = "[";
        for (const auto &child : facts->children()) { if (children.size() > 1) children += ','; children += annotations_json(child); }
        return "{\"fields\":" + fields_json(facts->fields()) + ",\"containsNull\":" +
            (facts->contains_null() ? (*facts->contains_null() ? "true" : "false") : "null") + ",\"children\":" + children + "]}";
    }
    static std::string fields_json(const std::vector<StructField> &fields) {
        std::string text = "[";
        for (const auto &field : fields) {
            if (text.size() > 1) text += ',';
            text += "{\"name\":" + quote_json(field.name) + ",\"dataType\":" + quote_json(field.data_type.ToString()) +
                ",\"nullable\":" + (field.nullable ? "true" : "false") + ",\"metadata\":" + column_definition_detail::metadata_json(field.metadata) +
                ",\"annotations\":" + annotations_json(field.type_annotations) + '}';
        }
        return text + ']';
    }
    std::string schema_json() const { return fields_.get<1>() ? fields_json(fields_.get<1>()->get().fields) : "null"; }
    std::string options_json() const {
        std::string text = "{";
        for (const auto &entry : options().as_case_sensitive_map()) { if (text.size() > 1) text += ','; text += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return text + '}';
    }
    std::string paths_json() const {
        std::string text = "["; for (const auto &path : paths()) { if (text.size() > 1) text += ','; text += quote_json(path); } return text + ']';
    }
    Fields fields_;
};
} // namespace lemo::catalyst
