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
// C++ adaptation of Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/optimizer/eliminate_serialization.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst {
namespace {
bool identity_codec(const Expression::Ptr &decoder, const SerializeFromObject &encoder) {
    // Spark's ObjectType identifies the encoded JVM class. A DuckDB native
    // type alone does not prove that arbitrary native decoder/serializer
    // expressions are inverses. Admit the directly provable pass-through
    // codec; other encoders need a provider-owned round-trip proof.
    auto access = CurrentAccess::get();
    const auto serializers = encoder.serializer();
    const auto reference = access.cast<const AttributeReference>(decoder);
    if (!reference || serializers.size() != 1 ||
        !reference->semantic_equals(*serializers[0]->to_attribute())) return false;
    Expression::Ptr value = serializers[0];
    if (const auto alias = access.cast<const Alias>(value)) value = alias->child();
    const auto input = access.cast<const AttributeReference>(value);
    return input && input->semantic_equals(*encoder.input_obj_attr());
}
}
LogicalPlan::Ptr EliminateSerialization::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateSerialization plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::DESERIALIZE_TO_OBJECT) ||
            bits.contains_pattern(TreePattern::APPEND_COLUMNS) || bits.contains_pattern(TreePattern::TYPED_FILTER);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        if (const auto deserialize = access.cast<const DeserializeToObject>(node)) {
            if (const auto serialize = access.cast<const SerializeFromObject>(deserialize->child())) {
                const auto input = serialize->input_obj_attr(), output = deserialize->output_obj_attr();
                if (identity_codec(deserialize->deserializer(), *serialize) &&
                    input->data_type().EqualsIncludingCollation(output->data_type()) &&
                    same_type_annotations(input->type_annotations(), output->type_annotations()) &&
                    input->nullable() == output->nullable()) {
                    const auto alias = NodeFactory<Alias>::make(access, input, output->name(), output->expr_id(),
                        output->qualifier(), std::optional<Metadata>(output->metadata()));
                    return NodeFactory<Project>::make(access, Project::ProjectList{alias}, serialize->child());
                }
            }
        }
        if (const auto append = access.cast<const AppendColumns>(node)) {
            if (const auto serialize = access.cast<const SerializeFromObject>(append->child())) {
                const auto input = serialize->input_obj_attr();
                if (identity_codec(append->deserializer(), *serialize) &&
                    append->deserializer()->data_type().EqualsIncludingCollation(input->data_type()) &&
                    same_type_annotations(append->deserializer()->type_annotations(), input->type_annotations()))
                    return NodeFactory<AppendColumnsWithObject>::make(access, append->func(),
                        serialize->serializer(), append->serializer(), serialize->child());
            }
        }
        if (const auto filter = access.cast<const TypedFilter>(node)) {
            if (const auto serialize = access.cast<const SerializeFromObject>(filter->child())) {
                const auto input = serialize->input_obj_attr();
                if (identity_codec(filter->deserializer(), *serialize) &&
                    filter->deserializer()->data_type().EqualsIncludingCollation(input->data_type()) &&
                    same_type_annotations(filter->deserializer()->type_annotations(), input->type_annotations()))
                    return serialize->with_new_children({filter->with_object_producer_child(serialize->child())});
            }
        }
        if (const auto deserialize = access.cast<const DeserializeToObject>(node)) {
            if (const auto filter = access.cast<const TypedFilter>(deserialize->child())) {
                const auto output = deserialize->output_obj_attr();
                if (deserialize->deserializer()->semantic_equals(*filter->deserializer()) &&
                    output->data_type().EqualsIncludingCollation(filter->deserializer()->data_type()) &&
                    same_type_annotations(output->type_annotations(), filter->deserializer()->type_annotations()))
                    return filter->with_object_producer_child(deserialize->with_new_children({filter->child()}));
            }
        }
        return {};
    });
}
} // namespace lemo::catalyst
