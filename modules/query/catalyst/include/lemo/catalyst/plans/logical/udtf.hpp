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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Generic table-evaluation output contract retained for plan integrity and
// native Generator adaptations. No Python-specific logical descriptor remains.
// This boundary does not introduce an evaluator or a Python process.
class BaseEvalUDTF : public UnaryNode {
public:
    virtual PlanningBorrow<const Generator> udtf() const = 0;
    virtual Attributes required_child_output() const = 0;
    virtual Attributes result_attrs() const = 0;
    Attributes output() const override {
        auto result = required_child_output(); const auto generated = result_attrs();
        result.insert(result.end(), generated.begin(), generated.end()); return result;
    }
    AttributeSet produced_attributes() const override {
        const auto generated = result_attrs(); return AttributeSet::from_expressions({generated.begin(), generated.end()});
    }
protected:
    using UnaryNode::UnaryNode;
    // Preserve the source pattern identity for generic plan validation.
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EVAL_PYTHON_UDTF}; }
};
} // namespace lemo::catalyst
