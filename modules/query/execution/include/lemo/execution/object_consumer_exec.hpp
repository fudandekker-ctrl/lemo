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
// Apache Spark 4.0.1 objects.scala:63-66, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution {
class ObjectConsumerExec : public catalyst::ReferenceAllColumns<UnaryExecNode> {
    using Shape = catalyst::ReferenceAllColumns<UnaryExecNode>;
public:
    // Read the actual child's single output field; do not cache an input type
    // or add a JVM object-type requirement to the source attribute contract.
    virtual catalyst::AnnotatedType input_object_type() const {
        auto attribute = child()->output().at(0);
        return catalyst::AnnotatedType(attribute->data_type(), attribute->type_annotations());
    }
protected:
    // Construction-time source assertion is checked before the no-throw GC
    // constructor. Derived nodes cannot substitute unchecked unary preparation.
    class GCBase final {
    public:
        GCBase(GCBase &&) noexcept = default;
        GCBase(const GCBase &) = delete;
    private:
        friend class ObjectConsumerExec;
        explicit GCBase(UnaryExecNode::GCBase &&base) noexcept : base_(std::move(base)) {}
        UnaryExecNode::GCBase base_;
    };
    static GCBase prepare_base(PlanningOwnerAccess &access, Ptr child) {
        auto base = UnaryExecNode::prepare_base(access, child);
        if (child->output().size() != 1)
            throw std::invalid_argument("ObjectConsumerExec child must output exactly one object field");
        return GCBase(std::move(base));
    }
    ObjectConsumerExec(PlanningOwnerAccess &access, GCBase &&base) noexcept : Shape(access, std::move(base.base_)) {}
};
} // namespace lemo::execution
