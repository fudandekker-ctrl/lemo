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
// Apache Spark 4.0.1 objects.scala:49-58, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include <type_traits>

namespace lemo::execution {
template<class Base> class ObjectProducingExecNode;
// Source ObjectProducerExec's SparkPlan supertype is enforced by the private
// constructor and checked composition below. This follows the existing logical
// ObjectProducer/ObjectProducingNode pattern without a second SparkPlan/GC base.
class ObjectProducerExec {
public:
    virtual ~ObjectProducerExec() = default;
    virtual SparkPlan::Attributes output() const { return {output_obj_attr()}; }
    virtual catalyst::AttributeSet produced_attributes() const { return catalyst::AttributeSet(output_obj_attr()); }
    // Source DataType is represented by its native type and planning annotations.
    virtual catalyst::AnnotatedType output_object_type() const {
        auto attribute = output_obj_attr();
        return catalyst::AnnotatedType(attribute->data_type(), attribute->type_annotations());
    }
protected:
    virtual catalyst::AttributePtr output_obj_attr() const = 0;
private:
    ObjectProducerExec() = default;
    ObjectProducerExec(const ObjectProducerExec &) = delete;
    ObjectProducerExec &operator=(const ObjectProducerExec &) = delete;
    template<class Base> friend class ObjectProducingExecNode;
};
// An implementation aid, not an additional Spark PP role. Concrete nodes retain
// their actual unary/leaf/consumer family and a source ObjectProducerExec role.
template<class Base> class ObjectProducingExecNode : public Base, public ObjectProducerExec {
    static_assert(std::is_base_of_v<SparkPlan, Base>, "ObjectProducerExec requires a SparkPlan node family");
public:
    using Base::Base;
    SparkPlan::Attributes output() const override { return ObjectProducerExec::output(); }
    catalyst::AttributeSet produced_attributes() const override { return ObjectProducerExec::produced_attributes(); }
};
} // namespace lemo::execution
