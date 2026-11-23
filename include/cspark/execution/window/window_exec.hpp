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
#include "cspark/execution/window/window_exec_base.hpp"
namespace cspark::execution::window {
class WindowExec final : public WindowExecBase {
public:
    WindowExec(NamedList windows, Expressions partitions, catalyst::SortOrder::Ordering orders, Ptr child);
    const NamedList &window_expressions() const override { return windows_; }
    const Expressions &partition_spec() const override { return partitions_; }
    const catalyst::SortOrder::Ordering &order_spec() const override { return orders_; }
    std::string node_name() const override { return "Window"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + child()->as_code(); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const NamedList windows_;
    const Expressions partitions_;
    const catalyst::SortOrder::Ordering orders_;
};
} // namespace cspark::execution::window
