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

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/script_transformation_io_schema.hpp"
#include <exception>
#include <memory>
#include <tuple>

namespace lemo::execution {
// Nominal runtime domains only. No instances, row/value representation, JVM
// dependency, process implementation or stream codec is defined here.
namespace script_runtime {
class InternalRowIterator;
class HadoopConfiguration;
class OutputStream;
class InputStream;
class Process;
class CircularBuffer;
}
class BaseScriptTransformationWriterThread;
class BaseScriptTransformationExec : public UnaryExecNode {
public:
    using RowIterator = std::shared_ptr<script_runtime::InternalRowIterator>;
    using Configuration = std::shared_ptr<script_runtime::HadoopConfiguration>;
    using WriterThread = std::shared_ptr<BaseScriptTransformationWriterThread>;
    using InputStream = std::shared_ptr<script_runtime::InputStream>;
    using Process = std::shared_ptr<script_runtime::Process>;
    using StderrBuffer = std::shared_ptr<script_runtime::CircularBuffer>;
    using ProcessStreams = std::tuple<std::shared_ptr<script_runtime::OutputStream>, Process, InputStream, StderrBuffer>;
    virtual const std::string &script() const = 0;
    virtual const ScriptTransformationIOSchema &ioschema() const = 0;
    catalyst::AttributeSet produced_attributes() const override { return output_set().difference(input_set()); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    // The source override omits protected and exposes doExecute publicly.
    PlanningRDD::Ptr do_execute() const override;
protected:
    BaseScriptTransformationExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : UnaryExecNode(access, std::move(base)) {}
    virtual Expressions input_expressions_without_serde() const;
    virtual ProcessStreams init_proc() const;
    virtual RowIterator process_iterator(RowIterator, Configuration) const = 0;
    virtual RowIterator create_output_iterator_without_serde(WriterThread, InputStream, Process, StderrBuffer) const;
    virtual void check_failure_and_propagate(WriterThread, std::exception_ptr cause, Process, StderrBuffer) const;
    // Scala's default cause=null precedes required arguments; this overload
    // preserves omission without changing argument order in the full method.
    void check_failure_and_propagate(WriterThread writer, Process process, StderrBuffer stderr_buffer) const {
        check_failure_and_propagate(std::move(writer), {}, std::move(process), std::move(stderr_buffer));
    }
};
} // namespace lemo::execution
