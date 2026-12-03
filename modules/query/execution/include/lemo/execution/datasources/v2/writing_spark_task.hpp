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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala:461-556; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/write/data_writer_factory.hpp"
#include "lemo/execution/datasources/v2/data_writing_spark_task_result.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/rdd/iterator.hpp"
#include <type_traits>
#include <stdexcept>

namespace lemo::execution::datasources::v2 {
template<class W> class WritingSparkTask;
// Closed native view of WritingSparkTask[_]. The source wildcard only erases
// W, not the run contract. No extra Task, PP, state authority or allocation.
class AnyWritingSparkTask {
public:
    using Ptr = std::shared_ptr<const AnyWritingSparkTask>;
    using RowIterator = std::shared_ptr<lemo::Iterator<catalyst::InternalRow>>;
    using JavaRowIterator = std::shared_ptr<lemo::connector::write_runtime::JavaIterator<catalyst::InternalRow>>;
    virtual ~AnyWritingSparkTask() = default;
    virtual DataWritingSparkTaskResult::Ptr run(std::shared_ptr<lemo::connector::DataWriterFactory>,
        std::shared_ptr<lemo::TaskContext>, RowIterator, bool use_commit_coordinator,
        const metric::SQLMetricMap &) const = 0;
private:
    AnyWritingSparkTask() = default;
    AnyWritingSparkTask(const AnyWritingSparkTask &) = delete;
    AnyWritingSparkTask &operator=(const AnyWritingSparkTask &) = delete;
    template<class W> friend class WritingSparkTask;
};
template<class W> class WritingSparkTask : public AnyWritingSparkTask {
    using BaseWriter = lemo::connector::DataWriter<catalyst::InternalRow>;
    static_assert(std::is_same_v<W, std::remove_cv_t<W>>, "WritingSparkTask requires an unqualified writer class");
    static_assert([] {
        // Both source writer domains may remain incomplete nominal types.
        // DeltaWriter extends DataWriter upstream; this declares no row engine.
        if constexpr (std::is_same_v<BaseWriter, W> ||
                std::is_same_v<lemo::connector::DeltaWriter<catalyst::InternalRow>, W>) return true;
        else return std::is_base_of_v<BaseWriter, W>;
    }(),
        "WritingSparkTask writer must satisfy DataWriter[InternalRow]");
public:
    using Writer = W;
    DataWritingSparkTaskResult::Ptr run(std::shared_ptr<lemo::connector::DataWriterFactory>,
            std::shared_ptr<lemo::TaskContext>, RowIterator, bool,
            const metric::SQLMetricMap &) const override {
        throw std::logic_error("WritingSparkTask.run is definition-only");
    }
protected:
    WritingSparkTask() = default;
    virtual void write(std::shared_ptr<W>, JavaRowIterator) const = 0;
};
} // namespace lemo::execution::datasources::v2
