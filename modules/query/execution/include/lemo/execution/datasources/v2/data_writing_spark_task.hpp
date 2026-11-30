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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala:584-589; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/writing_spark_task.hpp"

namespace lemo::execution::datasources::v2 {
// Source object: one stateless runtime instance, not a planning object or a
// serializable/wire implementation. Its source writeAll execution is mock.
class DataWritingSparkTask final : public WritingSparkTask<lemo::connector::DataWriter<catalyst::InternalRow>> {
public:
    using Ptr = std::shared_ptr<const DataWritingSparkTask>;
    ~DataWritingSparkTask() override = default;
    static Ptr instance() {
        static const Ptr singleton(new DataWritingSparkTask());
        return singleton;
    }
protected:
    void write(std::shared_ptr<Writer>, JavaRowIterator) const override {
        throw std::logic_error("DataWritingSparkTask.write is definition-only");
    }
private:
    DataWritingSparkTask() = default;
    DataWritingSparkTask(const DataWritingSparkTask &) = delete;
    DataWritingSparkTask &operator=(const DataWritingSparkTask &) = delete;
};
} // namespace lemo::execution::datasources::v2
