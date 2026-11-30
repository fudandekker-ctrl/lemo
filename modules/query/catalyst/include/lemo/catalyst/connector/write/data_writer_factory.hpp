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

// Spark 4.0.1 DataWriterFactory.java; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <cstdint>
#include <memory>

// Nominal runtime result domain only: no InternalRow representation, generic
// value layer, DataWriter implementation, planning qualification or wire format.
namespace lemo::catalyst { class InternalRow; }
namespace lemo::connector {
template<class T> class DataWriter;
// Source Serializable factory interface; actual transport belongs to its owner.
// This runtime interface is not a planning object and retains no planning graph.
class DataWriterFactory {
public:
    virtual ~DataWriterFactory() = default;
    virtual std::shared_ptr<DataWriter<catalyst::InternalRow>> create_writer(int32_t partition_id, int64_t task_id) = 0;
};
} // namespace lemo::connector
