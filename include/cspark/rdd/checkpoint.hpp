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
#include "cspark/rdd/rdd_base.hpp"
namespace cspark::rdd {
template<class T> class RDD;
template<class T> class CheckpointRDD;
enum class CheckpointState { Initialized, CheckpointingInProgress, Checkpointed };
// Shared state for all T; Spark's singleton checkpoint lock is not per template.
class CheckpointDataState {
public:
    virtual ~CheckpointDataState() = default;
    void checkpoint();
    bool is_checkpointed() const;
    RDDNode::Ptr checkpoint_rdd() const;
    RDDNode::PartitionSnapshot get_partitions() const;
protected:
    explicit CheckpointDataState(const std::shared_ptr<RDDNode> &);
    virtual RDDNode::Ptr do_checkpoint_node() = 0;
private:
    const std::weak_ptr<RDDNode> original_;
    CheckpointState state_ = CheckpointState::Initialized;
    RDDNode::Ptr checkpoint_rdd_;
};
template<class T> class RDDCheckpointData : public CheckpointDataState {
public:
    explicit RDDCheckpointData(const std::shared_ptr<RDD<T>> &rdd) : CheckpointDataState(rdd) {}
protected:
    virtual std::shared_ptr<CheckpointRDD<T>> do_checkpoint() = 0;
private:
    RDDNode::Ptr do_checkpoint_node() final { return do_checkpoint(); }
};
} // namespace cspark::rdd
