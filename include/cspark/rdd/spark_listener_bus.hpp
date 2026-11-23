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
// Spark 4.0.1 SparkListenerBus.scala dispatch, currently defined payload domain.
#pragma once
#include "cspark/rdd/listener_bus.hpp"
#include "cspark/rdd/spark_listener.hpp"
namespace cspark::scheduler {
class SparkListenerBus : public util::ListenerBus<SparkListenerInterface, SparkListenerEvent::Ptr> {
protected:
    void do_post_event(const ListenerPtr &listener, const SparkListenerEvent::Ptr &event) override {
        if (!event) throw std::invalid_argument("null listener event");
        if (auto resource = std::dynamic_pointer_cast<const SparkListenerResourceProfileAdded>(event))
            listener->on_resource_profile_added(*resource);
        else listener->on_other_event(*event);
    }
};
}
