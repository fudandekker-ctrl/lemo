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
// C++ adaptation of Spark 4.0.1 adaptive/AdjustShuffleExchangePosition.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/adjust_shuffle_exchange_position.hpp"
#include "lemo/execution/objects.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
namespace lemo::execution::adaptive {
AdjustShuffleExchangePosition::Ptr AdjustShuffleExchangePosition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("AdjustShuffleExchangePosition requires a physical plan");
    auto access = catalyst::CurrentAccess::get();
    if (auto shuffle = access.cast<const exchange::ShuffleExchangeLike>(plan))
        if (auto object = access.cast<const DeserializeToObjectExec>(shuffle->child()))
            return object->with_new_children({shuffle->with_new_children({object->child()})});
    return plan;
}
} // namespace lemo::execution::adaptive
