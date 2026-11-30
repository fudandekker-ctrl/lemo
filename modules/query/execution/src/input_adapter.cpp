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

// Spark 4.0.1 InputAdapter; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/input_adapter.hpp"

namespace lemo::execution {
std::any InputAdapter::do_execute_broadcast() const {
    return child()->do_execute_broadcast();
}
void InputAdapter::generate_tree_string(int32_t depth, LastChildren last, TreeStringAppend append,
        bool verbose, std::string, bool, int32_t max_fields, bool print_node_id, int32_t indent) const {
    child()->generate_tree_string(depth, std::move(last), std::move(append), verbose,
        "", false, max_fields, print_node_id, indent);
}
} // namespace lemo::execution
