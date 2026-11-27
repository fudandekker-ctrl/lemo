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

// Spark 4.0.1 InputRDDCodegen, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/input_rdd_codegen.hpp"
namespace lemo::execution {
CodegenSupport::InputRDDs InputRDDCodegen::input_rdds() const {
    // Source inputRDD :: Nil: do not substitute Nil, filter null, cache the
    // getter or evaluate projection/metrics while assembling the sequence.
    return {input_rdd()};
}
std::string InputRDDCodegen::do_produce(Context &) const {
    throw std::logic_error("InputRDDCodegen.doProduce is not implemented (definition-only translation)");
}
} // namespace lemo::execution
