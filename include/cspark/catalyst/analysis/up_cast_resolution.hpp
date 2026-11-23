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
#include "cspark/catalyst/expressions/cast.hpp"
#include <functional>
namespace cspark::catalyst {
class UpCastResolution {
public:
    struct NativeBindings {
        // nullopt is an unported/unproven type domain, not a negative verdict.
        std::function<std::optional<bool>(const duckdb::LogicalType &, const duckdb::LogicalType &)> can_up_cast;
        std::function<std::shared_ptr<const Cast>(const std::shared_ptr<const Cast> &)> bind_cast;
    };
    explicit UpCastResolution(NativeBindings bindings, bool legacy_loose_upcast = false);
    Expression::Ptr resolve(const std::shared_ptr<const UpCast> &) const;
private:
    const NativeBindings bindings_;
    const bool legacy_loose_upcast_;
};
} // namespace cspark::catalyst
