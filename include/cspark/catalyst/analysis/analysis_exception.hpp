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
#include "cspark/catalyst/trees/origin.hpp"
#include "cspark/catalyst/analysis/planning_failure.hpp"
#include <exception>
#include <map>
#include <stdexcept>
#include <typeinfo>
#include <type_traits>
namespace cspark::catalyst {
// C++ transport of source AnalysisException identity and source location.
// Diagnostic rendering does not implement a second SQL computation domain.
class AnalysisException : public std::runtime_error, public PlanningFailureSource {
public:
    AnalysisException(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters,
                      Origin origin, std::string message)
        : std::runtime_error(std::move(message)), condition(std::move(condition)), sql_state(std::move(sql_state)),
          parameters(std::move(parameters)), origin(std::move(origin)) {}
    AnalysisException(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters,
                      Origin origin, std::string message, std::exception_ptr cause);
    AnalysisException(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters,
                      Origin origin, std::string message, PlanningFailureHandle cause)
        : std::runtime_error(std::move(message)), condition(std::move(condition)), sql_state(std::move(sql_state)),
          parameters(std::move(parameters)), origin(std::move(origin)), cause(std::move(cause)) {}
    explicit AnalysisException(PlanningFailureHandle);
    bool is_exact_failure_source() const noexcept override;
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &) const override;
    const std::string condition, sql_state;
    const std::map<std::string, std::string> parameters;
    const Origin origin;
    // External native handle. Internal planning state stores its record Member.
    const PlanningFailureHandle cause;
    std::string get_simple_message() const { return what(); }
    const PlanningFailureHandle &failure() const noexcept { return failure_; }
protected:
    // Only an exact, explicitly adapted leaf supplies its capture-free replay.
    // Fields are read from this object; the exception itself is never sliced.
    template<class Exact> PlanningFailure::Ptr capture_exact(execution::PlanningOwnerAccess &access) const {
        static_assert(std::is_base_of_v<AnalysisException, Exact>, "analysis replay must preserve its exception hierarchy");
        if (typeid(*this) != typeid(Exact)) throw std::bad_cast();
        return capture_with_adapter(access, {PlanningFailureKind::Analysis,
            +[](PlanningFailureHandle handle) { throw Exact(std::move(handle)); }});
    }
    PlanningFailure::Ptr capture_with_adapter(execution::PlanningOwnerAccess &, PlanningFailureAdapter) const;
private:
    PlanningFailureHandle failure_;
};
class CatalystInternalError : public std::logic_error, public PlanningFailureSource {
public:
    CatalystInternalError(std::string message, Origin origin) : std::logic_error(std::move(message)), origin(std::move(origin)) {}
    explicit CatalystInternalError(PlanningFailureHandle);
    bool is_exact_failure_source() const noexcept override;
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &) const override;
    const std::string condition = "INTERNAL_ERROR", sql_state = "XX000";
    const Origin origin;
    const PlanningFailureHandle &failure() const noexcept { return failure_; }
private:
    PlanningFailureHandle failure_;
};
} // namespace cspark::catalyst
