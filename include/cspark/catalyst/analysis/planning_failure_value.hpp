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
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include <typeinfo>

namespace cspark::catalyst {
enum class PlanningFailureKind { Analysis, ExtendedAnalysis, Internal, UnsupportedResolver };

// Detached Origin fields: no shared ownership of the original diagnostic data.
struct PlanningFailureOriginValue {
    std::optional<int64_t> line, start_position, start_index, stop_index;
    std::optional<std::u16string> sql_text;
    std::optional<std::u16string> object_type, object_name;
    std::optional<std::vector<StackTraceElement>> stack_trace;
    std::optional<std::pair<std::u16string, std::u16string>> foreign_error_context;

    static PlanningFailureOriginValue capture(const Origin &origin) {
        PlanningFailureOriginValue value;
        value.line = origin.line;
        value.start_position = origin.start_position;
        value.start_index = origin.start_index;
        value.stop_index = origin.stop_index;
        if (origin.sql_text) value.sql_text = *origin.sql_text;
        value.object_type = origin.object_type;
        value.object_name = origin.object_name;
        if (origin.stack_trace) value.stack_trace = *origin.stack_trace;
        value.foreign_error_context = origin.foreign_error_context;
        return value;
    }
};

// Structured fields for composition into a future failure record. This is not
// a complete failure record: it cannot restore or rethrow the original dynamic
// exception, its cause, or an ExtendedAnalysisException's checked plan.
class PlanningFailureValue {
public:
    // Exact types only: unknown errors (including native bridge errors and
    // unregistered derived classes) require an explicit record-level policy.
    static std::optional<PlanningFailureValue> from_exception(const std::exception &error) {
        if (typeid(error) == typeid(ExtendedAnalysisException)) {
            return capture_analysis(PlanningFailureKind::ExtendedAnalysis,
                                    static_cast<const ExtendedAnalysisException &>(error));
        }
        if (typeid(error) == typeid(AnalysisException)) {
            return capture_analysis(PlanningFailureKind::Analysis,
                                    static_cast<const AnalysisException &>(error));
        }
        if (typeid(error) == typeid(CatalystInternalError)) {
            const auto &internal = static_cast<const CatalystInternalError &>(error);
            return PlanningFailureValue(PlanningFailureKind::Internal, internal.condition,
                internal.sql_state, {}, PlanningFailureOriginValue::capture(internal.origin), internal.what());
        }
        if (typeid(error) == typeid(ExplicitlyUnsupportedResolverFeature)) {
            return PlanningFailureValue(PlanningFailureKind::UnsupportedResolver, {}, {}, {}, {}, error.what());
        }
        return std::nullopt;
    }

    PlanningFailureKind kind() const { return kind_; }
    const std::string &condition() const { return condition_; }
    const std::string &sql_state() const { return sql_state_; }
    const std::map<std::string, std::string> &parameters() const { return parameters_; }
    const PlanningFailureOriginValue &origin() const { return origin_; }
    const std::string &get_simple_message() const { return simple_message_; }

private:
    static PlanningFailureValue capture_analysis(PlanningFailureKind kind, const AnalysisException &error) {
        return PlanningFailureValue(kind, error.condition, error.sql_state, error.parameters,
            PlanningFailureOriginValue::capture(error.origin), error.get_simple_message());
    }
    PlanningFailureValue(PlanningFailureKind kind, std::string condition, std::string sql_state,
        std::map<std::string, std::string> parameters, PlanningFailureOriginValue origin, std::string message)
        : kind_(kind), condition_(std::move(condition)), sql_state_(std::move(sql_state)),
          parameters_(std::move(parameters)), origin_(std::move(origin)), simple_message_(std::move(message)) {}
    PlanningFailureKind kind_;
    std::string condition_, sql_state_;
    std::map<std::string, std::string> parameters_;
    PlanningFailureOriginValue origin_;
    std::string simple_message_;
};
} // namespace cspark::catalyst
