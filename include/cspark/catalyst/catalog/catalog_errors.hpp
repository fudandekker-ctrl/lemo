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
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
class CatalogNotFoundException;
template<> struct NativeQualification<CatalogNotFoundException> {
    static CatalogNotFoundException prepare(CatalogNotFoundException);
    static void validate(const CatalogNotFoundException &);
};
// Source CatalogNotFoundException is a SparkException, not AnalysisException.
class CatalogNotFoundException : public NameResolutionError {
public:
    explicit CatalogNotFoundException(const std::string &name);
    bool is_exact_native_type() const noexcept override {
        return PlanningNativeErrorAdapter<CatalogNotFoundException>::is_exact(*this);
    }
    void validate_native_error() const override {
        PlanningNativeErrorAdapter<CatalogNotFoundException>::validate(*this);
    }
};
inline CatalogNotFoundException NativeQualification<CatalogNotFoundException>::prepare(CatalogNotFoundException value) { return value; }
// No extra fields beyond the base's standard native diagnostic strings/maps.
inline void NativeQualification<CatalogNotFoundException>::validate(const CatalogNotFoundException &) {}
class Identifier;
class NoSuchTableException : public AnalysisException {
public:
    bool is_exact_failure_source() const noexcept override { return typeid(*this) == typeid(NoSuchTableException); }
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &access) const override {
        return capture_exact<NoSuchTableException>(access);
    }
    using AnalysisException::AnalysisException;
    explicit NoSuchTableException(const std::vector<std::string> &parts)
        : AnalysisException("TABLE_OR_VIEW_NOT_FOUND", "42P01", {{"relationName", quote_resolution_name(parts)}},
            Origin{}, "Table or view not found: " + quote_resolution_name(parts)) {}
    NoSuchTableException(const std::string &db, const std::string &table)
        : NoSuchTableException(std::vector<std::string>{db, table}) {}
    explicit NoSuchTableException(const Identifier &);
};
class NoSuchFunctionException : public AnalysisException {
public:
    bool is_exact_failure_source() const noexcept override { return typeid(*this) == typeid(NoSuchFunctionException); }
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &access) const override {
        return capture_exact<NoSuchFunctionException>(access);
    }
    using AnalysisException::AnalysisException;
    NoSuchFunctionException(const std::string &db, const std::string &function)
        : AnalysisException("ROUTINE_NOT_FOUND", "42883", {{"routineName", quote_resolution_name({db, function})}},
            Origin{}, "Routine not found: " + quote_resolution_name({db, function})) {}
    explicit NoSuchFunctionException(const Identifier &);
};
class NoSuchDatabaseException : public AnalysisException {
public:
    bool is_exact_failure_source() const noexcept override { return typeid(*this) == typeid(NoSuchDatabaseException); }
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &access) const override {
        return capture_exact<NoSuchDatabaseException>(access);
    }
    using AnalysisException::AnalysisException;
};
class NoSuchNamespaceException : public NoSuchDatabaseException {
public:
    bool is_exact_failure_source() const noexcept override { return typeid(*this) == typeid(NoSuchNamespaceException); }
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &access) const override {
        return capture_exact<NoSuchNamespaceException>(access);
    }
    explicit NoSuchNamespaceException(PlanningFailureHandle handle) : NoSuchDatabaseException(std::move(handle)) {}
    explicit NoSuchNamespaceException(const std::vector<std::string> &parts)
        : NoSuchDatabaseException("SCHEMA_NOT_FOUND", "42704", {{"schemaName", quote_resolution_name(parts)}},
                                  Origin{}, "Schema not found: " + quote_resolution_name(parts)) {}
};
} // namespace cspark::catalyst
