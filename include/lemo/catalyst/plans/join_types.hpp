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
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"

namespace lemo::catalyst {
class JoinTypeAnalysisError;
template<> struct NativeQualification<JoinTypeAnalysisError> {
    static JoinTypeAnalysisError prepare(JoinTypeAnalysisError);
    static void validate(const JoinTypeAnalysisError &);
};

// C++ exception transport for the two join-type AnalysisException conditions.
// Keep source condition, SQLSTATE and named parameters for the query adapter.
class JoinTypeAnalysisError : public std::invalid_argument, public PlanningNativeError<JoinTypeAnalysisError> {
public:
    JoinTypeAnalysisError(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters);
    const auto &error_class() const { return condition_; }
    const auto &sql_state() const { return sql_state_; }
    const auto &parameters() const { return parameters_; }
private:
    std::string condition_, sql_state_;
    std::map<std::string, std::string> parameters_;
};
inline JoinTypeAnalysisError NativeQualification<JoinTypeAnalysisError>::prepare(JoinTypeAnalysisError value) { return value; }
// The exact error owns only standard native diagnostic text and containers.
inline void NativeQualification<JoinTypeAnalysisError>::validate(const JoinTypeAnalysisError &) {}

class JoinType : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const JoinType>;
    virtual ~JoinType() = default;
    virtual std::string sql() const = 0;
    virtual std::string to_string() const = 0;
    bool operator==(const JoinType &other) const;
    bool operator!=(const JoinType &other) const { return !(*this == other); }
    size_t hash_code() const;
    static Ptr parse(const std::string &type);
    static const std::vector<std::string> &supported();
protected:
    virtual bool same_parameters(const JoinType &) const { return true; }
    virtual size_t parameter_hash() const { return 0; }
private:
    explicit JoinType(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
    JoinType(const JoinType &) = delete;
    JoinType &operator=(const JoinType &) = delete;
    friend class InnerLike;
    friend class LeftOuter; friend class RightOuter; friend class FullOuter;
    friend class LeftSemi; friend class LeftAnti; friend class LeftSingle;
    friend class ExistenceJoin; friend class NullableMarkJoin; friend class NaturalJoin; friend class UsingJoin;
};
class InnerLike : public JoinType {
public:
    virtual bool explicit_cartesian() const = 0;
private:
    explicit InnerLike(PlanningOwnerAccess &access) noexcept : JoinType(access) {}
    friend class Inner; friend class Cross;
};
class Inner final : public InnerLike {
private:
    struct GCArgs {};
    friend struct NodeFactory<Inner>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    Inner(PlanningOwnerAccess &access, GCArgs &&) noexcept : InnerLike(access) {}
    bool explicit_cartesian() const override { return false; }
    std::string sql() const override { return "INNER"; }
    std::string to_string() const override { return "Inner"; }
};
class Cross final : public InnerLike {
private:
    struct GCArgs {};
    friend struct NodeFactory<Cross>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    Cross(PlanningOwnerAccess &access, GCArgs &&) noexcept : InnerLike(access) {}
    bool explicit_cartesian() const override { return true; }
    std::string sql() const override { return "CROSS"; }
    std::string to_string() const override { return "Cross"; }
};
#define LEMO_SIMPLE_JOIN_TYPE(Name, Sql) \
class Name final : public JoinType { \
private: \
    struct GCArgs {}; \
    friend struct NodeFactory<Name>; \
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; } \
public: \
    Name(PlanningOwnerAccess &access, GCArgs &&) noexcept : JoinType(access) {} \
    std::string sql() const override { return Sql; } \
    std::string to_string() const override { return #Name; } \
};
LEMO_SIMPLE_JOIN_TYPE(LeftOuter, "LEFT OUTER")
LEMO_SIMPLE_JOIN_TYPE(RightOuter, "RIGHT OUTER")
LEMO_SIMPLE_JOIN_TYPE(FullOuter, "FULL OUTER")
LEMO_SIMPLE_JOIN_TYPE(LeftSemi, "LEFT SEMI")
LEMO_SIMPLE_JOIN_TYPE(LeftAnti, "LEFT ANTI")
LEMO_SIMPLE_JOIN_TYPE(LeftSingle, "LEFT SINGLE")
#undef LEMO_SIMPLE_JOIN_TYPE
class ExistenceJoin final : public JoinType {
private:
    struct GCArgs { std::tuple<cppgc::Member<const Attribute>> fields; };
    friend struct NodeFactory<ExistenceJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, AttributePtr);
public:
    ExistenceJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    AttributePtr exists() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    std::string sql() const override;
    std::string to_string() const override;
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const Attribute>> fields_;
};
// Native SQL IN value result; unlike ExistenceJoin its UNKNOWN is observable.
class NullableMarkJoin final : public JoinType {
private:
    struct GCArgs { std::tuple<cppgc::Member<const Attribute>> fields; };
    friend struct NodeFactory<NullableMarkJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, AttributePtr);
public:
    NullableMarkJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    AttributePtr exists() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    std::string sql() const override;
    std::string to_string() const override;
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const Attribute>> fields_;
};
class NaturalJoin final : public JoinType {
private:
    struct GCArgs { std::tuple<cppgc::Member<const JoinType>> fields; };
    friend struct NodeFactory<NaturalJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
public:
    NaturalJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr type() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    std::string sql() const override { return "NATURAL " + type()->sql(); }
    std::string to_string() const override { return "NaturalJoin(" + type()->to_string() + ')'; }
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override { return type()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const JoinType>> fields_;
};
class UsingJoin final : public JoinType {
private:
    struct GCArgs { std::tuple<cppgc::Member<const JoinType>, std::vector<std::string>> fields; };
    friend struct NodeFactory<UsingJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, std::vector<std::string>);
public:
    UsingJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr type() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const auto &using_columns() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    std::string sql() const override { return "USING " + type()->sql(); }
    std::string to_string() const override;
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const JoinType>, std::vector<std::string>> fields_;
};
struct LeftExistence { static JoinType::Ptr unapply(const JoinType::Ptr &type); };
struct LeftSemiOrAnti { static JoinType::Ptr unapply(const JoinType::Ptr &type); };
struct LateralJoinType {
    static JoinType::Ptr parse(const std::string &type);
    static const std::vector<std::string> &supported();
};
class AsOfJoinDirection final {
public:
    enum class Kind { Forward, Backward, Nearest };
    explicit constexpr AsOfJoinDirection(Kind kind) : kind_(kind) {}
    bool operator==(AsOfJoinDirection other) const { return kind_ == other.kind_; }
    static AsOfJoinDirection parse(const std::string &direction);
    static const std::vector<std::string> &supported();
private:
    Kind kind_;
};
inline constexpr AsOfJoinDirection Forward{AsOfJoinDirection::Kind::Forward};
inline constexpr AsOfJoinDirection Backward{AsOfJoinDirection::Kind::Backward};
inline constexpr AsOfJoinDirection Nearest{AsOfJoinDirection::Kind::Nearest};
} // namespace lemo::catalyst
