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
#include "cspark/catalyst/expressions/named_expression.hpp"

namespace cspark::catalyst {
// C++ exception transport for the two join-type AnalysisException conditions.
// Keep source condition, SQLSTATE and named parameters for the query adapter.
class JoinTypeAnalysisError : public std::invalid_argument {
public:
    JoinTypeAnalysisError(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters);
    const auto &error_class() const { return condition_; }
    const auto &sql_state() const { return sql_state_; }
    const auto &parameters() const { return parameters_; }
private:
    std::string condition_, sql_state_;
    std::map<std::string, std::string> parameters_;
};
class JoinType {
public:
    using Ptr = std::shared_ptr<const JoinType>;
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
    JoinType() = default;
    JoinType(const JoinType &) = delete;
    JoinType &operator=(const JoinType &) = delete;
    friend class InnerLike;
    friend class LeftOuter; friend class RightOuter; friend class FullOuter;
    friend class LeftSemi; friend class LeftAnti; friend class LeftSingle;
    friend class ExistenceJoin; friend class NaturalJoin; friend class UsingJoin;
};
class InnerLike : public JoinType {
public:
    virtual bool explicit_cartesian() const = 0;
private:
    InnerLike() = default;
    friend class Inner; friend class Cross;
};
class Inner final : public InnerLike {
public:
    bool explicit_cartesian() const override { return false; }
    std::string sql() const override { return "INNER"; }
    std::string to_string() const override { return "Inner"; }
};
class Cross final : public InnerLike {
public:
    bool explicit_cartesian() const override { return true; }
    std::string sql() const override { return "CROSS"; }
    std::string to_string() const override { return "Cross"; }
};
#define CSPARK_SIMPLE_JOIN_TYPE(Name, Sql) \
class Name final : public JoinType { \
public: \
    std::string sql() const override { return Sql; } \
    std::string to_string() const override { return #Name; } \
};
CSPARK_SIMPLE_JOIN_TYPE(LeftOuter, "LEFT OUTER")
CSPARK_SIMPLE_JOIN_TYPE(RightOuter, "RIGHT OUTER")
CSPARK_SIMPLE_JOIN_TYPE(FullOuter, "FULL OUTER")
CSPARK_SIMPLE_JOIN_TYPE(LeftSemi, "LEFT SEMI")
CSPARK_SIMPLE_JOIN_TYPE(LeftAnti, "LEFT ANTI")
CSPARK_SIMPLE_JOIN_TYPE(LeftSingle, "LEFT SINGLE")
#undef CSPARK_SIMPLE_JOIN_TYPE
class ExistenceJoin final : public JoinType {
public:
    explicit ExistenceJoin(AttributePtr exists);
    const AttributePtr &exists() const { return exists_; }
    std::string sql() const override;
    std::string to_string() const override;
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override;
private:
    const AttributePtr exists_;
};
class NaturalJoin final : public JoinType {
public:
    explicit NaturalJoin(Ptr type);
    const Ptr &type() const { return type_; }
    std::string sql() const override { return "NATURAL " + type_->sql(); }
    std::string to_string() const override { return "NaturalJoin(" + type_->to_string() + ')'; }
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override { return type_->hash_code(); }
private:
    const Ptr type_;
};
class UsingJoin final : public JoinType {
public:
    UsingJoin(Ptr type, std::vector<std::string> using_columns);
    const Ptr &type() const { return type_; }
    const auto &using_columns() const { return using_columns_; }
    std::string sql() const override { return "USING " + type_->sql(); }
    std::string to_string() const override;
protected:
    bool same_parameters(const JoinType &) const override;
    size_t parameter_hash() const override;
private:
    const Ptr type_;
    const std::vector<std::string> using_columns_;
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
} // namespace cspark::catalyst
