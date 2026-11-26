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
#include "lemo/catalyst/plans/join_types.hpp"
#include <typeindex>

namespace lemo::catalyst {
namespace {
std::string lower_ascii(std::string text) {
    // Supported tokens are ASCII. Do not consult the process locale or trim.
    for (auto &c : text) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    return text;
}
std::string normalized_type(const std::string &text) {
    auto result = lower_ascii(text);
    result.erase(std::remove(result.begin(), result.end(), '_'), result.end());
    return result;
}
std::string joined(const std::vector<std::string> &values, const std::string &separator) {
    std::string result;
    bool first = true;
    for (const auto &value : values) { if (!first) result += separator; result += value; first = false; }
    return result;
}
std::string quoted_supported(const std::vector<std::string> &values) { return "'" + joined(values, "', '") + "'"; }
template<class Type> JoinType::Ptr singleton() {
    auto access = CurrentAccess::get();
    const std::string key = [] {
        if constexpr (std::is_same_v<Type, Inner>) return "join_type.inner";
        else if constexpr (std::is_same_v<Type, Cross>) return "join_type.cross";
        else if constexpr (std::is_same_v<Type, LeftOuter>) return "join_type.left_outer";
        else if constexpr (std::is_same_v<Type, RightOuter>) return "join_type.right_outer";
        else if constexpr (std::is_same_v<Type, FullOuter>) return "join_type.full_outer";
        else if constexpr (std::is_same_v<Type, LeftSemi>) return "join_type.left_semi";
        else if constexpr (std::is_same_v<Type, LeftAnti>) return "join_type.left_anti";
        else { static_assert(std::is_same_v<Type, LeftSingle>); return "join_type.left_single"; }
    }();
    return access.template host_service<Type>(key, [](PlanningOwnerAccess &owner) {
        return NodeFactory<Type>::make(owner);
    });
}
bool natural_supported(const JoinType &type) {
    return dynamic_cast<const Inner *>(&type) || dynamic_cast<const LeftOuter *>(&type) ||
        dynamic_cast<const RightOuter *>(&type) || dynamic_cast<const FullOuter *>(&type);
}
size_t combine(size_t left, size_t right) { return left ^ (right + (left << 6) + (left >> 2)); }
}
JoinTypeAnalysisError::JoinTypeAnalysisError(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters)
    : std::invalid_argument(condition + ": " + (parameters.count("typ") ? parameters.at("typ") : parameters.at("direction")) +
        "; supported: " + parameters.at("supported")), condition_(std::move(condition)), sql_state_(std::move(sql_state)), parameters_(std::move(parameters)) {}
bool JoinType::operator==(const JoinType &other) const { return typeid(*this) == typeid(other) && same_parameters(other); }
size_t JoinType::hash_code() const { return combine(std::type_index(typeid(*this)).hash_code(), parameter_hash()); }
const std::vector<std::string> &JoinType::supported() {
    static const std::vector<std::string> values{"inner", "outer", "full", "fullouter", "full_outer", "leftouter", "left", "left_outer",
        "rightouter", "right", "right_outer", "leftsemi", "left_semi", "semi", "leftanti", "left_anti", "anti", "cross"};
    return values;
}
JoinType::Ptr JoinType::parse(const std::string &type) {
    const auto token = normalized_type(type);
    if (token == "inner") return singleton<Inner>();
    if (token == "outer" || token == "full" || token == "fullouter") return singleton<FullOuter>();
    if (token == "leftouter" || token == "left") return singleton<LeftOuter>();
    if (token == "rightouter" || token == "right") return singleton<RightOuter>();
    if (token == "leftsemi" || token == "semi") return singleton<LeftSemi>();
    if (token == "leftanti" || token == "anti") return singleton<LeftAnti>();
    if (token == "cross") return singleton<Cross>();
    throw JoinTypeAnalysisError("UNSUPPORTED_JOIN_TYPE", "0A000", {{"typ", type}, {"supported", quoted_supported(supported())}});
}
ExistenceJoin::GCArgs ExistenceJoin::prepare(PlanningOwnerAccess &access, AttributePtr exists) {
    if (!exists) throw std::invalid_argument("null ExistenceJoin attribute");
    return {{access.member(exists)}};
}
ExistenceJoin::ExistenceJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : JoinType(access), fields_(std::move(args.fields)) {}
std::string ExistenceJoin::sql() const { throw std::logic_error("ExistenceJoin is an internal join type without SQL generation"); }
std::string ExistenceJoin::to_string() const { return "ExistenceJoin(" + exists()->simple_string() + ')'; }
bool ExistenceJoin::same_parameters(const JoinType &other) const { return exists()->fast_equals(*static_cast<const ExistenceJoin &>(other).exists()); }
size_t ExistenceJoin::parameter_hash() const { return exists()->hash_code(); }
NullableMarkJoin::GCArgs NullableMarkJoin::prepare(PlanningOwnerAccess &access, AttributePtr exists) {
    if (!exists || exists->data_type() != duckdb::LogicalType::BOOLEAN || !exists->nullable()) throw std::invalid_argument("null NullableMarkJoin attribute");
    return {{access.member(exists)}};
}
NullableMarkJoin::NullableMarkJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : JoinType(access), fields_(std::move(args.fields)) {}
std::string NullableMarkJoin::sql() const { throw std::logic_error("NullableMarkJoin is an internal join type without SQL generation"); }
std::string NullableMarkJoin::to_string() const { return "NullableMarkJoin(" + exists()->simple_string() + ')'; }
bool NullableMarkJoin::same_parameters(const JoinType &other) const { return exists()->fast_equals(*static_cast<const NullableMarkJoin &>(other).exists()); }
size_t NullableMarkJoin::parameter_hash() const { return exists()->hash_code(); }
NaturalJoin::GCArgs NaturalJoin::prepare(PlanningOwnerAccess &access, Ptr type) {
    if (!type || !natural_supported(*type)) throw std::invalid_argument("Unsupported natural join type " + (type ? type->to_string() : "null"));
    return {{access.member(type)}};
}
NaturalJoin::NaturalJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : JoinType(access), fields_(std::move(args.fields)) {}
bool NaturalJoin::same_parameters(const JoinType &other) const { return *type() == *static_cast<const NaturalJoin &>(other).type(); }
UsingJoin::GCArgs UsingJoin::prepare(PlanningOwnerAccess &access, Ptr type, std::vector<std::string> columns) {
    if (!type || !(natural_supported(*type) || dynamic_cast<const LeftSemi *>(&*type) || dynamic_cast<const LeftAnti *>(&*type) || dynamic_cast<const Cross *>(&*type)))
        throw std::invalid_argument("Unsupported using join type " + (type ? type->to_string() : "null"));
    return {{access.member(type), std::move(columns)}};
}
UsingJoin::UsingJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : JoinType(access), fields_(std::move(args.fields)) {}
std::string UsingJoin::to_string() const { return "UsingJoin(" + type()->to_string() + ", [" + joined(using_columns(), ", ") + "])"; }
bool UsingJoin::same_parameters(const JoinType &other) const {
    const auto &right = static_cast<const UsingJoin &>(other);
    return *type() == *right.type() && using_columns() == right.using_columns();
}
size_t UsingJoin::parameter_hash() const {
    auto result = type()->hash_code();
    for (const auto &column : using_columns()) result = combine(result, std::hash<std::string>{}(column));
    return result;
}
JoinType::Ptr LeftSemiOrAnti::unapply(const JoinType::Ptr &type) {
    return dynamic_cast<const LeftSemi *>((type ? &*type : nullptr)) || dynamic_cast<const LeftAnti *>((type ? &*type : nullptr)) ? type : JoinType::Ptr{};
}
JoinType::Ptr LeftExistence::unapply(const JoinType::Ptr &type) {
    return LeftSemiOrAnti::unapply(type) || dynamic_cast<const ExistenceJoin *>((type ? &*type : nullptr)) ? type : JoinType::Ptr{};
}
const std::vector<std::string> &LateralJoinType::supported() {
    static const std::vector<std::string> values{"inner", "leftouter", "left", "left_outer", "cross"}; return values;
}
JoinType::Ptr LateralJoinType::parse(const std::string &type) {
    const auto token = normalized_type(type);
    if (token == "inner") return singleton<Inner>();
    if (token == "leftouter" || token == "left") return singleton<LeftOuter>();
    if (token == "cross") return singleton<Cross>();
    throw JoinTypeAnalysisError("UNSUPPORTED_JOIN_TYPE", "0A000", {{"typ", type}, {"supported", quoted_supported(supported())}});
}
const std::vector<std::string> &AsOfJoinDirection::supported() {
    static const std::vector<std::string> values{"forward", "backward", "nearest"}; return values;
}
AsOfJoinDirection AsOfJoinDirection::parse(const std::string &direction) {
    const auto token = lower_ascii(direction);
    if (token == "forward") return Forward;
    if (token == "backward") return Backward;
    if (token == "nearest") return Nearest;
    throw JoinTypeAnalysisError("AS_OF_JOIN.UNSUPPORTED_DIRECTION", "42604", {{"direction", direction}, {"supported", quoted_supported(supported())}});
}
} // namespace lemo::catalyst
