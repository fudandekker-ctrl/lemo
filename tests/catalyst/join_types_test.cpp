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
#include "cspark/catalyst/plans/join_types.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F &&action, const std::string &text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
void parser_and_inner_like() {
    const std::vector<std::pair<std::string, std::string>> cases{
        {"inner", "INNER"}, {"outer", "FULL OUTER"}, {"full", "FULL OUTER"}, {"fullouter", "FULL OUTER"}, {"full_outer", "FULL OUTER"},
        {"leftouter", "LEFT OUTER"}, {"left", "LEFT OUTER"}, {"left_outer", "LEFT OUTER"},
        {"rightouter", "RIGHT OUTER"}, {"right", "RIGHT OUTER"}, {"right_outer", "RIGHT OUTER"},
        {"leftsemi", "LEFT SEMI"}, {"left_semi", "LEFT SEMI"}, {"semi", "LEFT SEMI"},
        {"leftanti", "LEFT ANTI"}, {"left_anti", "LEFT ANTI"}, {"anti", "LEFT ANTI"}, {"cross", "CROSS"}};
    check(cases.size() == JoinType::supported().size(), "every source supported alias is covered");
    for (size_t i = 0; i < cases.size(); ++i) {
        const auto &[name, sql] = cases[i];
        check(JoinType::supported()[i] == name && JoinType::parse(name)->sql() == sql, "supported order and normalization");
    }
    check(*JoinType::parse("LeFt_OuTeR") == LeftOuter() && *JoinType::parse("in_n_er") == Inner(), "locale-independent case/underscore normalization");
    auto inner = JoinType::parse("inner"), cross = JoinType::parse("cross");
    check(dynamic_cast<const InnerLike *>(inner.get()) && !dynamic_cast<const InnerLike *>(inner.get())->explicit_cartesian(), "Inner implicit cartesian marker");
    check(dynamic_cast<const InnerLike *>(cross.get())->explicit_cartesian(), "Cross explicit cartesian marker");
    check(!dynamic_cast<const InnerLike *>(JoinType::parse("left").get()) && *inner != *cross, "outer is not InnerLike and Inner differs from Cross");
    check(JoinType::parse("left") == JoinType::parse("LEFT_OUTER"), "case-object aliases share singleton");
    check(LeftSingle().sql() == "LEFT SINGLE", "internal LeftSingle retained");
    for (const auto &invalid : {"unknown", " inner", "inner ", "leftsingle", "natural", "right semi", ""}) {
        bool caught = false;
        try { JoinType::parse(invalid); }
        catch (const JoinTypeAnalysisError &error) {
            caught = error.error_class() == "UNSUPPORTED_JOIN_TYPE" && error.sql_state() == "0A000" && error.parameters().at("typ") == invalid &&
                error.parameters().at("supported").find("'inner', 'outer', 'full'") == 0;
        }
        check(caught, "unsupported errors retain condition, state, input and supported list");
    }
}
void wrappers_and_existence() {
    auto inner = JoinType::parse("inner"), cross = JoinType::parse("cross");
    for (const auto &name : {"inner", "left", "right", "full"}) check(NaturalJoin(JoinType::parse(name)).sql() == "NATURAL " + JoinType::parse(name)->sql(), "NaturalJoin allowed types");
    for (const auto &name : {"cross", "semi", "anti"}) rejects([&] { NaturalJoin value(JoinType::parse(name)); }, "Unsupported natural join type");
    rejects([&] { NaturalJoin value(std::make_shared<LeftSingle>()); }, "Unsupported natural join type");
    for (const auto &name : {"inner", "left", "right", "full", "semi", "anti", "cross"}) check(UsingJoin(JoinType::parse(name), {"a"}).sql() == "USING " + JoinType::parse(name)->sql(), "UsingJoin allowed types");
    rejects([&] { UsingJoin value(std::make_shared<LeftSingle>(), {}); }, "Unsupported using join type");
    rejects([&] { UsingJoin value(std::make_shared<NaturalJoin>(inner), {}); }, "Unsupported using join type");
    check(UsingJoin(inner, {"a", "b"}).to_string() == "UsingJoin(Inner, [a, b])", "source UsingJoin diagnostic");
    check(UsingJoin(inner, {"", "b"}).to_string() == "UsingJoin(Inner, [, b])", "descriptor preserves unvalidated column strings");
    UsingJoin ordered(inner, {"b", "a", "a"}), equal(JoinType::parse("INNER"), {"b", "a", "a"}), reordered(inner, {"a", "b", "a"});
    check(ordered == equal && ordered.hash_code() == equal.hash_code() && ordered != reordered, "UsingJoin identity retains ordered, duplicate columns");
    check(NaturalJoin(inner) == NaturalJoin(JoinType::parse("inner")) && NaturalJoin(inner) != NaturalJoin(JoinType::parse("left")), "NaturalJoin type payload equality");
    auto attribute = std::make_shared<AttributeReference>("exists", duckdb::LogicalType::BOOLEAN);
    auto existence = std::make_shared<ExistenceJoin>(attribute);
    check(existence->exists() == attribute && *existence == ExistenceJoin(attribute), "existence Attribute payload");
    check(existence->hash_code() == ExistenceJoin(attribute).hash_code(), "equal existence payload hash");
    check(*existence != ExistenceJoin(attribute->with_name("renamed")), "existence payload uses structural attribute equality");
    rejects([&] { existence->sql(); }, "without SQL generation");
    for (const auto &name : {"semi", "anti"}) {
        auto type = JoinType::parse(name);
        check(LeftExistence::unapply(type) == type && LeftSemiOrAnti::unapply(type) == type, "semi/anti extractors preserve input object");
    }
    check(LeftExistence::unapply(existence) == existence && !LeftSemiOrAnti::unapply(existence), "existence differs from semi/anti");
    check(!LeftExistence::unapply(inner) && !LeftExistence::unapply(std::make_shared<LeftSingle>()) && !LeftExistence::unapply(cross), "unrelated join types rejected by extractor");
}
void lateral_and_asof() {
    for (const auto &name : LateralJoinType::supported()) check(*LateralJoinType::parse(name) == *JoinType::parse(name), "Lateral accepted type identity");
    for (const auto &name : {"right", "full", "semi", "anti"}) {
        bool rejected = false;
        try { LateralJoinType::parse(name); } catch (const JoinTypeAnalysisError &error) {
            rejected = error.parameters().at("supported") == "'inner', 'leftouter', 'left', 'left_outer', 'cross'" && error.sql_state() == "0A000";
        }
        check(rejected, "Lateral parser must report its narrower supported list");
    }
    check(AsOfJoinDirection::parse("FORWARD") == Forward && AsOfJoinDirection::parse("BackWard") == Backward && AsOfJoinDirection::parse("nearest") == Nearest, "AsOf direction matching");
    for (const auto &name : {"unknown", "back_ward", " nearest"}) {
        bool rejected = false;
        try { AsOfJoinDirection::parse(name); } catch (const JoinTypeAnalysisError &error) {
            rejected = error.error_class() == "AS_OF_JOIN.UNSUPPORTED_DIRECTION" && error.sql_state() == "42604" && error.parameters().at("direction") == name &&
                error.parameters().at("supported") == "'forward', 'backward', 'nearest'";
        }
        check(rejected, "direction parsing does not remove underscores or trim");
    }
}
}
int main() {
    try { parser_and_inner_like(); wrappers_and_existence(); lateral_and_asof(); std::cout << "Join type contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
