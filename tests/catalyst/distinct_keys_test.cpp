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
#include "cspark/catalyst/plans/logical/detail/distinct_key_helpers.hpp"
#include <atomic>
#include <iostream>
#include <thread>

namespace cspark::catalyst {
class KeyPlan final : public LogicalPlanDistinctKeys<KeyPlan> {
public:
    explicit KeyPlan(DistinctKeys keys) : keys(std::move(keys)) {}
    DistinctKeys keys;
    mutable std::atomic<int> calls{0};
    mutable std::atomic<bool> fail{false};
};
template<> class DistinctKeyVisitor<KeyPlan> {
public:
    static DistinctKeys visit(const KeyPlan &plan, const DistinctKeyOptions &) {
        ++plan.calls;
        if (plan.fail.exchange(false)) throw std::runtime_error("key inference failed");
        return plan.keys;
    }
};
}
namespace {
using namespace cspark::catalyst;
using namespace cspark::catalyst::detail;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
class Probe final : public UnaryExpression {
public:
    Probe(Expr child, bool random = false) : UnaryExpression(std::move(child)), random_(random) {}
    bool nullable() const override { return child()->nullable(); }
    bool deterministic() const override { return !random_ && child()->deterministic(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "Probe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override { return random_ == dynamic_cast<const Probe &>(other).random_; }
    size_t parameter_hash() const override { return random_; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Probe>(children.at(0), random_); }
private:
    bool random_;
};
void minimal_key_sets() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto c = std::make_shared<AttributeReference>("c", duckdb::LogicalType::INTEGER);
    const ExpressionSet ab({a, b}), ac({a, c}), only_a({a}), only_c({c});
    DistinctKeys keys{ab, ac};
    check(add_distinct_key(keys, only_a) == DistinctKeys{only_a}, "adding subset removes all supersets");
    check(add_distinct_key(keys, ExpressionSet({a, b, c})) == keys, "existing subset makes new key redundant");
    check(add_distinct_key(keys, ab) == keys, "duplicate does not grow key set");
    check(add_distinct_key(DistinctKeys{only_a}, only_c).size() == 2, "incomparable keys retained");
    const auto one_row = add_distinct_key(keys, ExpressionSet{});
    check(one_row.size() == 1 && one_row.count(ExpressionSet{}), "empty grouping key represents at most one row");
    check(add_distinct_key(one_row, ab) == one_row, "empty key dominates every nonempty key");
    check(DistinctKeys{}.empty() && !one_row.empty(), "no uniqueness information differs from empty grouping key");
    check(DistinctKeys{ab, ExpressionSet({b, a, a})}.size() == 1, "canonical key-set hashing is order independent");
}
void projection_and_aliases() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto c = std::make_shared<AttributeReference>("c", duckdb::LogicalType::INTEGER);
    auto d = std::make_shared<Alias>(a, "aliased_a");
    auto e = std::make_shared<Alias>(b, "aliased_b");
    const ExpressionSet ab({a, b});
    check(project_distinct_keys({ab}, {a}).empty(), "dropping part of composite key destroys uniqueness proof");
    check(project_distinct_keys({ab}, {a, b, c}) == DistinctKeys{ab}, "complete original key survives projection");
    check(project_distinct_keys({ab}, {a, b, d, e}) == DistinctKeys{ab, ExpressionSet({d->to_attribute(), e->to_attribute()})},
        "original and fully aliased keys both survive");
    check(project_distinct_keys({ab}, {a, e}) == DistinctKeys{ExpressionSet({a, e->to_attribute()})}, "partial aliases rewrite a composite key");
    check(project_distinct_keys({ExpressionSet{}}, {}) == DistinctKeys{ExpressionSet{}}, "global aggregate empty key survives empty projection");
    check(project_distinct_keys({}, {a, b}).empty(), "projection cannot invent uniqueness");
    auto cosmetic = a->with_name("renamed")->with_nullability(false);
    auto cosmetic_alias = std::make_shared<Alias>(cosmetic, "alias");
    check(project_distinct_keys({ExpressionSet({a})}, {cosmetic_alias}) == DistinctKeys{ExpressionSet({cosmetic_alias->to_attribute()})},
        "alias matching uses canonical expression identity");
    auto unrelated = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    check(project_distinct_keys({ExpressionSet({a})}, {unrelated}).empty(), "same spelling with another ExprId is not a key");
    auto last_alias = std::make_shared<Alias>(a, "last_alias");
    check(project_distinct_keys({ExpressionSet({a})}, {d, last_alias}) == DistinctKeys{ExpressionSet({last_alias->to_attribute()})},
        "duplicate aliases use source map's last representative; no invented alias combinations");
    auto f = std::make_shared<Probe>(a);
    auto alias_f = std::make_shared<Alias>(std::make_shared<Probe>(a), "f");
    check(project_distinct_keys({ExpressionSet({f, b})}, {alias_f, b}) == DistinctKeys{ExpressionSet({alias_f->to_attribute(), b})},
        "deterministic expression key can be projected through canonical alias");
    auto random = std::make_shared<Probe>(a, true);
    auto alias_random = std::make_shared<Alias>(random, "random");
    check(project_distinct_keys({ExpressionSet({random})}, {alias_random}).empty(), "nondeterministic alias cannot establish uniqueness");
    check(project_distinct_keys({ExpressionSet({f})}, {d}).empty(), "nested alias rewrite alone does not make expression a projected attribute");
}
void lazy_configuration_and_retry() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    const DistinctKeys keys{ExpressionSet({a})};
    const DistinctKeyOptions enabled{}, disabled{false};
    KeyPlan off(keys);
    check(off.calls == 0 && off.distinct_keys(disabled).empty() && off.calls == 0, "disabled propagation does not invoke visitor");
    check(off.distinct_keys(enabled).empty() && off.calls == 0, "lazy disabled value stays empty after config change");
    KeyPlan on(keys);
    check(on.distinct_keys(enabled) == keys && on.distinct_keys(disabled) == keys && on.calls == 1, "first successful enabled call determines lazy value");
    KeyPlan failing(keys); failing.fail = true;
    bool failed = false;
    try { failing.distinct_keys(enabled); } catch (const std::runtime_error &) { failed = true; }
    check(failed && failing.calls == 1, "visitor error is propagated");
    check(failing.distinct_keys(disabled).empty() && failing.calls == 1, "failed lazy initialization retries with current config");
    KeyPlan concurrent(keys);
    std::vector<std::thread> threads;
    std::atomic<int> correct{0};
    for (int i = 0; i < 16; ++i) threads.emplace_back([&] { if (concurrent.distinct_keys(enabled) == keys) ++correct; });
    for (auto &thread : threads) thread.join();
    check(correct == 16 && concurrent.calls == 1, "Scala lazy val publishes one computation to all readers");
}
}
int main() {
    try { minimal_key_sets(); projection_and_aliases(); lazy_configuration_and_retry(); std::cout << "Distinct-key foundation contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
