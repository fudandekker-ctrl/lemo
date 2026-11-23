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
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
using Ptr = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Extract = ExtractFiltersAndInnerJoins;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
Ptr source(const char *name) {
    return std::make_shared<SubqueryAlias>(name, std::make_shared<Project>(
        Project::ProjectList{std::make_shared<Alias>(Literal::true_literal(), name)},
        std::make_shared<OneRowRelation>()));
}
Ptr join(Ptr l, Ptr r, JoinType::Ptr type = std::make_shared<Inner>(),
         std::optional<Expr> condition = {}, JoinHint hint = JoinHint::NONE) {
    return std::make_shared<Join>(std::move(l), std::move(r), std::move(type), std::move(condition), hint);
}
Ptr filter(Expr e, Ptr child) { return std::make_shared<Filter>(std::move(e), std::move(child)); }
Expr both(Expr a, Expr b) { return std::make_shared<And>(std::move(a), std::move(b)); }
void expect(Ptr plan, std::vector<Ptr> inputs, std::vector<bool> cross, Expression::Children predicates) {
    const auto result = Extract::unapply(plan);
    check(result.has_value() && result->inputs.size() == inputs.size(), "extraction arity");
    check(result->conditions == predicates, "bottom-up predicate order and original identities");
    for (size_t i = 0; i < inputs.size(); ++i) {
        check(result->inputs[i].first == inputs[i], "original left-deep input order");
        check(result->inputs[i].second->explicit_cartesian() == cross[i], "Inner/Cross provenance");
    }
}
void source_join_cases() {
    auto x = source("x"), y = source("y"), z = source("z");
    auto p = x->output()[0], q = y->output()[0], r = z->output()[0];
    check(!Extract::unapply(x) && !Extract::unapply(filter(p, x)), "source and non-join Filter do not match");
    expect(join(x, y), {x, y}, {false, false}, {});
    expect(join(x, y, std::make_shared<Inner>(), p), {x, y}, {false, false}, {p});
    expect(filter(p, join(x, y)), {x, y}, {false, false}, {p});
    expect(join(join(x, y), z), {x, y, z}, {false, false, false}, {});
    expect(join(filter(p, join(x, y)), z), {x, y, z}, {false, false, false}, {p});
    auto right = join(x, z);
    expect(join(join(x, y), right), {x, y, right}, {false, false, false}, {});
    expect(filter(p, join(join(x, y), right)), {x, y, right}, {false, false, false}, {p});
    expect(join(x, y, std::make_shared<Cross>()), {x, y}, {true, true}, {});
    expect(join(join(x, y, std::make_shared<Cross>()), z, std::make_shared<Cross>()),
           {x, y, z}, {true, true, true}, {});
    expect(join(join(x, y, std::make_shared<Cross>(), p), z, std::make_shared<Cross>()),
           {x, y, z}, {true, true, true}, {p});
    expect(join(join(x, y, std::make_shared<Inner>(), p), z, std::make_shared<Cross>()),
           {x, y, z}, {false, false, true}, {p});
    expect(join(join(x, y, std::make_shared<Cross>(), p), z),
           {x, y, z}, {true, true, false}, {p});
    auto left = filter(both(q, q), join(x, y, std::make_shared<Inner>(), both(p, p)));
    expect(filter(both(r, p), join(left, z, std::make_shared<Inner>(), q)),
           {x, y, z}, {false, false, false}, {p, p, q, q, q, r, p});
}
class Flagged final : public UnaryExpression {
public:
    Flagged(Ptr child, bool stable, bool broken = false)
        : UnaryExpression(std::move(child)), stable_(stable), broken_(broken) {}
    bool deterministic() const override {
        if (broken_) throw std::runtime_error("determinism fact unavailable");
        return stable_;
    }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "PatternFactsFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &f = static_cast<const Flagged &>(e);
        return stable_ == f.stable_ && broken_ == f.broken_;
    }
    size_t parameter_hash() const override { return stable_ | (broken_ << 1); }
    Ptr copy_with_children(Children children) const override {
        return std::make_shared<Flagged>(children.at(0), stable_, broken_);
    }
private:
    const bool stable_, broken_;
};
void boundaries() {
    auto x = source("x"), y = source("y"), z = source("z");
    auto p = x->output()[0];
    for (const auto &hint : {JoinHint{HintInfo{BROADCAST}, {}}, JoinHint{{}, HintInfo{}},
                             JoinHint{HintInfo{}, {}}}) {
        auto hinted = join(x, y, std::make_shared<Inner>(), p, hint);
        check(!Extract::unapply(hinted) && !Extract::unapply(filter(p, hinted)), "any present hint stops root match");
        expect(join(hinted, z), {hinted, z}, {false, false}, {});
        auto filtered = filter(p, hinted);
        expect(join(filtered, z, std::make_shared<Cross>()), {filtered, z}, {true, true}, {});
    }
    for (JoinType::Ptr type : {JoinType::Ptr(std::make_shared<LeftOuter>()),
                              JoinType::Ptr(std::make_shared<LeftSemi>()),
                              JoinType::Ptr(std::make_shared<LeftAnti>()),
                              JoinType::Ptr(std::make_shared<LeftSingle>())}) {
        auto opaque = join(x, y, type, p);
        expect(opaque, {opaque}, {false}, {}); // Source unapply accepts non-inner Join roots.
        check(!Extract::unapply(filter(p, opaque)), "Filter over non-inner Join does not match");
        expect(join(opaque, z, std::make_shared<Cross>()), {opaque, z}, {true, true}, {});
    }
    auto hidden = filter(p, filter(p, join(x, y)));
    check(!Extract::unapply(hidden), "only immediately adjacent Filter/Join matches");
    auto unstable = std::make_shared<Flagged>(p, false);
    expect(filter(unstable, join(x, y)), {x, y}, {false, false}, {unstable});
    auto project = std::make_shared<Project>(Project::ProjectList{p}, join(x, y));
    check(!Extract::unapply(project), "extractor does not peel Project or aliases");
    auto manual = Extract::flatten_join(x, std::make_shared<Cross>());
    check(manual.inputs.size() == 1 && manual.inputs[0].second->explicit_cartesian(), "explicit fallback parent type");
}
void deterministic_prefix() {
    auto base = source("base");
    auto p = base->output()[0];
    auto unstable = std::make_shared<Flagged>(p, false);
    auto throwing = std::make_shared<Flagged>(p, true);
    auto broken = std::make_shared<Flagged>(p, true, true);
    auto project = [&](Expr e, Ptr child) -> Ptr {
        return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e, "out")}, child);
    };
    using Pattern = NodeWithOnlyDeterministicProjectAndFilter;
    check(Pattern::unapply(filter(p, project(p, base))) == base, "strip mixed deterministic prefix");
    check(Pattern::unapply(project(throwing, base)) == base, "source tests determinism, not throwability");
    auto stop_filter = filter(unstable, base);
    auto stop_project = project(unstable, base);
    check(Pattern::unapply(project(p, stop_filter)) == stop_filter, "stop exactly at nondeterministic Filter");
    check(Pattern::unapply(filter(p, stop_project)) == stop_project, "stop exactly at nondeterministic Project");
    auto empty = std::make_shared<Project>(Project::ProjectList{}, base);
    check(Pattern::unapply(empty) == base, "empty Project is deterministic");
    auto short_circuit = std::make_shared<Project>(Project::ProjectList{
        std::make_shared<Alias>(unstable, "unstable"), std::make_shared<Alias>(broken, "broken")}, base);
    check(Pattern::unapply(short_circuit) == short_circuit, "preserve forall short circuit");
    try { Pattern::unapply(filter(broken, base)); throw std::logic_error("missing binding failure"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "determinism fact unavailable", "propagate fact failure"); }
    Ptr deep = base;
    for (int i = 0; i < 128; ++i) deep = filter(p, deep);
    check(Pattern::unapply(deep) == base, "tail-recursive source traversal");
}
} // namespace
int main() {
    try {
        source_join_cases(); boundaries(); deterministic_prefix();
        std::cout << "Planning pattern contracts passed\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
