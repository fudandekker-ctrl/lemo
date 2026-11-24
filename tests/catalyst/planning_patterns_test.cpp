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
    return NodeFactory<SubqueryAlias>::make(CurrentAccess::get(),name, NodeFactory<Project>::make(CurrentAccess::get(),
        Project::ProjectList{NodeFactory<Alias>::make(CurrentAccess::get(),Literal::true_literal(), name)},
        NodeFactory<OneRowRelation>::make(CurrentAccess::get())));
}
Ptr join(Ptr l, Ptr r, JoinType::Ptr type = NodeFactory<Inner>::make(CurrentAccess::get()),
         std::optional<Expr> condition = {}, JoinHint hint = JoinHint::NONE) {
    return NodeFactory<Join>::make(CurrentAccess::get(),std::move(l), std::move(r), std::move(type), std::move(condition), hint);
}
Ptr filter(Expr e, Ptr child) { return NodeFactory<Filter>::make(CurrentAccess::get(),std::move(e), std::move(child)); }
Expr both(Expr a, Expr b) { return NodeFactory<And>::make(CurrentAccess::get(),std::move(a), std::move(b)); }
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
    expect(join(x, y, NodeFactory<Inner>::make(CurrentAccess::get()), p), {x, y}, {false, false}, {p});
    expect(filter(p, join(x, y)), {x, y}, {false, false}, {p});
    expect(join(join(x, y), z), {x, y, z}, {false, false, false}, {});
    expect(join(filter(p, join(x, y)), z), {x, y, z}, {false, false, false}, {p});
    auto right = join(x, z);
    expect(join(join(x, y), right), {x, y, right}, {false, false, false}, {});
    expect(filter(p, join(join(x, y), right)), {x, y, right}, {false, false, false}, {p});
    expect(join(x, y, NodeFactory<Cross>::make(CurrentAccess::get())), {x, y}, {true, true}, {});
    expect(join(join(x, y, NodeFactory<Cross>::make(CurrentAccess::get())), z, NodeFactory<Cross>::make(CurrentAccess::get())),
           {x, y, z}, {true, true, true}, {});
    expect(join(join(x, y, NodeFactory<Cross>::make(CurrentAccess::get()), p), z, NodeFactory<Cross>::make(CurrentAccess::get())),
           {x, y, z}, {true, true, true}, {p});
    expect(join(join(x, y, NodeFactory<Inner>::make(CurrentAccess::get()), p), z, NodeFactory<Cross>::make(CurrentAccess::get())),
           {x, y, z}, {false, false, true}, {p});
    expect(join(join(x, y, NodeFactory<Cross>::make(CurrentAccess::get()), p), z),
           {x, y, z}, {true, true, false}, {p});
    auto left = filter(both(q, q), join(x, y, NodeFactory<Inner>::make(CurrentAccess::get()), both(p, p)));
    expect(filter(both(r, p), join(left, z, NodeFactory<Inner>::make(CurrentAccess::get()), q)),
           {x, y, z}, {false, false, false}, {p, p, q, q, q, r, p});
}
class Flagged final : public UnaryExpression {
    struct GCArgs{PreparedOrigin origin;UnaryLike<Expression>::PreparedChildren children;std::tuple<bool,bool> fields;};friend struct cspark::catalyst::NodeFactory<Flagged>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expression::Ptr child,bool stable,bool broken=false){Children raw{std::move(child)};auto origin=capture_origin();return {std::move(origin),UnaryLike<Expression>::prepare_children(access,std::move(raw)),{stable,broken}};}
public:
    Flagged(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    bool deterministic() const override {
        if (broken()) throw std::runtime_error("determinism fact unavailable");
        return stable();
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
        return stable() == f.stable() && broken() == f.broken();
    }
    size_t parameter_hash() const override { return stable() | (broken() << 1); }
    Ptr copy_with_children(Children children) const override {
        return NodeFactory<Flagged>::make(CurrentAccess::get(),children.at(0), stable(), broken());
    }
private:
    bool stable()const{return fields_.get<0>();}bool broken()const{return fields_.get<1>();}
    PlanningFields<bool,bool> fields_;
};
void boundaries() {
    auto x = source("x"), y = source("y"), z = source("z");
    auto p = x->output()[0];
    for (const auto &hint : {JoinHint{HintInfo{BROADCAST}, {}}, JoinHint{{}, HintInfo{}},
                             JoinHint{HintInfo{}, {}}}) {
        auto hinted = join(x, y, NodeFactory<Inner>::make(CurrentAccess::get()), p, hint);
        check(!Extract::unapply(hinted) && !Extract::unapply(filter(p, hinted)), "any present hint stops root match");
        expect(join(hinted, z), {hinted, z}, {false, false}, {});
        auto filtered = filter(p, hinted);
        expect(join(filtered, z, NodeFactory<Cross>::make(CurrentAccess::get())), {filtered, z}, {true, true}, {});
    }
    for (JoinType::Ptr type : {JoinType::Ptr(NodeFactory<LeftOuter>::make(CurrentAccess::get())),
                              JoinType::Ptr(NodeFactory<LeftSemi>::make(CurrentAccess::get())),
                              JoinType::Ptr(NodeFactory<LeftAnti>::make(CurrentAccess::get())),
                              JoinType::Ptr(NodeFactory<LeftSingle>::make(CurrentAccess::get()))}) {
        auto opaque = join(x, y, type, p);
        expect(opaque, {opaque}, {false}, {}); // Source unapply accepts non-inner Join roots.
        check(!Extract::unapply(filter(p, opaque)), "Filter over non-inner Join does not match");
        expect(join(opaque, z, NodeFactory<Cross>::make(CurrentAccess::get())), {opaque, z}, {true, true}, {});
    }
    auto hidden = filter(p, filter(p, join(x, y)));
    check(!Extract::unapply(hidden), "only immediately adjacent Filter/Join matches");
    auto unstable = NodeFactory<Flagged>::make(CurrentAccess::get(),p, false);
    expect(filter(unstable, join(x, y)), {x, y}, {false, false}, {unstable});
    auto project = NodeFactory<Project>::make(CurrentAccess::get(),Project::ProjectList{p}, join(x, y));
    check(!Extract::unapply(project), "extractor does not peel Project or aliases");
    auto manual = Extract::flatten_join(x, NodeFactory<Cross>::make(CurrentAccess::get()));
    check(manual.inputs.size() == 1 && manual.inputs[0].second->explicit_cartesian(), "explicit fallback parent type");
}
void deterministic_prefix() {
    auto base = source("base");
    auto p = base->output()[0];
    auto unstable = NodeFactory<Flagged>::make(CurrentAccess::get(),p, false);
    auto throwing = NodeFactory<Flagged>::make(CurrentAccess::get(),p, true);
    auto broken = NodeFactory<Flagged>::make(CurrentAccess::get(),p, true, true);
    auto project = [&](Expr e, Ptr child) -> Ptr {
        return NodeFactory<Project>::make(CurrentAccess::get(),Project::ProjectList{NodeFactory<Alias>::make(CurrentAccess::get(),e, "out")}, child);
    };
    using Pattern = NodeWithOnlyDeterministicProjectAndFilter;
    check(Pattern::unapply(filter(p, project(p, base))) == base, "strip mixed deterministic prefix");
    check(Pattern::unapply(project(throwing, base)) == base, "source tests determinism, not throwability");
    auto stop_filter = filter(unstable, base);
    auto stop_project = project(unstable, base);
    check(Pattern::unapply(project(p, stop_filter)) == stop_filter, "stop exactly at nondeterministic Filter");
    check(Pattern::unapply(filter(p, stop_project)) == stop_project, "stop exactly at nondeterministic Project");
    auto empty = NodeFactory<Project>::make(CurrentAccess::get(),Project::ProjectList{}, base);
    check(Pattern::unapply(empty) == base, "empty Project is deterministic");
    auto short_circuit = NodeFactory<Project>::make(CurrentAccess::get(),Project::ProjectList{
        NodeFactory<Alias>::make(CurrentAccess::get(),unstable, "unstable"), NodeFactory<Alias>::make(CurrentAccess::get(),broken, "broken")}, base);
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
        cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){source_join_cases();boundaries();deterministic_prefix();});
        std::cout << "Planning pattern contracts passed\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
