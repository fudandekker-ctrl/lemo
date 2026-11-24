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
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <thread>

namespace {
using namespace cspark::catalyst;
class Plan : public QueryPlan<Plan> {};
using Ptr = Plan::Ptr;
using Expr = Expression::Ptr;
using Attrs = Plan::Attributes;
using Exprs = Plan::Expressions;
using Children = Plan::Children;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
auto attr(std::string name, int64_t id, bool nullable = true, duckdb::LogicalType type = duckdb::LogicalType::INTEGER) {
    return std::make_shared<AttributeReference>(std::move(name), std::move(type), nullable, Metadata{}, ExprId(id));
}
class Relation final : public Plan {
public:
    Relation(std::string source, Attrs attributes) : source_(std::move(source)), attributes_(std::move(attributes)) {}
    const Children &children() const override { return children_; }
    Attrs output() const override { return attributes_; }
    AttributeSet produced_attributes() const override { return output_set(); }
    std::string node_name() const override { return "Relation"; }
    std::string arg_string(size_t) const override { return source_; }
    std::string code_arguments() const override { return quote_json(source_); }
    JsonFields json_fields() const override { return {{"source", quote_json(source_)}}; }
protected:
    Exprs expression_arguments() const override { return {attributes_.begin(), attributes_.end()}; }
    Ptr copy_with_expressions(Exprs expressions) const override {
        Attrs output;
        for (const auto &e : expressions) {
            auto a = std::dynamic_pointer_cast<const Attribute>(e);
            if (!a) throw std::invalid_argument("Relation requires Attribute");
            output.push_back(std::move(a));
        }
        return std::make_shared<Relation>(source_, std::move(output));
    }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "Relation children"); return std::make_shared<Relation>(source_, attributes_); }
    bool same_parameters(const Plan &other) const override {
        const auto &r = dynamic_cast<const Relation &>(other);
        if (source_ != r.source_ || attributes_.size() != r.attributes_.size()) return false;
        for (size_t i = 0; i < attributes_.size(); ++i) if (!attributes_[i]->fast_equals(*r.attributes_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = std::hash<std::string>{}(source_); for (const auto &a : attributes_) h ^= a->hash_code() + (h << 6); return h; }
private:
    const std::string source_;
    const Attrs attributes_;
    const Children children_;
};
class Project final : public Plan {
public:
    Project(Exprs list, Ptr child) : list_(std::move(list)), children_{std::move(child)} {}
    const Children &children() const override { return children_; }
    Attrs output() const override {
        Attrs result;
        for (const auto &e : list_) result.push_back(dynamic_cast<const NamedExpression &>(*e).to_attribute());
        return result;
    }
    std::string node_name() const override { return "Project"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return list_; }
    Ptr copy_with_expressions(Exprs expressions) const override { return std::make_shared<Project>(std::move(expressions), children_[0]); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Project>(list_, children.at(0)); }
    bool same_parameters(const Plan &other) const override {
        const auto &p = dynamic_cast<const Project &>(other);
        if (list_.size() != p.list_.size()) return false;
        for (size_t i = 0; i < list_.size(); ++i) if (!list_[i]->fast_equals(*p.list_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = 0; for (const auto &e : list_) h ^= e->hash_code() + (h << 6); return h; }
private:
    const Exprs list_;
    const Children children_;
};
class Filter final : public Plan {
public:
    Filter(Expr condition, Ptr child) : condition_(std::move(condition)), children_{std::move(child)} {}
    const Children &children() const override { return children_; }
    Attrs output() const override { return children_[0]->output(); }
    std::string node_name() const override { return "Filter"; }
    std::string arg_string(size_t) const override { return condition_->simple_string(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {condition_}; }
    Ptr copy_with_expressions(Exprs expressions) const override { return std::make_shared<Filter>(expressions.at(0), children_[0]); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Filter>(condition_, children.at(0)); }
    bool same_parameters(const Plan &other) const override { return condition_->fast_equals(*dynamic_cast<const Filter &>(other).condition_); }
    size_t parameter_hash() const override { return condition_->hash_code(); }
private:
    const Expr condition_;
    const Children children_;
};
class Join final : public Plan {
public:
    Join(Ptr left, Ptr right, Expr condition = {}) : children_{std::move(left), std::move(right)}, condition_(std::move(condition)) {}
    const Children &children() const override { return children_; }
    Attrs output() const override {
        auto result = children_[0]->output();
        for (const auto &a : children_[1]->output()) result.push_back(a->with_nullability(true));
        return result;
    }
    std::string node_name() const override { return "LeftOuterJoin"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return condition_ ? Exprs{condition_} : Exprs{}; }
    Ptr copy_with_expressions(Exprs expressions) const override { return std::make_shared<Join>(children_[0], children_[1], expressions.empty() ? Expr{} : expressions[0]); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Join>(children.at(0), children.at(1), condition_); }
    bool same_parameters(const Plan &other) const override {
        const auto &j = dynamic_cast<const Join &>(other);
        return (!condition_ && !j.condition_) || (condition_ && j.condition_ && condition_->fast_equals(*j.condition_));
    }
    size_t parameter_hash() const override { return condition_ ? condition_->hash_code() : 0; }
private:
    const Children children_;
    const Expr condition_;
};
// An embedded-plan fixture, not a production ScalarSubquery/ListQuery.
class EmbeddedQuery final : public PlanExpression<Plan> {
public:
    explicit EmbeddedQuery(PlanPtr plan, bool deterministic = true, ExprId id = ExprId::new_expr_id())
        : plan_(std::move(plan)), deterministic_(deterministic), id_(id) {}
    const PlanPtr &plan() const override { return plan_; }
    ExprId expr_id() const override { return id_; }
    const Expression::Children &children() const override { return children_; }
    std::shared_ptr<const PlanExpression> with_new_plan(PlanPtr plan) const override { return std::make_shared<EmbeddedQuery>(std::move(plan), deterministic_, id_); }
    bool deterministic() const override { return deterministic_ && PlanExpression::deterministic(); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "EmbeddedQuery"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &q = dynamic_cast<const EmbeddedQuery &>(other);
        return deterministic_ == q.deterministic_ && id_ == q.id_ && plan_->fast_equals(*q.plan_);
    }
    size_t parameter_hash() const override { return plan_->hash_code() ^ id_.hash_code(); }
    Expression::Ptr copy_with_children(Expression::Children) const override { return std::make_shared<EmbeddedQuery>(plan_, deterministic_, id_); }
    Expression::Ptr compute_canonicalized() const override { return std::make_shared<EmbeddedQuery>(plan_->canonicalized(), deterministic_, ExprId(0)); }
private:
    const PlanPtr plan_;
    const bool deterministic_;
    const ExprId id_;
    const Expression::Children children_;
};
class UnresolvedAllColumns final : public ReferenceAllColumns<Plan> {
public:
    explicit UnresolvedAllColumns(Ptr child) : children_{std::move(child)} {}
    const Children &children() const override { return children_; }
    Attrs output() const override { throw std::runtime_error("output unresolved"); }
    std::string node_name() const override { return "UnresolvedAllColumns"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Exprs) const override { return std::make_shared<UnresolvedAllColumns>(children_[0]); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<UnresolvedAllColumns>(children.at(0)); }
    bool same_parameters(const Plan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    const Children children_;
};
Ptr relation(std::string source, AttributePtr a) { return std::make_shared<Relation>(std::move(source), Attrs{std::move(a)}); }
Ptr project(AttributePtr a, Ptr child) { return std::make_shared<Project>(Exprs{std::move(a)}, std::move(child)); }

struct CacheGate {
    std::mutex mutex;
    std::condition_variable ready;
    int entered = 0;
    void arrive() {
        std::unique_lock<std::mutex> lock(mutex);
        ++entered; ready.notify_all();
        if (!ready.wait_for(lock, std::chrono::seconds(10), [&] { return entered >= 2; }))
            throw std::runtime_error("QueryPlan cache held a producer lock");
    }
};
struct CacheFacts {
    std::atomic<int> expressions{0}, output{0}, canonical{0};
    std::atomic<bool> fail_expressions{false}, fail_output{false}, fail_canonical{false};
    bool gate_expressions = false, gate_canonical = false;
    CacheGate expression_gate, canonical_gate;
};
// Uses the permanent QueryPlan's actual seven caches; this fixture supplies
// observations only, rather than repeating a lazy helper implementation.
class CacheProbe final : public Plan {
public:
    CacheProbe(AttributePtr field, std::shared_ptr<CacheFacts> facts)
        : field_(std::move(field)), facts_(std::move(facts)) {}
    const Children &children() const override { return children_; }
    Attrs output() const override {
        ++facts_->output;
        if (facts_->fail_output.exchange(false)) throw std::runtime_error("QueryPlan output retry");
        return {field_};
    }
    std::string node_name() const override { return "QueryPlanCacheProbe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override {
        ++facts_->expressions;
        if (facts_->fail_expressions.exchange(false)) throw std::runtime_error("QueryPlan expressions retry");
        if (facts_->gate_expressions) facts_->expression_gate.arrive();
        return {field_};
    }
    Ptr do_canonicalize() const override {
        ++facts_->canonical;
        if (facts_->fail_canonical.exchange(false)) throw std::runtime_error("QueryPlan canonical retry");
        if (facts_->gate_canonical) facts_->canonical_gate.arrive();
        return self(); // The permanent cache must still make an independent root.
    }
    Ptr copy_with_expressions(Exprs values) const override {
        return std::make_shared<CacheProbe>(std::dynamic_pointer_cast<const Attribute>(values.at(0)), facts_);
    }
    Ptr copy_with_children(Children values) const override {
        check(values.empty(), "cache probe is a leaf");
        return std::make_shared<CacheProbe>(field_, facts_);
    }
    bool same_parameters(const Plan &other) const override {
        return field_->fast_equals(*static_cast<const CacheProbe &>(other).field_);
    }
    size_t parameter_hash() const override { return field_->hash_code(); }
private:
    const AttributePtr field_;
    const std::shared_ptr<CacheFacts> facts_;
    const Children children_;
};
void actual_query_plan_cache_contracts() {
    auto field = attr("cache_field", 701);
    // Every cache retains failure-retry behavior, including producer failure
    // reached indirectly through expressions/output on the original plan.
    for (int cache = 0; cache < 7; ++cache) {
        auto facts = std::make_shared<CacheFacts>();
        auto plan = std::make_shared<CacheProbe>(field, facts);
        check(facts->expressions == 0 && facts->output == 0 && facts->canonical == 0,
            "QueryPlan construction does not compute any cache");
        if (cache == 0 || cache == 5) facts->fail_output = true;
        else if (cache == 6) facts->fail_canonical = true;
        else facts->fail_expressions = true;
        auto read = [&] {
            switch (cache) {
            case 0: check(plan->output_set().size() == 1, "cached output set"); break;
            case 1: check(plan->references().size() == 1, "cached references"); break;
            case 2: check(plan->deterministic(), "cached determinism"); break;
            case 3: check(plan->expressions().size() == 1, "cached expressions"); break;
            case 4: check(plan->subqueries().empty(), "cached subquery collection"); break;
            case 5: check(plan->schema().fields.size() == 1, "cached schema"); break;
            case 6: check(plan->canonicalized()->is_canonicalized_plan(), "cached canonical marker"); break;
            }
        };
        rejects(read, cache == 0 || cache == 5 ? "output retry" : cache == 6 ? "canonical retry" : "expressions retry");
        read();
        const auto expressions = facts->expressions.load(), output = facts->output.load(), canonical = facts->canonical.load();
        read();
        check(facts->expressions == expressions && facts->output == output && facts->canonical == canonical,
            "successful QueryPlan cache reads do not re-run the producer");
    }
    auto facts = std::make_shared<CacheFacts>();
    facts->gate_expressions = true;
    auto plan = std::make_shared<CacheProbe>(field, facts);
    const Exprs *first = nullptr, *second = nullptr;
    std::exception_ptr one_failure, two_failure;
    std::thread one([&] { try { first = &plan->expressions(); } catch (...) { one_failure = std::current_exception(); } });
    std::thread two([&] { try { second = &plan->expressions(); } catch (...) { two_failure = std::current_exception(); } });
    one.join(); two.join();
    if (one_failure) std::rethrow_exception(one_failure);
    if (two_failure) std::rethrow_exception(two_failure);
    facts->gate_expressions = false;
    check(facts->expressions == 2 && first == second && first == &plan->expressions(),
        "actual nontransient QueryPlan cache permits competing computation and publishes one object");
    facts->gate_canonical = true;
    Ptr first_canonical, second_canonical;
    one_failure = {}; two_failure = {};
    std::thread three([&] { try { first_canonical = plan->canonicalized(); } catch (...) { one_failure = std::current_exception(); } });
    std::thread four([&] { try { second_canonical = plan->canonicalized(); } catch (...) { two_failure = std::current_exception(); } });
    three.join(); four.join();
    if (one_failure) std::rethrow_exception(one_failure);
    if (two_failure) std::rethrow_exception(two_failure);
    facts->gate_canonical = false;
    check(facts->canonical == 2 && first_canonical == second_canonical && first_canonical.get() != plan.get() &&
        first_canonical->is_canonicalized_plan() && !plan->is_canonicalized_plan(),
        "actual transient QueryPlan cache publishes one independent canonical root without locking compute");
    const auto &schema = plan->schema();
    const auto &subqueries = plan->subqueries();
    auto cloned = plan->clone();
    const auto before = facts->expressions.load();
    check(cloned.get() != plan.get() && !cloned->is_canonicalized_plan() && &cloned->expressions() != first &&
        facts->expressions == before + 1 && &cloned->schema() != &schema && &cloned->subqueries() != &subqueries,
        "clone reconstructs empty cache slots instead of copying cached objects or canonical marker");
}
void basic_contracts() {
    auto a = attr("a", 10), b = attr("b", 11);
    auto source = relation("t", a);
    auto p = project(a, source);
    check(source->references().empty() && p->references().contains(*a) && p->missing_input().empty(), "produced/input/references");
    check(p->output_set().contains(*a) && p->schema().fields[0].data_type == duckdb::LogicalType::INTEGER && p->schema().fields[0].nullable,
        "output/schema type and annotation");
    check(p->schema().data_type() == duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}}), "schema exposes native DuckDB STRUCT");
    auto missing = project(b, source);
    check(missing->missing_input().contains(*b) && missing->simple_string()[0] == '!' && missing->tree_string().find("!Project") != std::string::npos,
        "missing input diagnostic dispatch");
    check(source->map_expressions([](const Expr &e) { return e->clone(); }) == source, "equal expression replacement preserves plan identity");
    Origin origin; origin.line = 3; origin.start_position = 4;
    auto with_origin = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<Filter>(a, source); });
    auto mapped = with_origin->map_expressions([](const Expr &) { return attr("b", 12); });
    // The replacement inherits the expression origin (a was built before the plan).
    check(mapped->expressions()[0]->origin().line == a->origin().line && mapped->origin().line == 3, "SPARK-23823 expression vs plan Origin");
    auto original = CurrentOrigin::with_origin(origin, [&] { return attr("c", 14); });
    auto mapped_origin = std::make_shared<Filter>(original, source)->map_expressions([](const Expr &) { return attr("d", 15); });
    check(mapped_origin->expressions()[0]->origin().line == 3, "mapExpressions replacement Origin");
    int calls = 0;
    auto untouched = p->transform_all_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::OUTER_REFERENCE); },
        unknown_rule_id, [&](const Expr &) -> std::optional<Expr> { ++calls; return {}; });
    check(untouched == p && calls == 0 && p->tree_pattern_bits().contains_pattern(TreePattern::ATTRIBUTE_REFERENCE), "plan expression pattern propagation/pruning");
    PlanOperatorIds::get()[p] = 7;
    check(p->simple_string_with_node_id() == "Project (7)", "operator ID identity map");
    PlanOperatorIds::get().clear();
    check(p->simple_string_with_node_id() == "Project (unknown)", "operator ID clear");
}
void subquery_contracts() {
    auto a = attr("a", 1);
    auto t1 = relation("t1", a), t2 = relation("t2", a), t3 = relation("t3", a), t4 = relation("t4", a), t5 = relation("t5", a);
    auto inner = std::make_shared<Filter>(std::make_shared<EmbeddedQuery>(t3), t2);
    auto left = std::make_shared<Filter>(std::make_shared<EmbeddedQuery>(inner), t1);
    auto right = std::make_shared<Filter>(std::make_shared<EmbeddedQuery>(t5), t4);
    Ptr root = std::make_shared<Join>(left, right);
    auto count = [](const Ptr &p) -> std::optional<int> { if (dynamic_cast<const Relation *>(p.get())) return 1; return {}; };
    check(root->collect<int>(count).size() == 2 && root->collect_with_subqueries<int>(count).size() == 5, "ordinary traversal must skip embedded plans");
    check(root->subqueries_all().size() == 3 && left->inner_children().size() == 1, "nested subquery inventory");
    std::vector<std::string> down, up;
    root->transform_down_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> { down.push_back(p->node_name()); return {}; });
    root->transform_up_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> { up.push_back(p->node_name()); return {}; });
    check(down.front() == "LeftOuterJoin" && up.back() == "LeftOuterJoin" && down.size() == 9 && up.size() == 9, "subquery pre/postorder");
    int ordinary = 0, all = 0;
    root->transform_all_expressions([&](const Expr &e) -> std::optional<Expr> { if (dynamic_cast<const AttributeReference *>(e.get())) ++ordinary; return {}; });
    root->transform_all_expressions_with_subqueries([&](const Expr &e) -> std::optional<Expr> { if (dynamic_cast<const AttributeReference *>(e.get())) ++all; return {}; });
    check(ordinary == 2 && all == 5, "all expressions subquery boundary");
    auto nondeterministic = std::make_shared<Filter>(std::make_shared<EmbeddedQuery>(t3, false), t2);
    check(root->deterministic() && !nondeterministic->deterministic(), "SPARK-37199 determinism including embedded plans");
    auto nested_nondeterministic = std::make_shared<EmbeddedQuery>(nondeterministic);
    check(!nested_nondeterministic->deterministic(), "PlanExpression determinism from plan");
    auto filtered = root->transform_up_with_subqueries_and_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::ATTRIBUTE_REFERENCE);
    }, unknown_rule_id, [](const Ptr &p) -> std::optional<Ptr> { return p; });
    check(filtered == root, "subquery pruning no-op identity");
}
void output_rewrite_contracts() {
    auto a = attr("a", 1, false), b = attr("b", 2, false);
    auto left = project(a, relation("left", a)), right = project(b, relation("right", b));
    auto join = std::make_shared<Join>(left, right);
    auto nullable_b = b->with_nullability(true)->with_name("parent_name");
    auto metadata = MetadataBuilder().put("scope", std::string("parent")).build();
    nullable_b = nullable_b->with_metadata(metadata)->with_qualifier({"parent"});
    Ptr root = project(nullable_b, join);
    auto changed = root->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Project *>(p.get())) return {};
        Exprs list; Plan::AttrMapping mapping;
        for (const auto &e : p->expressions()) {
            const auto &ne = dynamic_cast<const NamedExpression &>(*e);
            auto replacement = std::make_shared<Alias>(e, ne.name());
            list.push_back(replacement); mapping.emplace_back(ne.to_attribute(), replacement->to_attribute());
        }
        return std::make_pair(std::make_shared<Project>(std::move(list), p->children()[0]), std::move(mapping));
    });
    const auto &parent_alias = dynamic_cast<const Alias &>(*changed->expressions()[0]);
    const auto &parent_ref = dynamic_cast<const AttributeReference &>(*parent_alias.child());
    check(parent_ref.nullable() && parent_ref.name() == "parent_name" && parent_ref.metadata() == metadata && parent_ref.qualifier() == std::vector<std::string>{"parent"},
        "SPARK-38347 nullable/name/metadata/qualifier remain at parent");
    check(changed->missing_input().empty() && changed->children()[0]->children()[1]->missing_input().empty(), "consecutive project mappings must remain valid");
    Ptr consecutive = project(a, project(a, project(a, relation("base", a))));
    auto rewritten = consecutive->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Project *>(p.get())) return {};
        const auto old = p->output()[0];
        auto next = std::make_shared<Alias>(p->expressions()[0], old->name());
        return std::make_pair(std::make_shared<Project>(Exprs{next}, p->children()[0]), Plan::AttrMapping{{old, next->to_attribute()}});
    });
    rewritten->foreach([](const Ptr &p) { check(p->missing_input().empty(), "SPARK-33035 consecutive attribute transfers"); });
    Ptr merge = std::make_shared<Project>(Exprs{a, b}, std::make_shared<Relation>("merge", Attrs{a, b}));
    auto target = attr("shared", 500);
    auto merged = merge->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (dynamic_cast<const Relation *>(p.get())) return std::make_pair(relation("merged", target), Plan::AttrMapping{{a, target}, {b, target}});
        return {};
    });
    check(merged->missing_input().empty() && merged->references().size() == 1, "two old attributes mapped to one target must both propagate");
    auto new_type = attr("replacement", 80, false, duckdb::LogicalType::BIGINT);
    auto direct = root->rewrite_attrs(AttributeMap<AttributePtr>({{b, new_type}}));
    const auto &rewritten_ref = dynamic_cast<const AttributeReference &>(*direct->expressions()[0]);
    check(rewritten_ref.expr_id() == ExprId(80) && rewritten_ref.data_type() == duckdb::LogicalType::BIGINT && rewritten_ref.nullable(), "type and ID propagate without nullable");
    auto local = attr("local", 3);
    auto subquery = std::make_shared<Filter>(std::make_shared<OuterReference>(b), relation("inner", local));
    auto with_subquery = std::make_shared<Filter>(std::make_shared<EmbeddedQuery>(subquery), relation("outer", b));
    auto updated = with_subquery->rewrite_attrs(AttributeMap<AttributePtr>({{b, new_type}}));
    const auto &pe = dynamic_cast<const EmbeddedQuery &>(*updated->expressions()[0]);
    const auto &outer_ref = dynamic_cast<const OuterReference &>(*pe.plan()->expressions()[0]);
    check(outer_ref.expr_id() == ExprId(80) && pe.plan()->children()[0]->output()[0]->expr_id() == local->expr_id(), "rewrite only subquery outer references");
    auto clash_left = relation("cl", a), clash_right = relation("cr", a);
    Ptr clash = std::make_shared<Join>(clash_left, clash_right, a);
    rejects([&] { clash->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Relation *>(p.get())) return {};
        auto previous = p->output()[0];
        auto next = std::dynamic_pointer_cast<const Attribute>(previous->new_instance());
        return std::make_pair(relation("changed", next), Plan::AttrMapping{{previous, next}});
    }); }, "duplicate rewrite attributes");
    check(root->transform_up_with_new_output([](const Ptr &) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        throw std::runtime_error("must be skipped");
    }, [](const Ptr &) { return true; }) == root, "skip condition stops subtree");
    auto unresolved = std::make_shared<UnresolvedAllColumns>(relation("unresolved_child", a));
    check(unresolved->transform_up_with_new_output([](const Ptr &) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> { return {}; }) == unresolved,
        "empty mappings must not query unresolved output");
    auto transformed_unresolved = unresolved->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (dynamic_cast<const Relation *>(p.get())) return std::make_pair(relation("new_child", b), Plan::AttrMapping{{a, b}});
        return {};
    }, [](const Ptr &) { return false; }, [](const Ptr &p) { return !dynamic_cast<const UnresolvedAllColumns *>(p.get()); });
    check(transformed_unresolved->children()[0]->output()[0]->expr_id() == b->expr_id(), "ReferenceAllColumns and canGetOutput=false");
}
void canonicalization_contracts() {
    auto a = attr("A", 91), b = attr("b", 81);
    auto t1 = relation("same_source", a), t2 = relation("same_source", b), t3 = relation("other_source", b);
    auto p1 = std::make_shared<Project>(Exprs{std::make_shared<Alias>(a, "left_name")}, t1);
    auto p2 = std::make_shared<Project>(Exprs{std::make_shared<Alias>(b, "right_name")}, t2);
    check(!p1->fast_equals(*p2) && p1->same_result(*p2) && p1->semantic_hash() == p2->semantic_hash(), "canonical plans normalize cosmetic names/IDs");
    check(!p1->same_result(*std::make_shared<Project>(Exprs{b}, t3)), "canonicalization must retain source identity");
    check(!p1->is_canonicalized_plan() && p1->canonicalized()->is_canonicalized_plan() && p1->canonicalized() == p1->canonicalized(), "canonical marker/cache");
    auto empty = std::make_shared<Relation>("zero_columns", Attrs{});
    check(empty->canonicalized().get() != empty.get() && !empty->is_canonicalized_plan(), "unchanged canonical root must still be copied");
    auto normalized = Plan::normalize_expressions(a, Attrs{b, a, a});
    check(dynamic_cast<const AttributeReference &>(*normalized).expr_id() == ExprId(1), "normalization picks first duplicate ordinal");
    auto foreign = attr("foreign", 101);
    check(dynamic_cast<const AttributeReference &>(*Plan::normalize_expressions(foreign, Attrs{a})).expr_id() == foreign->expr_id(), "unknown attributes must not get invented ordinal");
}
void lazy_contracts() {
    int attempts = 0;
    BestEffortLazyVal<int> retry([&]() -> std::shared_ptr<const int> { if (++attempts == 1) throw std::runtime_error("retry"); return std::make_shared<const int>(42); });
    rejects([&] { retry.get(); }, "retry");
    check(*retry.get() == 42 && attempts == 2 && retry.get() == retry.get(), "lazy exception retry/publication");
    BestEffortLazyVal<int> null([] { return std::shared_ptr<const int>{}; });
    rejects([&] { null.get(); }, "cannot return null");
    std::mutex mutex; std::condition_variable ready; int entered = 0;
    auto producer = [&] {
        std::unique_lock<std::mutex> lock(mutex);
        ++entered; ready.notify_all();
        if (!ready.wait_for(lock, std::chrono::seconds(10), [&] { return entered >= 2; })) throw std::runtime_error("compute held an initialization lock");
        return std::make_shared<const int>(entered);
    };
    const auto exercise = [&](auto &lazy) {
        std::shared_ptr<const int> first, second;
        std::exception_ptr failure1, failure2;
        std::thread one([&] { try { first = lazy.get(); } catch (...) { failure1 = std::current_exception(); } });
        std::thread two([&] { try { second = lazy.get(); } catch (...) { failure2 = std::current_exception(); } });
        one.join(); two.join();
        if (failure1) std::rethrow_exception(failure1);
        if (failure2) std::rethrow_exception(failure2);
        check(entered == 2 && first == second, "concurrent compute must publish one object");
    };
    BestEffortLazyVal<int> concurrent(producer);
    exercise(concurrent);
    entered = 0;
    TransientBestEffortLazyVal<int> transient(producer);
    exercise(transient);
    auto payload = std::make_shared<int>(7);
    std::weak_ptr<int> weak = payload;
    BestEffortLazyVal<int> releases([payload] { return std::make_shared<const int>(*payload); });
    payload.reset(); releases.get();
    check(weak.expired(), "BestEffortLazyVal must release compute closure after success");
    payload = std::make_shared<int>(8); weak = payload;
    {
        TransientBestEffortLazyVal<int> retains([payload] { return std::make_shared<const int>(*payload); });
        payload.reset(); retains.get();
        check(!weak.expired(), "TransientBestEffortLazyVal must retain compute definition");
    }
    check(weak.expired(), "transient closure must be released with its owner");
}
void expression_field_contracts() {
    Expr a = attr("a", 10), b = attr("b", 11), c = attr("c", 12);
    std::vector<std::optional<Expr>> nested{a, std::nullopt, b};
    std::map<std::string, Expr> opaque{{"not_an_argument", c}};
    auto arguments = collect_expression_arguments(nested, opaque, duckdb::LogicalType::INTEGER);
    check(arguments == Exprs{a, b}, "Product adaptation must traverse option/sequences but exclude maps/types");
    Exprs replacement{c, a};
    ExpressionFieldRewriter rewriter(replacement);
    auto rewritten = rewriter.rewrite(nested);
    auto same_map = rewriter.rewrite(opaque);
    rewriter.require_consumed();
    check(rewritten.size() == 3 && rewritten[0] == c && !rewritten[1] && rewritten[2] == a && same_map == opaque,
        "nested expression field shape/opaque preservation");
    rejects([&] { ExpressionFieldRewriter too_many(replacement); too_many.require_consumed(); }, "unused");
}
} // namespace
int main() {
    try { basic_contracts(); subquery_contracts(); output_rewrite_contracts(); canonicalization_contracts(); actual_query_plan_cache_contracts(); lazy_contracts(); expression_field_contracts(); std::cout << "QueryPlan contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
