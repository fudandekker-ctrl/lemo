#include "gtest_runner.hpp"
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace j = lemo::execution::joins;
using Exprs = e::SparkPlan::Expressions;
using Attrs = e::SparkPlan::Attributes;
void check(bool v, const char *s) { if (!v) throw std::runtime_error(s); }
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected invalid join"); }
c::AttributePtr attribute(const char *name, const duckdb::LogicalType &type = duckdb::LogicalType::INTEGER) {
    return make_node<c::AttributeReference>(name, type, false,
        c::MetadataBuilder().put("origin", std::string(name)).build(), c::ExprId::new_expr_id(), std::vector<std::string>{"table"});
}
c::AttributePtr nested_attribute() {
    auto type = duckdb::LogicalType::STRUCT({{"nested", duckdb::LogicalType::INTEGER}});
    auto facts = c::TypeAnnotations::struct_type(type, {{"nested", duckdb::LogicalType::INTEGER, false, {}, {}}});
    return make_node<c::AttributeReference>("rv", type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, facts);
}
class Input final : public e::LeafExecNode {
    using StoredAttrs = std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs, cppgc::Member<const c::Partitioning>> fields; };
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs attrs, c::PartitioningPtr partitioning) {
        auto stored = c::FieldCodec<Attrs>::store(access, attrs);
        return {prepare_base(access), {std::move(stored), access.member(partitioning)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attrs output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input leaf"); return make_node<Input>(output(), output_partitioning()); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto attrs = r.rewrite(output()); r.require_consumed(); return make_node<Input>(attrs, output_partitioning()); }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const Input &>(p); auto attrs = output(), theirs = other.output();
        if (!(*output_partitioning() == *other.output_partitioning()) || attrs.size() != theirs.size()) return false;
        for (size_t i = 0; i < attrs.size(); ++i) if (!attrs[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return static_cast<size_t>(output_partitioning()->num_partitions()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no data backend in property fixture"); }
private:
    c::PlanningFields<StoredAttrs, cppgc::Member<const c::Partitioning>> fields_;
};
// Exercises only actual shared ShuffledJoin contracts, not a fake SQL join.
class JoinProbe final : public j::ShuffledJoin {
    using StoredExprs = std::vector<cppgc::Member<const c::Expression>>;
    using StoredCondition = std::optional<cppgc::Member<const c::Expression>>;
    using Stored = std::tuple<StoredExprs, StoredExprs, cppgc::Member<const c::JoinType>, bool, StoredCondition>;
    struct GCArgs { GCBase base; Stored fields; };
    friend struct lemo::catalyst::NodeFactory<JoinProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Exprs left_keys, Exprs right_keys,
            c::JoinType::Ptr type, Ptr left, Ptr right, bool skew = false, bool all = false,
            std::optional<c::Expression::Ptr> condition = {}) {
        auto left_stored = c::FieldCodec<Exprs>::store(access, left_keys);
        auto right_stored = c::FieldCodec<Exprs>::store(access, right_keys);
        auto condition_stored = c::FieldCodec<std::optional<c::Expression::Ptr>>::store(access, condition);
        return {prepare_base(access, left, right, all), {std::move(left_stored), std::move(right_stored), access.member(type), skew, std::move(condition_stored)}};
    }
public:
    JoinProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ShuffledJoin(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
    c::JoinType::Ptr join_type() const override { return c::CurrentAccess::get().local(std::get<2>(fields_.get<0>())); }
    std::optional<c::Expression::Ptr> condition() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredCondition>::read(access, std::get<4>(fields_.get<0>())); }
    Expressions left_keys() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredExprs>::read(access, std::get<0>(fields_.get<0>())); }
    Expressions right_keys() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredExprs>::read(access, std::get<1>(fields_.get<0>())); }
    bool is_skew_join() const override { return std::get<3>(fields_.get<0>()); }
    std::string arg_string(int32_t) const override { return join_type()->to_string(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { ShuffledJoin::Trace(v); fields_.Trace(v); }
protected:
    std::string shuffled_join_node_name() const override { return "JoinProbe"; }
    Expressions expression_arguments() const override { return c::collect_expression_arguments(left_keys(), right_keys(), condition()); }
    Ptr copy_with_children(Children children) const override { return make_node<JoinProbe>(left_keys(), right_keys(), join_type(), children.at(0), children.at(1), is_skew_join(), require_all_cluster_keys_for_distribution(), condition()); }
    Ptr copy_with_expressions(Expressions es) const override {
        c::ExpressionFieldRewriter r(es); auto left_keys = r.rewrite(this->left_keys()); auto right_keys = r.rewrite(this->right_keys());
        auto cond = r.rewrite(condition()); r.require_consumed();
        return make_node<JoinProbe>(left_keys, right_keys, join_type(), left(), right(), is_skew_join(), require_all_cluster_keys_for_distribution(), cond);
    }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const JoinProbe &>(p);
        if (*join_type() != *other.join_type() || is_skew_join() != other.is_skew_join() || require_all_cluster_keys_for_distribution() != other.require_all_cluster_keys_for_distribution()) return false;
        const auto own = expression_arguments(), theirs = other.expression_arguments(); if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return left_keys().size() == other.left_keys().size() && right_keys().size() == other.right_keys().size() && bool(condition()) == bool(other.condition());
    }
    size_t parameter_hash() const override { size_t hash = join_type()->hash_code(); for (const auto &item : expression_arguments()) hash ^= item->hash_code(); return hash; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("join native Task not installed"); }
private:
    c::PlanningFields<Stored> fields_;
};
struct Fixture {
    c::AttributePtr lk = attribute("lk"), lv = attribute("lv"), rk = attribute("rk", duckdb::LogicalType::VARCHAR), rv = nested_attribute();
    c::PartitioningPtr lp = make_node<c::HashPartitioning>(Exprs{lk}, 8), rp = make_node<c::HashPartitioning>(Exprs{rk}, 8);
    e::SparkPlan::Ptr left = make_node<Input>(Attrs{lk, lv}, lp), right = make_node<Input>(Attrs{rk, rv}, rp);
    e::PlanningBorrow<const JoinProbe> join(c::JoinType::Ptr type, bool skew = false, bool all = false) {
        return make_node<JoinProbe>(Exprs{lk}, Exprs{rk}, std::move(type), left, right, skew, all);
    }
};
void check_attribute(const c::AttributePtr &a, const c::AttributePtr &original, bool nullable) {
    check(a->expr_id() == original->expr_id() && a->data_type() == original->data_type() && a->name() == original->name() && a->qualifier() == original->qualifier() && a->metadata() == original->metadata() && c::same_type_annotations(a->type_annotations(), original->type_annotations()), "null extension retains field identity and native type");
    check(a->nullable() == nullable, "join output nullability");
}
void distributions() {
    Fixture f; auto inner = f.join(make_node<c::Inner>());
    auto req = inner->required_child_distribution();
    auto l = c::CurrentAccess::get().cast<const c::ClusteredDistribution>(req[0]), r = c::CurrentAccess::get().cast<const c::ClusteredDistribution>(req[1]);
    check(l && r && l->clustering()[0] == f.lk && r->clustering()[0] == f.rk && !l->required_num_partitions() && !r->required_num_partitions(), "ordinary join requests separate clustered inputs, no fixed single task");
    check(!l->require_all_cluster_keys() && f.lk->data_type() != f.rk->data_type(), "unlike key types do not manufacture AllTuples in this trait");
    auto strict = f.join(make_node<c::Inner>(), false, true);
    check(c::CurrentAccess::get().cast<const c::ClusteredDistribution>(strict->required_child_distribution()[0])->require_all_cluster_keys(), "query config snapshot controls all keys");
    auto skew = f.join(make_node<c::Inner>(), true);
    auto skew_req = skew->required_child_distribution();
    check(dynamic_cast<const c::UnspecifiedDistribution *>(skew_req[0].operator->()) && dynamic_cast<const c::UnspecifiedDistribution *>(skew_req[1].operator->()), "skew requirements unspecified, not single");
    check(skew->node_name() == "JoinProbe(skew=true)" && inner->node_name() == "JoinProbe", "source skew explain name");
    auto empty = make_node<JoinProbe>(Exprs{}, Exprs{}, make_node<c::Inner>(), f.left, f.right);
    rejects([&] { empty->required_child_distribution(); });
    check(empty->verbose_string_with_operator_id().find("Left keys") == std::string::npos, "no key explain if both empty");
    check(inner->required_child_ordering().size() == 2 && inner->required_child_ordering()[0].empty() && inner->output_ordering().empty(), "shared trait does not invent sort merge or hash ordering");
}
void output_and_partitioning() {
    Fixture f;
    for (auto type : std::vector<c::JoinType::Ptr>{make_node<c::Inner>(), make_node<c::Cross>()}) {
        auto join = f.join(type); auto out = join->output();
        check(out == Attrs({f.lk, f.lv, f.rk, f.rv}), "InnerLike concatenates unchanged attributes");
        auto partitions = c::CurrentAccess::get().cast<const c::PartitioningCollection>(join->output_partitioning());
        check(partitions && partitions->partitionings() == std::vector<c::PartitioningPtr>({f.lp, f.rp}) && partitions->num_partitions() == 8, "inner preserves both sides partitioning");
        check(partitions->satisfies(*make_node<c::ClusteredDistribution>(Exprs{f.lk})) && partitions->satisfies(*make_node<c::ClusteredDistribution>(Exprs{f.rk})), "downstream may use either inner join key guarantee");
    }
    for (auto type : std::vector<c::JoinType::Ptr>{make_node<c::LeftOuter>(), make_node<c::LeftSingle>()}) {
        auto join = f.join(type); auto out = join->output();
        check(join->output_partitioning() == f.lp && out[0] == f.lk && out[1] == f.lv, "left preserved partitioning and attributes");
        check_attribute(out[2], f.rk, true); check_attribute(out[3], f.rv, true);
        check(!out[3]->type_annotations()->fields()[0].nullable, "outer null extension does not change nested struct nullability");
    }
    auto right = f.join(make_node<c::RightOuter>()); auto right_out = right->output();
    check(right->output_partitioning() == f.rp && right_out[2] == f.rk, "right outer retains right guarantee");
    check_attribute(right_out[0], f.lk, true); check_attribute(right_out[1], f.lv, true);
    auto full = f.join(make_node<c::FullOuter>()); auto full_out = full->output();
    check(dynamic_cast<const c::UnknownPartitioning *>(full->output_partitioning().operator->()) && full->output_partitioning()->num_partitions() == 8, "full outer unknown keeps parallel width");
    for (size_t i = 0; i < full_out.size(); ++i) check_attribute(full_out[i], Attrs{f.lk, f.lv, f.rk, f.rv}[i], true);
    for (auto type : std::vector<c::JoinType::Ptr>{make_node<c::LeftSemi>(), make_node<c::LeftAnti>()}) {
        auto join = f.join(type); check(join->output() == f.left->output() && join->output_partitioning() == f.lp, "semi/anti output left only");
    }
    auto exists = attribute("exists", duckdb::LogicalType::BOOLEAN); auto existence = f.join(make_node<c::ExistenceJoin>(exists));
    check(existence->output() == Attrs({f.lk, f.lv, exists}) && existence->output_partitioning() == f.lp, "existence attribute appended without null extension");
    f.left = make_node<Input>(Attrs{f.lk, f.lv}, make_node<c::UnknownPartitioning>(-1));
    check(f.join(make_node<c::FullOuter>())->output_partitioning()->num_partitions() == -1, "unknown count never coerced to one");
    rejects([&] { f.join(make_node<c::Inner>())->output_partitioning(); });
    auto natural = f.join(make_node<c::NaturalJoin>(make_node<c::Inner>()));
    rejects([&] { natural->output(); }); rejects([&] { natural->output_partitioning(); });
    auto using_join = f.join(make_node<c::UsingJoin>(make_node<c::Inner>(), std::vector<std::string>{"k"}));
    rejects([&] { using_join->output(); }); rejects([&] { using_join->output_partitioning(); });
}
void copying_and_explain() {
    Fixture f; auto join = f.join(make_node<c::LeftOuter>(), true, true);
    auto copied = c::CurrentAccess::get().cast<const JoinProbe>(join->clone());
    check(copied && copied->id() != join->id() && copied->fast_equals(*join) && copied->is_skew_join() && copied->require_all_cluster_keys_for_distribution(), "concrete copy preserves config and source fields");
    check(join->expressions().size() == 2 && join->references().contains(*f.lk) && join->references().contains(*f.rk), "keys are true expression arguments");
    auto replacement = attribute("new_key");
    auto rewritten = c::CurrentAccess::get().cast<const JoinProbe>(join->transform_expressions_down([&](const c::Expression::Ptr &expr) -> std::optional<c::Expression::Ptr> { if (expr == f.lk) return replacement; return {}; }));
    check(rewritten->left_keys()[0] == replacement && rewritten->required_child_distribution().size() == 2 && c::CurrentAccess::get().cast<const c::ClusteredDistribution>(f.join(make_node<c::Inner>())->required_child_distribution()[0])->clustering()[0] == f.lk, "rewriting stays in physical expression tree");
    c::PlanOperatorIds::get()->set(join, 45);
    check(join->simple_string_with_node_id() == "JoinProbe(skew=true) LeftOuter (45)", "join explain uses operator id and type");
    c::PlanOperatorIds::get()->clear();
    auto verbose = join->verbose_string_with_operator_id();
    check(verbose.find("Left keys [1]") != std::string::npos && verbose.find("Right keys [1]") != std::string::npos && verbose.find("Join type: LeftOuter") != std::string::npos && verbose.find("Join condition: None") != std::string::npos, "join explain fields");
    auto condition = c::Literal::true_literal();
    auto conditional = make_node<JoinProbe>(Exprs{f.lk}, Exprs{f.rk}, make_node<c::Inner>(), f.left, f.right, false, false, condition);
    check(conditional->expressions().size() == 3 && conditional->verbose_string_with_operator_id().find("Join condition: None") == std::string::npos, "condition participates in expressions and explain");
    rejects([&] { conditional->execute(); });
}
void validate_real_join_contracts() {
    using Validator = e::exchange::ValidateRequirements;
    Fixture f;
    f.rk = attribute("rk", duckdb::LogicalType::INTEGER);
    f.rp = make_node<c::HashPartitioning>(Exprs{f.rk}, 8);
    f.right = make_node<Input>(Attrs{f.rk, f.rv}, f.rp);
    auto valid = f.join(make_node<c::Inner>());
    check(Validator::validate(*valid) && Validator::validate(*valid, *make_node<c::ClusteredDistribution>(Exprs{f.rk})), "real ShuffledJoin requirements consumed by validator");
    auto full = f.join(make_node<c::FullOuter>());
    check(Validator::validate(*full) && !Validator::validate(*full, *make_node<c::ClusteredDistribution>(Exprs{f.lk})), "valid full outer loses clustered output guarantee");
    f.right = make_node<Input>(Attrs{f.rk, f.rv}, make_node<c::HashPartitioning>(Exprs{f.rk}, 12));
    check(!Validator::validate(*f.join(make_node<c::Inner>())), "individual clustered satisfaction cannot hide real join width mismatch");
}

}

TEST(SparkShuffledJoin, Distributions) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { distributions(); });
    host.collect();
    host.close();
}

TEST(SparkShuffledJoin, OutputAndPartitioning) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { output_and_partitioning(); });
    host.collect();
    host.close();
}

TEST(SparkShuffledJoin, CopyingAndExplain) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { copying_and_explain(); });
    host.collect();
    host.close();
}

TEST(SparkShuffledJoin, ValidateRealJoinContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { validate_real_join_contracts(); });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
