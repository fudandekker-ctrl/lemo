#include "cspark/execution/joins/shuffled_join.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace j = cspark::execution::joins;
using Exprs = e::SparkPlan::Expressions;
using Attrs = e::SparkPlan::Attributes;
void check(bool v, const char *s) { if (!v) throw std::runtime_error(s); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected invalid join"); }
c::AttributePtr attribute(const char *name, const duckdb::LogicalType &type = duckdb::LogicalType::INTEGER) {
    return std::make_shared<c::AttributeReference>(name, type, false,
        c::MetadataBuilder().put("origin", std::string(name)).build(), c::ExprId::new_expr_id(), std::vector<std::string>{"table"});
}
c::AttributePtr nested_attribute() {
    auto type = duckdb::LogicalType::STRUCT({{"nested", duckdb::LogicalType::INTEGER}});
    auto facts = c::TypeAnnotations::struct_type(type, {{"nested", duckdb::LogicalType::INTEGER, false, {}, {}}});
    return std::make_shared<c::AttributeReference>("rv", type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, facts);
}
class Input final : public e::LeafExecNode {
public:
    Input(Attrs attrs, c::PartitioningPtr partitioning) : attrs_(std::move(attrs)), partitioning_(std::move(partitioning)) {}
    Attrs output() const override { return attrs_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {attrs_.begin(), attrs_.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input leaf"); return std::make_shared<Input>(attrs_, partitioning_); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto attrs = r.rewrite(attrs_); r.require_consumed(); return std::make_shared<Input>(attrs, partitioning_); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Input &>(p); if (!(*partitioning_ == *other.partitioning_) || attrs_.size() != other.attrs_.size()) return false; for (size_t i = 0; i < attrs_.size(); ++i) if (!attrs_[i]->fast_equals(*other.attrs_[i])) return false; return true; }
    size_t parameter_hash() const override { return static_cast<size_t>(partitioning_->num_partitions()); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("no data backend in property fixture"); }
private:
    Attrs attrs_;
    c::PartitioningPtr partitioning_;
};
// Exercises only actual shared ShuffledJoin contracts, not a fake SQL join.
class JoinProbe final : public j::ShuffledJoin {
public:
    JoinProbe(Exprs left_keys, Exprs right_keys, c::JoinType::Ptr type, Ptr left, Ptr right,
              bool skew = false, bool all = false, std::optional<c::Expression::Ptr> condition = {})
        : ShuffledJoin(std::move(left), std::move(right), all), left_keys_(std::move(left_keys)),
          right_keys_(std::move(right_keys)), type_(std::move(type)), skew_(skew), condition_(std::move(condition)) {}
    const c::JoinType::Ptr &join_type() const override { return type_; }
    const std::optional<c::Expression::Ptr> &condition() const override { return condition_; }
    const Expressions &left_keys() const override { return left_keys_; }
    const Expressions &right_keys() const override { return right_keys_; }
    bool is_skew_join() const override { return skew_; }
    std::string arg_string(size_t) const override { return type_->to_string(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    std::string shuffled_join_node_name() const override { return "JoinProbe"; }
    Expressions expression_arguments() const override { return c::collect_expression_arguments(left_keys_, right_keys_, condition_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<JoinProbe>(left_keys_, right_keys_, type_, children.at(0), children.at(1), skew_, require_all_cluster_keys_for_distribution(), condition_); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto l = r.rewrite(left_keys_); auto right = r.rewrite(right_keys_); auto cond = r.rewrite(condition_); r.require_consumed(); return std::make_shared<JoinProbe>(l, right, type_, left(), this->right(), skew_, require_all_cluster_keys_for_distribution(), cond); }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const JoinProbe &>(p);
        if (*type_ != *other.type_ || skew_ != other.skew_ || require_all_cluster_keys_for_distribution() != other.require_all_cluster_keys_for_distribution()) return false;
        const auto a = expression_arguments(), b = other.expression_arguments(); if (a.size() != b.size()) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
        return left_keys_.size() == other.left_keys_.size() && right_keys_.size() == other.right_keys_.size() && bool(condition_) == bool(other.condition_);
    }
    size_t parameter_hash() const override { size_t h = type_->hash_code(); for (const auto &e : expression_arguments()) h ^= e->hash_code(); return h; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("join native Task not installed"); }
private:
    const Exprs left_keys_, right_keys_;
    const c::JoinType::Ptr type_;
    const bool skew_;
    const std::optional<c::Expression::Ptr> condition_;
};
struct Fixture {
    c::AttributePtr lk = attribute("lk"), lv = attribute("lv"), rk = attribute("rk", duckdb::LogicalType::VARCHAR), rv = nested_attribute();
    c::PartitioningPtr lp = std::make_shared<c::HashPartitioning>(Exprs{lk}, 8), rp = std::make_shared<c::HashPartitioning>(Exprs{rk}, 8);
    e::SparkPlan::Ptr left = std::make_shared<Input>(Attrs{lk, lv}, lp), right = std::make_shared<Input>(Attrs{rk, rv}, rp);
    std::shared_ptr<JoinProbe> join(c::JoinType::Ptr type, bool skew = false, bool all = false) {
        return std::make_shared<JoinProbe>(Exprs{lk}, Exprs{rk}, std::move(type), left, right, skew, all);
    }
};
void check_attribute(const c::AttributePtr &a, const c::AttributePtr &original, bool nullable) {
    check(a->expr_id() == original->expr_id() && a->data_type() == original->data_type() && a->name() == original->name() && a->qualifier() == original->qualifier() && a->metadata() == original->metadata() && c::same_type_annotations(a->type_annotations(), original->type_annotations()), "null extension retains field identity and native type");
    check(a->nullable() == nullable, "join output nullability");
}
void distributions() {
    Fixture f; auto inner = f.join(std::make_shared<c::Inner>());
    auto req = inner->required_child_distribution();
    auto l = std::dynamic_pointer_cast<const c::ClusteredDistribution>(req[0]), r = std::dynamic_pointer_cast<const c::ClusteredDistribution>(req[1]);
    check(l && r && l->clustering()[0] == f.lk && r->clustering()[0] == f.rk && !l->required_num_partitions() && !r->required_num_partitions(), "ordinary join requests separate clustered inputs, no fixed single task");
    check(!l->require_all_cluster_keys() && f.lk->data_type() != f.rk->data_type(), "unlike key types do not manufacture AllTuples in this trait");
    auto strict = f.join(std::make_shared<c::Inner>(), false, true);
    check(std::dynamic_pointer_cast<const c::ClusteredDistribution>(strict->required_child_distribution()[0])->require_all_cluster_keys(), "query config snapshot controls all keys");
    auto skew = f.join(std::make_shared<c::Inner>(), true);
    auto skew_req = skew->required_child_distribution();
    check(dynamic_cast<const c::UnspecifiedDistribution *>(skew_req[0].get()) && dynamic_cast<const c::UnspecifiedDistribution *>(skew_req[1].get()), "skew requirements unspecified, not single");
    check(skew->node_name() == "JoinProbe(skew=true)" && inner->node_name() == "JoinProbe", "source skew explain name");
    auto empty = std::make_shared<JoinProbe>(Exprs{}, Exprs{}, std::make_shared<c::Inner>(), f.left, f.right);
    rejects([&] { empty->required_child_distribution(); });
    check(empty->verbose_string_with_operator_id().find("Left keys") == std::string::npos, "no key explain if both empty");
    check(inner->required_child_ordering().size() == 2 && inner->required_child_ordering()[0].empty() && inner->output_ordering().empty(), "shared trait does not invent sort merge or hash ordering");
}
void output_and_partitioning() {
    Fixture f;
    for (auto type : std::vector<c::JoinType::Ptr>{std::make_shared<c::Inner>(), std::make_shared<c::Cross>()}) {
        auto join = f.join(type); auto out = join->output();
        check(out == Attrs({f.lk, f.lv, f.rk, f.rv}), "InnerLike concatenates unchanged attributes");
        auto partitions = std::dynamic_pointer_cast<const c::PartitioningCollection>(join->output_partitioning());
        check(partitions && partitions->partitionings() == std::vector<c::PartitioningPtr>({f.lp, f.rp}) && partitions->num_partitions() == 8, "inner preserves both sides partitioning");
        check(partitions->satisfies(c::ClusteredDistribution({f.lk})) && partitions->satisfies(c::ClusteredDistribution({f.rk})), "downstream may use either inner join key guarantee");
    }
    for (auto type : std::vector<c::JoinType::Ptr>{std::make_shared<c::LeftOuter>(), std::make_shared<c::LeftSingle>()}) {
        auto join = f.join(type); auto out = join->output();
        check(join->output_partitioning() == f.lp && out[0] == f.lk && out[1] == f.lv, "left preserved partitioning and attributes");
        check_attribute(out[2], f.rk, true); check_attribute(out[3], f.rv, true);
        check(!out[3]->type_annotations()->fields()[0].nullable, "outer null extension does not change nested struct nullability");
    }
    auto right = f.join(std::make_shared<c::RightOuter>()); auto right_out = right->output();
    check(right->output_partitioning() == f.rp && right_out[2] == f.rk, "right outer retains right guarantee");
    check_attribute(right_out[0], f.lk, true); check_attribute(right_out[1], f.lv, true);
    auto full = f.join(std::make_shared<c::FullOuter>()); auto full_out = full->output();
    check(dynamic_cast<const c::UnknownPartitioning *>(full->output_partitioning().get()) && full->output_partitioning()->num_partitions() == 8, "full outer unknown keeps parallel width");
    for (size_t i = 0; i < full_out.size(); ++i) check_attribute(full_out[i], Attrs{f.lk, f.lv, f.rk, f.rv}[i], true);
    for (auto type : std::vector<c::JoinType::Ptr>{std::make_shared<c::LeftSemi>(), std::make_shared<c::LeftAnti>()}) {
        auto join = f.join(type); check(join->output() == f.left->output() && join->output_partitioning() == f.lp, "semi/anti output left only");
    }
    auto exists = attribute("exists", duckdb::LogicalType::BOOLEAN); auto existence = f.join(std::make_shared<c::ExistenceJoin>(exists));
    check(existence->output() == Attrs({f.lk, f.lv, exists}) && existence->output_partitioning() == f.lp, "existence attribute appended without null extension");
    f.left = std::make_shared<Input>(Attrs{f.lk, f.lv}, std::make_shared<c::UnknownPartitioning>(-1));
    check(f.join(std::make_shared<c::FullOuter>())->output_partitioning()->num_partitions() == -1, "unknown count never coerced to one");
    rejects([&] { f.join(std::make_shared<c::Inner>())->output_partitioning(); });
    auto natural = f.join(std::make_shared<c::NaturalJoin>(std::make_shared<c::Inner>()));
    rejects([&] { natural->output(); }); rejects([&] { natural->output_partitioning(); });
    auto using_join = f.join(std::make_shared<c::UsingJoin>(std::make_shared<c::Inner>(), std::vector<std::string>{"k"}));
    rejects([&] { using_join->output(); }); rejects([&] { using_join->output_partitioning(); });
}
void copying_and_explain() {
    Fixture f; auto join = f.join(std::make_shared<c::LeftOuter>(), true, true);
    auto copied = std::dynamic_pointer_cast<const JoinProbe>(join->clone());
    check(copied && copied->id() != join->id() && copied->fast_equals(*join) && copied->is_skew_join() && copied->require_all_cluster_keys_for_distribution(), "concrete copy preserves config and source fields");
    check(join->expressions().size() == 2 && join->references().contains(*f.lk) && join->references().contains(*f.rk), "keys are true expression arguments");
    auto replacement = attribute("new_key");
    auto rewritten = std::dynamic_pointer_cast<const JoinProbe>(join->transform_expressions_down([&](const c::Expression::Ptr &expr) -> std::optional<c::Expression::Ptr> { if (expr == f.lk) return replacement; return {}; }));
    check(rewritten->left_keys()[0] == replacement && rewritten->required_child_distribution().size() == 2 && std::dynamic_pointer_cast<const c::ClusteredDistribution>(f.join(std::make_shared<c::Inner>())->required_child_distribution()[0])->clustering()[0] == f.lk, "rewriting stays in physical expression tree");
    c::PlanOperatorIds::get()[join] = 45;
    check(join->simple_string_with_node_id() == "JoinProbe(skew=true) LeftOuter (45)", "join explain uses operator id and type");
    c::PlanOperatorIds::get().clear();
    auto verbose = join->verbose_string_with_operator_id();
    check(verbose.find("Left keys [1]") != std::string::npos && verbose.find("Right keys [1]") != std::string::npos && verbose.find("Join type: LeftOuter") != std::string::npos && verbose.find("Join condition: None") != std::string::npos, "join explain fields");
    auto condition = c::Literal::true_literal();
    auto conditional = std::make_shared<JoinProbe>(Exprs{f.lk}, Exprs{f.rk}, std::make_shared<c::Inner>(), f.left, f.right, false, false, condition);
    check(conditional->expressions().size() == 3 && conditional->verbose_string_with_operator_id().find("Join condition: None") == std::string::npos, "condition participates in expressions and explain");
    rejects([&] { conditional->execute(); });
}
void validate_real_join_contracts() {
    using Validator = e::exchange::ValidateRequirements;
    Fixture f;
    f.rk = attribute("rk", duckdb::LogicalType::INTEGER);
    f.rp = std::make_shared<c::HashPartitioning>(Exprs{f.rk}, 8);
    f.right = std::make_shared<Input>(Attrs{f.rk, f.rv}, f.rp);
    auto valid = f.join(std::make_shared<c::Inner>());
    check(Validator::validate(*valid) && Validator::validate(*valid, c::ClusteredDistribution({f.rk})), "real ShuffledJoin requirements consumed by validator");
    auto full = f.join(std::make_shared<c::FullOuter>());
    check(Validator::validate(*full) && !Validator::validate(*full, c::ClusteredDistribution({f.lk})), "valid full outer loses clustered output guarantee");
    f.right = std::make_shared<Input>(Attrs{f.rk, f.rv}, std::make_shared<c::HashPartitioning>(Exprs{f.rk}, 12));
    check(!Validator::validate(*f.join(std::make_shared<c::Inner>())), "individual clustered satisfaction cannot hide real join width mismatch");
}

}
int main() { try { distributions(); output_and_partitioning(); copying_and_explain(); validate_real_join_contracts(); std::cout << "BaseJoinExec / ShuffledJoin planning contracts passed\n"; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
