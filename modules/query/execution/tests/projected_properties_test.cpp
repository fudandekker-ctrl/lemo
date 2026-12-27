#include "gtest_runner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/alias_aware_output_expression.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst; namespace e=lemo::execution;
using Exprs=c::Expression::Children; using Named=e::PlanningBorrow<const c::NamedExpression>; using NamedList=std::vector<Named>;
using Combined=e::PartitioningPreservingUnaryExecNode<e::OrderPreservingUnaryExecNode>;
void check(bool b,const char *m) {if (!b) throw std::runtime_error(m);}
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
auto attr(const char *s) {return make_node<c::AttributeReference>(s,duckdb::LogicalType::INTEGER);}
auto alias(c::Expression::Ptr expression,const char *name) {return make_node<c::Alias>(expression,name);}
c::SortOrder::Ordering ascending(c::Expression::Ptr expression) {return {make_node<c::SortOrder>(expression,c::SortDirection::ascending())};}
class Input final : public e::LeafExecNode {
    using StoredOrder = std::vector<cppgc::Member<const c::SortOrder>>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::Partitioning>, StoredOrder, int> fields; };
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) {
        auto stored = c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering);
        return {prepare_base(access), {access.member(partitioning), std::move(stored), 0}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override { ++fields_.get<2>(); return partitioning(); }
    void replace_partitioning(c::PartitioningPtr value) const {
        fields_.get<0>() = c::CurrentAccess::get().member(value);
    }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrder>::read(access, fields_.get<1>()); }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input leaf"); return make_node<Input>(partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "no input fixture expressions"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &p) const override { return *partitioning() == *static_cast<const Input &>(p).partitioning(); }
    size_t parameter_hash() const override { return static_cast<size_t>(partitioning()->num_partitions()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("property fixture cannot compute"); }
private:
    c::PartitioningPtr partitioning() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    mutable c::PlanningFields<cppgc::Member<const c::Partitioning>, StoredOrder, int> fields_;
};
// All variants use the real alias-aware traits. No ProjectExec/row evaluator is
// impersonated; native local execution remains unavailable in this fixture.
template<class Base = Combined> class Projection final : public Base {
    using StoredOutput = std::vector<cppgc::Member<const c::NamedExpression>>;
    struct GCArgs { typename Base::GCBase base; std::tuple<StoredOutput> fields; };
    friend struct lemo::catalyst::NodeFactory<Projection>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, NamedList output, typename Base::Ptr child,
            c::AliasProjectionOptions options = {}) {
        auto stored = c::FieldCodec<NamedList>::store(access, output);
        return {Base::prepare_base(access, options, child), {std::move(stored)}};
    }
public:
    using typename Base::Ptr; using typename Base::Children; using typename Base::Attributes;
    using typename Base::Expressions; using typename Base::JsonFields;
    Projection(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    NamedList projects() const { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOutput>::read(access, fields_.template get<0>()); }
    Attributes output() const override { Attributes out; for (const auto &item : projects()) out.push_back(item->to_attribute()); return out; }
    std::string node_name() const override { return "Projection"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
protected:
    NamedList output_expressions() const override { return projects(); }
    c::SortOrder::Ordering ordering_expressions() const { return this->child()->output_ordering(); }
    Expressions expression_arguments() const override { return c::collect_expression_arguments(projects()); }
    Ptr copy_with_children(Children children) const override { return make_node<Projection>(projects(), children.at(0), this->alias_projection_options()); }
    Ptr copy_with_expressions(Expressions expressions) const override { c::ExpressionFieldRewriter r(expressions); auto out = r.rewrite(projects()); r.require_consumed(); return make_node<Projection>(out, this->child(), this->alias_projection_options()); }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const Projection &>(p);
        const auto own = projects(), theirs = other.projects();
        if (own.size() != theirs.size() || this->alias_projection_options().candidate_limit != other.alias_projection_options().candidate_limit) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = 0; for (const auto &item : projects()) hash ^= item->hash_code(); return hash; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("native Project Task is not installed"); }
private:
    c::PlanningFields<StoredOutput> fields_;
};
std::vector<c::PartitioningPtr> alternatives(c::PartitioningPtr p) {if(auto ps=c::CurrentAccess::get().cast<const c::PartitioningCollection>(p))return ps->partitionings();return {p};}
void limits_and_composition() {
    auto a=attr("a"); auto x=alias(a,"x"),y=alias(a,"y"),z=alias(a,"z");
    auto input=make_node<Input>(make_node<c::HashPartitioning>(Exprs{a},8),ascending(a));
    for(int limit:{0,1,2,5}) {
        auto projection=make_node<Projection<>>(NamedList{x,y,z},input,c::AliasProjectionOptions{limit,false});
        auto p=projection->output_partitioning();auto order=projection->output_ordering();
        if(limit==0)check(dynamic_cast<const c::UnknownPartitioning *>(p.operator->()) && p->num_partitions()==8 && order.empty(),"zero candidates loses guarantee, not parallel width");
        else {
            const size_t count=std::min(3,limit);auto ps=alternatives(p);check(ps.size()==count && order.size()==1 && order[0]->same_order_expressions().size()==count-1,"source multi-alias limits for partitioning and ordering");
            for(const auto &candidate:ps)check(candidate->num_partitions()==8,"all alias candidates keep width");
            check(e::exchange::ValidateRequirements::validate(*projection,*make_node<c::ClusteredDistribution>(Exprs{z->to_attribute()})),"projected partitioning consumed by real requirements validator");
        }
    }
    auto only_partition=make_node<Projection<e::PartitioningPreservingUnaryExecNode<>>>(NamedList{x},input);
    check(only_partition->output_ordering().empty() && dynamic_cast<const c::HashPartitioning *>(only_partition->output_partitioning().operator->()),"partition trait alone does not add ordering");
    auto only_order=make_node<Projection<e::OrderPreservingUnaryExecNode>>(NamedList{x},input);
    check(only_order->output_ordering().size()==1 && only_order->output_partitioning()->num_partitions()==0,"ordering trait alone does not add partition guarantee");
    auto cloned=c::CurrentAccess::get().cast<const Projection<>>(make_node<Projection<>>(NamedList{x,y},input)->clone());
    check(cloned && alternatives(cloned->output_partitioning()).size()==2 && cloned->output_ordering().size()==1,"combined trait copy retains one alias-aware state contract");
}
void pruning_flattening_and_nonexpressions() {
    auto a=attr("a"),b=attr("b");auto ha=make_node<c::HashPartitioning>(Exprs{a},8),hb=make_node<c::HashPartitioning>(Exprs{b},8);c::PartitioningPtr unknown=make_node<c::UnknownPartitioning>(8);
    auto nested=make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{ha,make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hb,unknown}),ha});
    auto input=make_node<Input>(nested,c::SortOrder::Ordering{ascending(a)[0],ascending(b)[0]});
    auto raw=make_node<Projection<>>(NamedList{a},input,c::AliasProjectionOptions{0,false});auto ps=alternatives(raw->output_partitioning());
    check(ps.size()==3 && ps[0]==ha && ps[1]==unknown && ps[2]==ha,"no-alias flattens/prunes without candidate limit or global dedup");
    check(raw->output_ordering().size()==1,"ordering keeps only the valid prefix");
    auto x=alias(a,"x");auto projected=make_node<Projection<>>(NamedList{x},input);auto projected_ps=alternatives(projected->output_partitioning());
    check(projected_ps.size()==3 && projected_ps[1]==unknown && c::CurrentAccess::get().cast<const c::HashPartitioning>(projected_ps[0])->expressions()[0]->semantic_equals(*x->to_attribute()),"alias path retains nonexpression alternatives and flattens collections");
    auto invalid=make_node<Input>(make_node<c::HashPartitioning>(Exprs{a,b},8));auto cropped=make_node<Projection<>>(NamedList{a},invalid);
    check(dynamic_cast<const c::UnknownPartitioning *>(cropped->output_partitioning().operator->()) && cropped->output_partitioning()->num_partitions()==8,"dropped key loses full Hash guarantee without single-task fallback");
    auto unknown_width=make_node<Input>(make_node<c::UnknownPartitioning>(-1));
    auto disabled=make_node<Projection<>>(NamedList{x},unknown_width,c::AliasProjectionOptions{0,false});
    check(disabled->output_partitioning()->num_partitions()==-1,"unknown width remains unknown");
    auto first_native=make_node<Input>(make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{unknown,ha}));
    auto cap=make_node<Projection<>>(NamedList{x},first_native,c::AliasProjectionOptions{1,false});check(cap->output_partitioning()==unknown,"global cap counts nonexpression candidates in source order");
}
void complex_aliases_dedup_and_bounded_expansion() {
    auto a=attr("a");auto expression=make_node<c::Coalesce>(Exprs{a,a});
    auto input=make_node<Input>(make_node<c::HashPartitioning>(Exprs{expression},8),ascending(expression));
    auto x=alias(expression,"x"),y=alias(expression,"y");auto complex=make_node<Projection<>>(NamedList{x,y},input);
    auto candidates=alternatives(complex->output_partitioning());
    check(candidates.size()==2 && c::CurrentAccess::get().cast<const c::HashPartitioning>(candidates[0])->expressions()[0]->semantic_equals(*y->to_attribute()) && complex->output_ordering()[0]->child()->semantic_equals(*y->to_attribute()),"complex expression aliases use source reverse declaration order");
    auto aa=alias(a,"aa"),bb=alias(a,"bb");auto child_aliases=make_node<Projection<>>(NamedList{aa,bb},input);
    check(alternatives(child_aliases->output_partitioning()).size()==4,"noncommutative native expression retains all distinct alias combinations");
    auto duplicates=make_node<Projection<>>(NamedList{aa,bb,bb},make_node<Input>(make_node<c::HashPartitioning>(Exprs{a},8)),c::AliasProjectionOptions{3,false});
    check(alternatives(duplicates->output_partitioning()).size()==2,"dedup canonical candidates within each source partitioning");
    Exprs many(40,a);auto exponential=make_node<Input>(make_node<c::HashPartitioning>(many,8));
    auto bounded=make_node<Projection<>>(NamedList{aa,bb},exponential,c::AliasProjectionOptions{2,false});
    check(alternatives(bounded->output_partitioning()).size()==2,"SPARK-46609 lazy bounded expansion does not enumerate 2^40 candidates");
    auto flattened=make_node<Input>(make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{make_node<c::HashPartitioning>(Exprs{a},8),make_node<c::HashPartitioning>(Exprs{a},8)}));
    auto no_global_dedup=make_node<Projection<>>(NamedList{aa},flattened);check(alternatives(no_global_dedup->output_partitioning()).size()==2,"dedup scope resets between original partitioning alternatives");
}
void canonical_host_services() {
    e::PlanningHeapHost first, second;
    auto partition = first.export_root([](e::PlanningOwnerAccess &) { return c::SinglePartition::instance(); });
    auto mode = first.export_root([](e::PlanningOwnerAccess &) { return c::IdentityBroadcastMode::instance(); });
    auto spec = first.export_root([](e::PlanningOwnerAccess &) { return c::SinglePartitionShuffleSpec::instance(); });
    first.collect();
    first.invoke([&](e::PlanningOwnerAccess &access) {
        check(access.borrow(partition) == c::SinglePartition::instance(), "SinglePartition retains source case-object identity in one host");
        check(access.borrow(mode) == c::IdentityBroadcastMode::instance(), "broadcast identity mode retains source case-object identity in one host");
        check(access.borrow(spec) == c::SinglePartitionShuffleSpec::instance(), "single-partition shuffle spec retains source case-object identity in one host");
    });
    second.invoke([&](e::PlanningOwnerAccess &access) {
        check(c::SinglePartition::instance() == c::SinglePartition::instance(), "second host has its own canonical partition");
        bool rejected = false;
        try { (void)access.borrow(partition); } catch (const std::logic_error &) { rejected = true; }
        check(rejected, "canonical host services never admit another host's root");
    });
    partition.reset(); mode.reset(); spec.reset();
    first.close(); second.close();
}

}

TEST(SparkProjectedProperties, ProjectEqualityPreservesOrderedExpressionsAndOptions) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        NamedList projects;
        c::LogicalPlan::Attributes output;
        for (size_t i = 0; i < 64; ++i) {
            auto attribute = attr(("column_" + std::to_string(i)).c_str());
            projects.push_back(attribute); output.push_back(attribute);
        }
        auto child = make_node<Input>(make_node<c::UnknownPartitioning>(1));
        auto left = make_node<e::ProjectExec>(projects, child);
        auto equal = make_node<e::ProjectExec>(projects, child);
        check(left != equal && left->fast_equals(*equal), "distinct wide Projects preserve ordered equality");
        auto changed = projects;
        changed.back() = attr("different");
        check(!left->fast_equals(*make_node<e::ProjectExec>(changed, child)), "last ordinal mismatch remains visible");
        changed = projects; std::swap(changed.front(), changed.back());
        check(!left->fast_equals(*make_node<e::ProjectExec>(changed, child)), "expression ordering remains significant");
        changed = projects; changed.pop_back();
        check(!left->fast_equals(*make_node<e::ProjectExec>(changed, child)), "projection width remains significant");
        c::AliasProjectionOptions options;
        const auto defaults = options;
        ++options.candidate_limit;
        check(!left->fast_equals(*make_node<e::ProjectExec>(projects, child, options)), "physical alias candidate limit remains significant");
        options = defaults;
        options.empty_to_null_ordering_compatible = !options.empty_to_null_ordering_compatible;
        check(!left->fast_equals(*make_node<e::ProjectExec>(projects, child, options)), "physical null ordering option remains significant");
        auto logical_child = make_node<c::LocalRelation>(output);
        auto logical = make_node<c::Project>(projects, logical_child);
        check(logical->fast_equals(*make_node<c::Project>(projects, logical_child)), "wide logical Project equality");
        changed = projects; std::swap(changed.front(), changed.back());
        check(!logical->fast_equals(*make_node<c::Project>(changed, logical_child)), "logical expression ordering remains significant");
        check(make_node<e::ProjectExec>(NamedList{}, child)->fast_equals(*make_node<e::ProjectExec>(NamedList{}, child)), "empty physical Projects remain equal");
        check(make_node<c::Project>(NamedList{}, logical_child)->fast_equals(*make_node<c::Project>(NamedList{}, logical_child)), "empty logical Projects remain equal");
    });
    host.close();
}

TEST(SparkProjectedProperties, ReusesProjectionOnlyForCurrentChildPartitioning) {
    e::PlanningHeapHost host;
    auto root = host.export_root([](e::PlanningOwnerAccess &) {
        auto a = attr("a");
        auto child = make_node<Input>(make_node<c::HashPartitioning>(Exprs{a}, 8));
        auto project = make_node<e::ProjectExec>(NamedList{alias(a, "x"), alias(a, "y")}, child);
        auto first = project->output_partitioning();
        check(alternatives(first).size() == 2 && project->output_partitioning() == first,
              "repeated projection retains both alternatives without rebuilding the collection");
        check(project->output_ordering().empty(), "unordered input supplies no ordering");
        return project;
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto project = access.borrow(root);
        auto input = access.cast<const Input>(project->child());
        auto projected = project->output_partitioning();
        auto clustered = make_node<c::ClusteredDistribution>(Exprs{project->output().front()});
        check(alternatives(projected).size() == 2 && e::exchange::ValidateRequirements::validate(*project, *clustered),
              "projected partitionings survive collection and satisfy the projected key");
        input->replace_partitioning(make_node<c::HashPartitioning>(Exprs{attr("a")}, 8));
        auto cropped = project->output_partitioning();
        check(access.cast<const c::UnknownPartitioning>(cropped) && cropped->num_partitions() == 8 &&
                  !e::exchange::ValidateRequirements::validate(*project, *clustered),
              "same name and width with a fresh ExprId invalidate the previous guarantee");
        input->replace_partitioning(make_node<c::UnknownPartitioning>(17));
        check(project->output_partitioning()->num_partitions() == 17,
              "a new input width is visible on the same projection");
    });
    root.reset();
    host.close();
}

TEST(SparkProjectedProperties, LimitsAndComposition) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        limits_and_composition();
    });
    host.collect();
    host.close();
}

TEST(SparkProjectedProperties, PruningFlatteningAndNonexpressions) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        pruning_flattening_and_nonexpressions();
    });
    host.collect();
    host.close();
}

TEST(SparkProjectedProperties, ComplexAliasesDedupAndBoundedExpansion) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        complex_aliases_dedup_and_bounded_expansion();
    });
    host.collect();
    host.close();
}

TEST(SparkProjectedProperties, CanonicalHostServices) {
    canonical_host_services();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
