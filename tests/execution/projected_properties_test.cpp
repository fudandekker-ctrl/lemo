#include "cspark/execution/alias_aware_output_expression.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst; namespace e=cspark::execution;
using Exprs=c::Expression::Children; using Named=std::shared_ptr<const c::NamedExpression>; using NamedList=std::vector<Named>;
using Combined=e::PartitioningPreservingUnaryExecNode<e::OrderPreservingUnaryExecNode>;
void check(bool b,const char *m) {if (!b) throw std::runtime_error(m);}
auto attr(const char *s) {return std::make_shared<c::AttributeReference>(s,duckdb::LogicalType::INTEGER);}
auto alias(c::Expression::Ptr expression,const char *name) {return std::make_shared<c::Alias>(expression,name);}
c::SortOrder::Ordering ascending(c::Expression::Ptr expression) {return {std::make_shared<c::SortOrder>(expression,c::SortDirection::ascending())};}
class Input final:public e::LeafExecNode {
public:
    Input(c::PartitioningPtr p,c::SortOrder::Ordering o={}):p_(std::move(p)),o_(std::move(o)) {}
    Attributes output() const override {return {};}
    c::PartitioningPtr output_partitioning() const override {++reads; return p_;}
    c::SortOrder::Ordering output_ordering() const override {return o_;}
    std::string node_name() const override {return "Input";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
    mutable int reads=0;
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_children(Children children) const override {check(children.empty(),"input leaf");return std::make_shared<Input>(p_,o_);}
    Ptr copy_with_expressions(Expressions expressions) const override {check(expressions.empty(),"no input fixture expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &p) const override {const auto &other=static_cast<const Input &>(p);return *p_==*other.p_;}
    size_t parameter_hash() const override {return static_cast<size_t>(p_->num_partitions());}
    BatchRDDPtr do_execute() const override {throw std::logic_error("property fixture cannot compute");}
private:c::PartitioningPtr p_;c::SortOrder::Ordering o_;
};
// All variants use the real alias-aware traits. No ProjectExec/row evaluator is
// impersonated; native local execution remains unavailable in this fixture.
template<class Base=Combined> class Projection final:public Base {
public:
    using typename Base::Ptr;using typename Base::Children;using typename Base::Attributes;using typename Base::Expressions;using typename Base::JsonFields;using typename Base::BatchRDDPtr;
    Projection(NamedList output,Ptr child,c::AliasProjectionOptions options={}):Base(options,std::move(child)),output_(std::move(output)) {}
    Attributes output() const override {Attributes out;for (const auto &e:output_) out.push_back(e->to_attribute());return out;}
    std::string node_name() const override {return "Projection";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    NamedList output_expressions() const override {return output_;}
    // Required by the source ordering mixin when composed; not used by the
    // partition-only variant, which must not acquire an ordering guarantee.
    c::SortOrder::Ordering ordering_expressions() const {return this->child()->output_ordering();}
    Expressions expression_arguments() const override {return c::collect_expression_arguments(output_);}
    Ptr copy_with_children(Children cs) const override {return std::make_shared<Projection>(output_,cs.at(0),this->alias_projection_options());}
    Ptr copy_with_expressions(Expressions es) const override {c::ExpressionFieldRewriter r(es);auto out=r.rewrite(output_);r.require_consumed();return std::make_shared<Projection>(out,this->child(),this->alias_projection_options());}
    bool same_parameters(const e::SparkPlan &p) const override {const auto &other=static_cast<const Projection &>(p);if(output_.size()!=other.output_.size() || this->alias_projection_options().candidate_limit!=other.alias_projection_options().candidate_limit) return false;for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*other.output_[i]))return false;return true;}
    size_t parameter_hash() const override {size_t h=0;for(const auto &e:output_)h^=e->hash_code();return h;}
    BatchRDDPtr do_execute() const override {throw std::logic_error("native Project Task is not installed");}
private:const NamedList output_;
};
std::vector<c::PartitioningPtr> alternatives(c::PartitioningPtr p) {if(auto ps=std::dynamic_pointer_cast<const c::PartitioningCollection>(p))return ps->partitionings();return {p};}
void limits_and_composition() {
    auto a=attr("a"); auto x=alias(a,"x"),y=alias(a,"y"),z=alias(a,"z");
    auto input=std::make_shared<Input>(std::make_shared<c::HashPartitioning>(Exprs{a},8),ascending(a));
    for(int limit:{0,1,2,5}) {
        auto projection=std::make_shared<Projection<>>(NamedList{x,y,z},input,c::AliasProjectionOptions{limit,false});
        auto p=projection->output_partitioning();auto order=projection->output_ordering();
        if(limit==0)check(dynamic_cast<const c::UnknownPartitioning *>(p.get()) && p->num_partitions()==8 && order.empty(),"zero candidates loses guarantee, not parallel width");
        else {
            const size_t count=std::min(3,limit);auto ps=alternatives(p);check(ps.size()==count && order.size()==1 && order[0]->same_order_expressions().size()==count-1,"source multi-alias limits for partitioning and ordering");
            for(const auto &candidate:ps)check(candidate->num_partitions()==8,"all alias candidates keep width");
            check(e::exchange::ValidateRequirements::validate(*projection,c::ClusteredDistribution({z->to_attribute()})),"projected partitioning consumed by real requirements validator");
        }
    }
    auto only_partition=std::make_shared<Projection<e::PartitioningPreservingUnaryExecNode<>>>(NamedList{x},input);
    check(only_partition->output_ordering().empty() && dynamic_cast<const c::HashPartitioning *>(only_partition->output_partitioning().get()),"partition trait alone does not add ordering");
    auto only_order=std::make_shared<Projection<e::OrderPreservingUnaryExecNode>>(NamedList{x},input);
    check(only_order->output_ordering().size()==1 && only_order->output_partitioning()->num_partitions()==0,"ordering trait alone does not add partition guarantee");
    auto cloned=std::dynamic_pointer_cast<const Projection<>>(std::make_shared<Projection<>>(NamedList{x,y},input)->clone());
    check(cloned && alternatives(cloned->output_partitioning()).size()==2 && cloned->output_ordering().size()==1,"combined trait copy retains one alias-aware state contract");
}
void pruning_flattening_and_nonexpressions() {
    auto a=attr("a"),b=attr("b");auto ha=std::make_shared<c::HashPartitioning>(Exprs{a},8),hb=std::make_shared<c::HashPartitioning>(Exprs{b},8);c::PartitioningPtr unknown=std::make_shared<c::UnknownPartitioning>(8);
    auto nested=std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{ha,std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hb,unknown}),ha});
    auto input=std::make_shared<Input>(nested,c::SortOrder::Ordering{ascending(a)[0],ascending(b)[0]});
    auto raw=std::make_shared<Projection<>>(NamedList{a},input,c::AliasProjectionOptions{0,false});auto ps=alternatives(raw->output_partitioning());
    check(ps.size()==3 && ps[0]==ha && ps[1]==unknown && ps[2]==ha,"no-alias flattens/prunes without candidate limit or global dedup");
    check(raw->output_ordering().size()==1,"ordering keeps only the valid prefix");
    auto x=alias(a,"x");auto projected=std::make_shared<Projection<>>(NamedList{x},input);auto projected_ps=alternatives(projected->output_partitioning());
    check(projected_ps.size()==3 && projected_ps[1]==unknown && std::dynamic_pointer_cast<const c::HashPartitioning>(projected_ps[0])->expressions()[0]->semantic_equals(*x->to_attribute()),"alias path retains nonexpression alternatives and flattens collections");
    auto invalid=std::make_shared<Input>(std::make_shared<c::HashPartitioning>(Exprs{a,b},8));auto cropped=std::make_shared<Projection<>>(NamedList{a},invalid);
    check(dynamic_cast<const c::UnknownPartitioning *>(cropped->output_partitioning().get()) && cropped->output_partitioning()->num_partitions()==8,"dropped key loses full Hash guarantee without single-task fallback");
    auto unknown_width=std::make_shared<Input>(std::make_shared<c::UnknownPartitioning>(-1));
    auto disabled=std::make_shared<Projection<>>(NamedList{x},unknown_width,c::AliasProjectionOptions{0,false});
    check(disabled->output_partitioning()->num_partitions()==-1,"unknown width remains unknown");
    auto first_native=std::make_shared<Input>(std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{unknown,ha}));
    auto cap=std::make_shared<Projection<>>(NamedList{x},first_native,c::AliasProjectionOptions{1,false});check(cap->output_partitioning()==unknown,"global cap counts nonexpression candidates in source order");
}
void complex_aliases_dedup_and_bounded_expansion() {
    auto a=attr("a");auto expression=std::make_shared<c::Coalesce>(Exprs{a,a});
    auto input=std::make_shared<Input>(std::make_shared<c::HashPartitioning>(Exprs{expression},8),ascending(expression));
    auto x=alias(expression,"x"),y=alias(expression,"y");auto complex=std::make_shared<Projection<>>(NamedList{x,y},input);
    auto candidates=alternatives(complex->output_partitioning());
    check(candidates.size()==2 && std::dynamic_pointer_cast<const c::HashPartitioning>(candidates[0])->expressions()[0]->semantic_equals(*y->to_attribute()) && complex->output_ordering()[0]->child()->semantic_equals(*y->to_attribute()),"complex expression aliases use source reverse declaration order");
    auto aa=alias(a,"aa"),bb=alias(a,"bb");auto child_aliases=std::make_shared<Projection<>>(NamedList{aa,bb},input);
    check(alternatives(child_aliases->output_partitioning()).size()==4,"noncommutative native expression retains all distinct alias combinations");
    auto duplicates=std::make_shared<Projection<>>(NamedList{aa,bb,bb},std::make_shared<Input>(std::make_shared<c::HashPartitioning>(Exprs{a},8)),c::AliasProjectionOptions{3,false});
    check(alternatives(duplicates->output_partitioning()).size()==2,"dedup canonical candidates within each source partitioning");
    Exprs many(40,a);auto exponential=std::make_shared<Input>(std::make_shared<c::HashPartitioning>(many,8));
    auto bounded=std::make_shared<Projection<>>(NamedList{aa,bb},exponential,c::AliasProjectionOptions{2,false});
    check(alternatives(bounded->output_partitioning()).size()==2,"SPARK-46609 lazy bounded expansion does not enumerate 2^40 candidates");
    auto flattened=std::make_shared<Input>(std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{std::make_shared<c::HashPartitioning>(Exprs{a},8),std::make_shared<c::HashPartitioning>(Exprs{a},8)}));
    auto no_global_dedup=std::make_shared<Projection<>>(NamedList{aa},flattened);check(alternatives(no_global_dedup->output_partitioning()).size()==2,"dedup scope resets between original partitioning alternatives");
}
}
int main(){try{limits_and_composition();pruning_flattening_and_nonexpressions();complex_aliases_dedup_and_bounded_expansion();std::cout<<"physical alias-aware properties passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
