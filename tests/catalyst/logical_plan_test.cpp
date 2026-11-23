#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using Ptr = c::LogicalPlan::Ptr;
using Exprs = c::LogicalPlan::Expressions;
using Attrs = c::LogicalPlan::Attributes;
using Children = c::LogicalPlan::Children;
void check(bool condition,const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected rejection: "+text);
}
bool same_attrs(const Attrs &l,const Attrs &r) {
    if(l.size()!=r.size())return false;
    for(size_t i=0;i<l.size();++i)if(!l[i]->fast_equals(*r[i]))return false;
    return true;
}
const c::LogicalPlan::Resolver resolver=[](const std::string &l,const std::string &r){return d::Identifier(l)==d::Identifier(r);};
class TestLeaf : public c::ExposesMetadataColumns<c::LeafNode> {
public:
    TestLeaf(int token,Attrs output={},Attrs metadata={},c::Statistics statistics=c::Statistics(10,2),bool streaming=false,bool available=true)
        : token_(token),output_(std::move(output)),metadata_(std::move(metadata)),statistics_(std::move(statistics)),streaming_(streaming),available_(available) {}
    Attrs output() const override { return output_; }
    Attrs metadata_output() const override { return metadata_; }
    bool is_streaming() const override { return streaming_; }
    bool resolved() const override { return available_ && LogicalPlan::resolved(); }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { ++stats_calls;return statistics_; }
    void refresh() const override { ++refresh_calls; }
    Ptr with_metadata_columns() const override { return self(); }
    std::vector<std::shared_ptr<const c::AttributeReference>> available_metadata(
        const std::vector<std::shared_ptr<const c::AttributeReference>> &input,bool rename=true) const {
        return metadata_output_without_conflicts(input,resolver,rename);
    }
    mutable int stats_calls=0,refresh_calls=0;
    std::string node_name() const override { return "TestLeaf"; }
    std::string arg_string(size_t) const override { return std::to_string(token_); }
    std::string code_arguments() const override { return std::to_string(token_); }
    JsonFields json_fields() const override { return {}; }
protected:
    // Metadata is the fixture's immutable backend annotation, not an ordinary
    // constructor expression list in the plan Product contract.
    Exprs expression_arguments() const override { return {output_.begin(),output_.end()}; }
    Ptr copy_with_expressions(Exprs expressions) const override {
        Attrs output;
        for(const auto &e:expressions) {auto a=std::dynamic_pointer_cast<const c::Attribute>(e);if(!a)throw std::invalid_argument("leaf requires attributes");output.push_back(a);}
        return std::make_shared<TestLeaf>(token_,std::move(output),metadata_,statistics_,streaming_,available_);
    }
    Ptr copy_with_children(Children) const override { return std::make_shared<TestLeaf>(token_,output_,metadata_,statistics_,streaming_,available_); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &r=static_cast<const TestLeaf &>(other);
        return token_==r.token_ && same_attrs(output_,r.output_) && same_attrs(metadata_,r.metadata_) && streaming_==r.streaming_ && available_==r.available_ && statistics_==r.statistics_;
    }
    size_t parameter_hash() const override { return token_; }
private:
    const int token_;
    const Attrs output_,metadata_;
    const c::Statistics statistics_;
    const bool streaming_,available_;
};
class TestUnary : public c::UnaryNode {
public:
    TestUnary(Ptr input,Exprs expressions={},std::optional<Attrs> output={}) : UnaryNode(std::move(input)),expressions_(std::move(expressions)),output_(std::move(output)) {}
    Attrs output() const override { return output_?*output_:child()->output(); }
    c::ExpressionSet aliases(const std::vector<Named> &list,const EqualityFactory &factory) const {return get_all_valid_constraints(list,{},factory);}
    std::string node_name() const override { return "TestUnary"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return expressions_; }
    Ptr copy_with_expressions(Exprs expressions) const override { return std::make_shared<TestUnary>(child(),std::move(expressions),output_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<TestUnary>(children.at(0),expressions_,output_); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &r=static_cast<const TestUnary &>(other);
        if(expressions_.size()!=r.expressions_.size() || bool(output_)!=bool(r.output_))return false;
        for(size_t i=0;i<expressions_.size();++i)if(!expressions_[i]->fast_equals(*r.expressions_[i]))return false;
        return !output_ || same_attrs(*output_,*r.output_);
    }
    size_t parameter_hash() const override { return expressions_.size(); }
private:
    const Exprs expressions_;
    const std::optional<Attrs> output_;
};
class TestBinary final : public c::BinaryNode {
public:
    TestBinary(Ptr l,Ptr r) : BinaryNode(std::move(l),std::move(r)) {}
    Attrs output() const override { auto a=left()->output(),b=right()->output();a.insert(a.end(),b.begin(),b.end());return a; }
    std::string node_name() const override { return "TestBinary"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Exprs) const override { return std::make_shared<TestBinary>(left(),right()); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<TestBinary>(children.at(0),children.at(1)); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class BadDispatch final : public TestUnary {
public:
    BadDispatch(Ptr child,bool duplicate) : TestUnary(std::move(child)),duplicate_(duplicate) {}
    void dispatch(c::LogicalPlanVisitorDispatch &visitor) const override {
        if (duplicate_) { visitor.visit_default(*this);visitor.visit_default(*this); }
    }
private:
    const bool duplicate_;
};
class NestedResolution final : public TestLeaf {
public:
    NestedResolution() : TestLeaf(99) {}
    Named resolve(const std::vector<std::string> &,const Resolver &) const override {
        return std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),"nested");
    }
};
class PlanExpr final : public c::PlanExpression<c::LogicalPlan> {
public:
    explicit PlanExpr(PlanPtr plan) : plan_(std::move(plan)) {}
    const PlanPtr &plan() const override { return plan_; }
    c::ExprId expr_id() const override { return c::ExprId(0); }
    std::shared_ptr<const PlanExpression> with_new_plan(PlanPtr p) const override { return std::make_shared<PlanExpr>(std::move(p)); }
    const c::Expression::Children &children() const override { return empty_; }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "PlanExprFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override { return plan_->fast_equals(*static_cast<const PlanExpr &>(other).plan_); }
    size_t parameter_hash() const override { return plan_->hash_code(); }
    c::Expression::Ptr copy_with_children(c::Expression::Children) const override { return std::make_shared<PlanExpr>(plan_); }
private:
    const PlanPtr plan_;
    const c::Expression::Children empty_;
};
void main_contracts() {
    auto one=std::make_shared<c::OneRowRelation>();
    check(one->resolved() && !one->analyzed() && !one->is_streaming() && one->output().empty(),"real OneRowRelation composes LP resolution independently of analysis");
    check(one->max_rows()==1 && one->max_rows_per_partition()==1,"OneRowRelation and default partition bound");
    check(one->stats({}).size_in_bytes==1 && !one->stats({}).row_count,"source one-row statistics keep rowCount unknown rather than inventing it from maxRows");
    one->set_tag_value(c::LogicalPlan::plan_id_tag,int64_t(7));one->set_analyzed();
    auto cloned=one->clone();
    check(cloned!=one && cloned->fast_equals(*one) && cloned->get_tag_value(c::LogicalPlan::plan_id_tag)==7 && cloned->analyzed(),"zero-argument source leaf clone retains tags and analyzed marker");
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto leaf=std::make_shared<TestLeaf>(1,Attrs{a});
    auto unary=std::make_shared<TestUnary>(leaf,Exprs{a});
    auto root=std::make_shared<TestUnary>(unary,Exprs{c::Literal::true_literal()});
    int calls=0;root->transform_up([&](const Ptr &p)->std::optional<Ptr>{if(dynamic_cast<const TestUnary *>(p.get()))++calls;return {};});
    check(calls==2 && root->resolved() && root->children_resolved(),"formal LP family recursive transforms and resolved state");
    check(!root->max_rows() && !root->max_rows_per_partition(),"unknown unary nodes do not assume every row bound propagates");
    auto missing=std::make_shared<c::AttributeReference>("missing",d::LogicalType::INTEGER);
    auto invalid=std::make_shared<TestUnary>(leaf,Exprs{missing});
    check(invalid->resolved() && invalid->simple_string().front()=='!',"resolved is not a substitute for dangling-reference validation");
    auto unresolved=std::make_shared<TestUnary>(leaf,Exprs{std::make_shared<c::UnresolvedAttribute>(std::vector<std::string>{"unknown"})});
    check(!unresolved->resolved() && unresolved->simple_string().front()=='\'',"unresolved prefix wins before missing-input checks");
    auto streaming=std::make_shared<TestLeaf>(2,Attrs{a},Attrs{},c::Statistics(4),true);
    auto mixed=std::make_shared<TestBinary>(leaf,streaming);
    check(mixed->is_streaming() && mixed->simple_string().front()=='~',"streaming metadata propagates through ordinary children");
    auto invalid_stream=std::make_shared<TestUnary>(streaming,Exprs{missing});
    check(invalid_stream->simple_string().front()=='!',"invalid marker takes precedence over streaming marker");
    auto inner=std::make_shared<TestUnary>(leaf,Exprs{std::make_shared<PlanExpr>(streaming)});
    check(!inner->is_streaming() && inner->subqueries().size()==1,"subquery plans are not ordinary streaming children");
    inner->refresh();check(leaf->refresh_calls==1 && streaming->refresh_calls==0,"refresh visits ordinary children and does not silently include subqueries");
    auto shared=std::make_shared<TestBinary>(leaf,leaf);shared->refresh();
    check(leaf->refresh_calls==3,"refresh preserves repeated shared-child occurrences");
    auto renamed=std::make_shared<TestLeaf>(3,Attrs{a->with_name("other")});
    check(leaf->same_output(*renamed) && !leaf->same_output(*std::make_shared<TestLeaf>(4,Attrs{missing})),"sameOutput uses semantic attribute identities rather than display names");
    check(!std::make_shared<TestLeaf>(5,Attrs{a,missing})->same_output(*std::make_shared<TestLeaf>(6,Attrs{missing,a})),"sameOutput preserves output order");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&]{
        rejects([&]{root->transform_up([](const Ptr &)->std::optional<Ptr>{return {};});},"transform method called in Analyzer");
        check(root->resolve_operators_up([](const Ptr &)->std::optional<Ptr>{return {};} )==root,"new LP family retains analysis-safe rewriting");
    });
}
void resolution_and_metadata() {
    auto none=std::make_shared<c::OneRowRelation>();
    try { none->get_metadata_attribute_by_name("missing",resolver);throw std::runtime_error("missing metadata accepted"); }
    catch(const c::NameResolutionError &e){check(e.condition=="UNRESOLVED_COLUMN.WITHOUT_SUGGESTION" && !e.parameters.count("proposal"),"no metadata proposals use source WITHOUT_SUGGESTION condition");}
    auto normal=std::make_shared<c::AttributeReference>("x",d::LogicalType::INTEGER);
    auto dotted=std::make_shared<c::AttributeReference>("a.b",d::LogicalType::VARCHAR);
    auto metadata=c::MetadataAttribute::create("x",d::LogicalType::BIGINT);
    auto hidden=c::MetadataColumnHelper(metadata).mark_as_qualified_access_only()->with_name("_x")->with_qualifier({"r"});
    auto leaf=std::make_shared<TestLeaf>(1,Attrs{normal,dotted},Attrs{hidden});
    check(leaf->resolve({"X"},resolver)->expr_id()==normal->expr_id(),"normal output takes priority over metadata resolution");
    check(!leaf->resolve({"_x"},resolver) && leaf->resolve({"r","_x"},resolver)->expr_id()==metadata->expr_id(),"metadata retains qualified-only access");
    check(leaf->get_metadata_attribute_by_name("X",resolver)->expr_id()==metadata->expr_id(),"logical metadata name survives physical rename");
    check(bool(leaf->get_metadata_attribute_by_name_opt("ASK",[](auto &l,auto &r){return l=="ASK" && r=="x";})),"metadata logical lookup preserves resolver argument direction");
    check(leaf->resolve_quoted("`a.b`",resolver)->expr_id()==dotted->expr_id() && !leaf->resolve_quoted("a.b",resolver),"quoted-name splitting is consumed by formal LP");
    auto projected=std::make_shared<TestUnary>(leaf,Exprs{},Attrs{});
    check(projected->resolve_children({"x"},resolver)->expr_id()==normal->expr_id() && projected->metadata_output().size()==1,"input resolution and default metadata propagation are independent of own output");
    auto merged=std::make_shared<TestLeaf>(2,Attrs{hidden});
    check(merged->resolve({"_x"},resolver) && !c::MetadataColumnHelper(merged->resolve({"_x"},resolver)->to_attribute()).qualified_access_only(),"normal output strips metadata access restriction immutably");
    check(merged->get_metadata_attribute_by_name("x",resolver)->expr_id()==metadata->expr_id(),"already merged metadata can be found in output");
    auto conflict=std::make_shared<TestLeaf>(3,Attrs{normal,std::make_shared<c::AttributeReference>("_x",d::LogicalType::INTEGER)});
    auto available=conflict->available_metadata({metadata});
    check(available.size()==1 && available[0]->name()=="__x" && available[0]->expr_id()==metadata->expr_id() &&
        c::MetadataAttributeWithLogicalName::unapply(available[0])->second=="x","metadata conflict renaming preserves logical name and identity");
    check(conflict->available_metadata({metadata},false).empty(),"disabled conflict renaming suppresses the conflicting metadata column");
    auto already=merged->available_metadata({c::MetadataAttribute::create("ignored",d::LogicalType::BIGINT)});
    check(already.size()==1 && already[0]->expr_id()==metadata->expr_id(),"metadata merged in output takes precedence over incoming candidates");
    rejects([&]{std::make_shared<NestedResolution>()->resolve_schema(c::PlanSchema{{c::StructField{"nested",d::LogicalType::INTEGER,true,{}}}},resolver);},"_LEGACY_ERROR_TEMP_2030");
    auto annotations=c::MetadataBuilder().put("comment",std::string("requested")).build();
    c::PlanSchema requested{{c::StructField{"x",d::LogicalType::BOOLEAN,false,annotations}}};
    auto resolved=leaf->resolve_schema(requested,resolver);
    check(resolved.size()==1 && resolved[0]->data_type()==d::LogicalType::INTEGER && resolved[0]->metadata()==annotations && normal->metadata().empty(),"schema resolution resolves identity and replaces metadata without becoming a type checker");
    rejects([&]{leaf->resolve_schema(c::PlanSchema{{c::StructField{"absent",d::LogicalType::INTEGER,true,{}}}},resolver);},"_LEGACY_ERROR_TEMP_1137");
    auto duplicate=std::make_shared<TestLeaf>(4,Attrs{normal,std::make_shared<c::AttributeReference>("x",d::LogicalType::INTEGER)},Attrs{metadata});
    rejects([&]{duplicate->resolve({"x"},resolver);},"AMBIGUOUS_REFERENCE");
    try { leaf->get_metadata_attribute_by_name("missing",resolver);throw std::runtime_error("missing metadata accepted"); }
    catch(const c::NameResolutionError &e){check(e.condition=="UNRESOLVED_COLUMN.WITH_SUGGESTION" && e.sql_state=="42703" && e.parameters.at("proposal")=="`x`","metadata errors keep source condition/state and distinct logical proposals");}
}
void statistics_and_constraints() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER,false);
    auto l=std::make_shared<TestLeaf>(1,Attrs{a},Attrs{},c::Statistics(10,2));
    auto r=std::make_shared<TestLeaf>(2,Attrs{},Attrs{},c::Statistics(20,3));
    auto root=std::make_shared<TestBinary>(l,r);
    check(root->verbose_string_with_suffix(25).find("Statistics")==std::string::npos && l->stats_calls==0,"printing suffix never triggers estimation");
    auto bytes=root->stats({false});check(bytes.size_in_bytes==200 && !bytes.row_count,"size-only default multiplies positive child bytes without copying row counts");
    check(!root->stats({true}).row_count && l->stats_calls==1,"stats first-configuration cache remains authoritative");
    root->invalidate_stats_cache();auto cbo=root->stats({true});
    check(cbo.size_in_bytes==200 && cbo.row_count==6 && l->stats_calls==2,"basic default preserves source known-row product after explicit invalidation");
    check(root->verbose_string_with_suffix(25).find("Statistics")!=std::string::npos && l->stats_calls==2,"suffix uses the existing cache");
    auto zero=std::make_shared<TestLeaf>(3,Attrs{},Attrs{},c::Statistics(0,0));
    auto filtered=std::make_shared<TestBinary>(zero,r)->stats({true});
    check(filtered.size_in_bytes==20 && filtered.row_count==3,"default source products filter zero values rather than inventing a different estimator");
    check(c::SizeInBytesOnlyStatsPlanVisitor<c::LogicalPlan>::visit(*root,{true}).row_count==std::nullopt,"size-only visitor remains size-only when called under CBO fallback configuration");
    rejects([&]{std::make_shared<BadDispatch>(l,false)->stats({});},"did not select a visitor case");
    rejects([&]{std::make_shared<BadDispatch>(l,true)->stats({});},"more than one visitor case");
    auto unary=std::make_shared<TestUnary>(l);
    check(unary->constraints({}).contains(std::make_shared<c::IsNotNull>(a)),"real UnaryNode propagates child constraints through the composed trait");
    check(unary->distinct_keys({}).empty(),"unknown operator source default does not invent unique keys");
    d::DuckDB database(nullptr);d::Connection connection(database);
    cspark::CatalystExpressionCompiler binder(connection,c::AttributeSeq(Attrs{}));
    c::UnaryNode::EqualityFactory equal=[&](const c::Expression::Ptr &x,const c::Expression::Ptr &y){return std::dynamic_pointer_cast<const c::EqualNullSafe>(binder.bind_equality(std::make_shared<c::EqualNullSafe>(x,y)));};
    auto alias=std::make_shared<c::Alias>(a,"renamed");
    auto literal=std::make_shared<c::Literal>(d::Value::INTEGER(5));
    auto constant=std::make_shared<c::Alias>(literal,"five");
    auto all=unary->aliases({alias,constant},equal);
    check(all.contains(std::make_shared<c::IsNotNull>(alias->to_attribute())) && all.contains(equal(a,alias->to_attribute())) &&
        all.contains(equal(constant->to_attribute(),literal)),"unary alias helper retains original, aliased and literal equality constraints with real native binding");
    rejects([&]{unary->aliases({alias},{});},"require native NULL-safe equality");
    c::UnaryNode::EqualityFactory wrong=[&](const auto &,const auto &){return equal(a,a);};
    rejects([&]{unary->aliases({alias},wrong);},"did not preserve resolved alias operands");
}
}
int main(){try{main_contracts();resolution_and_metadata();statistics_and_constraints();std::cout<<"Formal LogicalPlan contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
