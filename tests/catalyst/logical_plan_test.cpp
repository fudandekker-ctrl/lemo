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
using Expr = c::Expression::Ptr;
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
template<class T,class... Args> auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class TestLeaf : public c::ExposesMetadataColumns<c::LeafNode> {
private:
    friend class NestedResolution;
    using Base=c::ExposesMetadataColumns<c::LeafNode>;
    using Values=std::tuple<int,Attrs,Attrs,c::Statistics,bool,bool>;
    using Stored=typename c::FieldCodec<Values>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored,int,int> fields;};
    static GCArgs prepare(c::PlanningOwnerAccess &access,int token,Attrs output={},Attrs metadata={},c::Statistics statistics=c::Statistics(10,2),bool streaming=false,bool available=true){
        return {capture_origin(),prepare_children(access,{}),std::tuple<Stored,int,int>(c::FieldCodec<Values>::store(access,Values(token,std::move(output),std::move(metadata),std::move(statistics),streaming,available)),0,0)};
    }
private:
    friend struct c::NodeFactory<TestLeaf>;
    Values values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    int token()const{return std::get<0>(values());}
    Attrs attributes()const{return std::get<1>(values());}
    Attrs metadata()const{return std::get<2>(values());}
    c::Statistics statistics()const{return std::get<3>(values());}
    bool streaming()const{return std::get<4>(values());}
    bool available()const{return std::get<5>(values());}
public:
    void Trace(cppgc::Visitor *v)const override{Base::Trace(v);fields_.Trace(v);}
    TestLeaf(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    Attrs output() const override { return attributes(); }
    Attrs metadata_output() const override { return metadata(); }
    bool is_streaming() const override { return streaming(); }
    bool resolved() const override { return available() && LogicalPlan::resolved(); }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { ++stats_calls();return statistics(); }
    void refresh() const override { ++refresh_calls(); }
    Ptr with_metadata_columns() const override { return self(); }
    std::vector<c::PlanningBorrow<const c::AttributeReference>> available_metadata(
        const std::vector<c::PlanningBorrow<const c::AttributeReference>> &input,bool rename=true) const {
        return metadata_output_without_conflicts(input,resolver,rename);
    }
    int &stats_calls()const{return fields_.get<1>();}
    int &refresh_calls()const{return fields_.get<2>();}
    std::string node_name() const override { return "TestLeaf"; }
    std::string arg_string(size_t) const override { return std::to_string(token()); }
    std::string code_arguments() const override { return std::to_string(token()); }
    JsonFields json_fields() const override { return {}; }
protected:
    // Metadata is the fixture's immutable backend annotation, not an ordinary
    // constructor expression list in the plan Product contract.
    Exprs expression_arguments() const override { auto values=attributes();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Exprs expressions) const override {
        Attrs output;
        for(const auto &e:expressions) {auto a=cast<const c::Attribute>(e);if(!a)throw std::invalid_argument("leaf requires attributes");output.push_back(a);}
        return make<TestLeaf>(token(),std::move(output),metadata(),statistics(),streaming(),available());
    }
    Ptr copy_with_children(Children) const override { return make<TestLeaf>(token(),attributes(),metadata(),statistics(),streaming(),available()); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &r=static_cast<const TestLeaf &>(other);
        return token()==r.token() && same_attrs(attributes(),r.attributes()) && same_attrs(metadata(),r.metadata()) && streaming()==r.streaming() && available()==r.available() && statistics()==r.statistics();
    }
    size_t parameter_hash() const override { return token(); }
private:
    mutable c::PlanningFields<Stored,int,int> fields_;
};
class TestUnary : public c::UnaryNode {
private:
    friend class BadDispatch;
    using Values=std::tuple<Exprs,std::optional<Attrs>>;using Stored=typename c::FieldCodec<Values>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};
    static GCArgs prepare(c::PlanningOwnerAccess &access,Ptr input,Exprs expressions={},std::optional<Attrs> output={}){
        return {capture_origin(),prepare_children(access,Children{input}),std::tuple<Stored>(c::FieldCodec<Values>::store(access,Values(std::move(expressions),std::move(output))))};
    }
private:
    friend struct c::NodeFactory<TestUnary>;
    Values values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Exprs expressions_list()const{return std::get<0>(values());}
    std::optional<Attrs> output_override()const{return std::get<1>(values());}
public:
    void Trace(cppgc::Visitor *v)const override{c::UnaryNode::Trace(v);fields_.Trace(v);}
    TestUnary(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attrs output() const override { const auto output=output_override();return output?*output:child()->output(); }
    c::ExpressionSet aliases(const std::vector<Named> &list,const EqualityFactory &factory) const {return get_all_valid_constraints(list,{},factory);}
    std::string node_name() const override { return "TestUnary"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return expressions_list(); }
    Ptr copy_with_expressions(Exprs expressions) const override { return make<TestUnary>(child(),std::move(expressions),output_override()); }
    Ptr copy_with_children(Children children) const override { return make<TestUnary>(children.at(0),expressions_list(),output_override()); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &r=static_cast<const TestUnary &>(other);
        const auto expressions=expressions_list(),other_expressions=r.expressions_list();
        const auto output=output_override(),other_output=r.output_override();
        if(expressions.size()!=other_expressions.size() || bool(output)!=bool(other_output))return false;
        for(size_t i=0;i<expressions.size();++i)if(!expressions[i]->fast_equals(*other_expressions[i]))return false;
        return !output || same_attrs(*output,*other_output);
    }
    size_t parameter_hash() const override { return expressions_list().size(); }
private:
    c::PlanningFields<Stored> fields_;
};
class TestBinary final : public c::BinaryNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<TestBinary>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Ptr l,Ptr r){return {capture_origin(),prepare_children(access,Children{l,r})};}
public:
    TestBinary(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:BinaryNode(access,std::move(args.origin),std::move(args.children)){}
    Attrs output() const override { auto a=left()->output(),b=right()->output();a.insert(a.end(),b.begin(),b.end());return a; }
    std::string node_name() const override { return "TestBinary"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Exprs) const override { return make<TestBinary>(left(),right()); }
    Ptr copy_with_children(Children children) const override { return make<TestBinary>(children.at(0),children.at(1)); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class BadDispatch final : public TestUnary {
    struct GCArgs{TestUnary::GCArgs base;std::tuple<bool> fields;};friend struct c::NodeFactory<BadDispatch>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Ptr child,bool duplicate){return {TestUnary::prepare(access,std::move(child)),std::tuple<bool>(duplicate)};}
public:
    BadDispatch(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:TestUnary(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{TestUnary::Trace(v);fields_.Trace(v);}
    void dispatch(c::LogicalPlanVisitorDispatch &visitor) const override {
        if (fields_.get<0>()) { visitor.visit_default(*this);visitor.visit_default(*this); }
    }
private:
    c::PlanningFields<bool> fields_;
};
class NestedResolution final : public TestLeaf {
    struct GCArgs{TestLeaf::GCArgs base;};friend struct c::NodeFactory<NestedResolution>;
    static GCArgs prepare(c::PlanningOwnerAccess &access){return {TestLeaf::prepare(access,99)};}
public:
    NestedResolution(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:TestLeaf(access,std::move(args.base)){}
    Named resolve(const std::vector<std::string> &,const Resolver &) const override {
        return make<c::Alias>(make<c::Literal>(d::Value::INTEGER(1)),"nested");
    }
};
class PlanExpr final:public c::PlanExpression<c::LogicalPlan>{
    using Base=c::PlanExpression<c::LogicalPlan>;
    struct GCArgs{PreparedOrigin origin;std::tuple<cppgc::Member<const c::LogicalPlan>,std::vector<cppgc::Member<const c::Expression>>> fields;};
    friend struct c::NodeFactory<PlanExpr>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,PlanPtr p){return {capture_origin(),{access.member(p),{}}};}
public:
    PlanExpr(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Base::Trace(v);fields_.Trace(v);}
    PlanPtr plan()const override{auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    c::ExprId expr_id()const override{return c::ExprId(0);}
    c::PlanningBorrow<const Base>with_new_plan(PlanPtr p)const override{return make<PlanExpr>(std::move(p));}
    c::PlanningChildrenView<const c::Expression>children()const override{return this->member_view(fields_.get<1>());}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "PlanExprFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&p)const override{return plan()->fast_equals(*static_cast<const PlanExpr&>(p).plan());}
    size_t parameter_hash()const override{return plan()->hash_code();}
    Expr copy_with_children(Children)const override{return make<PlanExpr>(plan());}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>,std::vector<cppgc::Member<const c::Expression>>>fields_;
};
void main_contracts() {
    auto one=make<c::OneRowRelation>();
    check(one->resolved() && !one->analyzed() && !one->is_streaming() && one->output().empty(),"real OneRowRelation composes LP resolution independently of analysis");
    check(one->max_rows()==1 && one->max_rows_per_partition()==1,"OneRowRelation and default partition bound");
    check(one->stats({}).size_in_bytes==1 && !one->stats({}).row_count,"source one-row statistics keep rowCount unknown rather than inventing it from maxRows");
    one->set_tag_value(c::LogicalPlan::plan_id_tag,int64_t(7));one->set_analyzed();
    auto cloned=one->clone();
    check(cloned!=one && cloned->fast_equals(*one) && cloned->get_tag_value(c::LogicalPlan::plan_id_tag)==7 && cloned->analyzed(),"zero-argument source leaf clone retains tags and analyzed marker");
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto leaf=make<TestLeaf>(1,Attrs{a});
    auto unary=make<TestUnary>(leaf,Exprs{a});
    auto root=make<TestUnary>(unary,Exprs{c::Literal::true_literal()});
    int calls=0;root->transform_up([&](const Ptr &p)->std::optional<Ptr>{if(dynamic_cast<const TestUnary *>(&*p))++calls;return {};});
    check(calls==2 && root->resolved() && root->children_resolved(),"formal LP family recursive transforms and resolved state");
    check(!root->max_rows() && !root->max_rows_per_partition(),"unknown unary nodes do not assume every row bound propagates");
    auto missing=make<c::AttributeReference>("missing",d::LogicalType::INTEGER);
    auto invalid=make<TestUnary>(leaf,Exprs{missing});
    check(invalid->resolved() && invalid->simple_string().front()=='!',"resolved is not a substitute for dangling-reference validation");
    auto unresolved=make<TestUnary>(leaf,Exprs{make<c::UnresolvedAttribute>(std::vector<std::string>{"unknown"})});
    check(!unresolved->resolved() && unresolved->simple_string().front()=='\'',"unresolved prefix wins before missing-input checks");
    auto streaming=make<TestLeaf>(2,Attrs{a},Attrs{},c::Statistics(4),true);
    auto mixed=make<TestBinary>(leaf,streaming);
    check(mixed->is_streaming() && mixed->simple_string().front()=='~',"streaming metadata propagates through ordinary children");
    auto invalid_stream=make<TestUnary>(streaming,Exprs{missing});
    check(invalid_stream->simple_string().front()=='!',"invalid marker takes precedence over streaming marker");
    auto inner=make<TestUnary>(leaf,Exprs{make<PlanExpr>(streaming)});
    check(!inner->is_streaming() && inner->subqueries().size()==1,"subquery plans are not ordinary streaming children");
    inner->refresh();check(leaf->refresh_calls()==1 && streaming->refresh_calls()==0,"refresh visits ordinary children and does not silently include subqueries");
    auto shared=make<TestBinary>(leaf,leaf);shared->refresh();
    check(leaf->refresh_calls()==3,"refresh preserves repeated shared-child occurrences");
    auto renamed=make<TestLeaf>(3,Attrs{a->with_name("other")});
    check(leaf->same_output(*renamed) && !leaf->same_output(*make<TestLeaf>(4,Attrs{missing})),"sameOutput uses semantic attribute identities rather than display names");
    check(!make<TestLeaf>(5,Attrs{a,missing})->same_output(*make<TestLeaf>(6,Attrs{missing,a})),"sameOutput preserves output order");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&]{
        rejects([&]{root->transform_up([](const Ptr &)->std::optional<Ptr>{return {};});},"transform method called in Analyzer");
        check(root->resolve_operators_up([](const Ptr &)->std::optional<Ptr>{return {};} )==root,"new LP family retains analysis-safe rewriting");
    });
}
void resolution_and_metadata() {
    auto none=make<c::OneRowRelation>();
    try { none->get_metadata_attribute_by_name("missing",resolver);throw std::runtime_error("missing metadata accepted"); }
    catch(const c::NameResolutionError &e){check(e.condition=="UNRESOLVED_COLUMN.WITHOUT_SUGGESTION" && !e.parameters.count("proposal"),"no metadata proposals use source WITHOUT_SUGGESTION condition");}
    auto normal=make<c::AttributeReference>("x",d::LogicalType::INTEGER);
    auto dotted=make<c::AttributeReference>("a.b",d::LogicalType::VARCHAR);
    auto metadata=c::MetadataAttribute::create("x",d::LogicalType::BIGINT);
    auto hidden=c::MetadataColumnHelper(metadata).mark_as_qualified_access_only()->with_name("_x")->with_qualifier({"r"});
    auto leaf=make<TestLeaf>(1,Attrs{normal,dotted},Attrs{hidden});
    check(leaf->resolve({"X"},resolver)->expr_id()==normal->expr_id(),"normal output takes priority over metadata resolution");
    check(!leaf->resolve({"_x"},resolver) && leaf->resolve({"r","_x"},resolver)->expr_id()==metadata->expr_id(),"metadata retains qualified-only access");
    check(leaf->get_metadata_attribute_by_name("X",resolver)->expr_id()==metadata->expr_id(),"logical metadata name survives physical rename");
    check(bool(leaf->get_metadata_attribute_by_name_opt("ASK",[](auto &l,auto &r){return l=="ASK" && r=="x";})),"metadata logical lookup preserves resolver argument direction");
    check(leaf->resolve_quoted("`a.b`",resolver)->expr_id()==dotted->expr_id() && !leaf->resolve_quoted("a.b",resolver),"quoted-name splitting is consumed by formal LP");
    auto projected=make<TestUnary>(leaf,Exprs{},Attrs{});
    check(projected->resolve_children({"x"},resolver)->expr_id()==normal->expr_id() && projected->metadata_output().size()==1,"input resolution and default metadata propagation are independent of own output");
    auto merged=make<TestLeaf>(2,Attrs{hidden});
    check(merged->resolve({"_x"},resolver) && !c::MetadataColumnHelper(merged->resolve({"_x"},resolver)->to_attribute()).qualified_access_only(),"normal output strips metadata access restriction immutably");
    check(merged->get_metadata_attribute_by_name("x",resolver)->expr_id()==metadata->expr_id(),"already merged metadata can be found in output");
    auto conflict=make<TestLeaf>(3,Attrs{normal,make<c::AttributeReference>("_x",d::LogicalType::INTEGER)});
    auto available=conflict->available_metadata({metadata});
    check(available.size()==1 && available[0]->name()=="__x" && available[0]->expr_id()==metadata->expr_id() &&
        c::MetadataAttributeWithLogicalName::unapply(available[0])->second=="x","metadata conflict renaming preserves logical name and identity");
    check(conflict->available_metadata({metadata},false).empty(),"disabled conflict renaming suppresses the conflicting metadata column");
    auto already=merged->available_metadata({c::MetadataAttribute::create("ignored",d::LogicalType::BIGINT)});
    check(already.size()==1 && already[0]->expr_id()==metadata->expr_id(),"metadata merged in output takes precedence over incoming candidates");
    rejects([&]{make<NestedResolution>()->resolve_schema(c::PlanSchema{{c::StructField{"nested",d::LogicalType::INTEGER,true,{}}}},resolver);},"_LEGACY_ERROR_TEMP_2030");
    auto annotations=c::MetadataBuilder().put("comment",std::string("requested")).build();
    c::PlanSchema requested{{c::StructField{"x",d::LogicalType::BOOLEAN,false,annotations}}};
    auto resolved=leaf->resolve_schema(requested,resolver);
    check(resolved.size()==1 && resolved[0]->data_type()==d::LogicalType::INTEGER && resolved[0]->metadata()==annotations && normal->metadata().empty(),"schema resolution resolves identity and replaces metadata without becoming a type checker");
    rejects([&]{leaf->resolve_schema(c::PlanSchema{{c::StructField{"absent",d::LogicalType::INTEGER,true,{}}}},resolver);},"_LEGACY_ERROR_TEMP_1137");
    auto duplicate=make<TestLeaf>(4,Attrs{normal,make<c::AttributeReference>("x",d::LogicalType::INTEGER)},Attrs{metadata});
    rejects([&]{duplicate->resolve({"x"},resolver);},"AMBIGUOUS_REFERENCE");
    try { leaf->get_metadata_attribute_by_name("missing",resolver);throw std::runtime_error("missing metadata accepted"); }
    catch(const c::NameResolutionError &e){check(e.condition=="UNRESOLVED_COLUMN.WITH_SUGGESTION" && e.sql_state=="42703" && e.parameters.at("proposal")=="`x`","metadata errors keep source condition/state and distinct logical proposals");}
}
void statistics_and_constraints() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER,false);
    auto l=make<TestLeaf>(1,Attrs{a},Attrs{},c::Statistics(10,2));
    auto r=make<TestLeaf>(2,Attrs{},Attrs{},c::Statistics(20,3));
    auto root=make<TestBinary>(l,r);
    check(root->verbose_string_with_suffix(25).find("Statistics")==std::string::npos && l->stats_calls()==0,"printing suffix never triggers estimation");
    auto bytes=root->stats({false});check(bytes.size_in_bytes==200 && !bytes.row_count,"size-only default multiplies positive child bytes without copying row counts");
    check(!root->stats({true}).row_count && l->stats_calls()==1,"stats first-configuration cache remains authoritative");
    root->invalidate_stats_cache();auto cbo=root->stats({true});
    check(cbo.size_in_bytes==200 && cbo.row_count==6 && l->stats_calls()==2,"basic default preserves source known-row product after explicit invalidation");
    check(root->verbose_string_with_suffix(25).find("Statistics")!=std::string::npos && l->stats_calls()==2,"suffix uses the existing cache");
    auto zero=make<TestLeaf>(3,Attrs{},Attrs{},c::Statistics(0,0));
    auto filtered=make<TestBinary>(zero,r)->stats({true});
    check(filtered.size_in_bytes==20 && filtered.row_count==3,"default source products filter zero values rather than inventing a different estimator");
    check(c::SizeInBytesOnlyStatsPlanVisitor<c::LogicalPlan>::visit(*root,{true}).row_count==std::nullopt,"size-only visitor remains size-only when called under CBO fallback configuration");
    rejects([&]{make<BadDispatch>(l,false)->stats({});},"did not select a visitor case");
    rejects([&]{make<BadDispatch>(l,true)->stats({});},"more than one visitor case");
    auto unary=make<TestUnary>(l);
    check(unary->constraints({}).contains(make<c::IsNotNull>(a)),"real UnaryNode propagates child constraints through the composed trait");
    check(unary->distinct_keys({}).empty(),"unknown operator source default does not invent unique keys");
    auto access=c::CurrentAccess::get();
    auto equal=c::UnaryNode::EqualityFactory::make(access,std::tuple<>{},
        [](c::PlanningOwnerAccess &access,const std::tuple<> &,const c::Expression::Ptr &x,const c::Expression::Ptr &y){
            d::DuckDB database(nullptr);d::Connection connection(database);
            cspark::CatalystExpressionCompiler binder(connection,c::AttributeSeq(Attrs{}));
            return access.cast<const c::EqualNullSafe>(binder.bind_equality(c::NodeFactory<c::EqualNullSafe>::make(access,x,y)));
        });
    auto alias=make<c::Alias>(a,"renamed");
    auto literal=make<c::Literal>(d::Value::INTEGER(5));
    auto constant=make<c::Alias>(literal,"five");
    auto all=unary->aliases({alias,constant},equal);
    check(all.contains(make<c::IsNotNull>(alias->to_attribute())) && all.contains(equal(a,alias->to_attribute())) &&
        all.contains(equal(constant->to_attribute(),literal)),"unary alias helper retains original, aliased and literal equality constraints with real native binding");
    rejects([&]{unary->aliases({alias},{});},"require native NULL-safe equality");
    using WrongCaptures=std::tuple<c::UnaryNode::EqualityFactory,c::AttributePtr>;
    auto wrong=c::UnaryNode::EqualityFactory::make(access,WrongCaptures(equal,a),
        [](c::PlanningOwnerAccess &,const WrongCaptures &captures,const c::Expression::Ptr &,const c::Expression::Ptr &){return std::get<0>(captures)(std::get<1>(captures),std::get<1>(captures));});
    rejects([&]{unary->aliases({alias},wrong);},"did not preserve resolved alias operands");
}
}
int main(){try{cspark::execution::PlanningHeapHost host;host.invoke([](c::PlanningOwnerAccess &){main_contracts();resolution_and_metadata();statistics_and_constraints();});std::cout<<"Formal LogicalPlan contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
