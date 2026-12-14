#include "lemo/catalyst/expressions/monotonically_increasing_id.hpp"
#include "lemo/catalyst/analysis/rewrite_merge_into_table.hpp"
#include "lemo/catalyst/analysis/rewrite_update_table.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/execution/datasources/insert_into_hadoop_fs_relation_command.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include <type_traits>
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_true.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_false.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "project_schema_description_fixture.hpp"
#include "cache_description_fixture.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/optimizer/object_rules.hpp"
#include "lemo/catalyst/analysis/unresolved_deserializer.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/plans/logical/transpose.hpp"
#include "lemo/catalyst/plans/logical/v2_column_commands.hpp"
#include <duckdb/common/identifier.hpp>
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/plans/logical/procedure_descriptions.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/datasources/save_into_data_source_command.hpp"
#include "lemo/execution/hive/hive_write_descriptions.hpp"
#include "lemo/catalyst/plans/logical/r_object_descriptions.hpp"
#include "lemo/catalyst/plans/logical/object_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2.hpp"
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "lemo/catalyst/plans/logical/v2_partition_commands.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/plans/logical/unresolved_data_source.hpp"
#include "lemo/execution/command/explain_command.hpp"
#include "lemo/execution/command/external_command_executor.hpp"
#include "lemo/catalyst/plans/logical/sql_scripting_control_descriptions.hpp"
#include "lemo/execution/command/create_view_command.hpp"
#include "lemo/execution/datasources/create_temp_view_using.hpp"
#include "lemo/catalyst/sql_conf_helper.hpp"
#include "lemo/execution/command/alter_view_schema_binding_command.hpp"
#include "lemo/catalyst/plans/logical/insert_into_statement.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_as_select.hpp"
#include "lemo/execution/datasources/create_table.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/logical/create_index.hpp"
#include "lemo/execution/datasources/insert_into_data_source_command.hpp"
#include "lemo/execution/command/create_data_source_table_as_select_command.hpp"
#include "lemo/execution/command/table_creation_descriptions.hpp"
#include "lemo/execution/command/legacy_column_schema_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_column_identity_commands.hpp"
#include "lemo/execution/command/create_sql_function_command.hpp"
#include "lemo/execution/command/insert_into_data_source_dir_command.hpp"
#include "lemo/catalyst/analysis/parameters.hpp"
#include "lemo/execution/command/legacy_describe_commands.hpp"
#include "lemo/execution/command/legacy_table_metadata_descriptions.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/execution/command/configuration_descriptions.hpp"
#include "lemo/execution/command/describe_relation_json_command.hpp"
#include "lemo/execution/command/partition_command_descriptions.hpp"
#include "lemo/execution/command/table_listing_descriptions.hpp"
#include "lemo/catalyst/expressions/pipe_operators.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command/legacy_function_descriptions.hpp"
#include "lemo/execution/command/catalog_control_descriptions.hpp"
#include "lemo/execution/command/resource_descriptions.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/sql_scripting_descriptions.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/python_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/cache_table.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
#include "lemo/catalyst/plans/logical/with_window_definition.hpp"
#include "lemo/catalyst/analysis/parameterized_query.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_inline_table.hpp"
#include "lemo/catalyst/analysis/execute_immediate_query.hpp"
#include "lemo/catalyst/encoders/dummy_expression_holder.hpp"
#include "lemo/catalyst/plans/logical/v2_view_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_describe_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/plans/logical/set_variable.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/plans/logical/v2_control_commands.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/data_frame_drop_columns.hpp"
#include "lemo/catalyst/plans/logical/insert_into_dir.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/multi_result.hpp"
#include "lemo/catalyst/analysis/unresolved_transpose.hpp"
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/plans/logical/v2_catalog_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>

namespace {
namespace c = lemo::catalyst;
struct ConfScope final : c::SQLConfHelper { using SQLConfHelper::with_sql_conf; };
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
    std::string arg_string(int32_t) const override { return std::to_string(token()); }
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
    std::string arg_string(int32_t) const override { return {}; }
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
    std::string arg_string(int32_t) const override { return {}; }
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
    std::string arg_string(int32_t)const override{return {};}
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
void unresolved_basic_nodes() {
    // Fixed basicLogicalOperators.scala:255-267/764-780 and
    // cteOperators.scala:190-194, not execution expectations from these LPs.
    const auto input = make<c::Range>(0, 10, 1, 3);
    const auto replacement = make<c::Range>(0, 4, 1, 2);
    const auto missing = make<c::UnresolvedAttribute>(std::vector<std::string>{"missing"});
    const auto drop = make<c::DataFrameDropColumns>(Exprs{input->output()[0], missing}, input);
    check(!drop->resolved() && drop->output().empty() && drop->children_resolved(),
        "DataFrameDropColumns stays unresolved even with a resolved child");
    check(drop->max_rows() == 10 && drop->max_rows_per_partition() == 4 &&
        drop->has_own_pattern(c::TreePattern::DF_DROP_COLUMNS),
        "DataFrameDropColumns preserves both source row bounds and exact tree pattern");
    check(drop->expressions().size() == 2 && drop->drop_list()[1] == missing,
        "drop expressions retain unresolved missing columns for analysis");
    const c::TreeNodeTag<std::string> tag{"basic-definition-copy"};
    drop->set_tag_value(tag, std::string("drop"));
    const auto copied = cast<const c::DataFrameDropColumns>(drop->with_new_children({replacement}));
    check(copied && copied->child() == replacement && copied->drop_list()[1] == missing &&
        copied->max_rows() == 4 && copied->max_rows_per_partition() == 2 && copied->get_tag_value(tag) == "drop",
        "child replacement retains drop fields and tags while deriving new row bounds");
    const auto transformed = cast<const c::DataFrameDropColumns>(drop->transform_expressions_down(
        [&](const Expr &expression) -> std::optional<Expr> {
            if (expression == missing) return make<c::Literal>(d::Value::INTEGER(7));
            return {};
        }));
    check(transformed && transformed->drop_list()[0] == drop->drop_list()[0] &&
        cast<const c::Literal>(transformed->drop_list()[1]) && !transformed->resolved(),
        "expression replacement preserves drop order and unresolved node identity");
    check(drop->clone()->fast_equals(*drop) && drop->clone()->hash_code() == drop->hash_code() &&
        !drop->fast_equals(*copied), "drop equality and hashing include child and expressions");
    check(!make<c::DataFrameDropColumns>(Exprs{}, input)->resolved(), "empty drop list still requires analysis");

    c::CatalogStorageFormat storage{std::string("file:///declared/output"), std::string("input"),
        std::string("output"), std::string("serde"), true, {{"compression", "codec"}}};
    const auto insert = make<c::InsertIntoDir>(true, storage, std::optional<std::string>{"parquet"}, input);
    check(insert->is_local() && insert->overwrite() && insert->storage() == storage && insert->provider() == "parquet",
        "InsertIntoDir retains all storage declaration fields and source overwrite default");
    check(!insert->resolved() && insert->output().empty() && insert->metadata_output().empty() &&
        insert->expressions().empty() && !insert->max_rows(),
        "InsertIntoDir has source unresolved, empty output/metadata/expressions and unknown row bound");
    insert->set_tag_value(tag, std::string("insert"));
    const auto changed = cast<const c::InsertIntoDir>(insert->with_new_children({replacement}));
    check(changed && changed->child() == replacement && changed->storage() == storage &&
        changed->provider() == insert->provider() && changed->is_local() && changed->overwrite() &&
        changed->get_tag_value(tag) == "insert", "insert child copy preserves its full declaration and tags");
    const auto definition = make<c::CTERelationDef>(input);
    const auto attached = cast<const c::InsertIntoDir>(insert->with_cte_defs({definition}));
    const auto with_cte = attached ? cast<const c::WithCTE>(attached->child()) : c::PlanningBorrow<const c::WithCTE>{};
    check(with_cte && with_cte->plan() == input && with_cte->cte_defs()[0] == definition &&
        attached->storage() == storage && !attached->resolved(), "InsertIntoDir keeps source CTEInChildren composition");
    check(insert->clone()->fast_equals(*insert) && insert->clone()->hash_code() == insert->hash_code(),
        "insert clone retains structural equality and hash");
    for (unsigned field = 0; field < 9; ++field) {
        auto altered = storage;
        if (field == 0) altered.location_uri.reset();
        if (field == 1) altered.input_format.reset();
        if (field == 2) altered.output_format.reset();
        if (field == 3) altered.serde.reset();
        if (field == 4) altered.compressed = false;
        if (field == 5) altered.properties["compression"] = "other";
        const auto other = make<c::InsertIntoDir>(field == 6 ? false : true, altered,
            field == 7 ? std::optional<std::string>{} : insert->provider(), input, field != 8);
        check(!insert->fast_equals(*other), "every insert declaration field participates in equality");
    }
    auto detached = insert->storage();
    detached.properties.clear();
    check(insert->storage().properties == storage.properties, "storage getter cannot mutate the LP declaration");
}
void remaining_small_descriptions() {
    // MultiResult.scala:22-31 and unresolved.scala:1148-1156.
    const auto first = make<c::Range>(0, 8, 1, 2);
    const auto last = make<c::Range>(0, 3, 1, 1);
    const auto empty = make<c::MultiResult>(Children{});
    check(empty->resolved() && empty->output().empty() && empty->children().empty(),
        "empty MultiResult has no result attributes and inherits empty resolved children");
    const auto multiple = make<c::MultiResult>(Children{first, last});
    check(multiple->resolved() && same_attrs(multiple->output(), last->output()) &&
        multiple->expressions().empty() && !multiple->max_rows(),
        "MultiResult exports only the final child's actual output without inventing a row bound");
    check(multiple->children()[0] == first && multiple->children()[1] == last,
        "MultiResult preserves every child in source order");
    const auto changed = cast<const c::MultiResult>(multiple->with_new_children({last, first}));
    check(changed && same_attrs(changed->output(), first->output()) && !changed->fast_equals(*multiple),
        "MultiResult replacement follows the new final child and participates in equality");
    const auto unknown = make<c::UnresolvedAttribute>(std::vector<std::string>{"index"});
    const auto transpose = make<c::UnresolvedTranspose>(Exprs{unknown}, first);
    check(!transpose->resolved() && transpose->output().empty() && transpose->indices()[0] == unknown &&
        transpose->has_own_pattern(c::TreePattern::UNRESOLVED_TRANSPOSE) && !transpose->max_rows(),
        "UnresolvedTranspose preserves its indices, unresolved unary role and source pattern");
    const auto resolved_index = cast<const c::UnresolvedTranspose>(transpose->transform_expressions_up(
        [&](const Expr &expression) -> std::optional<Expr> {
            if (expression == unknown) return first->output()[0];
            return {};
        }));
    check(resolved_index && resolved_index->indices()[0] == first->output()[0] && !resolved_index->resolved(),
        "resolving an index expression does not claim the transpose relation was analyzed");
    const auto copied = cast<const c::UnresolvedTranspose>(transpose->with_new_children({last}));
    check(copied && copied->child() == last && copied->indices()[0] == unknown,
        "transpose child copy preserves the original index expressions");
    const auto mixed = make<c::MultiResult>(Children{transpose, last});
    check(!mixed->resolved() && same_attrs(mixed->output(), last->output()),
        "MultiResult requires every child resolved even though only the last output is exposed");
    check(multiple->clone()->fast_equals(*multiple) && multiple->clone()->hash_code() == multiple->hash_code() &&
        transpose->clone()->fast_equals(*transpose) && transpose->clone()->hash_code() == transpose->hash_code(),
        "multi-result and unresolved transpose copies preserve structural equality and hashes");
}
void alter_table_property_descriptions() {
    // v2AlterTableCommands.scala:35-109/276-286; AstBuilder.visitComment
    // maps SQL NULL comments to the empty string before constructing the LP.
    const auto input = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const auto comment = make<c::CommentOnTable>(input, "table comment");
    const auto collation = make<c::AlterTableCollation>(input, "UTF8_BINARY");
    const auto changed_property = [&](const c::AlterTableCommand::Changes &changes,
            const std::string &key, const std::string &value) {
        check(changes.size() == 1, "one property description produces exactly one TableChange");
        const auto change = cast<const c::TableChange::SetProperty>(changes[0]);
        check(change && change->property() == key && change->value() == value,
            "metadata change keeps the actual property name and value");
    };
    changed_property(comment->changes(), c::TableCatalog::PROP_COMMENT, "table comment");
    changed_property(collation->changes(), c::TableCatalog::PROP_COLLATION, "UTF8_BINARY");
    changed_property(make<c::CommentOnTable>(input, "")->changes(), c::TableCatalog::PROP_COMMENT, "");
    const auto location = make<c::SetTableLocation>(input, std::optional<c::SetTableLocation::PartitionSpec>{}, "/declared/path");
    changed_property(location->changes(), c::TableCatalog::PROP_LOCATION, "/declared/path");
    const auto partitioned = make<c::SetTableLocation>(input,
        std::optional<c::SetTableLocation::PartitionSpec>{c::SetTableLocation::PartitionSpec{}}, "/declared/path");
    check(partitioned->resolved(), "a present empty partition is a valid descriptor before changes is consumed");
    rejects([&] { partitioned->changes(); }, "partition is not supported");
    rejects([&] { make<c::SetTableLocation>(input,
        std::optional<c::SetTableLocation::PartitionSpec>{c::SetTableLocation::PartitionSpec{{"p", "1"}}}, "/declared/path")->changes(); },
        "partition is not supported");
    check(!location->fast_equals(*partitioned), "None and Some(empty partition) remain distinct fields");
    const c::SetTableProperties::Properties properties{{"a", "1"}, {"b", "two"}};
    const auto set = make<c::SetTableProperties>(input, properties);
    const auto changes = set->changes();
    std::map<std::string, std::string> actual;
    for (const auto &change : changes) {
        const auto value = cast<const c::TableChange::SetProperty>(change);
        check(bool(value), "every map entry produces a SetProperty");
        actual.emplace(value->property(), value->value());
    }
    check(actual == properties && changes.size() == properties.size(), "all declared properties become metadata changes");
    check(make<c::SetTableProperties>(input, c::SetTableProperties::Properties{})->changes().empty(),
        "empty property map has no changes");
    const std::vector<std::string> keys{"b", "a", "b"};
    const auto unset = make<c::UnsetTableProperties>(input, keys, false);
    const auto permissive = make<c::UnsetTableProperties>(input, keys, true);
    const auto removals = unset->changes();
    check(removals.size() == keys.size() && !unset->fast_equals(*permissive),
        "unset preserves repeated keys and the independent ifExists field");
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto change = cast<const c::TableChange::RemoveProperty>(removals[i]);
        check(change && change->property() == keys[i] && change->equals(*permissive->changes()[i]),
            "unset changes preserve source order and do not encode ifExists into RemoveProperty");
    }
    const c::TreeNodeTag<std::string> tag{"alter-description"};
    for (const Ptr &plan : {Ptr(comment), Ptr(collation), Ptr(location), Ptr(set), Ptr(unset)}) {
        plan->set_tag_value(tag, std::string("kept"));
        check(plan->resolved() && plan->output().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy(), "property commands inherit real UnaryCommand contracts");
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->get_tag_value(tag) == "kept" &&
            !copied->fast_equals(*plan), "table replacement retains metadata, identity distinction and tags");
        const auto left = cast<const c::AlterTableCommand>(plan)->changes();
        const auto right = cast<const c::AlterTableCommand>(copied)->changes();
        check(left.size() == right.size(), "metadata change count survives table replacement");
        for (size_t i = 0; i < left.size(); ++i) check(left[i]->equals(*right[i]), "metadata changes survive table replacement");
        check(plan->clone()->fast_equals(*plan) && plan->clone()->hash_code() == plan->hash_code(),
            "property command clones retain structural equality and hashing");
    }
    check(!comment->fast_equals(*make<c::CommentOnTable>(input, "other")) &&
        !collation->fast_equals(*make<c::AlterTableCollation>(input, "other")) &&
        !location->fast_equals(*make<c::SetTableLocation>(input, std::optional<c::SetTableLocation::PartitionSpec>{}, "other")) &&
        !set->fast_equals(*make<c::SetTableProperties>(input, c::SetTableProperties::Properties{{"a", "other"}})),
        "every property declaration participates in structural identity");
}
void unresolved_catalog_descriptions() {
    // v2ResolutionPlans.scala:64-86/151-153. Names/flags are declarations,
    // not evidence that a catalog lookup or a procedure call has succeeded.
    const std::vector<std::string> names{"catalog", "namespace", "a.b"};
    const auto table = make<c::UnresolvedTable>(names, "ALTER TABLE");
    const auto view = make<c::UnresolvedView>(names, "ALTER VIEW", true);
    const auto either = make<c::UnresolvedTableOrView>(names, "DESCRIBE", false);
    const auto procedure = make<c::UnresolvedProcedure>(names);
    check(table->multipart_identifier() == names && table->command_name() == "ALTER TABLE" && !table->suggest_alternative(),
        "unresolved table preserves literal identifier parts, command and default suggestion policy");
    check(view->allow_temp() && !view->suggest_alternative() && !either->allow_temp_view() &&
        procedure->name_parts() == names && procedure->has_own_pattern(c::TreePattern::UNRESOLVED_PROCEDURE),
        "view/table-or-view flags and procedure marker preserve independent source fields");
    const c::TreeNodeTag<std::string> tag{"unresolved-catalog-description"};
    for (const Ptr &plan : {Ptr(table), Ptr(view), Ptr(either), Ptr(procedure)}) {
        plan->set_tag_value(tag, std::string("saved"));
        check(!plan->resolved() && plan->output().empty() && plan->children().empty() && plan->expressions().empty(),
            "catalog descriptions inherit the real unresolved leaf contract");
        const auto copy = plan->clone();
        check(copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->get_tag_value(tag) == "saved",
            "catalog description clone keeps all fields and source tags");
    }
    check(!table->fast_equals(*make<c::UnresolvedTable>(names, "other")) &&
        !table->fast_equals(*make<c::UnresolvedTable>(names, "ALTER TABLE", true)),
        "table command and suggestion flag participate in equality");
    check(!view->fast_equals(*make<c::UnresolvedView>(names, "ALTER VIEW", false)) &&
        !view->fast_equals(*make<c::UnresolvedView>(names, "ALTER VIEW", true, true)) &&
        !view->fast_equals(*make<c::UnresolvedView>(names, "other", true)),
        "all view policy fields participate in equality");
    check(!either->fast_equals(*make<c::UnresolvedTableOrView>(names, "DESCRIBE", true)) &&
        !either->fast_equals(*make<c::UnresolvedTableOrView>(names, "other", false)) &&
        !procedure->fast_equals(*make<c::UnresolvedProcedure>(std::vector<std::string>{"other"})),
        "table-or-view policy and procedure identity remain distinct");
    check(make<c::UnresolvedTable>(std::vector<std::string>{}, "")->multipart_identifier().empty(),
        "the descriptor does not invent a name-resolution admission policy");
}
void catalog_command_descriptions() {
    // Fixed v2Commands.scala Create/DropNamespace, SetNamespaceProperties/
    // Location, CommentOnNamespace, SetCatalogAndNamespace, RefreshTable/
    // Function, DropTable and RenameTable contain declarations and child-copy.
    const auto input = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 3, 1, 1);
    const std::map<std::string, std::string> properties{{"owner", "declared"}};
    const auto create = make<c::CreateNamespace>(input, true, properties);
    const auto drop_namespace = make<c::DropNamespace>(input, true, false);
    const auto set = make<c::SetNamespaceProperties>(input, properties);
    const auto location = make<c::SetNamespaceLocation>(input, "/declared/path");
    const auto comment = make<c::CommentOnNamespace>(input, "");
    const auto use = make<c::SetCatalogAndNamespace>(input);
    const auto refresh_table = make<c::RefreshTable>(input);
    const auto refresh_function = make<c::RefreshFunction>(input);
    const auto drop_table = make<c::DropTable>(input, false, true);
    const std::vector<std::string> name{"new namespace", "a.b"};
    const auto rename = make<c::RenameTable>(input, name, true);
    check(create->name() == input && create->if_not_exists() && create->properties() == properties &&
        drop_namespace->namespace_plan() == input && drop_namespace->if_exists() && !drop_namespace->cascade(),
        "namespace commands preserve source child aliases and independent create/drop policies");
    check(set->namespace_plan() == input && set->properties() == properties &&
        location->namespace_plan() == input && location->location() == "/declared/path" && comment->comment().empty(),
        "namespace declarations retain full properties, literal location and empty comment");
    check(!drop_table->if_exists() && drop_table->purge() && rename->new_name() == name && rename->is_view(),
        "table drop and rename preserve independent purge/view policy and literal identifier parts");
    const c::TreeNodeTag<std::string> tag{"catalog-command-copy"};
    const auto unresolved = make<c::UnresolvedTable>(std::vector<std::string>{"pending"}, "command");
    for (const Ptr &plan : {Ptr(create), Ptr(drop_namespace), Ptr(set), Ptr(location), Ptr(comment),
            Ptr(use), Ptr(refresh_table), Ptr(refresh_function), Ptr(drop_table), Ptr(rename)}) {
        plan->set_tag_value(tag, std::string("saved"));
        check(plan->resolved() && plan->output().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy(), "catalog descriptors inherit source UnaryCommand facts");
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->get_tag_value(tag) == "saved" &&
            copied->with_new_children({input})->fast_equals(*plan), "catalog child-copy roundtrip preserves every declaration field");
        check(!plan->with_new_children({unresolved})->resolved(), "commands defer resolution of an unresolved target");
        check(plan->clone()->fast_equals(*plan) && plan->clone()->hash_code() == plan->hash_code(),
            "catalog descriptor clone preserves structural identity and hash");
    }
    check(!create->fast_equals(*make<c::CreateNamespace>(input, false, properties)) &&
        !create->fast_equals(*make<c::CreateNamespace>(input, true, std::map<std::string, std::string>{})) &&
        !drop_namespace->fast_equals(*make<c::DropNamespace>(input, false, false)) &&
        !drop_namespace->fast_equals(*make<c::DropNamespace>(input, true, true)) &&
        !set->fast_equals(*make<c::SetNamespaceProperties>(input, std::map<std::string, std::string>{})) &&
        !location->fast_equals(*make<c::SetNamespaceLocation>(input, "other")) &&
        !comment->fast_equals(*make<c::CommentOnNamespace>(input, "other")),
        "namespace metadata and policies participate individually in structural equality");
    check(!drop_table->fast_equals(*make<c::DropTable>(input, true, true)) &&
        !drop_table->fast_equals(*make<c::DropTable>(input, false, false)) &&
        !rename->fast_equals(*make<c::RenameTable>(input, name, false)) &&
        !rename->fast_equals(*make<c::RenameTable>(input, std::vector<std::string>{"other"}, true)),
        "drop and rename fields cannot be erased from structural identity");
}
void control_command_descriptions() {
    const auto empty_relation = make<c::UnresolvedRelation>(std::vector<std::string>{});
    rejects([&] { empty_relation->name(); }, "Empty multipart identifier");
    try { empty_relation->table_name(); throw std::runtime_error("missing empty-name rejection"); }
    catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_1186" && error.sql_state.empty() && error.parameters.empty() &&
            std::string(error.what()).find("Empty multipart identifier") != std::string::npos,
            "empty name access preserves source error identity rather than rejecting construction");
    }
    const c::TableIdentifier table_id("a.b", std::string{}, std::string("catalog"));
    const auto default_relation = make<c::UnresolvedRelation>(table_id);
    const c::CaseInsensitiveStringMap source_options({{"PaTh", "opaque/Case"}, {"flag", ""}});
    const auto option_relation = make<c::UnresolvedRelation>(table_id, source_options, false);
    check(default_relation->multipart_identifier() == std::vector<std::string>({"catalog", "", "a.b"}) &&
        default_relation->options().empty() && !default_relation->is_streaming() &&
        default_relation->name() == "catalog.``.`a.b`" && !default_relation->skip_schema_resolution(),
        "TableIdentifier companion retains present-empty namespace, defaults and NamedRelation role");
    check(option_relation->options().get("PATH") == "opaque/Case" &&
        option_relation->options().as_case_sensitive_map().count("PaTh") &&
        option_relation->as_code().find("opaque/Case") != std::string::npos &&
        option_relation->as_code().find("catalog") != std::string::npos &&
        !default_relation->fast_equals(*option_relation), "companion options enter full diagnostics and structural identity");
    const auto quoted_names = make<c::UnresolvedRelation>(std::vector<std::string>{"_a0", "0a", "", "x`y", "中文"});
    check(quoted_names->name() == "_a0.`0a`.``.`x``y`.`中文`", "source ASCII identifier grammar and backtick escaping");
    const auto privileged = option_relation->require_write_privileges({c::TableWritePrivilege::UPDATE, c::TableWritePrivilege::DELETE, c::TableWritePrivilege::UPDATE});
    check(privileged->options().get(c::UnresolvedRelation::required_write_privileges) == "UPDATE,DELETE,UPDATE" &&
        privileged->clear_write_privileges()->fast_equals(*option_relation) &&
        option_relation->require_write_privileges({}) == option_relation && option_relation->clear_write_privileges() == option_relation,
        "write privilege helper keeps ordering, duplication and identity fast paths");
    const auto relation_clone = option_relation->clone();
    check(relation_clone->fast_equals(*option_relation) && relation_clone->hash_code() == option_relation->hash_code() &&
        option_relation->expressions().empty() && option_relation->metadata_output().empty() &&
        !option_relation->resolved() && option_relation->has_own_pattern(c::TreePattern::UNRESOLVED_RELATION),
        "unresolved relation clone and inherited leaf contracts");
    check(make<c::UnresolvedRelation>(std::vector<std::string>{"a.b", "x`y"})->table_name() == "`a.b`.`x``y`",
        "source quoting retains identifier part boundaries and escapes embedded backticks");
    // Fixed v2Commands.scala declarations, including the AnalyzeColumn require.
    using Properties = std::map<std::string, std::string>;
    using PartialSpec = std::map<std::string, std::optional<std::string>>;
    const auto input = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const Properties properties{{"a", ""}, {"b", "declared"}};
    const auto recover = make<c::RecoverPartitions>(input);
    const auto load = make<c::LoadData>(input, "/declared/path", true, false,
        std::optional<Properties>{Properties{}});
    const auto truncate = make<c::TruncateTable>(input);
    const auto drop = make<c::DropView>(input, true);
    const auto repair = make<c::RepairTable>(input, true, false);
    const auto set = make<c::SetViewProperties>(input, properties);
    const std::vector<std::string> keys{"b", "a", "b"};
    const auto unset = make<c::UnsetViewProperties>(input, keys, false);
    const auto serde = make<c::SetTableSerDeProperties>(input, std::optional<std::string>{""},
        std::optional<Properties>{properties}, std::optional<Properties>{Properties{}});
    const auto index = make<c::DropIndex>(input, "a.b", true);
    const PartialSpec partial{{"dynamic", std::nullopt}, {"empty", ""}, {"static", "value"}};
    const auto analyze = make<c::AnalyzeTable>(input, partial, false);
    const auto analyze_all = make<c::AnalyzeTables>(input, true);
    const auto analyze_columns = make<c::AnalyzeColumn>(input, std::optional<std::vector<std::string>>{keys}, false);
    check(load->path() == "/declared/path" && load->is_local() && !load->is_overwrite() &&
        load->partition().has_value() && load->partition()->empty(),
        "LOAD DATA retains literal path, independent flags and Some(empty partition)");
    check(truncate->table() == input && drop->if_exists() && repair->enable_add_partitions() &&
        !repair->enable_drop_partitions(), "table aliases and view/repair policies retain independent values");
    check(set->properties() == properties && unset->property_keys() == keys && !unset->if_exists(),
        "view properties retain empty values and ordered duplicate removal keys");
    check(serde->serde_class_name().has_value() && serde->serde_class_name()->empty() &&
        serde->serde_properties() == properties && serde->partition_spec().has_value() &&
        serde->partition_spec()->empty(), "SerDe descriptor preserves each optional field without loading a class");
    check(index->table() == input && index->index_name() == "a.b" && index->ignore_if_not_exists(),
        "DROP INDEX preserves literal index name and policy");
    check(analyze->partition_spec() == partial && !analyze->no_scan() &&
        analyze_all->namespace_plan() == input && analyze_all->no_scan() &&
        analyze_columns->column_names() == keys && !analyze_columns->all_columns(),
        "ANALYZE descriptions preserve dynamic/static/empty partition values and column order");
    const auto empty_columns = make<c::AnalyzeColumn>(input,
        std::optional<std::vector<std::string>>{std::vector<std::string>{}}, false);
    const auto all_columns = make<c::AnalyzeColumn>(input, std::optional<std::vector<std::string>>{}, true);
    check(empty_columns->column_names().has_value() && empty_columns->column_names()->empty() &&
        !all_columns->column_names() && all_columns->all_columns(),
        "AnalyzeColumn requires option presence, not nonempty columns");
    rejects([&] { make<c::AnalyzeColumn>(input, std::optional<std::vector<std::string>>{}, false); },
        "mutually exclusive");
    rejects([&] { make<c::AnalyzeColumn>(input, std::optional<std::vector<std::string>>{keys}, true); },
        "mutually exclusive");
    const c::TreeNodeTag<std::string> tag{"control-command-copy"};
    const auto unresolved = make<c::UnresolvedTable>(std::vector<std::string>{"pending"}, "command");
    for (const Ptr &plan : {Ptr(recover), Ptr(load), Ptr(truncate), Ptr(drop), Ptr(repair), Ptr(set),
            Ptr(unset), Ptr(serde), Ptr(index), Ptr(analyze), Ptr(analyze_all), Ptr(analyze_columns)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto copied = plan->with_new_children({replacement});
        check(plan->resolved() && plan->output().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy(), "control commands use source UnaryCommand facts");
        check(copied->children()[0] == replacement && copied->get_tag_value(tag) == "saved" &&
            copied->with_new_children({input})->fast_equals(*plan),
            "control child-copy roundtrip retains all declaration fields and tags");
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() &&
            !plan->with_new_children({unresolved})->resolved(),
            "command identity/hash and unresolved-target behavior survive real tree copying");
    }
    check(!load->fast_equals(*make<c::LoadData>(input, "/declared/path", true, false, std::optional<Properties>{})) &&
        !serde->fast_equals(*make<c::SetTableSerDeProperties>(input, std::optional<std::string>{},
            std::optional<Properties>{properties}, std::optional<Properties>{Properties{}})) &&
        !analyze->fast_equals(*make<c::AnalyzeTable>(input,
            PartialSpec{{"dynamic", ""}, {"empty", ""}, {"static", "value"}}, false)),
        "optional missing, empty and dynamically unspecified values stay structurally distinct");
    check(!unset->fast_equals(*make<c::UnsetViewProperties>(input, std::vector<std::string>{"a", "b"}, false)) &&
        !repair->fast_equals(*make<c::RepairTable>(input, false, true)) &&
        !index->fast_equals(*make<c::DropIndex>(input, "a.b", false)),
        "sequence order/duplicates and independent policy flags are not normalized by LP descriptions");
}

void show_command_descriptions() {
    const auto input = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const auto extended = make<c::ShowTablesExtended>(input, "*test*");
    const auto views = make<c::ShowViews>(input, std::optional<std::string>{""});
    const auto functions = make<c::ShowFunctions>(input, true, false, std::optional<std::string>{"fn*"});
    const auto create = make<c::ShowCreateTable>(input);
    const std::vector<std::string> namespace_parts{"a.b", "c"};
    const auto columns = make<c::ShowColumns>(input, std::optional<std::vector<std::string>>{namespace_parts});
    const auto schema = [](const Attrs &attrs, const std::vector<std::string> &names,
            const std::vector<d::LogicalType> &types) {
        check(attrs.size() == names.size() && attrs.size() == types.size(), "source SHOW output arity");
        for (size_t i = 0; i < attrs.size(); ++i)
            check(attrs[i]->name() == names[i] && attrs[i]->data_type() == types[i] && !attrs[i]->nullable(),
                "source SHOW output column name, native type and nullability");
    };
    schema(extended->output(), {"namespace", "tableName", "isTemporary", "information"},
        {d::LogicalType::VARCHAR, d::LogicalType::VARCHAR, d::LogicalType::BOOLEAN, d::LogicalType::VARCHAR});
    schema(views->output(), {"namespace", "viewName", "isTemporary"},
        {d::LogicalType::VARCHAR, d::LogicalType::VARCHAR, d::LogicalType::BOOLEAN});
    schema(functions->output(), {"function"}, {d::LogicalType::VARCHAR});
    schema(create->output(), {"createtab_stmt"}, {d::LogicalType::VARCHAR});
    schema(columns->output(), {"col_name"}, {d::LogicalType::VARCHAR});
    check(extended->namespace_plan() == input && extended->pattern() == "*test*" &&
        views->pattern().has_value() && views->pattern()->empty() && functions->user_scope() &&
        !functions->system_scope() && functions->pattern() == "fn*" && !create->as_serde() &&
        columns->namespace_parts() == namespace_parts, "SHOW fields keep literal patterns, scope and namespace parts");
    const auto another = make<c::ShowCreateTable>(input);
    check(!create->fast_equals(*another) && create->output()[0]->expr_id() != another->output()[0]->expr_id(),
        "default output allocates fresh attributes per construction as the source companion does");
    const auto custom = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const Attrs custom_output{custom};
    check(make<c::ShowCreateTable>(input, true, custom_output)->output()[0] == custom &&
        make<c::ShowTablesExtended>(input, "", custom_output)->output()[0] == custom &&
        make<c::ShowViews>(input, std::optional<std::string>{}, custom_output)->output()[0] == custom &&
        make<c::ShowFunctions>(input, false, false, std::optional<std::string>{}, custom_output)->output()[0] == custom &&
        make<c::ShowColumns>(input, std::optional<std::vector<std::string>>{}, custom_output)->output()[0] == custom,
        "SHOW constructors retain an explicitly supplied output without forcing a default schema");
    const c::TreeNodeTag<std::string> tag{"show-copy"};
    const auto unresolved = make<c::UnresolvedTable>(std::vector<std::string>{"pending"}, "show");
    for (const Ptr &plan : {Ptr(extended), Ptr(views), Ptr(functions), Ptr(create), Ptr(columns)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto original_output = plan->output();
        const auto copied = plan->with_new_children({replacement});
        check(same_attrs(copied->output(), original_output) && copied->get_tag_value(tag) == "saved" &&
            copied->with_new_children({input})->fast_equals(*plan), "SHOW child copy preserves output identity and fields");
        check(plan->resolved() && !plan->with_new_children({unresolved})->resolved() &&
            plan->stats({}) == c::Statistics::dummy() && plan->produced_attributes() == plan->output_set(),
            "SHOW commands inherit resolution, statistics and produced output roles");
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code(), "SHOW clone preserves structural identity");
        const auto transformed = plan->transform_expressions_down([&](const Expr &expression) -> std::optional<Expr> {
            if (expression == original_output[0]) return custom;
            return {};
        });
        auto expected_output = original_output;
        expected_output[0] = custom;
        check(same_attrs(transformed->output(), expected_output) && transformed->children()[0] == input &&
            transformed->get_tag_value(tag) == "saved", "SHOW output attributes participate in expression rewrites");
        rejects([&] { plan->transform_expressions_down([&](const Expr &expression) -> std::optional<Expr> {
            if (expression == original_output[0]) return make<c::Literal>(d::Value::INTEGER(1));
            return {};
        }); }, "output must contain Attributes");
    }
    check(!views->fast_equals(*make<c::ShowViews>(input, std::optional<std::string>{}, views->output())) &&
        !functions->fast_equals(*make<c::ShowFunctions>(input, true, true, functions->pattern(), functions->output())) &&
        !create->fast_equals(*make<c::ShowCreateTable>(input, true, create->output())) &&
        !columns->fast_equals(*make<c::ShowColumns>(input, std::optional<std::vector<std::string>>{}, columns->output())),
        "SHOW field equality preserves optional presence and independent flags while holding output identity fixed");
}

void time_travel_description() {
    const auto input = make<c::OneRowRelation>();
    const auto hidden_expression = make<c::Literal>(d::Value::INTEGER(1));
    const auto relation = make<c::DataFrameDropColumns>(Exprs{hidden_expression}, input);
    const auto timestamp = make<c::Literal>(d::Value("2019-01-29 00:37:58"));
    const auto plan = make<c::RelationTimeTravel>(relation, std::optional<Expr>{timestamp},
        std::optional<std::string>{"Snapshot123"});
    check(plan->relation() == relation && plan->timestamp() == timestamp && plan->version() == "Snapshot123" &&
        !plan->resolved() && plan->children().empty() && plan->output().empty() &&
        plan->has_own_pattern(c::TreePattern::RELATION_TIME_TRAVEL),
        "RelationTimeTravel remains an unresolved leaf carrying its relation and optional declaration fields");
    check(plan->expressions().size() == 1 && plan->expressions()[0] == timestamp &&
        !plan->tree_pattern_bits().contains_pattern(c::TreePattern::DF_DROP_COLUMNS),
        "hidden relation is not a regular child and does not leak expressions or child tree patterns");
    const auto neither = make<c::RelationTimeTravel>(relation, std::optional<Expr>{}, std::optional<std::string>{});
    check(neither->expressions().empty() && !neither->resolved(),
        "the LP definition does not invent the consumer's timestamp/version validation");
    const auto cloned = cast<const c::RelationTimeTravel>(plan->clone());
    check(cloned && cloned->relation() == relation && cloned->timestamp() == timestamp &&
        cloned->fast_equals(*plan) && cloned->hash_code() == plan->hash_code(),
        "clone preserves the source's non-child relation field and expression identity");
    const c::TreeNodeTag<std::string> tag{"time-travel-copy"};
    plan->set_tag_value(tag, std::string("saved"));
    const auto replacement = make<c::Literal>(d::Value("2020-01-01"));
    const auto rewritten = cast<const c::RelationTimeTravel>(plan->transform_expressions_down(
        [&](const Expr &expression) -> std::optional<Expr> { if (expression == timestamp) return replacement; return {}; }));
    check(rewritten && rewritten->timestamp() == replacement && rewritten->relation() == relation &&
        rewritten->version() == plan->version() && rewritten->get_tag_value(tag) == "saved" && !rewritten->resolved(),
        "timestamp rewriting retains hidden relation, optional version and tree tags");
    check(!plan->fast_equals(*make<c::RelationTimeTravel>(input, plan->timestamp(), plan->version())) &&
        !plan->fast_equals(*make<c::RelationTimeTravel>(relation, std::optional<Expr>{}, plan->version())) &&
        !neither->fast_equals(*make<c::RelationTimeTravel>(relation, std::optional<Expr>{}, std::optional<std::string>{""})),
        "hidden relation, timestamp presence and missing versus empty version participate in identity");
}

void unresolved_identifier_description() {
    using Node = c::PlanWithUnresolvedIdentifier;
    auto access = c::CurrentAccess::get();
    const auto input = make<c::OneRowRelation>();
    const auto identifier = make<c::Literal>(d::Value("a.b"));
    using Captures = std::tuple<Ptr>;
    const auto callback = [](c::PlanningOwnerAccess &owner, const Captures &captures,
            const std::vector<std::string> &names, const Children &children) -> Ptr {
        const auto named = c::NodeFactory<c::UnresolvedRelation>::make(owner, names);
        Children result{std::get<0>(captures)};
        result.insert(result.end(), children.begin(), children.end());
        result.push_back(named);
        return c::NodeFactory<c::MultiResult>::make(owner, std::move(result));
    };
    const auto builder = Node::PlanBuilder::make(access, Captures(input), callback);
    const auto plan = make<Node>(identifier, Children{input}, builder);
    check(!plan->resolved() && plan->output().empty() && plan->children().size() == 1 &&
        plan->children()[0] == input && plan->identifier_expr() == identifier && plan->expressions().size() == 1 &&
        plan->has_own_pattern(c::TreePattern::UNRESOLVED_IDENTIFIER), "identifier placeholder keeps unresolved role and original fields");
    const std::vector<std::string> names{"a.b", "c"};
    const auto built = cast<const c::MultiResult>(plan->plan_builder()(names, plan->children().to_vector()));
    const auto built_relation = built ? cast<const c::UnresolvedRelation>(built->children().back()) : c::PlanningBorrow<const c::UnresolvedRelation>{};
    check(built && built->children().size() == 3 && built->children()[0] == input &&
        built->children()[1] == input && built_relation && built_relation->multipart_identifier() == names,
        "real typed planBuilder receives full identifier parts and original ordered children with traced captures");
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const c::TreeNodeTag<std::string> tag{"identifier-copy"};
    plan->set_tag_value(tag, std::string("saved"));
    rejects([&] { plan->with_new_children({replacement, input}); }, "Incorrect number of children");
    const auto two_children = make<Node>(identifier, Children{replacement, input}, builder);
    check(two_children->children().size() == 2, "constructor accepts the source's variable child sequence");
    const auto copied = cast<const Node>(plan->with_new_children({replacement}));
    check(copied && copied->children().size() == 1 && copied->children()[0] == replacement &&
        copied->identifier_expr() == identifier && access.same_identity(copied->plan_builder().state(), builder.state()) &&
        copied->get_tag_value(tag) == "saved", "child replacement retains callback identity, expression and tags");
    const auto new_identifier = make<c::Literal>(d::Value("new_name"));
    const auto rewritten = cast<const Node>(plan->transform_expressions_down(
        [&](const Expr &expression) -> std::optional<Expr> { if (expression == identifier) return new_identifier; return {}; }));
    check(rewritten && rewritten->identifier_expr() == new_identifier && rewritten->children()[0] == input &&
        access.same_identity(rewritten->plan_builder().state(), builder.state()) && !rewritten->resolved(),
        "expression replacement does not evaluate identifier or replace the builder");
    const auto clone = cast<const Node>(plan->clone());
    check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() &&
        access.same_identity(clone->plan_builder().state(), builder.state()), "clone preserves function identity and structural hash");
    const auto other_builder = Node::PlanBuilder::make(access, Captures(input), callback);
    check(!plan->fast_equals(*make<Node>(identifier, Children{input}, other_builder)),
        "separate builder instances have distinct source function identity even with equal captures");
    const auto short_builder = Node::IdentifierBuilder::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &owner, const std::tuple<> &, const std::vector<std::string> &parts) -> Ptr {
            return c::NodeFactory<c::UnresolvedRelation>::make(owner, parts);
        });
    const auto short_plan = make<Node>(identifier, short_builder);
    const auto result = cast<const c::UnresolvedRelation>(short_plan->plan_builder()(names, Children{replacement}));
    check(short_plan->children().empty() && result && result->multipart_identifier() == names,
        "source auxiliary constructor supplies empty children and adapts its identifier-only builder");
}

class DescriptionCatalog final : public c::CatalogPlugin {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::runtime_error("description must not initialize a catalog"); }
    std::string name() const override { return "description_catalog"; }
};
c::CatalogTable description_metadata(c::TableIdentifier identifier = c::TableIdentifier("view", "db")) {
    return c::CatalogTable(std::move(identifier), c::CatalogTableType::VIEW, c::CatalogStorageFormat{},
        c::PlanSchema{{c::StructField{"column", d::LogicalType::INTEGER, false, {}, {}}}}, {}, {}, {},
        "owner", 123, 456, "4.0.1", {{"kept", "value"}}, {}, std::string("SELECT 1"), {}, {}, {},
        false, true, {{"ignored", "retained"}}, std::string("select 1"));
}
void function_command_descriptions() {
    const auto input = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 3, 1, 1);
    const auto describe = make<c::DescribeFunction>(input, true);
    const std::u16string unpaired{char16_t(0xd800), u'X'};
    const std::vector<c::FunctionResource> resources{{c::FunctionResourceType::JAR, unpaired},
        {c::FunctionResourceType::FILE, u"file"}, {c::FunctionResourceType::JAR, unpaired}};
    const auto create = make<c::CreateFunction>(input, "class.not.loaded", resources, true, true);
    check(describe->is_extended() && describe->output().empty() && create->function_class_name() == "class.not.loaded" &&
        create->resources() == resources && create->if_exists() && create->replace(),
        "function commands preserve source flags and ordered duplicate resources without loading classes or files");
    check(create->to_json().find(R"(\ud800)") != std::string::npos,
        "resource diagnostics preserve raw UTF-16 code units instead of forcing an invalid UTF-8 conversion");
    const auto udf = make<c::CreateUserDefinedFunction>(input, std::optional<std::string>{""}, "unparsed type text",
        std::optional<std::string>{"expression"}, std::optional<std::string>{"query"}, std::optional<std::string>{""},
        std::optional<bool>{false}, std::optional<bool>{false}, c::RoutineLanguage::SQL, true, true, true);
    check(udf->input_param_text().has_value() && udf->input_param_text()->empty() &&
        udf->return_type_text() == "unparsed type text" && udf->expr_text() == "expression" && udf->query_text() == "query" &&
        udf->comment().has_value() && udf->comment()->empty() && udf->is_deterministic().has_value() &&
        !*udf->is_deterministic() && udf->contains_sql().has_value() && !*udf->contains_sql() &&
        udf->language() == c::RoutineLanguage::SQL && udf->is_table_func() && udf->ignore_if_exists() && udf->replace(),
        "SQL UDF description retains every optional field, Some(false), empty text and independent flags without parsing");
    const auto target = make<c::UnresolvedAttribute>(std::vector<std::string>{"session", "value"});
    const auto set = make<c::SetVariable>(Exprs{target, target}, input);
    check(set->source_query() == input && set->target_variables().size() == 2 && set->target_variables()[1] == target &&
        !set->resolved() && set->output().empty(), "SET VARIABLE retains ordered expression targets and original query child");
    const auto literal = make<c::Literal>(d::Value::INTEGER(7));
    const auto rewritten = cast<const c::SetVariable>(set->transform_expressions_down(
        [&](const Expr &expression) -> std::optional<Expr> { if (expression == target) return literal; return {}; }));
    check(rewritten && rewritten->target_variables()[0] == literal && rewritten->target_variables()[1] == literal &&
        rewritten->source_query() == input && rewritten->resolved(), "target expression rewrites participate in normal command resolution");
    check(make<c::SetVariable>(Exprs{}, input)->resolved(), "the description does not invent a nonempty target validation");
    const c::TreeNodeTag<std::string> tag{"function-description-copy"};
    for (const Ptr &plan : {Ptr(describe), Ptr(create), Ptr(udf), Ptr(set)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->get_tag_value(tag) == "saved" &&
            copied->with_new_children({input})->fast_equals(*plan), "function/variable child-copy retains every field and tag");
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && plan->stats({}) == c::Statistics::dummy(),
            "function/variable clone and hash preserve source structural identity and command statistics");
    }
    check(!create->fast_equals(*make<c::CreateFunction>(input, "class.not.loaded",
            std::vector<c::FunctionResource>{{c::FunctionResourceType::FILE, u"file"}, {c::FunctionResourceType::JAR, unpaired}}, true, true)) &&
        !create->fast_equals(*make<c::CreateFunction>(input, "class.not.loaded", resources, false, true)),
        "function resource ordering/duplicates and flags participate in identity");
    const auto absent = make<c::CreateUserDefinedFunction>(input, std::optional<std::string>{}, "unparsed type text",
        udf->expr_text(), udf->query_text(), udf->comment(), std::optional<bool>{}, udf->contains_sql(),
        udf->language(), udf->is_table_func(), udf->ignore_if_exists(), udf->replace());
    check(!udf->fast_equals(*absent), "missing options remain distinct from empty text and Some(false)");
}
void catalog_relation_descriptions() {
    const auto metadata = description_metadata();
    const auto unresolved = make<c::UnresolvedCatalogRelation>(metadata, c::CaseInsensitiveStringMap({{"PaTh", "owned"}}));
    check(unresolved->table_meta() == metadata && unresolved->options().get("path") == "owned" && !unresolved->is_streaming() &&
        !unresolved->resolved() && unresolved->output().empty() && unresolved->children().empty() && unresolved->expressions().empty(),
        "unresolved catalog relation keeps qualified complete metadata, options and batch defaults");
    rejects([&] { make<c::UnresolvedCatalogRelation>(description_metadata(c::TableIdentifier("unqualified"))); }, "requires a database");
    check(make<c::UnresolvedCatalogRelation>(description_metadata(c::TableIdentifier("table", std::string{})))->table_meta().identifier.database.has_value(),
        "source database check tests Option presence, without inventing nonempty name validation");
    const auto input = make<c::OneRowRelation>();
    const auto no_plan = make<c::TemporaryViewRelation>(metadata);
    auto stored_metadata = metadata;
    stored_metadata.properties[c::CatalogTable::view_storing_analyzed_plan] = "false";
    const auto stored = make<c::TemporaryViewRelation>(stored_metadata, std::optional<Ptr>{input});
    check(!no_plan->plan() && stored->plan() == input && !stored->resolved() && stored->children().empty() &&
        stored->expressions().empty() && stored->output().empty(),
        "temporary view hidden plan is not a child; marker presence rather than text value admits a resolved stored plan");
    rejects([&] { make<c::TemporaryViewRelation>(metadata, std::optional<Ptr>{input}); }, "must be resolved");
    rejects([&] { make<c::TemporaryViewRelation>(stored_metadata, std::optional<Ptr>{unresolved}); }, "must be resolved");
    const auto stored_copy = cast<const c::TemporaryViewRelation>(stored->clone());
    check(stored_copy && stored_copy->plan() == input, "leaf clone retains hidden stored plan identity");
    const auto catalog = make<DescriptionCatalog>();
    const auto other_catalog = make<DescriptionCatalog>();
    const auto identifier = c::Identifier::of({"db"}, "view");
    const auto persistent = make<c::ResolvedPersistentView>(catalog, identifier, metadata);
    const auto temporary = make<c::ResolvedTempView>(identifier, metadata);
    check(persistent->catalog() == catalog && persistent->identifier()->equals(*identifier) && persistent->metadata() == metadata &&
        temporary->identifier()->equals(*identifier) && temporary->metadata() == metadata,
        "resolved view metadata and identifier values survive existing native qualification");
    for (const Ptr &plan : {Ptr(persistent), Ptr(temporary)})
        check(plan->resolved() && plan->output().empty() && plan->children().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy(), "resolved metadata leaves expose source empty output and dummy statistics");
    check(!persistent->fast_equals(*make<c::ResolvedPersistentView>(other_catalog, identifier, metadata)),
        "catalog plugin object identity is not replaced by equal catalog names");
    auto changed_metadata = metadata;
    changed_metadata.ignored_properties["ignored"] = "different";
    check(!temporary->fast_equals(*make<c::ResolvedTempView>(identifier, changed_metadata)) &&
        !unresolved->fast_equals(*make<c::UnresolvedCatalogRelation>(changed_metadata, unresolved->options())) &&
        !stored->fast_equals(*make<c::TemporaryViewRelation>(stored_metadata)), "complete metadata and hidden plan presence participate in identity");
    const c::TreeNodeTag<std::string> tag{"catalog-relation-copy"};
    for (const Ptr &plan : {Ptr(unresolved), Ptr(no_plan), Ptr(stored), Ptr(persistent), Ptr(temporary)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "catalog relation leaf clone preserves all declaration values, structural hash and tags");
    }
}

void view_command_descriptions() {
    const auto target = make<c::OneRowRelation>();
    const auto query = make<c::Range>(0, 5, 1, 1);
    const c::CreateView::UserSpecifiedColumns columns{{"a.b", std::nullopt}, {"a.b", std::string{}}};
    const c::CreateView::Properties properties{{"property", "value"}};
    const auto create = make<c::CreateView>(target, columns, std::optional<std::string>{""},
        std::optional<std::string>{"UTF8_BINARY"}, properties, std::optional<std::string>{""}, query,
        true, true, c::ViewSchemaMode::TypeEvolution);
    const auto alter = make<c::AlterViewAs>(target, "SELECT * FROM source", query);
    const auto schema = make<c::AlterViewSchemaBinding>(target, c::ViewSchemaMode::Unsupported);
    check(create->child() == target && create->left() == target && create->query() == query && create->right() == query &&
        create->user_specified_columns() == columns && create->comment().has_value() && create->comment()->empty() &&
        create->collation() == "UTF8_BINARY" && create->properties() == properties && create->original_text().has_value() &&
        create->original_text()->empty() && create->allow_existing() && create->replace() &&
        create->view_schema_mode() == c::ViewSchemaMode::TypeEvolution,
        "CreateView retains both child roles and every literal/optional declaration field without inventing flag conflicts");
    check(alter->child() == target && alter->query() == query && alter->original_text() == "SELECT * FROM source" &&
        schema->view_schema_mode() == c::ViewSchemaMode::Unsupported,
        "alter view retains SQL text and the source's transient unsupported schema mode");
    const c::TreeNodeTag<std::string> tag{"view-description-copy"};
    const auto definition = make<c::CTERelationDef>(query);
    for (const Ptr &plan : {Ptr(create), Ptr(alter)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto *role = dynamic_cast<const c::CTEInChildrenMarker *>(&*plan);
        check(role != nullptr, "view command has the actual CTEInChildren role");
        const auto attached = role->with_cte_defs({definition});
        const auto wrapped = cast<const c::WithCTE>(attached->children()[1]);
        check(attached->children()[0] == target && wrapped && wrapped->plan() == query &&
            wrapped->cte_defs().size() == 1 && wrapped->cte_defs()[0] == definition &&
            attached->get_tag_value(tag) == "saved", "view CTE definitions wrap only the query child, preserving target and tags");
        const auto empty = role->with_cte_defs({});
        const auto empty_wrapper = cast<const c::WithCTE>(empty->children()[1]);
        check(empty->children()[0] == target && empty_wrapper && empty_wrapper->plan() == query &&
            empty_wrapper->cte_defs().empty(), "source still wraps the query with WithCTE when definitions are empty");
        const auto copied = plan->with_new_children({query, target});
        check(copied->children()[0] == query && copied->children()[1] == target &&
            copied->with_new_children({target, query})->fast_equals(*plan), "view child-role replacement roundtrip preserves all fields");
    }
    const auto unresolved = make<c::UnresolvedTable>(std::vector<std::string>{"pending"}, "CREATE VIEW");
    check(!create->with_new_children({unresolved, query})->resolved() &&
        !alter->with_new_children({target, unresolved})->resolved(), "both binary command children participate in resolution");
    for (const Ptr &plan : {Ptr(create), Ptr(alter), Ptr(schema)}) {
        const auto clone = plan->clone();
        check(plan->resolved() && plan->output().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy() && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code(),
            "view descriptors preserve source command output/statistics and clone identity");
    }
    check(!create->fast_equals(*make<c::CreateView>(target, columns, std::optional<std::string>{}, create->collation(), properties,
            create->original_text(), query, true, true, create->view_schema_mode())) &&
        !schema->fast_equals(*make<c::AlterViewSchemaBinding>(target, c::ViewSchemaMode::Compensation)),
        "empty optional comment and source schema modes remain structurally distinct");
}
void describe_command_descriptions() {
    const auto target = make<c::OneRowRelation>();
    const c::DescribeRelation::PartitionSpec partition{{"ds", ""}, {"part", "value"}};
    const auto relation = make<c::DescribeRelation>(target, partition, true);
    const auto column_expr = make<c::UnresolvedAttribute>(std::vector<std::string>{"a.b"});
    const auto column = make<c::DescribeColumn>(target, column_expr, false);
    const auto check_schema = [](const Attrs &attrs, const std::vector<std::string> &names,
            const std::vector<bool> &nullable, const std::vector<std::string> &comments) {
        check(attrs.size() == names.size(), "DESCRIBE default schema width");
        for (size_t i = 0; i < attrs.size(); ++i)
            check(attrs[i]->name() == names[i] && attrs[i]->data_type() == d::LogicalType::VARCHAR &&
                attrs[i]->nullable() == nullable[i] && attrs[i]->metadata() == c::MetadataBuilder().put("comment", comments[i]).build(),
                "DESCRIBE default column preserves name/type/nullability and exact comment metadata");
    };
    check_schema(relation->output(), {"col_name", "data_type", "comment"}, {false, false, true},
        {"name of the column", "data type of the column", "comment of the column"});
    check_schema(column->output(), {"info_name", "info_value"}, {false, false},
        {"name of the column info", "value of the column info"});
    check_schema(c::DescribeCommandSchema::describe_json_table_attributes(), {"json_metadata"}, {false}, {"JSON metadata of the table"});
    check(relation->relation() == target && relation->partition_spec() == partition && relation->is_extended() && relation->resolved() &&
        column->relation() == target && column->column() == column_expr && !column->is_extended() && !column->resolved() &&
        column->expressions().size() == 3 && column->expressions()[0] == column_expr && column->expressions()[1] == column->output()[0],
        "DESCRIBE preserves declaration fields and column-before-output expression ordering without name resolution");
    const auto fresh = make<c::DescribeRelation>(target, partition, true);
    check(fresh->output()[0]->expr_id() != relation->output()[0]->expr_id(), "DESCRIBE default attributes are freshly allocated per construction");
    const auto custom = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    check(make<c::DescribeRelation>(target, partition, true, Attrs{custom})->output()[0] == custom &&
        make<c::DescribeColumn>(target, column_expr, false, Attrs{})->output().empty(),
        "explicit DESCRIBE output is preserved rather than replaced or forced to the default shape");
    const auto resolved_column = make<c::Literal>(d::Value("column"));
    const auto rewritten = cast<const c::DescribeColumn>(column->transform_expressions_down(
        [&](const Expr &expression) -> std::optional<Expr> {
            if (expression == column_expr) return resolved_column;
            if (expression == column->output()[0]) return custom;
            return {};
        }));
    check(rewritten && rewritten->column() == resolved_column && rewritten->output()[0] == custom && rewritten->resolved(),
        "column and output expression rewrites retain distinct field roles and normal resolution");
    rejects([&] { column->transform_expressions_down([&](const Expr &expression) -> std::optional<Expr> {
        if (expression == column->output()[0]) return resolved_column;
        return {};
    }); }, "describe output must contain Attributes");
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const c::TreeNodeTag<std::string> tag{"describe-copy"};
    for (const Ptr &plan : {Ptr(relation), Ptr(column)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto copied = plan->with_new_children({replacement});
        const auto clone = plan->clone();
        check(copied->children()[0] == replacement && same_attrs(copied->output(), plan->output()) &&
            copied->get_tag_value(tag) == "saved" && copied->with_new_children({target})->fast_equals(*plan) &&
            clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && plan->stats({}) == c::Statistics::dummy(),
            "DESCRIBE copy/clone preserves output identity, fields, tags and command statistics");
    }
}

void expression_host_descriptions() {
    const auto query_variable = make<c::UnresolvedAttribute>(std::vector<std::string>{"session", "query"});
    const auto argument = make<c::Literal>(d::Value(42));
    const auto target = make<c::UnresolvedAttribute>(std::vector<std::string>{"result"});
    const auto replacement = make<c::UnresolvedAttribute>(std::vector<std::string>{"other"});
    const auto immediate = make<c::ExecuteImmediateQuery>(Exprs{argument, argument},
        c::ExecuteImmediateQuery::Query{query_variable}, c::ExecuteImmediateQuery::Targets{target, target});
    check(immediate->children().empty() && immediate->output().empty() && !immediate->resolved() &&
        immediate->tree_pattern_bits().contains_pattern(c::TreePattern::EXECUTE_IMMEDIATE) && immediate->args().size() == 2 &&
        immediate->target_variables().size() == 2 && immediate->expressions().size() == 4 &&
        immediate->expressions()[0] == argument && immediate->expressions()[2] == target &&
        std::get<c::ExecuteImmediateQuery::UnresolvedAttributePtr>(immediate->query()) == query_variable,
        "execute immediate retains argument/target order and duplicates, hidden Either query and unresolved leaf pattern");
    int query_visits = 0;
    const auto rewritten = cast<const c::ExecuteImmediateQuery>(immediate->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> {
            if (expr == query_variable) { ++query_visits; return replacement; }
            if (expr == target) return replacement;
            return {};
        }));
    check(query_visits == 0 && rewritten->target_variables()[0] == replacement &&
        std::get<c::ExecuteImmediateQuery::UnresolvedAttributePtr>(rewritten->query()) == query_variable &&
        rewritten->args()[0] == argument,
        "generic QueryPlan expression rewriting skips Either query but rewrites target Seq");
    rejects([&] { immediate->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == target) return argument;
        return {};
    }); }, "execute immediate target must be UnresolvedAttribute");
    const auto text = make<c::ExecuteImmediateQuery>(Exprs{}, c::ExecuteImmediateQuery::Query{std::string{}}, c::ExecuteImmediateQuery::Targets{});
    check(std::holds_alternative<std::string>(text->query()) && std::get<std::string>(text->query()).empty() &&
        text->expressions().empty() && !text->fast_equals(*immediate),
        "query text including empty string is preserved as a distinct Either branch without parsing");
    const auto holder = make<c::DummyExpressionHolder>(Exprs{query_variable, argument, query_variable});
    check(holder->resolved() && holder->output().empty() && holder->children().empty() && holder->exprs().size() == 3 &&
        holder->expressions()[0] == query_variable && make<c::DummyExpressionHolder>(Exprs{})->resolved(),
        "dummy holder is source-resolved even with unresolved expressions and preserves sequence identity");
    const auto holder_rewritten = cast<const c::DummyExpressionHolder>(holder->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == query_variable) return argument; return {}; }));
    check(holder_rewritten->exprs()[0] == argument && holder_rewritten->exprs()[2] == argument && holder_rewritten->resolved(),
        "holder expressions support ordinary rewrites without executing an encoder");
    const c::TreeNodeTag<std::string> tag{"expression-host-copy"};
    for (const Ptr &plan : {Ptr(immediate), Ptr(text), Ptr(holder)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "expression hosts preserve all fields, hidden references, structural hash and tags through clone");
        rejects([&] { plan->with_new_children({make<c::OneRowRelation>()}); }, "Incorrect number of children");
    }
}

void existing_analysis_description_contracts() {
    const auto child = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const auto a = make<c::Literal>(d::Value(1));
    const auto b = make<c::Literal>(d::Value(2));
    const auto unresolved = make<c::UnresolvedAttribute>(std::vector<std::string>{"pending"});
    const auto named = make<c::NameParameterizedQuery>(child, std::vector<std::string>{"x", "x", "X"}, Exprs{a, b});
    const auto positional = make<c::PosParameterizedQuery>(child, Exprs{b, a, b});
    check(named->arg_names() == std::vector<std::string>({"x", "x", "X"}) && named->arg_values() == Exprs({a, b}) &&
        named->expressions().to_vector() == Exprs({a, b}) && positional->args() == Exprs({b, a, b}) &&
        named->tree_pattern_bits().contains_pattern(c::TreePattern::PARAMETERIZED_QUERY) &&
        positional->tree_pattern_bits().contains_pattern(c::TreePattern::PARAMETERIZED_QUERY),
        "parameter descriptors retain case, duplicates, order and independent nonempty sequences as Spark constructors do");
    rejects([&] { make<c::NameParameterizedQuery>(child, std::vector<std::string>{}, Exprs{a}); }, "nonempty");
    rejects([&] { make<c::NameParameterizedQuery>(child, std::vector<std::string>{"x"}, Exprs{}); }, "nonempty");
    rejects([&] { make<c::PosParameterizedQuery>(child, Exprs{}); }, "nonempty");
    auto access = c::CurrentAccess::get();
    const auto from_map = c::NameParameterizedQuery::from_args(access, child, {{"x", a}, {"X", b}});
    check(from_map->arg_names().size() == 2 && from_map->arg_values().size() == 2,
        "named parameter map companion preserves every name/value association");
    for (size_t i = 0; i < from_map->arg_names().size(); ++i)
        check(from_map->arg_values()[i] == (from_map->arg_names()[i] == "x" ? a : b), "map conversion does not independently reorder names and values");
    const auto having = make<c::UnresolvedHaving>(a, child);
    const auto aliases = make<c::UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"a", "a", ""}, child);
    check(having->having_condition() == a && having->expressions().to_vector() == Exprs({a}) &&
        having->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_HAVING) &&
        aliases->output_column_names() == std::vector<std::string>({"a", "a", ""}) && aliases->expressions().empty() &&
        aliases->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_SUBQUERY_COLUMN_ALIAS),
        "HAVING and aliases preserve literal fields without applying analyzer validation or lowering");
    for (const Ptr &plan : {Ptr(named), Ptr(positional), Ptr(having), Ptr(aliases)}) {
        check(!plan->resolved() && plan->output().empty() && plan->children()[0] == child,
            "unresolved unary descriptors remain unresolved with resolved child and expressions");
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->with_new_children({child})->fast_equals(*plan),
            "unresolved unary child replacement preserves every declaration field");
    }
    const auto renamed = cast<const c::NameParameterizedQuery>(named->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == a) return unresolved; return {}; }));
    check(renamed->arg_names() == named->arg_names() && renamed->arg_values() == Exprs({unresolved, b}) && !renamed->resolved(),
        "named argument expression replacement preserves sequence boundaries and names");
    const c::UnresolvedInlineTable::Rows rows{{a}, {}, {unresolved, b}};
    const auto inline_table = make<c::UnresolvedInlineTable>(std::vector<std::string>{"x", "x"}, rows);
    check(inline_table->names() == std::vector<std::string>({"x", "x"}) && inline_table->rows() == rows &&
        inline_table->expressions().to_vector() == Exprs({a, unresolved, b}) && !inline_table->expressions_resolved() &&
        !inline_table->resolved() && inline_table->output().empty(),
        "unresolved inline descriptor preserves ragged rows and defers dimension/type checks to analyzer");
    const auto evaluated = cast<const c::UnresolvedInlineTable>(inline_table->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == unresolved) return b; return {}; }));
    check(evaluated->rows() == c::UnresolvedInlineTable::Rows({{a}, {}, {b, b}}) && evaluated->expressions_resolved() && !evaluated->resolved(),
        "inline expression rewrites preserve empty rows and row boundaries; expressionsResolved is distinct from resolved");
    check(make<c::UnresolvedInlineTable>(std::vector<std::string>{}, c::UnresolvedInlineTable::Rows{})->expressions_resolved(),
        "empty inline expression conjunction is true");
    const auto output = make<c::AttributeReference>("x", d::LogicalType::INTEGER, false);
    const auto resolved_inline = make<c::ResolvedInlineTable>(rows, Attrs{output});
    check(resolved_inline->rows() == rows && resolved_inline->output() == Attrs({output}) &&
        resolved_inline->expressions().to_vector() == Exprs({a, unresolved, b, output}) && !resolved_inline->resolved() &&
        resolved_inline->tree_pattern_bits().contains_pattern(c::TreePattern::INLINE_TABLE_EVAL),
        "resolved inline descriptor retains rows-before-output expression order and uses actual expression resolution");
    const auto resolved_rewritten = cast<const c::ResolvedInlineTable>(resolved_inline->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == unresolved) return a; return {}; }));
    check(resolved_rewritten->resolved() && resolved_rewritten->output()[0] == output &&
        resolved_rewritten->rows() == c::ResolvedInlineTable::Rows({{a}, {}, {a, b}}),
        "resolved inline rewrite preserves output identity and rows without local evaluation");
    rejects([&] { resolved_inline->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == output) return a;
        return {};
    }); }, "inline table output requires Attribute");
    const c::TreeNodeTag<std::string> tag{"existing-analysis-description-copy"};
    for (const Ptr &plan : {Ptr(named), Ptr(positional), Ptr(having), Ptr(aliases), Ptr(inline_table), Ptr(resolved_inline)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "existing analysis descriptions retain all fields, row boundaries and tags in clone");
    }
}

void tvf_and_window_description_contracts() {
    const auto child = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 2, 1, 1);
    const auto argument = make<c::UnresolvedAttribute>(std::vector<std::string>{"a"});
    const auto literal = make<c::Literal>(d::Value(1));
    const auto tvf = make<c::UnresolvedTableValuedFunction>(std::vector<std::string>{"ns", "f"}, Exprs{argument, literal, argument});
    const auto aliases = make<c::UnresolvedTVFAliases>(std::vector<std::string>{"ns", "f"}, child, std::vector<std::string>{"", "x", "x"});
    check(tvf->name() == std::vector<std::string>({"ns", "f"}) && tvf->function_args().to_vector() == Exprs({argument, literal, argument}) &&
        !tvf->is_streaming() && !tvf->resolved() && tvf->output().empty() && tvf->children().empty() &&
        tvf->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION),
        "batch TVF descriptor preserves multipart names, argument order and duplicates, unresolved leaf role and default batch flag");
    const auto string_tvf = make<c::UnresolvedTableValuedFunction>(std::string{"ns.f"}, Exprs{});
    const c::FunctionIdentifier identifier{"f", std::string{"db"}, std::string{"catalog"}};
    const auto identifier_tvf = make<c::UnresolvedTableValuedFunction>(identifier, Exprs{});
    const auto identifier_aliases = make<c::UnresolvedTVFAliases>(identifier, child, std::vector<std::string>{});
    check(string_tvf->name() == std::vector<std::string>({"ns.f"}) && identifier_tvf->name() == std::vector<std::string>({"db", "f"}) &&
        identifier_aliases->name() == identifier_tvf->name() &&
        make<c::UnresolvedTVFAliases>(std::string{"ns.f"}, child, std::vector<std::string>{})->name() == string_tvf->name(),
        "TVF companions keep a string as one part and follow pinned FunctionIdentifierHelper database/name conversion");
    check(make<c::UnresolvedTableValuedFunction>(std::vector<std::string>{}, Exprs{})->name().empty() &&
        aliases->output_names() == std::vector<std::string>({"", "x", "x"}) && !aliases->resolved() && aliases->output().empty() &&
        aliases->expressions().empty() && aliases->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_TVF_ALIASES),
        "TVF descriptions defer resolution and alias width validation, preserving source constructor domain");
    const auto rewritten = cast<const c::UnresolvedTableValuedFunction>(tvf->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == argument) return literal; return {}; }));
    check(rewritten->function_args().to_vector() == Exprs({literal, literal, literal}) && rewritten->name() == tvf->name() && !rewritten->resolved(),
        "TVF argument expression rewrites preserve names and declaration state without function evaluation");
    const auto frame = make<c::UnspecifiedFrame>();
    const auto spec = make<c::WindowSpecDefinition>(Exprs{argument}, c::SortOrder::Ordering{}, frame);
    const c::WithWindowDefinition::Definitions definitions{{"W", spec}, {"w", spec}};
    const auto window = make<c::WithWindowDefinition>(definitions, child, true);
    int visits = 0;
    const auto untouched = window->transform_expressions_down([&](const Expr &) -> std::optional<Expr> { ++visits; return literal; });
    check(window->window_definitions() == definitions && window->for_pipe_sql() && window->output() == child->output() &&
        window->resolved() && window->expressions().empty() && visits == 0 && untouched == window &&
        window->tree_pattern_bits().contains_pattern(c::TreePattern::WITH_WINDOW_DEFINITION),
        "window map values remain outside generic expressions, retaining case-sensitive keys, child output and pipe flag");
    check(!window->fast_equals(*make<c::WithWindowDefinition>(definitions, child, false)),
        "forPipeSQL remains a structural declaration field");
    const c::TreeNodeTag<std::string> tag{"tvf-window-description-copy"};
    for (const Ptr &plan : {Ptr(tvf), Ptr(aliases), Ptr(window)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "TVF and window descriptors clone complete fields and traced hidden map expressions");
        if (!plan->children().empty()) {
            const auto copied = plan->with_new_children({replacement});
            check(copied->children()[0] == replacement && copied->with_new_children({child})->fast_equals(*plan),
                "TVF/window unary child replacement preserves literal and map fields");
        }
    }
}

void namespace_identifier_description_contracts() {
    const std::vector<std::string> parts{"a.b", "", "part`name"};
    const auto name_space = make<c::UnresolvedNamespace>(parts, true);
    const auto identifier = make<c::UnresolvedIdentifier>(parts, true);
    const auto function = make<c::UnresolvedFunctionName>(parts, "DESCRIBE FUNCTION", true,
        std::optional<std::string>{""}, std::optional<std::vector<std::string>>{std::vector<std::string>{}});
    const auto current = c::CurrentNamespace::instance();
    check(name_space->multipart_identifier() == parts && name_space->fetch_metadata() &&
        !make<c::UnresolvedNamespace>(parts)->fetch_metadata() && identifier->name_parts() == parts && identifier->allow_temp() &&
        !make<c::UnresolvedIdentifier>(parts)->allow_temp(),
        "namespace and identifier retain literal name parts and source boolean defaults without catalog lookup");
    check(function->multipart_identifier() == parts && function->command_name() == "DESCRIBE FUNCTION" &&
        function->require_persistent() && function->func_type_mismatch_hint().has_value() && function->func_type_mismatch_hint()->empty() &&
        function->possible_qualified_name().has_value() && function->possible_qualified_name()->empty() &&
        function->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_FUNC) &&
        !make<c::UnresolvedFunctionName>(parts, "DESCRIBE FUNCTION", true, std::optional<std::string>{})->possible_qualified_name(),
        "function description preserves both optional presences, source default and pattern");
    check(!function->fast_equals(*make<c::UnresolvedFunctionName>(parts, function->command_name(), true,
            std::optional<std::string>{}, function->possible_qualified_name())) &&
        !function->fast_equals(*make<c::UnresolvedFunctionName>(parts, function->command_name(), true,
            function->func_type_mismatch_hint(), std::optional<std::vector<std::string>>{})),
        "None and present empty optional function values are structurally distinct");
    check(current == c::CurrentNamespace::instance() && current->clone() == current,
        "CurrentNamespace source object is represented by a stable per-host singleton");
    for (const Ptr &plan : {Ptr(name_space), Ptr(identifier), Ptr(function), Ptr(current)})
        check(!plan->resolved() && plan->output().empty() && plan->expressions().empty() && plan->children().empty(),
            "unresolved catalog identifier descriptions keep their unresolved leaf contract");
    const auto catalog = make<DescriptionCatalog>();
    const auto other_catalog = make<DescriptionCatalog>();
    const c::ResolvedNamespace::Properties metadata{{"key", ""}, {"owner", "original"}};
    const auto resolved = make<c::ResolvedNamespace>(catalog, parts, metadata);
    const auto ident_value = c::Identifier::of(std::vector<std::string>{"ns", ""}, "object");
    const auto resolved_identifier = make<c::ResolvedIdentifier>(catalog, ident_value);
    check(resolved->catalog() == catalog && resolved->name_space() == parts && resolved->metadata() == metadata &&
        make<c::ResolvedNamespace>(catalog, parts)->metadata().empty() && resolved_identifier->catalog() == catalog &&
        resolved_identifier->identifier()->equals(*ident_value) && resolved_identifier->identifier().get() != ident_value.get() && resolved->resolved() && resolved_identifier->resolved(),
        "resolved namespace and identifier retain actual catalog identity, value fields and empty metadata default");
    check(!resolved->fast_equals(*make<c::ResolvedNamespace>(other_catalog, parts, metadata)) &&
        !resolved_identifier->fast_equals(*make<c::ResolvedIdentifier>(other_catalog, ident_value)) &&
        resolved_identifier->fast_equals(*make<c::ResolvedIdentifier>(catalog, c::Identifier::of(std::vector<std::string>{"ns", ""}, "object"))),
        "resolved plans use catalog object identity and Identifier value identity");
    const c::TreeNodeTag<std::string> tag{"catalog-identifier-description-copy"};
    for (const Ptr &plan : {Ptr(name_space), Ptr(identifier), Ptr(function), Ptr(resolved), Ptr(resolved_identifier)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "catalog identifier clone preserves fields, metadata, option branches, catalog references and tags");
    }
    for (const Ptr &plan : {Ptr(resolved), Ptr(resolved_identifier)}) {
        check(plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
            plan->stats({}) == c::Statistics::dummy() && plan->stats({true}) == c::Statistics::dummy(),
            "LeafNodeWithoutStats returns dummy statistics without meaningful estimate or output");
        rejects([&] { plan->with_new_children({make<c::OneRowRelation>()}); }, "Incorrect number of children");
    }
}

void existing_catalog_command_description_contracts() {
    const auto child = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 3, 1, 1);
    const auto describe = make<c::DescribeNamespace>(child, true);
    const auto namespaces = make<c::ShowNamespaces>(child, std::optional<std::string>{""});
    const auto tables = make<c::ShowTables>(child, std::optional<std::string>{"*pattern*"});
    const auto properties = make<c::ShowTableProperties>(child, std::optional<std::string>{""});
    const auto drop_function = make<c::DropFunction>(child, true);
    const auto drop_variable = make<c::DropVariable>(child, true);
    const auto noop = make<c::NoopCommand>("DROP TABLE", std::vector<std::string>{"ns", "a.b"});
    check(describe->namespace_plan() == child && describe->extended() && namespaces->namespace_plan() == child &&
        namespaces->pattern().has_value() && namespaces->pattern()->empty() && tables->namespace_plan() == child &&
        tables->pattern() == "*pattern*" && properties->table() == child && properties->property_key().has_value() &&
        properties->property_key()->empty() && drop_function->if_exists() && drop_variable->name() == child && drop_variable->if_exists(),
        "existing catalog commands preserve target roles, booleans and literal option values");
    check(noop->command_name() == "DROP TABLE" && noop->multipart_identifier() == std::vector<std::string>({"ns", "a.b"}) &&
        noop->children().empty() && noop->output().empty() && noop->expressions().empty(),
        "NoopCommand keeps original command and identifier without a target child or catalog action");
    const auto check_schema = [](const Attrs &attrs, const std::vector<std::string> &names, const std::vector<bool> &nullable,
            const std::vector<d::LogicalType> &types) {
        check(attrs.size() == names.size(), "command default schema width matches source");
        for (size_t i = 0; i < attrs.size(); ++i)
            check(attrs[i]->name() == names[i] && attrs[i]->nullable() == nullable[i] && attrs[i]->data_type() == types[i],
                "command output column name/nullability/type matches fixed upstream schema");
    };
    check_schema(describe->output(), {"info_name", "info_value"}, {false, true}, {d::LogicalType::VARCHAR, d::LogicalType::VARCHAR});
    check(describe->output()[0]->metadata() == c::MetadataBuilder().put("comment", std::string("name of the namespace info")).build() &&
        describe->output()[1]->metadata() == c::MetadataBuilder().put("comment", std::string("value of the namespace info")).build(),
        "namespace describe includes exact upstream column comments");
    check_schema(namespaces->output(), {"namespace"}, {false}, {d::LogicalType::VARCHAR});
    check_schema(tables->output(), {"namespace", "tableName", "isTemporary"}, {false, false, false},
        {d::LogicalType::VARCHAR, d::LogicalType::VARCHAR, d::LogicalType::BOOLEAN});
    check_schema(properties->output(), {"key", "value"}, {false, false}, {d::LogicalType::VARCHAR, d::LogicalType::VARCHAR});
    const auto custom = make<c::AttributeReference>("custom", d::LogicalType::BIGINT, true);
    for (const Ptr &plan : {Ptr(describe), Ptr(namespaces), Ptr(tables), Ptr(properties)}) {
        check(plan->expressions().size() == plan->output().size() && plan->expressions()[0] == plan->output()[0],
            "command explicit output attributes participate in generic expressions");
        const auto original = plan->output()[0];
        const auto rewritten = plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == original) return custom;
            return {};
        });
        auto expected_output = plan->output();
        expected_output[0] = custom;
        check(same_attrs(rewritten->output(), expected_output) && rewritten->children()[0] == child,
            "command output expression rewrite preserves target and parameter fields");
        rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == original) return make<c::Literal>(d::Value(1));
            return {};
        }); }, "command output must contain Attributes");
    }
    check(make<c::DescribeNamespace>(child, true)->output()[0]->expr_id() != describe->output()[0]->expr_id() &&
        make<c::ShowNamespaces>(child, std::optional<std::string>{})->output()[0]->expr_id() != namespaces->output()[0]->expr_id() &&
        make<c::ShowTables>(child, std::optional<std::string>{})->output()[0]->expr_id() != tables->output()[0]->expr_id() &&
        make<c::ShowTableProperties>(child, std::optional<std::string>{})->output()[0]->expr_id() != properties->output()[0]->expr_id(),
        "all four companion output factories allocate fresh attribute identities");
    check(make<c::DescribeNamespace>(child, false, Attrs{custom})->output() == Attrs({custom}) &&
        make<c::ShowNamespaces>(child, std::optional<std::string>{}, Attrs{})->output().empty() &&
        make<c::ShowTables>(child, std::optional<std::string>{}, Attrs{custom})->output() == Attrs({custom}) &&
        make<c::ShowTableProperties>(child, std::optional<std::string>{}, Attrs{})->output().empty(),
        "explicit command output including empty and nondefault shape is retained");
    check(!namespaces->fast_equals(*make<c::ShowNamespaces>(child, std::optional<std::string>{}, namespaces->output())) &&
        !properties->fast_equals(*make<c::ShowTableProperties>(child, std::optional<std::string>{}, properties->output())),
        "present empty optional command parameters remain distinct from None");
    const c::TreeNodeTag<std::string> tag{"existing-catalog-command-copy"};
    for (const Ptr &plan : {Ptr(describe), Ptr(namespaces), Ptr(tables), Ptr(properties), Ptr(drop_function), Ptr(drop_variable), Ptr(noop)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(plan->resolved() && plan->stats({}) == c::Statistics::dummy() && clone->fast_equals(*plan) &&
            clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "existing catalog command clone preserves output identity, complete fields, hash and tags");
        if (!plan->children().empty()) {
            const auto copied = plan->with_new_children({replacement});
            check(copied->children()[0] == replacement && copied->with_new_children({child})->fast_equals(*plan),
                "catalog command child replacement retains every declaration field and output");
        }
    }
}

void cache_variable_description_contracts() {
    const auto child = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 3, 1, 1);
    const std::map<std::string, std::string> options{{"storageLevel", "literal-not-validated-here"}, {"key", ""}};
    const auto cache = make<c::CacheTable>(child, std::vector<std::string>{"ns", "table"}, true, options);
    const auto as_select = make<c::CacheTableAsSelect>("view", child, "SELECT 1", false, options, false,
        std::vector<std::string>{"old", "old"});
    const auto uncache = make<c::UncacheTable>(child, true);
    check(cache->table() == child && cache->multipart_identifier() == std::vector<std::string>({"ns", "table"}) &&
        cache->is_lazy() && cache->options() == options && !cache->is_analyzed() &&
        as_select->temp_view_name() == "view" && as_select->plan() == child && as_select->original_text() == "SELECT 1" &&
        !as_select->is_lazy() && as_select->options() == options && !as_select->is_analyzed() &&
        as_select->referred_temp_functions() == std::vector<std::string>({"old", "old"}) &&
        make<c::CacheTableAsSelect>("view", child, "", true, options)->referred_temp_functions().empty() &&
        !uncache->is_analyzed() && uncache->if_exists(),
        "cache descriptions preserve every literal field and source analyzed/functions defaults without validating storage policy");
    const auto context = make<c::AnalysisContext>();
    context->values().referred_temp_function_names->insert("fnB");
    context->values().referred_temp_function_names->insert("fnA");
    const auto analyzed_cache = cast<const c::CacheTable>(cache->mark_as_analyzed(*context));
    const auto analyzed_select = cast<const c::CacheTableAsSelect>(as_select->mark_as_analyzed(*context));
    const auto analyzed_uncache = cast<const c::UncacheTable>(uncache->mark_as_analyzed(*context));
    check(analyzed_cache->is_analyzed() && analyzed_cache->table() == child && analyzed_cache->options() == options &&
        analyzed_select->is_analyzed() && analyzed_select->plan() == child && analyzed_select->original_text() == as_select->original_text() &&
        std::set<std::string>(analyzed_select->referred_temp_functions().begin(), analyzed_select->referred_temp_functions().end()) ==
            std::set<std::string>({"fnA", "fnB"}) && analyzed_uncache->is_analyzed() && analyzed_uncache->table() == child,
        "analysis transition retains original plan and snapshots actual context temporary functions instead of prior names");
    context->values().referred_temp_function_names->insert("later");
    check(analyzed_select->referred_temp_functions().size() == 2, "captured function names are an owned immutable snapshot");
    const c::TreeNodeTag<std::string> tag{"cache-variable-copy"};
    for (const Ptr &plan : {Ptr(cache), Ptr(as_select), Ptr(uncache)}) {
        const auto *command = dynamic_cast<const c::AnalysisOnlyCommand *>(&*plan);
        check(command && command->children_to_analyze().size() == 1 && plan->children().size() == 1 && plan->children()[0] == child &&
            plan->inner_children().empty() && plan->resolved() && plan->output().empty() && plan->expressions().empty(),
            "before analysis the actual query is an ordinary child and no hidden inner child");
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->with_new_children({child})->fast_equals(*plan),
            "pre-analysis cache child replacement preserves all other fields");
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "pre-analysis cache clone preserves fields/hash/tags");
    }
    for (const Ptr &plan : {Ptr(analyzed_cache), Ptr(analyzed_select), Ptr(analyzed_uncache)}) {
        const auto *command = dynamic_cast<const c::AnalysisOnlyCommand *>(&*plan);
        check(command && command->children_to_analyze()[0] == child && plan->children().empty() && plan->inner_children().size() == 1 &&
            plan->inner_children()[0] == child && plan->resolved() && plan->stats({}) == c::Statistics::dummy(),
            "after analysis the saved plan remains visible only as an inner child, outside ordinary rewrites");
        const auto clone = plan->clone();
        const auto *cloned_command = dynamic_cast<const c::AnalysisOnlyCommand *>(&*clone);
        check(cloned_command && cloned_command->children_to_analyze()[0] == child && clone->fast_equals(*plan) &&
            clone->hash_code() == plan->hash_code(), "analyzed clone retains the hidden source plan without treating it as an ordinary child");
        rejects([&] { plan->with_new_children({replacement}); }, "Incorrect number of children");
    }
    check(!analyzed_cache->fast_equals(*make<c::CacheTable>(replacement, cache->multipart_identifier(), true, options, true)) &&
        !analyzed_select->fast_equals(*make<c::CacheTableAsSelect>("view", replacement, "SELECT 1", false, options, true,
            analyzed_select->referred_temp_functions())) && !analyzed_uncache->fast_equals(*make<c::UncacheTable>(replacement, true, true)),
        "hidden analyzed plans continue to participate in structural identity");
    const auto literal = make<c::Literal>(d::Value(1));
    const auto default_value = make<c::DefaultValueExpression>(literal, "1");
    const auto variable = make<c::CreateVariable>(child, default_value, true);
    const auto unresolved = make<c::UnresolvedAttribute>(std::vector<std::string>{"pending"});
    const auto unresolved_default = make<c::DefaultValueExpression>(unresolved, "pending");
    check(variable->name() == child && variable->default_expr() == default_value && variable->replace() &&
        dynamic_cast<const c::SupportsSubquery *>(&*variable) && variable->expressions().size() == 1 &&
        variable->expressions()[0] == default_value && variable->resolved(),
        "CreateVariable retains source target/default/replace fields and actual SupportsSubquery role");
    const auto rewritten = cast<const c::CreateVariable>(variable->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == default_value) return unresolved_default; return {}; }));
    check(rewritten->default_expr() == unresolved_default && !rewritten->resolved() && rewritten->replace(),
        "CreateVariable rewrites the typed default expression without evaluating or binding a variable");
    rejects([&] { variable->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == default_value) return literal;
        return {};
    }); }, "CreateVariable requires DefaultValueExpression");
    variable->set_tag_value(tag, std::string("saved"));
    const auto cloned_variable = variable->clone();
    check(cloned_variable->fast_equals(*variable) && cloned_variable->hash_code() == variable->hash_code() &&
        cloned_variable->get_tag_value(tag) == "saved" && variable->with_new_children({replacement})->with_new_children({child})->fast_equals(*variable),
        "variable descriptor clone/child copy preserves full default, flags, hash and tags");
}

void basic_boundary_description_contracts() {
    const auto one = make<c::OneRowRelation>();
    check(one->children().empty() && one->expressions().empty(),
        "OneRowRelation is a leaf without Product expressions; state and statistics are covered by main_contracts");
    const auto input = make<c::Range>(0, 5, 2, 2);
    const auto replacement = make<c::Range>(10, 20, 2, 1);
    const auto answer = make<c::ReturnAnswer>(input);
    const auto distinct = make<c::Distinct>(input);
    const auto subquery = make<c::Subquery>(input, false);
    check(answer->output() == input->output() && answer->max_rows() == 3 && answer->max_rows_per_partition() == 3 &&
        answer->output_ordering().empty() && distinct->output() == input->output() && distinct->max_rows() == 3 &&
        distinct->max_rows_per_partition() == 3 && distinct->output_ordering().empty() &&
        distinct->tree_pattern_bits().contains_pattern(c::TreePattern::DISTINCT_LIKE),
        "answer/distinct forward output and maxRows, retaining source default ordering and per-partition bound");
    check(subquery->output() == input->output() && !subquery->correlated() && !subquery->max_rows() &&
        !subquery->max_rows_per_partition() && subquery->output_ordering().size() == input->output_ordering().size() &&
        subquery->output_ordering()[0]->fast_equals(*input->output_ordering()[0]),
        "Subquery preserves ordering but does not invent maxRows forwarding absent from upstream");
    const auto scalar = make<c::ScalarSubquery>(input);
    const auto correlated_scalar = make<c::ScalarSubquery>(input, Exprs{input->output()[0]});
    const auto from_scalar = c::Subquery::from_expression(*scalar);
    const auto from_correlated = c::Subquery::from_expression(*correlated_scalar);
    check(from_scalar->child() == input && !from_scalar->correlated() && from_correlated->child() == input && from_correlated->correlated() &&
        !subquery->fast_equals(*from_correlated), "Subquery companion preserves plan and actual correlation metadata");
    const auto unresolved = make<c::UnresolvedNamespace>(std::vector<std::string>{"pending"});
    const c::TreeNodeTag<std::string> tag{"basic-boundary-copy"};
    for (const Ptr &plan : {Ptr(answer), Ptr(distinct), Ptr(subquery)}) {
        check(plan->expressions().empty() && plan->resolved() && !plan->with_new_children({unresolved})->resolved(),
            "basic unary boundaries have no own expressions and use real child resolution");
        const auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->with_new_children({input})->fast_equals(*plan),
            "basic boundary child replacement preserves node fields");
    }
    for (const Ptr &plan : {Ptr(one), Ptr(answer), Ptr(distinct), Ptr(subquery)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "basic description clones preserve identity/hash/tags including the source zero-argument copy case");
    }
}

void python_group_description_contracts() {
    const auto a = make<c::AttributeReference>("left_key", d::LogicalType::INTEGER, false);
    const auto b = make<c::AttributeReference>("function_input", d::LogicalType::INTEGER, false);
    const auto x = make<c::AttributeReference>("right_key", d::LogicalType::INTEGER, false);
    const auto y = make<c::AttributeReference>("right_value", d::LogicalType::INTEGER, false);
    const auto out = make<c::AttributeReference>("result", d::LogicalType::INTEGER, true);
    const auto left = make<TestLeaf>(401, Attrs{a, b}, Attrs{}, c::Statistics(8, 1));
    const auto right = make<TestLeaf>(402, Attrs{x, y}, Attrs{}, c::Statistics(8, 1));
    const auto replacement = make<c::OneRowRelation>();
    const auto literal = make<c::Literal>(d::Value(1));
    const auto pandas = make<c::FlatMapGroupsInPandas>(Attrs{a, a}, b, Attrs{out, out}, left);
    const auto arrow = make<c::FlatMapGroupsInArrow>(Attrs{a, a}, b, Attrs{out, out}, left);
    check(pandas->grouping_attributes() == Attrs({a, a}) && arrow->grouping_attributes() == Attrs({a, a}) &&
        pandas->function_expr() == b && arrow->function_expr() == b && pandas->output() == Attrs({out, out}) &&
        arrow->output() == Attrs({out, out}), "group maps retain grouping/function/output order and duplicate declaration attributes");
    for (const Ptr &plan : {Ptr(pandas), Ptr(arrow)}) {
        check(plan->expressions().to_vector() == Exprs({a, a, b, out, out}) && plan->children()[0] == left && plan->resolved() &&
            plan->produced_attributes() == c::AttributeSet::from_expressions({out}) &&
            plan->references() == c::AttributeSet::from_expressions({a, b}),
            "group maps expose grouping then function then output, producing only declared result attributes");
        const auto rewritten = plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == b) return literal;
            return {};
        });
        check(rewritten->expressions()[2] == literal && rewritten->output() == plan->output(),
            "group function expression replacement preserves typed grouping/output field boundaries");
    }
    const auto cogroup_pandas = make<c::FlatMapCoGroupsInPandas>(1, 20, b, Attrs{x, out, out}, left, right);
    const auto cogroup_arrow = make<c::FlatMapCoGroupsInArrow>(1, 20, b, Attrs{x, out, out}, left, right);
    check(cogroup_pandas->left_grouping_len() == 1 && cogroup_pandas->right_grouping_len() == 20 &&
        cogroup_arrow->left_grouping_len() == 1 && cogroup_arrow->right_grouping_len() == 20 &&
        cogroup_pandas->left_attributes() == Attrs({a}) && cogroup_arrow->left_attributes() == Attrs({a}) &&
        cogroup_pandas->right_attributes() == Attrs({x, y}) && cogroup_arrow->right_attributes() == Attrs({x, y}),
        "cogroup helper takes source prefixes with overlength clamped rather than inventing grouping-count validation");
    check(make<c::FlatMapCoGroupsInPandas>(-1, 0, b, Attrs{}, left, right)->left_attributes().empty() &&
        make<c::FlatMapCoGroupsInArrow>(0, -1, b, Attrs{}, left, right)->right_attributes().empty(),
        "Scala Seq.take nonpositive counts produce empty grouping attributes");
    for (const Ptr &plan : {Ptr(cogroup_pandas), Ptr(cogroup_arrow)}) {
        check(plan->children()[0] == left && plan->children()[1] == right && plan->expressions().to_vector() == Exprs({b, x, out, out}) &&
            plan->references() == c::AttributeSet::from_expressions({a, b, y}) &&
            plan->produced_attributes() == c::AttributeSet::from_expressions({x, out}) && plan->resolved(),
            "cogroup references use both grouping prefixes plus function references minus produced output, not all child attributes");
        const auto rewritten = plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == b) return literal;
            return {};
        });
        check(rewritten->expressions()[0] == literal && rewritten->references() == c::AttributeSet::from_expressions({a, y}),
            "cogroup reference contract follows rewritten function without executing it");
    }
    const c::TreeNodeTag<std::string> tag{"python-group-description-copy"};
    for (const Ptr &plan : {Ptr(pandas), Ptr(arrow), Ptr(cogroup_pandas), Ptr(cogroup_arrow)}) {
        const auto produced = plan->output().back();
        rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == produced) return literal;
            return {};
        }); }, "Attribute");
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "Python group description clone retains complete fields, grouping lengths, output identity, hash and tags");
        if (plan->children().size() == 1) {
            const auto copied = plan->with_new_children({replacement});
            check(copied->children()[0] == replacement && copied->with_new_children({left})->fast_equals(*plan),
                "unary group child replacement preserves fields");
        } else {
            const auto copied = plan->with_new_children({right, left});
            check(copied->children()[0] == right && copied->children()[1] == left &&
                copied->with_new_children({left, right})->fast_equals(*plan), "cogroup binary replacement preserves left/right roles and fields");
        }
    }
}

void python_evaluation_description_contracts() {
    const auto a = make<c::AttributeReference>("input", d::LogicalType::INTEGER, false);
    const auto b = make<c::AttributeReference>("required", d::LogicalType::INTEGER, true);
    const auto out = make<c::AttributeReference>("result", d::LogicalType::BIGINT, true);
    const auto child = make<TestLeaf>(411, Attrs{a, b}, Attrs{}, c::Statistics(8, 1));
    const auto replacement = make<c::OneRowRelation>();
    const auto literal = make<c::Literal>(d::Value(1));
    const auto udf = make<c::PythonUDF>("metadata_only", c::PlanningBorrow<const c::NativeScalarFunction>{},
        c::AnnotatedType(d::LogicalType::INTEGER), Exprs{a}, 100, true);
    const auto other_udf = make<c::PythonUDF>("other_metadata", c::PlanningBorrow<const c::NativeScalarFunction>{},
        c::AnnotatedType(d::LogicalType::INTEGER), Exprs{b}, 200, true);
    const auto batch = make<c::BatchEvalPython>(c::BaseEvalPython::UDFs{udf, udf}, Attrs{out, out}, child);
    const auto arrow = make<c::ArrowEvalPython>(c::BaseEvalPython::UDFs{udf, udf}, Attrs{out, out}, child, -9);
    check(batch->udfs() == c::BaseEvalPython::UDFs({udf, udf}) && batch->result_attrs() == Attrs({out, out}) &&
        arrow->eval_type() == -9 && !arrow->fast_equals(*make<c::ArrowEvalPython>(arrow->udfs(), arrow->result_attrs(), child, 200)),
        "Python eval descriptions preserve ordered UDF/result sequences and exact Arrow evalType without extra constructor validation");
    for (const Ptr &plan : {Ptr(batch), Ptr(arrow)}) {
        check(plan->output() == Attrs({a, b, out, out}) && plan->expressions().to_vector() == Exprs({udf, udf, out, out}) &&
            plan->produced_attributes() == c::AttributeSet::from_expressions({out}) &&
            plan->references() == c::AttributeSet::from_expressions({a}) &&
            plan->tree_pattern_bits().contains_pattern(c::TreePattern::EVAL_PYTHON_UDF),
            "BaseEvalPython appends result attributes, exposes UDFs before results and excludes produced output from references");
        const auto rewritten = plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == udf) return other_udf;
            return {};
        });
        check(rewritten->expressions().to_vector() == Exprs({other_udf, other_udf, out, out}) &&
            rewritten->output() == Attrs({a, b, out, out}) &&
            rewritten->references() == c::AttributeSet::from_expressions({b}),
            "typed UDF rewrite retains result fields and refreshes reference semantics");
        rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == udf) return literal;
            return {};
        }); }, "EvalPython requires PythonUDF");
    }
    const auto element_type = d::LogicalType::STRUCT({{"value", d::LogicalType::INTEGER}});
    const auto schema = c::AnnotatedType(element_type, c::TypeAnnotations::native_empty(element_type));
    const auto udtf = make<c::PythonUDTF>("metadata_udtf", c::PlanningBorrow<const c::NativeTableFunction>{}, schema,
        c::PythonUDTF::AnalyzeResult{}, Exprs{a}, 300, true);
    const auto batch_udtf = make<c::BatchEvalPythonUDTF>(udtf, Attrs{b, b}, Attrs{out}, child);
    const auto arrow_udtf = make<c::ArrowEvalPythonUDTF>(udtf, Attrs{b, b}, Attrs{out}, child, -7);
    check(batch_udtf->python_udtf() == udtf && batch_udtf->udtf() == udtf && batch_udtf->required_child_output() == Attrs({b, b}) &&
        batch_udtf->result_attrs() == Attrs({out}) && arrow_udtf->eval_type() == -7 &&
        !arrow_udtf->fast_equals(*make<c::ArrowEvalPythonUDTF>(udtf, Attrs{b, b}, Attrs{out}, child, 301)),
        "Python UDTF descriptions retain typed function, explicit required output and exact Arrow evalType");
    for (const Ptr &plan : {Ptr(batch_udtf), Ptr(arrow_udtf)}) {
        check(plan->output() == Attrs({b, b, out}) && plan->expressions().to_vector() == Exprs({udtf, b, b, out}) &&
            plan->produced_attributes() == c::AttributeSet::from_expressions({out}) &&
            plan->references() == c::AttributeSet::from_expressions({a, b}) &&
            plan->tree_pattern_bits().contains_pattern(c::TreePattern::EVAL_PYTHON_UDTF),
            "BaseEvalPythonUDTF concatenates required output and results, retains expression order and source references");
        rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == udtf) return literal;
            return {};
        }); }, "EvalPythonUDTF requires PythonUDTF");
    }
    const auto sequence = make<c::AttachDistributedSequence>(out, child);
    check(sequence->sequence_attr() == out && sequence->output() == Attrs({out, a, b}) &&
        sequence->expressions().to_vector() == Exprs({out}) && sequence->references().empty() &&
        sequence->produced_attributes() == c::AttributeSet::from_expressions({out}) &&
        sequence->simple_string(1).find("Index: ") != std::string::npos,
        "AttachDistributedSequence prepends the declared sequence attribute and identifies only it as produced");
    const auto sequence_copy = cast<const c::AttachDistributedSequence>(sequence->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == out) return b; return {}; }));
    check(sequence_copy->sequence_attr() == b && sequence_copy->output() == Attrs({b, a, b}),
        "sequence attribute replacement preserves original child output including duplicates");
    const c::TreeNodeTag<std::string> tag{"python-eval-description-copy"};
    for (const Ptr &plan : {Ptr(batch), Ptr(arrow), Ptr(batch_udtf), Ptr(arrow_udtf), Ptr(sequence)}) {
        const auto result = plan->output().back();
        if (plan != sequence) rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
            if (expr == result) return literal;
            return {};
        }); }, "Attribute");
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        const auto copied = plan->with_new_children({replacement});
        check(plan->resolved() && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() &&
            clone->get_tag_value(tag) == "saved" && copied->children()[0] == replacement &&
            copied->with_new_children({child})->fast_equals(*plan), "Python eval and sequence clones/child copies retain all declaration fields and tags");
    }
    rejects([&] { sequence->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == out) return literal;
        return {};
    }); }, "sequence requires Attribute");
}

void scripting_leaf_description_contracts() {
    const auto child = make<c::Range>(0, 3, 1, 1);
    const auto condition = make<c::UnresolvedAttribute>(std::vector<std::string>{"condition"});
    const auto parsed = make<c::UnresolvedHaving>(condition, child);
    auto sql_text = std::make_shared<std::u16string>(std::u16string{u'A', char16_t(0xd83d), char16_t(0xde00), u'B', char16_t(0xd800), u'C'});
    c::Origin origin;
    origin.sql_text = sql_text;
    origin.start_index = 1;
    origin.stop_index = 4;
    const auto statement = c::CurrentOrigin::with_origin(origin, [&] { return make<c::SingleStatement>(parsed); });
    const std::u16string expected{char16_t(0xd83d), char16_t(0xde00), u'B', char16_t(0xd800)};
    check(statement->get_text() == expected && statement->parsed_plan() == parsed && statement->children().size() == 1 &&
        statement->children()[0] == child && statement->output() == parsed->output() && statement->expressions().empty() &&
        statement->resolved() && !parsed->resolved(),
        "SingleStatement proxies parsed-plan children/output, keeps parsed root hidden and preserves exact UTF-16 substring");
    sql_text->clear();
    check(statement->get_text() == expected, "statement origin detaches mutable caller text while preserving source immutable String semantics");
    const c::TreeNodeTag<std::string> tag{"scripting-description-copy"};
    statement->set_tag_value(tag, std::string("saved"));
    const auto clone = cast<const c::SingleStatement>(statement->clone());
    check(clone && clone->parsed_plan() == parsed && clone->children()[0] == child && clone->get_text() == expected &&
        clone->fast_equals(*statement) && clone->hash_code() == statement->hash_code() && clone->get_tag_value(tag) == "saved",
        "SingleStatement clone retains source product's hidden parsed root rather than cloning the exposed grandchildren");
    const auto replacement = make<c::OneRowRelation>();
    const auto copied = cast<const c::SingleStatement>(statement->with_new_children({replacement}));
    const auto replaced_parsed = cast<const c::UnresolvedHaving>(copied->parsed_plan());
    check(replaced_parsed && replaced_parsed->having_condition() == condition && replaced_parsed->child() == replacement &&
        copied->children()[0] == replacement && copied->get_text() == expected && copied->get_tag_value(tag) == "saved",
        "SingleStatement child replacement forwards to parsed-plan children, preserving the hidden root kind and fields");
    const auto no_text = make<c::SingleStatement>(replacement);
    rejects([&] { no_text->get_text(); }, "requires SQL text and start/stop indices");
    c::Origin empty_origin;
    empty_origin.sql_text = std::make_shared<const std::u16string>();
    empty_origin.start_index = 0;
    empty_origin.stop_index = -1;
    check(c::CurrentOrigin::with_origin(empty_origin, [&] { return make<c::SingleStatement>(replacement); })->get_text().empty(),
        "Java substring accepts a defined empty interval even though inclusive stop is minus one");
    c::Origin bad_origin;
    bad_origin.sql_text = std::make_shared<const std::u16string>(u"x");
    bad_origin.start_index = 0;
    bad_origin.stop_index = 1;
    rejects([&] { c::CurrentOrigin::with_origin(bad_origin, [&] { return make<c::SingleStatement>(replacement); })->get_text(); }, "indices out of range");
    const auto leave = make<c::LeaveStatement>("Mixed.Label");
    const auto iterate = make<c::IterateStatement>("");
    const auto error = make<c::ErrorCondition>("lower_case", "aBc12");
    check(leave->label() == "Mixed.Label" && iterate->label().empty() && error->condition_name() == "lower_case" && error->sql_state() == "aBc12",
        "scripting leaf descriptors preserve label/condition/SQLSTATE literal values without normalization or interpreter validation");
    for (const Ptr &plan : {Ptr(leave), Ptr(iterate), Ptr(error)}) {
        check(dynamic_cast<const c::CompoundPlanStatement *>(&*plan) && plan->children().empty() && plan->output().empty() &&
            plan->expressions().empty() && plan->resolved(), "scripting leaves have the real source role and empty structural contract");
        plan->set_tag_value(tag, std::string("saved"));
        const auto copied_leaf = plan->clone();
        check(copied_leaf->fast_equals(*plan) && copied_leaf->hash_code() == plan->hash_code() && copied_leaf->get_tag_value(tag) == "saved",
            "scripting leaf copies preserve all literal fields, identity/hash and tags");
        rejects([&] { plan->with_new_children({replacement}); }, "Incorrect number of children");
    }
}

void serde_and_hint_description_contracts() {
    const auto child = make<c::Range>(0, 3, 1, 1);
    const auto replacement = make<c::Range>(10, 12, 1, 1);
    const auto literal = make<c::Literal>(d::Value(1));
    const auto object = make<c::AttributeReference>("object", d::LogicalType::INTEGER, false);
    const auto result = make<c::AttributeReference>("serialized", d::LogicalType::INTEGER, true);
    const auto deserialize = make<c::DeserializeToObject>(literal, object, child);
    const auto serialize = make<c::SerializeFromObject>(c::SerializeFromObject::Serializer{result, result}, child);
    check(dynamic_cast<const c::ObjectProducer *>(&*deserialize) && deserialize->deserializer() == literal &&
        deserialize->output_obj_attr() == object && deserialize->output() == Attrs({object}) &&
        deserialize->produced_attributes() == c::AttributeSet::from_expressions({object}) &&
        deserialize->expressions().to_vector() == Exprs({literal, object}) && deserialize->references().empty() &&
        deserialize->tree_pattern_bits().contains_pattern(c::TreePattern::DESERIALIZE_TO_OBJECT),
        "DeserializeToObject retains deserializer/object/child fields and actual ObjectProducer contract");
    check(dynamic_cast<const c::ObjectConsumer *>(&*serialize) && serialize->input_obj_attr() == child->output()[0] &&
        serialize->serializer() == c::SerializeFromObject::Serializer({result, result}) && serialize->output() == Attrs({result, result}) &&
        serialize->expressions().to_vector() == Exprs({result, result}) && serialize->references() == child->output_set() &&
        serialize->tree_pattern_bits().contains_pattern(c::TreePattern::SERIALIZE_FROM_OBJECT),
        "SerializeFromObject keeps ordered named serializer and ReferenceAllColumns references independently of serializer expressions");
    rejects([&] { make<c::SerializeFromObject>(c::SerializeFromObject::Serializer{}, make<c::OneRowRelation>()); }, "exactly one object field");
    check(make<c::SerializeFromObject>(c::SerializeFromObject::Serializer{}, child)->output().empty(),
        "empty serializers remain legal when ObjectConsumer has its one input field");
    const auto rewritten_object = cast<const c::DeserializeToObject>(deserialize->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == object) return result; return {}; }));
    check(rewritten_object->output_obj_attr() == result && rewritten_object->deserializer() == literal,
        "object output expression rewrite preserves deserializer field role");
    const auto unresolved_arg = make<c::UnresolvedAttribute>(std::vector<std::string>{"pending"});
    const auto hint = make<c::UnresolvedHint>("MiXeD", Exprs{unresolved_arg, unresolved_arg}, child);
    const auto resolved_hint = make<c::ResolvedHint>(child, c::HintInfo{c::BROADCAST});
    check(hint->name() == "MiXeD" && hint->parameters() == Exprs({unresolved_arg, unresolved_arg}) && hint->resolved() &&
        hint->output() == child->output() && hint->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_HINT) &&
        resolved_hint->hints().strategy == c::BROADCAST && resolved_hint->expressions().empty() && resolved_hint->output() == child->output() &&
        !make<c::ResolvedHint>(child)->hints().strategy && !resolved_hint->fast_equals(*make<c::ResolvedHint>(child)),
        "hints preserve literal name/parameters/default strategy; unresolved hint resolution deliberately depends only on child");
    check(resolved_hint->canonicalized()->fast_equals(*child->canonicalized()),
        "ResolvedHint canonicalization delegates to child rather than retaining optimization advice");
    const auto hint_copy = cast<const c::UnresolvedHint>(hint->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == unresolved_arg) return literal; return {}; }));
    check(hint_copy->parameters() == Exprs({literal, literal}) && hint_copy->name() == hint->name() && hint_copy->child() == child,
        "hint parameter rewrites preserve literal name and child roles without interpreting hint policy");
    rejects([&] { deserialize->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == object) return literal;
        return {};
    }); }, "output requires Attribute");
    rejects([&] { serialize->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == result) return literal;
        return {};
    }); }, "requires NamedExpression");
    const c::TreeNodeTag<std::string> tag{"serde-hint-description-copy"};
    for (const Ptr &plan : {Ptr(deserialize), Ptr(serialize), Ptr(hint), Ptr(resolved_hint)}) {
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        const auto copied = plan->with_new_children({replacement});
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved" &&
            copied->children()[0] == replacement && copied->with_new_children({child})->fast_equals(*plan),
            "serde and hint clones/child rewrites preserve complete fields, typed sequences, hash and tags");
    }
}

void resource_command_description_contracts() {
    namespace command = lemo::execution::command;
    const std::vector<std::string> paths{"/not-read/a b", "hdfs://metadata/path", "/not-read/a b", ""};
    const auto add_jars = make<command::AddJarsCommand>(paths);
    const auto add_files = make<command::AddFilesCommand>(paths);
    const auto add_archives = make<command::AddArchivesCommand>(paths);
    const auto list_files = make<command::ListFilesCommand>(paths);
    const auto list_jars = make<command::ListJarsCommand>(paths);
    const auto list_archives = make<command::ListArchivesCommand>(paths);
    check(add_jars->paths() == paths && add_files->paths() == paths && add_archives->paths() == paths &&
        list_files->files() == paths && list_jars->jars() == paths && list_archives->archives() == paths,
        "resource LPs retain exact path order, duplicates, whitespace, scheme and empty values without accessing resources");
    check(make<command::ListFilesCommand>()->files().empty() && make<command::ListJarsCommand>()->jars().empty() &&
        make<command::ListArchivesCommand>()->archives().empty(), "list resource source defaults are empty sequences");
    const c::TreeNodeTag<std::string> tag{"resource-description-copy"};
    for (const Ptr &plan : {Ptr(add_jars), Ptr(add_files), Ptr(add_archives), Ptr(list_files), Ptr(list_jars), Ptr(list_archives)}) {
        const auto *runnable = dynamic_cast<const command::RunnableCommand *>(&*plan);
        check(runnable && dynamic_cast<const command::LeafRunnableCommand *>(&*plan) && plan->children().empty() &&
            plan->expressions().empty() && plan->resolved() && plan->stats({}) == c::Statistics::dummy() &&
            plan->tree_pattern_bits().contains_pattern(c::TreePattern::COMMAND) && runnable->metrics({}).empty(),
            "resource declarations retain real Runnable/LeafRunnable/Command LP roles and empty default metrics");
        rejects([&] { runnable->run({}); }, "LP has no enabled resource consumer");
        const auto output = plan->output();
        const bool lists_resources = plan == list_files || plan == list_jars || plan == list_archives;
        check(output.size() == (lists_resources ? 1U : 0U), "resource command output width follows its declared role");
        if (lists_resources) {
            check(output.size() == 1 && output[0]->name() == "Results" && output[0]->data_type() == d::LogicalType::VARCHAR &&
                !output[0]->nullable() && plan->output()[0] == output[0] && plan->produced_attributes() == c::AttributeSet::from_expressions({output[0]}),
                "list command body output is stable per instance, Results VARCHAR NOT NULL, and produced by command");
        }
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "resource command clone preserves source case-class fields and tags");
        if (lists_resources) check(clone->output().size() == 1 && clone->output()[0]->expr_id() != output[0]->expr_id() && clone->expressions().empty(),
            "constructor-body output is freshly allocated by copy but is not a Product expression or equality/hash field");
        rejects([&] { plan->with_new_children({make<c::OneRowRelation>()}); }, "Incorrect number of children");
    }
    check(list_files->fast_equals(*make<command::ListFilesCommand>(paths)) &&
        !list_files->fast_equals(*make<command::ListFilesCommand>(std::vector<std::string>{"different"})) &&
        !add_jars->fast_equals(*add_files), "resource equality compares exact source fields and concrete command type, excluding generated output IDs");
}

void catalog_control_description_contracts() {
    namespace command = lemo::execution::command;
    const auto target = make<c::OneRowRelation>();
    const auto catalog = make<command::SetCatalogCommand>("catalog with spaces");
    const auto name_space = make<command::SetNamespaceCommand>(std::vector<std::string>{"a.b", ""});
    const auto catalogs = make<command::ShowCatalogsCommand>(std::optional<std::string>{""});
    const auto current = make<command::ShowCurrentNamespaceCommand>();
    const auto unset = make<command::UnsetNamespacePropertiesCommand>(target, std::vector<std::string>{"key", "key", ""});
    const auto clear = command::ClearCacheCommand::instance();
    check(catalog->catalog_name() == "catalog with spaces" && name_space->name_space() == std::vector<std::string>({"a.b", ""}) &&
        catalogs->pattern().has_value() && catalogs->pattern()->empty() && unset->ident() == target &&
        unset->prop_keys() == std::vector<std::string>({"key", "key", ""}),
        "catalog control declarations retain literal names/optional pattern and ordered duplicate property keys");
    check(!catalogs->fast_equals(*make<command::ShowCatalogsCommand>(std::optional<std::string>{})) &&
        catalogs->output().size() == 1 && catalogs->output()[0]->name() == "catalog" &&
        current->output().size() == 2 && current->output()[0]->name() == "catalog" && current->output()[1]->name() == "namespace",
        "show catalog/current namespace preserve optional presence and exact source body output columns");
    check(clear == command::ClearCacheCommand::instance() && clear->clone() == clear &&
        dynamic_cast<const c::IgnoreCachedData *>(&*clear), "ClearCacheCommand preserves case-object identity per host and actual IgnoreCachedData role");
    const c::TreeNodeTag<std::string> tag{"catalog-control-copy"};
    const std::pair<Ptr, const char *> commands[] = {
        {catalog, "SET CATALOG requires the active session catalog manager"},
        {name_space, "USE NAMESPACE requires the active session catalog manager"},
        {catalogs, "SHOW CATALOGS requires the active session catalog manager"},
        {current, "SHOW CURRENT NAMESPACE requires the active session catalog manager"},
        {unset, "UNSET NAMESPACE PROPERTIES requires a resolved namespace"},
        {clear, "ClearCacheCommand LP has no enabled command consumer"},
    };
    for (const auto &[plan, message] : commands) {
        const auto *runnable = dynamic_cast<const command::RunnableCommand *>(&*plan);
        check(runnable && plan->expressions().empty() && plan->resolved() && runnable->metrics({}).empty() &&
            plan->stats({}) == c::Statistics::dummy(), "catalog controls retain LP command defaults without executing a session operation");
        rejects([&] { runnable->run({}); }, message);
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "catalog control copies preserve complete source fields, role, hash and tags");
        for (size_t i = 0; i < plan->output().size(); ++i) {
            const auto attr = plan->output()[i];
            check(attr == plan->output()[i] && attr->data_type() == d::LogicalType::VARCHAR && !attr->nullable() &&
                attr->expr_id() != clone->output()[i]->expr_id(), "body output is stable within one command and fresh after case-class copy");
        }
        if (plan == unset) {
            check(dynamic_cast<const command::UnaryRunnableCommand *>(&*plan) && plan->children().size() == 1,
                "UnsetNamespacePropertiesCommand retains actual unary runnable role");
            const auto replacement = make<c::Range>(0, 1, 1, 1);
            const auto copied = cast<const command::UnsetNamespacePropertiesCommand>(plan->with_new_children({replacement}));
            check(copied->ident() == replacement && copied->prop_keys() == unset->prop_keys() &&
                copied->with_new_children({target})->fast_equals(*plan), "namespace property child copy preserves raw property keys");
        } else check(plan->children().empty(), "other catalog controls are leaves");
    }
    check(catalog->output().empty() && name_space->output().empty() && unset->output().empty() && clear->output().empty(),
        "catalog setters/unset/cache-clear have source empty output");
}

void legacy_function_description_contracts() {
    namespace command = lemo::execution::command;
    c::FunctionIdentifier identifier("f", std::string{}, std::string{"catalog"});
    const auto expected_identifier = identifier;
    const std::u16string uri{char16_t(0xd800), u'X'};
    const std::vector<c::FunctionResource> expected_resources{{c::FunctionResourceType::JAR, uri},
        {c::FunctionResourceType::FILE, u""}, {c::FunctionResourceType::JAR, uri}};
    auto resources = expected_resources;
    const auto create = make<command::CreateFunctionCommand>(identifier, "not.loaded.Class", resources, true, true, true);
    identifier.func_name = "changed";
    resources[0].uri.clear();
    check(create->identifier() == expected_identifier && create->function_class_name() == "not.loaded.Class" &&
        create->resources() == expected_resources && create->is_temp() && create->ignore_if_exists() && create->replace(),
        "legacy create function retains every literal field, option presence and flags without loading classes or resources");
    check(create->to_json().find(R"("resourceType":"jar")") != std::string::npos &&
        create->to_json().find(R"(\ud800)") != std::string::npos,
        "function diagnostic JSON preserves resource kind and unpaired UTF-16 URI units");
    const auto drop = make<command::DropFunctionCommand>(expected_identifier, true, true);
    const auto refresh = make<command::RefreshFunctionCommand>(std::optional<std::string>{""}, "f");
    check(drop->identifier() == expected_identifier && drop->if_exists() && drop->is_temp() &&
        refresh->database_name().has_value() && refresh->database_name()->empty() && refresh->function_name() == "f" &&
        !refresh->fast_equals(*make<command::RefreshFunctionCommand>(std::optional<std::string>{}, "f")),
        "drop/refresh retain exact identifiers and None versus empty database without moving run-time checks into constructors");
    auto malformed = c::FunctionIdentifier("f");
    malformed.catalog = "catalog_without_database";
    rejects([&] { make<command::DropFunctionCommand>(malformed, false, false); }, "catalog requires database");
    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"not.loaded.Class"}, std::string{"f"});
    const auto other_info = make<c::ExpressionInfo>(std::optional<std::string>{"not.loaded.Class"}, std::string{"f"});
    const auto describe = make<command::DescribeFunctionCommand>(info, true);
    check(describe->info() == info && describe->is_extended() && describe->output().size() == 1 &&
        describe->output()[0]->name() == "function_desc" && describe->output()[0]->data_type() == d::LogicalType::VARCHAR &&
        !describe->output()[0]->nullable() && describe->output()[0]->metadata() == c::Metadata{} &&
        describe->expressions().empty() && !describe->fast_equals(*make<command::DescribeFunctionCommand>(other_info, true)),
        "describe function stores ExpressionInfo object identity and generated body schema rather than treating it as Product output");
    const auto custom = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const auto show = make<command::ShowFunctionsCommand>("DB", std::optional<std::string>{""}, false, false, Attrs{custom});
    check(show->db() == "DB" && show->pattern().has_value() && show->pattern()->empty() && !show->show_user_functions() &&
        !show->show_system_functions() && show->output() == Attrs({custom}) && show->expressions().to_vector() == Exprs({custom}) &&
        make<command::ShowFunctionsCommand>("", std::optional<std::string>{}, true, true, Attrs{})->output().empty(),
        "legacy show functions requires and retains explicit output and independent source flags, including empty/nondefault schema");
    const auto other_output = make<c::AttributeReference>("other", d::LogicalType::BIGINT, false);
    const auto rewritten = cast<const command::ShowFunctionsCommand>(show->transform_expressions_down(
        [&](const Expr &expr) -> std::optional<Expr> { if (expr == custom) return other_output; return {}; }));
    check(rewritten->output()[0] == other_output && rewritten->db() == "DB" && rewritten->pattern() == show->pattern() &&
        !rewritten->show_user_functions() && !rewritten->show_system_functions(),
        "show function output expression rewrite preserves all non-expression fields");
    rejects([&] { show->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr == custom) return make<c::Literal>(d::Value(1));
        return {};
    }); }, "output requires Attribute");
    const c::TreeNodeTag<std::string> tag{"legacy-function-description-copy"};
    const std::pair<Ptr, const char *> commands[] = {
        {create, "CreateFunctionCommand LP has no enabled function consumer"},
        {drop, "DROP TEMPORARY FUNCTION requires an unqualified name"},
        {refresh, "RefreshFunctionCommand LP has no enabled function consumer"},
        {describe, "DESCRIBE FUNCTION requires a command string result runtime"},
        {show, "ShowFunctionsCommand LP has no enabled function consumer"},
    };
    for (const auto &[plan, message] : commands) {
        const auto *runnable = dynamic_cast<const command::RunnableCommand *>(&*plan);
        check(runnable && plan->children().empty() && plan->resolved() && plan->stats({}) == c::Statistics::dummy(),
            "legacy function declarations retain real leaf command contract");
        rejects([&] { runnable->run({}); }, message);
        plan->set_tag_value(tag, std::string("saved"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "saved",
            "legacy function copy preserves complete metadata, structural hash and tags");
        if (plan == describe) check(clone->output()[0]->expr_id() != describe->output()[0]->expr_id() &&
            cast<const command::DescribeFunctionCommand>(clone)->info() == info, "describe clone recreates body output but shares source ExpressionInfo");
        if (plan == show) check(clone->output()[0] == custom, "show clone preserves constructor output identity");
    }
    check(create->output().empty() && drop->output().empty() && refresh->output().empty(), "function mutation/refresh descriptions have empty source output");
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
            lemo::CatalystExpressionCompiler binder(connection,c::AttributeSeq(Attrs{}));
            return access.cast<const c::EqualNullSafe>(binder.bind_equality(c::NodeFactory<c::EqualNullSafe>::make(access,x,y)));
        });
    auto alias=make<c::Alias>(a,"renamed");
    auto literal=make<c::Literal>(d::Value::INTEGER(5));
    auto constant=make<c::Alias>(literal,"five");
    auto all=unary->aliases({alias,constant},equal);
    check(all.size() == 4 && all.contains(make<c::IsNotNull>(a)) &&
        all.contains(make<c::IsNotNull>(alias->to_attribute())) && all.contains(equal(a,alias->to_attribute())) &&
        all.contains(equal(constant->to_attribute(),literal)),"unary alias helper retains original, aliased and literal equality constraints with real native binding");
    rejects([&]{unary->aliases({alias},{});},"require native NULL-safe equality");
    using WrongCaptures=std::tuple<c::UnaryNode::EqualityFactory,c::AttributePtr>;
    auto wrong=c::UnaryNode::EqualityFactory::make(access,WrongCaptures(equal,a),
        [](c::PlanningOwnerAccess &,const WrongCaptures &captures,const c::Expression::Ptr &,const c::Expression::Ptr &){return std::get<0>(captures)(std::get<1>(captures),std::get<1>(captures));});
    rejects([&]{unary->aliases({alias},wrong);},"did not preserve resolved alias operands");
}
}
void database_description_contracts() {
    namespace command = lemo::execution::command;
    namespace datasources = lemo::execution::datasources;
    std::map<std::string, std::string> props{{"Case", "x"}, {"case", "y"}, {"", ""}};
    const auto create = make<command::CreateDatabaseCommand>("", true, std::optional<std::string>{""}, std::optional<std::string>{}, props);
    props.clear();
    check(create->database_name().empty() && create->if_not_exists() && create->path().has_value() &&
        create->path()->empty() && !create->comment() &&
        create->props() == std::map<std::string, std::string>({{"Case", "x"}, {"case", "y"}, {"", ""}}),
        "create database preserves option presence and case-sensitive owned properties without parsing locations");
    check(!create->fast_equals(*make<command::CreateDatabaseCommand>("", true, std::optional<std::string>{}, std::optional<std::string>{}, create->props())),
        "absent database location differs from present empty location");
    const auto drop = make<command::DropDatabaseCommand>("DB", true, false);
    const auto properties = make<command::AlterDatabasePropertiesCommand>("DB", create->props());
    const auto location = make<command::AlterDatabaseSetLocationCommand>("DB", "relative location");
    const auto analyze = make<command::AnalyzeTablesCommand>(std::optional<std::string>{""}, false);
    const auto refresh = make<datasources::RefreshResource>("/path///a with space");
    check(drop->database_name() == "DB" && drop->if_exists() && !drop->cascade() && properties->props() == create->props() &&
        location->location() == "relative location" && analyze->database_name().has_value() && !analyze->no_scan() &&
        refresh->path() == "/path///a with space", "database controls and resource refresh retain literal fields without run-time normalization");
    const auto attribute = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const auto describe = make<command::DescribeDatabaseCommand>("DB", true, Attrs{attribute});
    check(describe->database_name() == "DB" && describe->extended() && describe->output() == Attrs{attribute} &&
        describe->expressions().to_vector() == Exprs{attribute} && describe->clone()->output() == Attrs{attribute},
        "describe database explicit Product output participates in expressions and retains identity on clone");
    check(make<command::DescribeDatabaseCommand>("", false, Attrs{})->output().empty(), "describe database does not invent a default output");
    const auto replacement = make<c::AttributeReference>("replacement", d::LogicalType::VARCHAR, false);
    const auto rewritten = cast<const command::DescribeDatabaseCommand>(describe->transform_expressions_down(
        [&](const c::Expression::Ptr &expression) { return expression == attribute ? c::Expression::Ptr(replacement) : expression; }));
    check(rewritten->output() == Attrs{replacement} && rewritten->database_name() == "DB" && rewritten->extended(),
        "describe database output expression replacement preserves descriptor fields");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(create), c::LogicalPlan::Ptr(drop), c::LogicalPlan::Ptr(properties),
            c::LogicalPlan::Ptr(location), c::LogicalPlan::Ptr(analyze), c::LogicalPlan::Ptr(refresh), c::LogicalPlan::Ptr(describe)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->resolved() && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "database/resource command leaves retain resolved and structural clone contracts");
        if (plan != describe) check(plan->output().empty() && plan->expressions().empty(), "non-describe command has no output or Product expressions");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, plan == refresh ? "REFRESH requires the active session cache manager" : "no enabled command consumer");
    }
}

void limit_domain_description_contracts() {
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{1});
    const auto two = make<c::Literal>(d::Value::INTEGER(2));
    const auto minus = make<c::Literal>(d::Value::INTEGER(-1));
    const auto bigint = make<c::Literal>(d::Value::BIGINT(2));
    const auto global = make<c::GlobalLimit>(two, child);
    const auto local = make<c::LocalLimit>(two, child);
    const auto offset = make<c::Offset>(two, child);
    const auto tail = make<c::Tail>(two, child);
    check(global->max_rows() == 2 && !local->max_rows() && local->max_rows_per_partition() == 2 &&
        offset->max_rows() == 8 && tail->max_rows() == 2,
        "literal INTEGER bounds preserve Spark global/local/offset/tail distinctions");
    check(make<c::GlobalLimit>(minus, child)->max_rows() == -1 && make<c::LocalLimit>(minus, child)->max_rows_per_partition() == -1 &&
        make<c::Offset>(minus, child)->max_rows() == 11 && make<c::Tail>(minus, child)->max_rows() == -1,
        "negative pre-analysis LP bounds are retained; SQL validation is not a constructor constraint");
    check(!make<c::GlobalLimit>(bigint, child)->max_rows() && !make<c::LocalLimit>(bigint, child)->max_rows_per_partition() &&
        !make<c::Offset>(bigint, child)->max_rows() && !make<c::Tail>(bigint, child)->max_rows(),
        "row bound extractors only recognize Spark IntegerLiteral, not numeric coercions");
    check(make<c::Offset>(make<c::Literal>(d::Value::INTEGER(20)), child)->max_rows() == 0,
        "offset row bound floors at zero");
    check(global->tree_pattern_bits().contains_pattern(c::TreePattern::LIMIT) && local->tree_pattern_bits().contains_pattern(c::TreePattern::LIMIT) &&
        !tail->tree_pattern_bits().contains_pattern(c::TreePattern::LIMIT), "only the two limit nodes introduce LIMIT pattern");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(global), c::LogicalPlan::Ptr(local), c::LogicalPlan::Ptr(offset), c::LogicalPlan::Ptr(tail)}) {
        const auto clone = plan->clone();
        check(plan->children().size() == 1 && plan->output() == child->output() && plan->expressions().to_vector() == Exprs{two} &&
            plan->resolved() && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "slice descriptions retain child/output/expression identity and structural cloning");
        const auto rewritten = plan->transform_expressions_down([&](const c::Expression::Ptr &expr) { return expr == two ? c::Expression::Ptr(minus) : expr; });
        check(rewritten->expressions().to_vector() == Exprs{minus} && rewritten->children()[0] == child,
            "slice expression rewriting replaces exactly the count expression");
    }
    const auto limit = cast<const c::GlobalLimit>(c::Limit::apply(two, child));
    const auto pair = c::Limit::unapply(*limit);
    check(pair && pair->first == two && pair->second == child && !c::Limit::unapply(*global),
        "Limit helper builds and extracts matching global/local pair only");
    const auto nested = make<c::Offset>(minus, limit);
    const auto matched = c::LimitAndOffset::unapply(*nested);
    check(matched && std::get<0>(*matched) == 2 && std::get<1>(*matched) == -1 && std::get<2>(*matched) == child,
        "LimitAndOffset preserves source tuple order");
    const auto max_int = make<c::Literal>(d::Value::INTEGER(std::numeric_limits<int32_t>::max()));
    const auto min_int = make<c::Literal>(d::Value::INTEGER(std::numeric_limits<int32_t>::min()));
    const auto wrap = make<c::GlobalLimit>(max_int, make<c::Offset>(make<c::Literal>(d::Value::INTEGER(1)), make<c::LocalLimit>(min_int, child)));
    const auto wrapped = c::OffsetAndLimit::unapply(*wrap);
    check(wrapped && std::get<0>(*wrapped) == 1 && std::get<1>(*wrapped) == std::numeric_limits<int32_t>::max() && std::get<2>(*wrapped) == child,
        "OffsetAndLimit equality retains Scala Int wrapping without C++ overflow");
    const auto attr = make<c::AttributeReference>("domain", d::LogicalType::INTEGER, false);
    const auto domain = make<c::DomainJoin>(Attrs{attr}, child);
    const auto left = make<c::DomainJoin>(Attrs{attr}, child, make<c::LeftOuter>(), std::optional<c::Expression::Ptr>{two});
    check(cast<const c::Inner>(domain->join_type()) && !domain->condition() && domain->output()[0] == attr &&
        domain->output()[1] == child->output()[0] && left->output()[0] == attr && left->output()[1]->nullable() &&
        left->output()[1]->expr_id() == child->output()[0]->expr_id(), "domain inner default and left-outer null extension preserve output identities");
    check(domain->produced_attributes().contains(*attr) && left->expressions().to_vector() == Exprs{attr, two} && left->resolved(),
        "domain attributes are produced and condition is a Product expression without constructor boolean enforcement");
    rejects([&] { make<c::DomainJoin>(Attrs{attr}, child, make<c::Cross>()); }, "Unsupported domain join type");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(domain), c::LogicalPlan::Ptr(left)}) {
        const auto clone = plan->clone();
        check(plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "domain structural clone retains all fields");
    }
}

void table_command_description_contracts() {
    namespace command = lemo::execution::command;
    c::TableIdentifier id("T", std::string{}, std::string{"Catalog"});
    const auto expected = id;
    check(command::table_description_detail::json(command::table_description_detail::store_identifier(id)).find(R"({"table":"T")") == 0, "table identifier diagnostics use valid JSON field quoting");
    const auto table = make<command::AnalyzeTableCommand>(id);
    const auto columns = make<command::AnalyzeColumnCommand>(id, std::optional<std::vector<std::string>>{}, false);
    const auto all_and_named = make<command::AnalyzeColumnCommand>(id, std::optional<std::vector<std::string>>{{"C", "C", ""}}, true);
    std::map<std::string, std::optional<std::string>> spec{{"absent", std::nullopt}, {"empty", ""}};
    const auto partitions = make<command::AnalyzePartitionCommand>(id, spec);
    spec.clear(); id.table = "mutated";
    check(table->table_ident() == expected && table->no_scan() && partitions->table_ident() == expected && partitions->no_scan() &&
        partitions->partition_spec().size() == 2 && !partitions->partition_spec().at("absent") &&
        partitions->partition_spec().at("empty")->empty(), "analysis table identifiers and partition option values are owned and preserve default no-scan");
    check(!columns->column_names() && !columns->all_columns() && all_and_named->all_columns() &&
        *all_and_named->column_names() == std::vector<std::string>({"C", "C", ""}),
        "legacy analyze column retains both flag combinations; source mutual-exclusion check belongs to disabled run");
    const auto drop = make<command::DropTableCommand>(expected, true, true, true);
    const std::map<std::string, std::string> props{{"Case", "x"}, {"case", "y"}};
    const auto set = make<command::AlterTableSetPropertiesCommand>(expected, props, true);
    const auto unset = make<command::AlterTableUnsetPropertiesCommand>(expected, std::vector<std::string>{"comment", "comment", ""}, false, true);
    const c::TableIdentifier other("T2");
    const auto rename = make<command::AlterTableRenameCommand>(expected, other, true);
    const auto truncate = make<command::TruncateTableCommand>(expected, std::optional<std::map<std::string, std::string>>{props});
    const auto refresh = make<command::RefreshTableCommand>(expected);
    check(drop->table_name() == expected && drop->if_exists() && drop->is_view() && drop->purge() &&
        set->table_name() == expected && set->properties() == props && set->is_view() &&
        unset->prop_keys() == std::vector<std::string>({"comment", "comment", ""}) && !unset->if_exists() && unset->is_view() &&
        rename->old_name() == expected && rename->new_name() == other && rename->is_view() &&
        truncate->table_name() == expected && *truncate->partition_spec() == props && refresh->table_ident() == expected,
        "legacy table control descriptors preserve all flags, exact properties, duplicate keys and identifier roles");
    const auto absent = make<command::TruncateTableCommand>(expected, std::optional<std::map<std::string, std::string>>{});
    const auto empty = make<command::TruncateTableCommand>(expected, std::optional<std::map<std::string, std::string>>{std::map<std::string, std::string>{}});
    check(!absent->fast_equals(*empty), "truncate absent partition differs from present empty spec");
    auto malformed = c::TableIdentifier("x"); malformed.catalog = "no_database";
    rejects([&] { make<command::RefreshTableCommand>(malformed); }, "catalog requires database");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(table), c::LogicalPlan::Ptr(columns), c::LogicalPlan::Ptr(partitions),
            c::LogicalPlan::Ptr(drop), c::LogicalPlan::Ptr(set), c::LogicalPlan::Ptr(unset), c::LogicalPlan::Ptr(rename),
            c::LogicalPlan::Ptr(truncate), c::LogicalPlan::Ptr(refresh)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->output().empty() && plan->expressions().empty() && plan->resolved() &&
            plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "table command leaves preserve empty tree/output/expression contracts and structural clone/hash");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled table command consumer");
    }
}

class DescriptionFunctionCatalog final : public c::CatalogPlugin, public c::FunctionCatalog {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionFunctionCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionFunctionCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); FunctionCatalog::Trace(visitor); }
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("no initialization in LP description"); }
    std::string name() const override { return "function_catalog"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_functions(const std::vector<std::string> &) const override { throw std::logic_error("no function listing in LP description"); }
    c::PlanningBorrow<const c::UnboundFunction> load_function(const c::Identifier &) const override { throw std::logic_error("no function loading in LP description"); }
};
class DescriptionUnboundFunction final : public c::UnboundFunction {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionUnboundFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionUnboundFunction(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : UnboundFunction(access) {}
    std::string name() const override { return "same_name"; }
    std::string description() const override { return "metadata"; }
    c::PlanningBorrow<const c::BoundFunction> bind(const c::PlanSchema &) const override { throw std::logic_error("no binding in LP description"); }
};

void resolved_function_and_empty_contracts() {
    const auto catalog = make<DescriptionFunctionCatalog>();
    const auto other_catalog = make<DescriptionFunctionCatalog>();
    const auto function = make<DescriptionUnboundFunction>();
    const auto other_function = make<DescriptionUnboundFunction>();
    const auto id = c::Identifier::of({"DB", ""}, "f");
    const auto persistent = make<c::ResolvedPersistentFunc>(catalog, id, function);
    const auto local = make<c::ResolvedNonPersistentFunc>("", function);
    check(persistent->catalog() == catalog && persistent->identifier()->equals(*id) && persistent->identifier().get() != id.get() &&
        persistent->func() == function && local->name().empty() && local->func() == function,
        "resolved functions retain service/function identities and own qualified identifier values");
    check(persistent->fast_equals(*make<c::ResolvedPersistentFunc>(catalog, c::Identifier::of({"DB", ""}, "f"), function)) &&
        !persistent->fast_equals(*make<c::ResolvedPersistentFunc>(other_catalog, id, function)) &&
        !persistent->fast_equals(*make<c::ResolvedPersistentFunc>(catalog, id, other_function)) &&
        !local->fast_equals(*make<c::ResolvedNonPersistentFunc>("", other_function)),
        "unbound service identities remain distinct even when metadata names are equal");
    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"not.loaded"}, std::string{"f"});
    const auto another_info = make<c::ExpressionInfo>(std::optional<std::string>{"not.loaded"}, std::string{"f"});
    const auto v1 = make<c::ResolvedNonPersistentFunc>("f", make<c::V1Function>(info));
    const auto v1_equal = make<c::ResolvedNonPersistentFunc>("f", make<c::V1Function>(info));
    check(v1->fast_equals(*v1_equal) && v1->hash_code() == v1_equal->hash_code() &&
        !v1->fast_equals(*make<c::ResolvedNonPersistentFunc>("f", make<c::V1Function>(another_info))),
        "V1Function case-class equality uses ExpressionInfo identity rather than wrapper allocation");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(persistent), c::LogicalPlan::Ptr(local)}) {
        check(plan->resolved() && plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
            plan->fast_equals(*plan->clone()) && plan->hash_code() == plan->clone()->hash_code(),
            "resolved function leaves retain empty structure and structural clone/hash");
        check(plan->stats({}) == c::Statistics::dummy(), "resolved function LeafNodeWithoutStats returns the source dummy statistic");
    }
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{1});
    const auto empty = make<c::EmptyRelation>(child);
    const auto clone = cast<const c::EmptyRelation>(empty->clone());
    const auto stats = empty->compute_stats({});
    check(empty->logical() == child && empty->children().empty() && empty->output() == child->output() &&
        empty->expressions().empty() && empty->max_rows() == 0 && empty->max_rows_per_partition() == 0 &&
        stats.size_in_bytes == 0 && stats.row_count == c::BigInt(0) &&
        !empty->is_streaming() && clone->logical() == child && empty->fast_equals(*clone),
        "EmptyRelation retains hidden logical/output and captured ordering while describing zero statistics");
    const auto captured_order = empty->output_ordering(), source_order = child->output_ordering();
    check(captured_order.size() == source_order.size(), "EmptyRelation captures the source output ordering arity");
    for (size_t i = 0; i < captured_order.size(); ++i)
        check(captured_order[i]->fast_equals(*source_order[i]), "EmptyRelation captures source ordering by structural value");
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    check(!unresolved->resolved() && make<c::EmptyRelation>(unresolved)->resolved(),
        "EmptyRelation resolved follows exposed leaf structure rather than hidden logical field");
}

void boundary_placeholder_contracts() {
    const auto left = make<c::Range>(0, 3, 1, std::optional<int32_t>{1});
    const auto right = make<c::Range>(0, 4, 1, std::optional<int32_t>{1});
    const auto condition = make<c::Literal>(d::Value::INTEGER(2));
    const auto ordered = make<c::OrderedJoin>(left, right, make<c::LeftOuter>(), std::optional<c::Expression::Ptr>{condition});
    check(ordered->left() == left && ordered->right() == right && cast<const c::LeftOuter>(ordered->join_type()) &&
        ordered->output() == Attrs({left->output()[0], right->output()[0]}) && !ordered->output()[1]->nullable() &&
        ordered->expressions().to_vector() == Exprs{condition} && ordered->resolved(),
        "OrderedJoin source mimic concatenates raw outputs for every stored join type without Join null-extension or condition checks");
    const auto absent = make<c::OrderedJoin>(left, right, make<c::Inner>(), std::optional<c::Expression::Ptr>{});
    check(!absent->condition() && absent->expressions().empty() && !ordered->fast_equals(*absent), "OrderedJoin retains absent condition and join-type identity");
    const auto no_condition = make<c::OrderedJoin>(left, right, ordered->join_type(), std::optional<c::Expression::Ptr>{});
    const auto other_condition = make<c::OrderedJoin>(left, right, ordered->join_type(),
        std::optional<c::Expression::Ptr>{make<c::Literal>(d::Value::INTEGER(3))});
    check(no_condition->to_json().find(R"("condition":null)") != std::string::npos &&
        ordered->to_json().find(R"("condition":[)") != std::string::npos &&
        ordered->to_json() != no_condition->to_json() && ordered->to_json() != other_condition->to_json(),
        "OrderedJoin Product diagnostics preserve absent/present and different conditions independently of child/join type");
    const auto pipe = make<c::PipeOperator>(left);
    check(pipe->child() == left && pipe->output() == left->output() && pipe->expressions().empty() &&
        !pipe->max_rows() && pipe->tree_pattern_bits().contains_pattern(c::TreePattern::PIPE_OPERATOR),
        "PipeOperator is a plain unary analysis boundary with output forwarding and no row bound");
    c::ScriptInputOutputSchema schema;
    schema.input_row_format = {{"k", "v"}, {"k", "duplicate"}};
    schema.output_row_format = {{"Case", "x"}};
    schema.input_serde_class = "not.loaded"; schema.output_serde_class = "";
    schema.input_serde_props = {{"p", "x"}}; schema.output_serde_props = {{"p", "y"}};
    schema.record_reader_class = "not.loaded.reader"; schema.record_writer_class = "not.loaded.writer";
    schema.schema_less = true;
    const auto attr = make<c::AttributeReference>("script", d::LogicalType::VARCHAR, false);
    const auto script = make<c::ScriptTransformation>("not executed", Attrs{attr}, left, schema);
    schema.input_row_format.clear();
    check(script->script() == "not executed" && script->ioschema().input_row_format.size() == 2 &&
        script->output() == Attrs{attr} && script->expressions().to_vector() == Exprs{attr} &&
        script->references() == left->output_set() && !script->references().contains(*attr),
        "ScriptTransformation owns full schema and Product output while ReferenceAllColumns retains only input references");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(ordered), c::LogicalPlan::Ptr(pipe), c::LogicalPlan::Ptr(script)}) {
        const auto clone = plan->clone();
        check(plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "boundary placeholder clones retain source fields");
        const auto replacement = plan->with_new_children(plan == ordered ? Children{right, left} : Children{right});
        const auto expected_children = plan == ordered ? Children{right, left} : Children{right};
        const auto original_children = plan == ordered ? Children{left, right} : Children{left};
        check(replacement->children().to_vector() == expected_children &&
            replacement->with_new_children(original_children)->fast_equals(*plan),
            "boundary placeholder replacement preserves every child role and declaration field");
    }
}

void table_listing_description_contracts() {
    namespace command = lemo::execution::command;
    const c::TableIdentifier id("T", std::string{"DB"});
    const auto attr = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const auto replacement = make<c::AttributeReference>("replacement", d::LogicalType::VARCHAR, false);
    const auto describe = make<command::DescribeColumnCommand>(id, std::vector<std::string>{"nested", "", "nested"}, true, Attrs{attr});
    const auto tables = make<command::ShowTablesCommand>(std::optional<std::string>{""}, std::optional<std::string>{}, Attrs{attr});
    const auto properties = make<command::ShowTablePropertiesCommand>(id, std::optional<std::string>{""}, Attrs{attr});
    const auto columns = make<command::ShowColumnsCommand>(std::optional<std::string>{"different_db"}, id, Attrs{attr});
    const auto partitions = make<command::ShowPartitionsCommand>(id, Attrs{attr}, std::optional<std::map<std::string, std::string>>{std::map<std::string, std::string>{}});
    const auto views = make<command::ShowViewsCommand>("", std::optional<std::string>{"*"}, Attrs{attr});
    check(describe->table() == id && describe->is_extended() && describe->col_name_parts() == std::vector<std::string>({"nested", "", "nested"}),
        "legacy describe column retains multipart order and duplicates without resolving fields");
    check(tables->database_name().has_value() && tables->database_name()->empty() && !tables->table_identifier_pattern() &&
        !tables->is_extended() && !tables->partition_spec(), "ShowTables retains source optional fields and trailing false/None defaults");
    const auto extended = make<command::ShowTablesCommand>(tables->database_name(), tables->table_identifier_pattern(), tables->output(),
        true, std::optional<std::map<std::string, std::string>>{std::map<std::string, std::string>{}});
    check(extended->is_extended() && extended->partition_spec().has_value() && extended->partition_spec()->empty() &&
        !extended->fast_equals(*tables), "SHOW TABLE EXTENDED retains empty partition presence even without pattern; runtime owns restrictions");
    check(properties->table() == id && properties->property_key().has_value() && properties->property_key()->empty() &&
        columns->table_name() == id && columns->database_name() == "different_db" && partitions->table_name() == id &&
        partitions->spec().has_value() && partitions->spec()->empty() && views->database_name().empty() &&
        views->table_identifier_pattern() == "*", "listing descriptors retain raw identifiers, explicit database, pattern and partition option presence");
    check(!partitions->fast_equals(*make<command::ShowPartitionsCommand>(id, Attrs{attr}, std::optional<std::map<std::string, std::string>>{})),
        "SHOW PARTITIONS None differs from Some(emptyMap)");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(describe), c::LogicalPlan::Ptr(tables), c::LogicalPlan::Ptr(properties),
            c::LogicalPlan::Ptr(columns), c::LogicalPlan::Ptr(partitions), c::LogicalPlan::Ptr(views)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->resolved() && plan->output() == Attrs{attr} && plan->expressions().to_vector() == Exprs{attr} &&
            clone->output() == Attrs{attr} && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "every legacy listing takes explicit Product output and retains attribute identity on clone");
        const auto rewritten = plan->transform_expressions_down([&](const c::Expression::Ptr &expr) { return expr == attr ? c::Expression::Ptr(replacement) : expr; });
        check(rewritten->output() == Attrs{replacement} && !rewritten->fast_equals(*plan), "listing output rewriting requires and retains Attribute replacements");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled table listing consumer");
    }
    check(make<command::ShowTablesCommand>(std::optional<std::string>{}, std::optional<std::string>{}, Attrs{})->output().empty() &&
        make<command::DescribeColumnCommand>(id, std::vector<std::string>{}, false, Attrs{})->output().empty(),
        "explicit empty outputs are not replaced with invented schemas");
}

void partition_command_description_contracts() {
    namespace command = lemo::execution::command;
    using Spec = std::map<std::string, std::string>;
    using OptionalSpec = std::optional<Spec>;
    const c::TableIdentifier id("T", std::string{"DB"});
    const Spec old_spec{{"Case", "A"}, {"case", "b"}}, new_spec{{"", ""}};
    rejects([&] { make<command::AlterTableSerDePropertiesCommand>(id, std::optional<std::string>{}, OptionalSpec{}, OptionalSpec{}); }, "neither serde class name nor serde properties");
    const auto serde = make<command::AlterTableSerDePropertiesCommand>(id, std::optional<std::string>{""}, OptionalSpec{}, OptionalSpec{Spec{}});
    const auto empty_props = make<command::AlterTableSerDePropertiesCommand>(id, std::optional<std::string>{}, OptionalSpec{Spec{}}, OptionalSpec{});
    check(serde->table_name() == id && serde->serde_class_name().has_value() && serde->serde_class_name()->empty() &&
        !serde->serde_properties() && serde->part_spec().has_value() && empty_props->serde_properties().has_value(),
        "serde constructor requires option presence, accepts present-empty class/properties and preserves partition presence");
    std::vector<std::pair<Spec, std::optional<std::string>>> specs_and_locs{{old_spec, std::nullopt}, {old_spec, ""}, {old_spec, "relative path"}};
    const auto expected_specs_and_locs = specs_and_locs;
    const auto add = make<command::AlterTableAddPartitionCommand>(id, specs_and_locs, true);
    specs_and_locs.clear();
    const auto rename = make<command::AlterTableRenamePartitionCommand>(id, old_spec, new_spec);
    const auto drop = make<command::AlterTableDropPartitionCommand>(id, std::vector<Spec>{old_spec, old_spec, Spec{}}, true, true, true);
    const auto repair = make<command::RepairTableCommand>(id, false, false);
    const auto custom_repair = make<command::RepairTableCommand>(id, true, true, "custom repair");
    const auto location = make<command::AlterTableSetLocationCommand>(id, OptionalSpec{Spec{}}, "relative path");
    const auto load = make<command::LoadDataCommand>(id, "not/read path", true, false, OptionalSpec{old_spec});
    check(add->table_name() == id && add->if_not_exists() && add->partition_specs_and_locs() == expected_specs_and_locs &&
        !add->partition_specs_and_locs()[0].second && add->partition_specs_and_locs()[1].second->empty() &&
        *add->partition_specs_and_locs()[2].second == "relative path", "add partition owns ordered duplicate specs and preserves location option presence");
    check(rename->old_partition() == old_spec && rename->new_partition() == new_spec &&
        drop->specs() == std::vector<Spec>({old_spec, old_spec, Spec{}}) && drop->if_exists() && drop->purge() && drop->retain_data(),
        "rename/drop partition retain spec roles, case-sensitive values, sequence duplicates and independent flags");
    check(!repair->enable_add_partitions() && !repair->enable_drop_partitions() && repair->cmd() == "MSCK REPAIR TABLE" &&
        custom_repair->enable_add_partitions() && custom_repair->enable_drop_partitions() && custom_repair->cmd() == "custom repair" &&
        std::string(command::RepairTableCommand::num_files) == "numFiles" && std::string(command::RepairTableCommand::total_size) == "totalSize" &&
        std::string(command::RepairTableCommand::ddl_time) == "transient_lastDdlTime", "repair descriptor preserves default command text and source statistic constants");
    check(location->partition_spec().has_value() && location->partition_spec()->empty() && location->location() == "relative path" &&
        load->table() == id && load->path() == "not/read path" && load->is_local() && !load->is_overwrite() && *load->partition() == old_spec,
        "location/load retain original strings and partition values without qualification or filesystem access");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(serde), c::LogicalPlan::Ptr(add), c::LogicalPlan::Ptr(rename),
            c::LogicalPlan::Ptr(drop), c::LogicalPlan::Ptr(repair), c::LogicalPlan::Ptr(location), c::LogicalPlan::Ptr(load)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->output().empty() && plan->expressions().empty() && plan->resolved() &&
            plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "partition command leaves preserve structural values and clone/hash");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled table command consumer");
    }
}

void distribution_and_observation_contracts() {
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{1});
    const auto attr = child->output()[0];
    const auto order = make<c::SortOrder>(attr, c::SortDirection::ascending());
    const auto sort = make<c::Sort>(c::SortOrder::Ordering{order}, true, child);
    check(sort->order() == c::SortOrder::Ordering{order} && sort->global() && !sort->hint() &&
        sort->output() == child->output() && sort->output_ordering() == sort->order() && sort->max_rows() == 10 &&
        sort->max_rows_per_partition() == 10 && sort->expressions().to_vector() == Exprs{order}, "Sort retains ordering, default hint and global bounds");
    const auto sample = make<c::Sample>(2.0, 2.5, false, -17, child);
    const auto replacement_sample = make<c::Sample>(0.0, 2.0, true, -17, child);
    check(sample->lower_bound() == 2.0 && sample->upper_bound() == 2.5 && sample->fraction() == 0.5 && sample->seed() == -17 &&
        sample->max_rows() == 10 && sample->max_rows_per_partition() == 10 && !replacement_sample->max_rows(),
        "Sample validates the fraction difference and replacement bounds rather than individual endpoints");
    check(make<c::Sample>(0.0, -0.5e-6, false, 1, child)->fraction() < 0,
        "Sample retains source rounding epsilon at its lower boundary");
    rejects([&] { make<c::Sample>(0.0, -2e-6, true, 1, child); }, "nonnegative");
    rejects([&] { make<c::Sample>(0.0, 1.00001, false, 1, child); }, "interval");
    rejects([&] { make<c::Sample>(0.0, std::numeric_limits<double>::quiet_NaN(), false, 1, child); }, "interval");
    const auto repartition = make<c::Repartition>(3, true, child);
    const auto coalesce = make<c::Repartition>(1, false, child);
    check(cast<const c::RoundRobinPartitioning>(repartition->partitioning()) && !coalesce->shuffle(),
        "Repartition stores shuffle intent and round-robin distribution");
    rejects([&] { coalesce->partitioning(); }, "only be used in shuffle");
    rejects([&] { make<c::Repartition>(0, true, child); }, "positive");
    c::PartitionExpressionOptions options{7};
    const auto by = make<c::RepartitionByExpression>(Exprs{attr}, child, std::optional<int32_t>{}, std::optional<int64_t>{-1}, options);
    options.num_shuffle_partitions = 99;
    const auto rebalance = make<c::RebalancePartitions>(Exprs{attr}, child, std::optional<int32_t>{1});
    check(by->num_partitions() == 7 && by->shuffle() && by->opt_advisory_partition_size() == -1 &&
        cast<const c::HashPartitioning>(by->partitioning()) && cast<const c::HashPartitioning>(rebalance->partitioning()) &&
        cast<const c::SinglePartition>(make<c::RepartitionByExpression>(Exprs{attr}, child, std::optional<int32_t>{1})->partitioning()),
        "partition expressions capture supplied query configuration and preserve rebalance count-one distinction");
    rejects([&] { make<c::RepartitionByExpression>(Exprs{attr}, child, std::optional<int32_t>{2}, std::optional<int64_t>{3}); }, "mutually exclusive");
    rejects([&] { make<c::RebalancePartitions>(Exprs{order, attr}, child); }, "all SortOrder");
    check(bool(cast<const c::SinglePartition>(make<c::RepartitionByExpression>(Exprs{order, attr}, child, std::optional<int32_t>{1})->partitioning())),
        "RepartitionByExpression count-one shortcut preserves source mixed-key acceptance");
    check(repartition->max_rows() == 10 && by->max_rows() == 10 && rebalance->max_rows() == 10 &&
        repartition->tree_pattern_bits().contains_pattern(c::TreePattern::REPARTITION_OPERATION) &&
        by->tree_pattern_bits().contains_pattern(c::TreePattern::REPARTITION_OPERATION) &&
        rebalance->tree_pattern_bits().contains_pattern(c::TreePattern::REBALANCE_PARTITIONS),
        "RepartitionOperation shape, final bound and pattern differ from RebalancePartitions");
    const auto diagnostic_key = make<c::Literal>(d::Value::INTEGER(42));
    const auto different_by = make<c::RepartitionByExpression>(Exprs{diagnostic_key}, child,
        by->opt_num_partitions(), by->opt_advisory_partition_size(), by->partition_expression_options());
    const auto different_rebalance = make<c::RebalancePartitions>(Exprs{diagnostic_key}, child,
        rebalance->opt_num_partitions(), rebalance->opt_advisory_partition_size(), rebalance->partition_expression_options());
    check(by->as_code() != different_by->as_code() && rebalance->as_code() != different_rebalance->as_code() &&
        by->as_code().find("RepartitionByExpression([]") == std::string::npos &&
        rebalance->as_code().find("RebalancePartitions([]") == std::string::npos,
        "partition code diagnostics retain nonempty keys and distinguish changed keys with identical child/options");
    const auto dedup = make<c::Deduplicate>(Attrs{attr, attr}, child);
    check(dedup->keys() == Attrs({attr, attr}) && dedup->output() == child->output() && dedup->max_rows() == 10 &&
        dedup->tree_pattern_bits().contains_pattern(c::TreePattern::DISTINCT_LIKE), "Deduplicate preserves repeated key fields and batch output contract");
    const auto metric = make<c::Alias>(make<c::Literal>(d::Value::INTEGER(1)), "count");
    const auto metrics = make<c::CollectMetrics>("event", c::CollectMetrics::Metrics{metric}, child, 17);
    check(metrics->resolved() && metrics->output() == child->output() && metrics->max_rows() == 10 && metrics->max_rows_per_partition() == 10 &&
        !make<c::CollectMetrics>("", c::CollectMetrics::Metrics{metric}, child, 17)->resolved() &&
        !make<c::CollectMetrics>("event", c::CollectMetrics::Metrics{}, child, 17)->resolved() &&
        cast<const c::CollectMetrics>(metrics->canonicalized())->dataframe_id() == 0, "CollectMetrics resolution and canonical dataframe identity follow source");
    const auto other_metric = make<c::Alias>(make<c::Literal>(d::Value::INTEGER(2)), "count");
    check(metrics->to_json().find(R"("metrics":[)") != std::string::npos && metrics->to_json() !=
        make<c::CollectMetrics>("event", c::CollectMetrics::Metrics{other_metric}, child, 17)->to_json(),
        "CollectMetrics diagnostics retain actual metric expressions rather than only their count");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(sort), c::LogicalPlan::Ptr(sample), c::LogicalPlan::Ptr(repartition),
            c::LogicalPlan::Ptr(by), c::LogicalPlan::Ptr(rebalance), c::LogicalPlan::Ptr(dedup), c::LogicalPlan::Ptr(metrics)}) {
        const auto clone = plan->clone();
        check(plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code() && plan->output() == child->output(),
            "distribution/sample/observation clones retain their complete structural descriptor");
    }
}

void configuration_and_json_description_contracts() {
    namespace command = lemo::execution::command;
    using KV = command::SetCommand::KeyValue;
    const auto all = make<command::SetCommand>(KV{});
    const auto verbose = make<command::SetCommand>(KV{{"-v", std::nullopt}});
    const auto assign = make<command::SetCommand>(KV{{"-v", std::string{}}});
    const auto invalid_reducers = make<command::SetCommand>(KV{{"mapred.reduce.tasks", std::string{"not an integer"}}});
    check(!all->kv() && assign->kv()->second->empty() &&
        invalid_reducers->kv()->second == "not an integer",
        "SET retains absent and present-empty declarations and defers value validation to run");
    for (const Ptr &plan : {Ptr(all), Ptr(verbose), Ptr(assign), Ptr(invalid_reducers)}) {
        const auto output = plan->output();
        const auto clone = plan->clone();
        const auto copied_output = clone->output();
        const std::vector<std::string> expected_names = plan == verbose
            ? std::vector<std::string>{"key", "value", "meaning", "Since version"}
            : std::vector<std::string>{"key", "value"};
        check(output.size() == expected_names.size() && copied_output.size() == expected_names.size() &&
            same_attrs(plan->output(), output) && plan->expressions().empty() &&
            plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "SET body output is stable per instance, complete on copy and excluded from Product identity/expressions");
        for (size_t i = 0; i < expected_names.size(); ++i) {
            for (const auto &attr : {output[i], copied_output[i]})
                check(attr->name() == expected_names[i] && attr->data_type() == d::LogicalType::VARCHAR &&
                    !attr->nullable() && attr->metadata().empty(), "SET complete output matches its fixed source schema");
            check(output[i]->expr_id() != copied_output[i]->expr_id(), "SET copy freshens every body output attribute");
        }
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled configuration consumer");
    }
    check(command::SetCommand::variable_name("hivevar:a\nb") == "a\nb" &&
        !command::SetCommand::variable_name("hivevar:") && !command::SetCommand::variable_name("hivevar:a=b") &&
        !command::SetCommand::variable_name("HIVEVAR:a"), "fixed hivevar regex helper preserves full-match semantics and case");
    const auto reset = make<command::ResetCommand>(std::optional<std::string>{""});
    check(reset->config().has_value() && reset->config()->empty() && reset->output().empty() && reset->expressions().empty() &&
        dynamic_cast<const c::IgnoreCachedData *>(reset.operator->()) && reset->fast_equals(*reset->clone()) &&
        !reset->fast_equals(*make<command::ResetCommand>(std::optional<std::string>{})), "RESET retains option presence and actual IgnoreCachedData role");
    rejects([&] { reset->run({}); }, "no enabled configuration consumer");
    const auto child = make<c::OneRowRelation>();
    const auto json = make<command::DescribeRelationJsonCommand>(child, command::DescribeRelationJsonCommand::PartitionSpec{{"Case", ""}}, true);
    const auto another = make<command::DescribeRelationJsonCommand>(child, json->partition_spec(), true);
    const auto attr = json->output()[0];
    check(json->child() == child && json->is_extended() && json->partition_spec().at("Case").empty() &&
        json->output().size() == 1 && attr->name() == "json_metadata" && attr->data_type() == d::LogicalType::VARCHAR && !attr->nullable() &&
        attr->metadata().get<std::string>("comment") == "JSON metadata of the table" &&
        attr->expr_id() != another->output()[0]->expr_id() && json->clone()->output() == json->output() &&
        json->expressions().to_vector() == Exprs{attr}, "DESCRIBE JSON default schema has source comment and Product output identity");
    const auto empty = make<command::DescribeRelationJsonCommand>(child, command::DescribeRelationJsonCommand::PartitionSpec{}, false, Attrs{});
    check(empty->output().empty(), "DESCRIBE JSON honors explicit empty output");
    const auto replacement = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const auto rewritten = cast<const command::DescribeRelationJsonCommand>(json->transform_expressions_down(
        [&](const c::Expression::Ptr &expr) { return expr == attr ? c::Expression::Ptr(replacement) : expr; }));
    check(rewritten->output() == Attrs{replacement} && rewritten->partition_spec() == json->partition_spec() &&
        rewritten->is_extended() && json->fast_equals(*json->clone()) && json->hash_code() == json->clone()->hash_code(),
        "DESCRIBE JSON typed output rewrite and clone preserve all literal fields");
    rejects([&] { json->run({}); }, "no enabled metadata JSON consumer");
}

void cte_description_contracts() {
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{1});
    const auto replacement = make<c::Range>(0, 11, 1, std::optional<int32_t>{1});
    const auto attr = child->output()[0];
    const auto loop = make<c::UnionLoopRef>(7, Attrs{attr, attr}, false);
    const auto ref = make<c::CTERelationRef>(7, true, Attrs{attr, attr}, false, std::optional<c::Statistics>{c::Statistics(90, c::BigInt(3))}, true);
    const auto fresh_ref = cast<const c::CTERelationRef>(ref->new_instance());
    const auto fresh_loop = cast<const c::UnionLoopRef>(loop->new_instance());
    check(fresh_ref->output()[0]->expr_id() == fresh_ref->output()[1]->expr_id() &&
        fresh_loop->output()[0]->expr_id() != fresh_loop->output()[1]->expr_id() &&
        fresh_ref->output()[0]->expr_id() != attr->expr_id() &&
        fresh_loop->output()[0]->expr_id() != attr->expr_id() && fresh_loop->output()[1]->expr_id() != attr->expr_id(), "CTE reference preserves repeated ids whereas loop reference freshens individual slots");
    const auto original = c::CTERelationDef::OriginalPlanWithPredicates{ref, Exprs{make<c::Literal>(d::Value::BOOLEAN(true))}};
    const auto definition = make<c::CTERelationDef>(child, 7, std::optional<c::CTERelationDef::OriginalPlanWithPredicates>{original}, true);
    check(definition->id() == 7 && definition->under_subquery() && !definition->materialized() && definition->output() == child->output() &&
        definition->expressions().empty() && definition->original_plan_with_predicates()->first == ref &&
        make<c::CTERelationDef>(ref, 7)->has_self_reference_as_cte_ref() && make<c::CTERelationDef>(loop, 7)->has_self_reference_as_union_loop_ref(),
        "CTE definition retains hidden history, default PG fence and distinct recursive searches");
    const auto with = make<c::WithCTE>(child, c::WithCTE::Definitions{definition});
    const auto alias = make<c::SubqueryAlias>("x", child);
    const auto unresolved = make<c::UnresolvedWith>(child, c::UnresolvedWith::Relations{{"x", alias}, {"x", alias}}, true);
    check(with->children()[0] == definition && with->children()[1] == child && with->plan() == child &&
        with->max_rows() == 10 && unresolved->children().size() == 1 && unresolved->inner_children().size() == 2 &&
        unresolved->allow_recursion() && unresolved->cte_relations()[0].first == "x", "CTE wrappers preserve main/definition roles and named inner-child sequences");
    check(with->as_code() != with->with_new_plan(replacement)->as_code() &&
        definition->as_code() != make<c::CTERelationDef>(replacement, 7, std::optional<c::CTERelationDef::OriginalPlanWithPredicates>{original}, true)->as_code() &&
        unresolved->as_code() != make<c::UnresolvedWith>(replacement, unresolved->cte_relations(), true)->as_code(),
        "CTE code diagnostics retain main and definition input plans");
    const auto other_attr = attr->with_name("different");
    check(loop->as_code() != make<c::UnionLoopRef>(7, Attrs{other_attr, other_attr}, false)->as_code() &&
        ref->as_code() != make<c::CTERelationRef>(7, true, Attrs{other_attr, other_attr}, false, ref->stats_opt(), true)->as_code(),
        "CTE reference code diagnostics retain output attributes");
    check(with->to_json().find(R"("plan":1)") != std::string::npos && with->to_json().find(R"("cteDefs":[0])") != std::string::npos,
        "WithCTE Product JSON records plan and definition child indices");
    const auto equivalent = cast<const c::CTERelationDef>(definition->clone());
    const auto repeated = make<c::WithCTE>(definition, c::WithCTE::Definitions{definition, equivalent});
    check(repeated->to_json().find(R"("plan":0)") != std::string::npos &&
        repeated->to_json().find(R"("cteDefs":[0,0])") != std::string::npos,
        "WithCTE Product JSON uses first structurally matching child index for duplicate/equivalent children");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(loop), c::LogicalPlan::Ptr(ref), c::LogicalPlan::Ptr(definition), c::LogicalPlan::Ptr(with), c::LogicalPlan::Ptr(unresolved)}) {
        const auto clone = plan->clone();
        check(plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "CTE descriptor cloning retains complete structural metadata");
    }
}

void legacy_table_metadata_contracts() {
    namespace command = lemo::execution::command;
    const auto identifier = c::Identifier::of({"a", "b"}, "view");
    const auto drop = make<command::DropTempViewCommand>(identifier);
    check(drop->ident()->equals(*identifier) && drop->ident().get() != identifier.get() && drop->ident()->name_space().size() == 2,
        "temp-view LP owns exact identifier value and defers namespace length check to disabled run");
    const auto equivalent = make<command::DropTempViewCommand>(c::Identifier::of({"a", "b"}, "view"));
    check(drop->fast_equals(*equivalent) && drop->hash_code() == equivalent->hash_code(), "temp-view identifier equality is value based");
    c::CatalogStorageFormat storage;
    storage.location_uri = "relative path"; storage.input_format = "not.loaded.input"; storage.output_format = "";
    storage.serde = "not.loaded.serde"; storage.compressed = true; storage.properties = {{"Case", "x"}, {"case", "y"}};
    const auto expected_storage = storage;
    c::TableIdentifier target("target", std::string{}), source("source", std::string{"DB"});
    const auto expected_target = target, expected_source = source;
    command::CreateTableLikeCommand::Properties properties{{"", ""}};
    const auto like = make<command::CreateTableLikeCommand>(target, source, storage, std::optional<std::string>{""}, properties, true);
    storage.properties.clear(); target.table = "changed"; properties.clear();
    check(like->target_table() == expected_target && like->source_table() == expected_source && like->file_format() == expected_storage &&
        like->provider().has_value() && like->provider()->empty() && like->properties() == command::CreateTableLikeCommand::Properties({{"", ""}}) && like->if_not_exists(),
        "CREATE LIKE owns every identifier/storage/property field and preserves present-empty provider");
    const auto defaults = make<command::CreateTableLikeCommand>(expected_target, expected_source, expected_storage, std::optional<std::string>{}, false);
    check(defaults->properties().empty() && !defaults->provider() && !defaults->if_not_exists(),
        "CREATE LIKE default properties overload preserves required existence flag");
    check(!like->fast_equals(*make<command::CreateTableLikeCommand>(expected_source, expected_target, expected_storage,
        like->provider(), like->properties(), true)), "CREATE LIKE target/source roles remain distinct");
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(drop), c::LogicalPlan::Ptr(like)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->output().empty() && plan->expressions().empty() && plan->resolved() &&
            plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "table metadata descriptions retain leaf/clone/hash contracts");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled table metadata consumer");
    }
}

void legacy_describe_contracts() {
    namespace command = lemo::execution::command;
    const c::TableIdentifier id("table", std::string{"DB"});
    const auto attr = make<c::AttributeReference>("custom", d::LogicalType::INTEGER, true);
    const auto describe = make<command::DescribeTableCommand>(id, std::map<std::string, std::string>{{"Case", ""}}, true, Attrs{attr});
    const auto create = make<command::ShowCreateTableCommand>(id, Attrs{attr});
    const auto serde = make<command::ShowCreateTableAsSerdeCommand>(id, Attrs{attr});
    check(describe->table() == id && describe->is_extended() && describe->partition_spec().at("Case").empty() &&
        dynamic_cast<const command::DescribeCommandBase *>(describe.operator->()) &&
        dynamic_cast<const command::ShowCreateTableCommandBaseRole *>(create.operator->()) &&
        dynamic_cast<const command::ShowCreateTableCommandBaseRole *>(serde.operator->()), "legacy description nodes retain metadata and composed LP roles");
    const auto replacement = make<c::AttributeReference>("replacement", d::LogicalType::VARCHAR, false);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(describe), c::LogicalPlan::Ptr(create), c::LogicalPlan::Ptr(serde)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->output() == Attrs{attr} && clone->output() == Attrs{attr} &&
            plan->expressions().to_vector() == Exprs{attr} && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
            "explicit description Product outputs preserve identity and expression traversal on clone");
        const auto rewritten = plan->transform_expressions_down([&](const c::Expression::Ptr &expr) { return expr == attr ? c::Expression::Ptr(replacement) : expr; });
        check(rewritten->output() == Attrs{replacement}, "legacy description output rewrites retain Attribute replacements");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled description consumer");
    }
    const auto body = make<c::Range>(0, 3, 1, std::optional<int32_t>{1});
    const auto query = make<command::DescribeQueryCommand>(" SELECT 1 \t", body);
    const auto clone = cast<const command::DescribeQueryCommand>(query->clone());
    check(query->children().empty() && query->inner_children().empty() && query->expressions().empty() && query->plan() == body &&
        query->output().size() == 3 && query->output()[0]->name() == "col_name" && query->output()[1]->name() == "data_type" &&
        query->output()[2]->name() == "comment" && query->output()[2]->nullable() && !query->output()[0]->nullable() &&
        clone->plan() == body && clone->output()[0]->expr_id() != query->output()[0]->expr_id() && query->fast_equals(*clone) &&
        query->hash_code() == clone->hash_code(), "DescribeQuery retains hidden supervised plan and fresh body-val schema on clone");
    check(query->simple_string() == "DescribeQueryCommand  SELECT 1" &&
        make<command::DescribeQueryCommand>("\t\n", body)->simple_string() == "DescribeQueryCommand",
        "DescribeQuery diagnostics preserve interior text and source JVM trim behavior");
    const auto wrapped = cast<const command::DescribeQueryCommand>(query->with_cte_defs({}));
    const auto with = cast<const c::WithCTE>(wrapped->plan());
    check(with && with->plan() == body && with->cte_defs().empty() && wrapped->children().empty() &&
        wrapped->output()[0]->expr_id() != query->output()[0]->expr_id(), "DescribeQuery explicitly wraps hidden plan for CTEs even with empty definitions");
    int calls = 0;
    const auto changed = cast<const command::DescribeQueryCommand>(query->with_transformed_supervised_plan([&](const Ptr &plan) {
        ++calls; check(plan == body, "supervised transformer receives held plan"); return c::LogicalPlan::Ptr(make<c::OneRowRelation>());
    }));
    check(calls == 1 && changed->query_text() == query->query_text() && cast<const c::OneRowRelation>(changed->plan()) &&
        dynamic_cast<const c::SupervisingCommandRole *>(query.operator->()) && dynamic_cast<const c::CTEInChildrenMarker *>(query.operator->()),
        "DescribeQuery explicit supervised transformation preserves text and actual role capabilities");
    const auto parameterized = make<c::NameParameterizedQuery>(query, std::vector<std::string>{"x"}, Exprs{make<c::Literal>(d::Value::INTEGER(1))});
    const auto moved = cast<const command::DescribeQueryCommand>(make<c::MoveParameterizedQueriesDown>()->apply(parameterized));
    check(bool(moved), "parameter movement retains the supervising command at root");
    const auto held_parameterized = cast<const c::NameParameterizedQuery>(moved->plan());
    check(held_parameterized && held_parameterized->child() == body && held_parameterized->arg_names() == std::vector<std::string>{"x"},
        "actual parameter movement consumer recognizes DescribeQuery supervising role and moves wrapper into its hidden plan");
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    check(make<command::DescribeQueryCommand>("unresolved", unresolved)->resolved(), "hidden DescribeQuery plan is excluded from ordinary leaf resolution");
    rejects([&] { query->run({}); }, "no enabled description consumer");
}

void directory_writer_description_contracts() {
    namespace command = lemo::execution::command;
    c::CatalogStorageFormat storage{std::string{"relative"}, std::string{"input"}, std::string{"output"}, std::string{"serde"}, true, {{"Case", "Value"}}};
    const auto expected = storage;
    const auto query = make<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    const auto plan = make<command::InsertIntoDataSourceDirCommand>(storage, "parquet", query, true);
    storage.properties.clear(); storage.location_uri = "changed";
    const auto clone = cast<const command::InsertIntoDataSourceDirCommand>(plan->clone());
    check(plan->storage() == expected && plan->provider() == "parquet" && plan->overwrite() &&
        plan->query() == query && clone->query() == query && plan->children().empty() && plan->expressions().empty() &&
        plan->output().empty() && plan->inner_children().size() == 1 && plan->inner_children()[0] == query && plan->resolved() &&
        plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(), "directory writer retains owned storage and inner-only query, including leaf resolution and clone identity");
    int visits = 0;
    plan->transform_down([&](const Ptr &node) { ++visits; return node; });
    check(visits == 1, "ordinary LP transformation excludes directory writer inner query");
    const auto wrapped = cast<const command::InsertIntoDataSourceDirCommand>(plan->with_cte_defs({}));
    const auto cte = cast<const c::WithCTE>(wrapped->query());
    check(cte && cte->plan() == query && cte->cte_defs().empty() && wrapped->storage() == expected && wrapped->provider() == "parquet" &&
        wrapped->overwrite() && wrapped->children().empty(), "directory writer explicitly wraps inner query with CTE even for empty definitions");
    check(!plan->fast_equals(*make<command::InsertIntoDataSourceDirCommand>(expected, "parquet", make<c::OneRowRelation>(), true)) &&
        plan->as_code().find("serde") != std::string::npos && plan->to_json().find("missing") != std::string::npos,
        "directory writer hidden query and all storage fields participate in structural diagnostics");
    const auto incomplete = make<command::InsertIntoDataSourceDirCommand>(c::CatalogStorageFormat{}, "", query, false);
    check(incomplete->resolved(), "run-only location/provider requirements are not imposed at LP construction");
    rejects([&] { incomplete->run({}); }, "no enabled directory writer");
}

void filter_alias_description_contracts() {
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{2});
    const auto yes = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto no = make<c::Literal>(d::Value::BOOLEAN(false));
    const auto null = make<c::Literal>(d::Value(d::LogicalType::BOOLEAN));
    const auto filter = make<c::Filter>(yes, child);
    check(filter->condition() == yes && filter->child() == child && filter->output() == child->output() &&
        filter->max_rows() == 10 && filter->max_rows_per_partition() == child->max_rows_per_partition() &&
        filter->expressions().to_vector() == Exprs{yes} && filter->resolved() && filter->tree_pattern_bits().contains_pattern(c::TreePattern::FILTER),
        "Filter preserves child schema/row bounds and Product condition");
    check(make<c::Filter>(no, child)->max_rows() == 0 && make<c::Filter>(no, child)->max_rows_per_partition() == 0 &&
        make<c::Filter>(null, child)->max_rows() == 10, "only literal false makes Filter bounds zero; Boolean NULL retains source bounds");
    const auto ordering = filter->output_ordering(), original = child->output_ordering();
    check(ordering.size() == original.size() && ordering[0]->fast_equals(*original[0]), "Filter preserves equivalent ordering");
    const auto rewritten = cast<const c::Filter>(filter->transform_expressions_down([&](const Expr &expr) { return expr == yes ? Expr(no) : expr; }));
    check(rewritten->condition() == no && rewritten->max_rows() == 0 && rewritten->child() == child &&
        filter->fast_equals(*filter->clone()) && filter->hash_code() == filter->clone()->hash_code(), "Filter expression replacement/clone retain structure");
    const auto correlated = make<c::IsNotNull>(make<c::ScalarSubquery>(child, Exprs{child->output()[0]}));
    const auto ordinary = make<c::IsNotNull>(child->output()[0]);
    const auto conjunction = make<c::And>(ordinary, correlated);
    const auto constraints = make<c::Filter>(conjunction, child)->constraints({});
    check(constraints.contains(ordinary) && !constraints.contains(correlated), "Filter constraints retain safe conjuncts and exclude correlated subqueries");
    const auto metadata = c::MetadataAttribute::create("meta", d::LogicalType::BIGINT);
    const auto hidden = c::MetadataColumnHelper(metadata).mark_as_qualified_access_only()->with_name("hidden");
    const auto attr = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    const auto leaf = make<TestLeaf>(91, Attrs{attr}, Attrs{metadata, hidden});
    const auto alias = make<c::SubqueryAlias>(std::vector<std::string>{"cat", "db", "v"}, leaf);
    const auto output = alias->output(), visible_metadata = alias->metadata_output();
    check(alias->alias() == "v" && alias->identifier() == c::AliasIdentifier("v", {"cat", "db"}) &&
        output[0]->expr_id() == attr->expr_id() && output[0]->qualifier() == std::vector<std::string>({"cat", "db", "v"}) &&
        visible_metadata.size() == 1 && visible_metadata[0]->expr_id() == metadata->expr_id() &&
        visible_metadata[0]->qualifier() == output[0]->qualifier(), "SubqueryAlias qualifies visible output and only nonhidden metadata without changing identities");
    const auto outer = make<c::SubqueryAlias>("outer", alias);
    check(outer->metadata_output().size() == 1 && outer->metadata_output()[0]->qualifier() == std::vector<std::string>{"outer"} &&
        make<c::SubqueryAlias>("stop", make<c::Filter>(yes, leaf))->metadata_output().empty(), "SubqueryAlias metadata crosses alias/leaf chains and stops at other operators");
    check(alias->expressions().empty() && alias->canonicalized()->fast_equals(*leaf->canonicalized()) &&
        alias->fast_equals(*alias->clone()) && alias->hash_code() == alias->clone()->hash_code() &&
        make<c::SubqueryAlias>("v", "db", leaf)->identifier() == c::AliasIdentifier("v", {"db"}) &&
        make<c::SubqueryAlias>("v", leaf)->identifier() == c::AliasIdentifier("v") &&
        c::SubqueryAlias::generate_subquery_name() == "__auto_generated_subquery_name" &&
        c::SubqueryAlias::generate_subquery_name("_1") == "__auto_generated_subquery_name_1", "SubqueryAlias overloads, naming, canonicalization and clone follow source contracts");
    rejects([&] { make<c::SubqueryAlias>(std::vector<std::string>{}, leaf); }, "nonempty multipart identifier");
}

void create_sql_function_description_contracts() {
    namespace command = lemo::execution::command;
    c::FunctionIdentifier id("f", std::string{"db"}, std::string{"cat"});
    const auto plan = make<command::CreateSQLFunctionCommand>(id, std::optional<std::string>{""}, "not parsed", std::optional<std::string>{""},
        std::optional<std::string>{"SELECT 1"}, std::optional<std::string>{}, std::optional<bool>{false}, std::optional<bool>{true}, true, true, true, true);
    id.func_name = "changed";
    check(plan->name() == c::FunctionIdentifier("f", std::string{"db"}, std::string{"cat"}) && plan->input_param_text().has_value() &&
        plan->input_param_text()->empty() && plan->return_type_text() == "not parsed" && plan->expr_text().has_value() && plan->expr_text()->empty() &&
        plan->query_text() == "SELECT 1" && !plan->comment() && plan->is_deterministic() == false && plan->contains_sql() == true &&
        plan->is_table_func() && plan->is_temp() && plan->ignore_if_exists() && plan->replace() && plan->children().empty() && plan->output().empty() &&
        plan->expressions().empty() && plan->resolved(), "SQL create command owns all twelve declaration fields without run-only syntax/flag validation");
    check(dynamic_cast<const c::IgnoreCachedData *>(plan.operator->()) && dynamic_cast<const command::CreateUserDefinedFunctionCommand *>(plan.operator->()) &&
        plan->fast_equals(*plan->clone()) && plan->hash_code() == plan->clone()->hash_code(), "SQL create command preserves source base/cache roles and complete clone/hash identity");
    const auto factory = command::CreateUserDefinedFunctionCommand::create(plan->name(), plan->input_param_text(), plan->return_type_text(), plan->expr_text(),
        plan->query_text(), plan->comment(), plan->is_deterministic(), plan->contains_sql(), c::RoutineLanguage::SQL, true, true, true, true);
    check(factory->fast_equals(*plan) && plan->to_json().find("containsSQL") != std::string::npos && plan->as_code().find("not parsed") != std::string::npos,
        "source SQL-language command factory preserves metadata and diagnostics");
    const auto none = make<command::CreateSQLFunctionCommand>(plan->name(), std::optional<std::string>{}, "", std::optional<std::string>{}, std::optional<std::string>{},
        std::optional<std::string>{""}, std::optional<bool>{}, std::optional<bool>{false}, false, false, false, false);
    check(!none->input_param_text() && !none->expr_text() && !none->query_text() && none->comment().has_value() && !none->is_deterministic() &&
        none->contains_sql() == false && !none->fast_equals(*plan), "SQL create declaration retains absent/present-empty text and tri-state booleans");
    rejects([&] { plan->run({}); }, "no enabled SQL function registration consumer");
}

void column_identity_description_contracts() {
    const auto table = make<c::OneRowRelation>();
    const auto unresolved = make<c::UnresolvedFieldName>(std::vector<std::string>{"a.b", "c"});
    const auto metadata = c::MetadataBuilder().put("comment", std::string("retained")).build();
    c::StructField field{"c", d::LogicalType::INTEGER, false, metadata, {}};
    const auto resolved = make<c::ResolvedFieldName>(std::vector<std::string>{"a.b"}, field);
    field.name = "changed";
    check(!unresolved->resolved() && resolved->resolved() && !unresolved->foldable() && !resolved->foldable() &&
        unresolved->children().empty() && resolved->children().empty() && resolved->path() == std::vector<std::string>{"a.b"} &&
        resolved->name() == unresolved->name() && resolved->field().name == "c" && resolved->field().metadata == metadata &&
        !resolved->field().nullable, "FieldName descriptors preserve qualified parts and owned StructField without exposing a computational type");
    rejects([&] { resolved->data_type(); }, "FieldName.dataType should not be called.");
    rejects([&] { unresolved->nullable(); }, "FieldName.nullable should not be called.");
    check(unresolved->fast_equals(*unresolved->clone()) && resolved->fast_equals(*resolved->clone()) &&
        resolved->hash_code() == resolved->clone()->hash_code(), "FieldName leaf clones preserve full structural identity");
    using Fields = std::vector<c::PlanningBorrow<const c::FieldName>>;
    const auto drop = make<c::DropColumns>(table, Fields{unresolved, unresolved}, true);
    const auto rename = make<c::RenameColumn>(table, unresolved, "x.y");
    check(!drop->resolved() && !rename->resolved() && drop->columns_to_drop().size() == 2 && drop->if_exists() &&
        drop->expressions().to_vector() == Exprs({unresolved, unresolved}) && rename->column() == unresolved && rename->new_name() == "x.y",
        "drop/rename retain ordered duplicate field expressions and raw new identifier until resolution");
    rejects([&] { drop->changes(); }, "FieldName should be resolved");
    rejects([&] { rename->changes(); }, "FieldName should be resolved");
    const auto rewrite = [&](const Expr &expr) { return expr == unresolved ? Expr(resolved) : expr; };
    const auto ready_drop = cast<const c::DropColumns>(drop->transform_expressions_down(rewrite));
    const auto ready_rename = cast<const c::RenameColumn>(rename->transform_expressions_down(rewrite));
    check(ready_drop->resolved() && ready_rename->resolved() && ready_drop->table() == table && ready_rename->table() == table,
        "FieldName replacement resolves only metadata expressions while retaining table");
    const auto changes = ready_drop->changes();
    const auto first = cast<const c::TableChange::DeleteColumn>(changes[0]);
    const auto second = cast<const c::TableChange::DeleteColumn>(changes[1]);
    const auto rename_changes = ready_rename->changes();
    check(rename_changes.size() == 1, "rename emits exactly one TableChange");
    const auto renamed = cast<const c::TableChange::RenameColumn>(rename_changes[0]);
    check(changes.size() == 2 && first && second && first->field_names()->length() == 2 &&
        first->field_names()->apply(0) == std::optional<std::string>{"a.b"} && first->field_names()->apply(1) == std::optional<std::string>{"c"} &&
        first->if_exists()->boolean_value() && first->if_exists() == second->if_exists() &&
        first->field_names() != second->field_names() && renamed && renamed->new_name() == "x.y" && renamed->field_names()->length() == 2 &&
        renamed->field_names()->apply(0) == std::optional<std::string>{"a.b"} &&
        renamed->field_names()->apply(1) == std::optional<std::string>{"c"}, "changes preserve ordered paths, fresh arrays, cached boxed Boolean and verbatim rename target");
    first->field_names()->update(0, std::optional<std::string>{"mutated"});
    check(second->field_names()->apply(0) == std::optional<std::string>{"a.b"} && ready_drop->columns_to_drop()[0]->name()[0] == "a.b",
        "TableChange mutable array is independently allocated and cannot mutate LP declaration");
    check(make<c::DropColumns>(table, Fields{}, false)->changes().empty(), "empty drop list remains legal as in source");
    for (const Ptr &plan : {Ptr(drop), Ptr(rename), Ptr(ready_drop), Ptr(ready_rename)}) {
        check(plan->output().empty() && plan->fast_equals(*plan->clone()) && plan->hash_code() == plan->clone()->hash_code(),
            "column identity command clones preserve expressions and flags");
        rejects([&] { plan->transform_expressions_down([&](const Expr &expr) { return cast<const c::FieldName>(expr) ? Expr(make<c::Literal>(d::Value::INTEGER(1))) : expr; }); }, "requires FieldName");
    }
}

void legacy_column_schema_description_contracts() {
    namespace command = lemo::execution::command;
    const c::TableIdentifier table("t", std::string{"db"}, std::string{"cat"});
    const auto metadata = c::MetadataBuilder().put("CURRENT_DEFAULT", std::string("not parsed")).put("comment", std::string("kept")).build();
    c::StructField field{"col", d::LogicalType::LIST(d::LogicalType::INTEGER), false, metadata,
        c::TypeAnnotations::collection(d::LogicalType::LIST(d::LogicalType::INTEGER), false)};
    const auto expected = field;
    std::vector<c::StructField> fields{field, field};
    const auto add = make<command::AlterTableAddColumnsCommand>(table, fields);
    const auto change = make<command::AlterTableChangeColumnCommand>(table, "original.name", field);
    fields.clear(); field.name = "changed"; field.metadata = {};
    check(add->table() == table && add->cols_to_add() == std::vector<c::StructField>({expected, expected}) &&
        change->table_name() == table && change->column_name() == "original.name" && change->new_column() == expected,
        "legacy column commands own full ordered StructField declarations, nested annotations, metadata and distinct lookup name");
    check(make<command::AlterTableAddColumnsCommand>(table, std::vector<c::StructField>{})->cols_to_add().empty() &&
        make<command::AlterTableAddColumnsCommand>(table, std::vector<c::StructField>{{"interval", d::LogicalType::INTERVAL, false, {}, {}}})->resolved(),
        "legacy add-columns construction imposes no run-only catalog/default/duplicate/interval checks");
    auto changed = expected; changed.metadata = c::MetadataBuilder().put("comment", std::string("different")).build();
    check(!add->fast_equals(*make<command::AlterTableAddColumnsCommand>(table, std::vector<c::StructField>{expected, changed})) &&
        !change->fast_equals(*make<command::AlterTableChangeColumnCommand>(table, "original.name", changed)),
        "full StructField metadata participates in identity even though TreeNode diagnostic metadata is empty");
    for (const Ptr &plan : {Ptr(add), Ptr(change)}) {
        check(plan->children().empty() && plan->expressions().empty() && plan->output().empty() && plan->resolved() &&
            plan->fast_equals(*plan->clone()) && plan->hash_code() == plan->clone()->hash_code() && plan->to_json().find("nullable") != std::string::npos,
            "legacy schema commands retain plain leaf resolution, full clone/hash and native type diagnostics");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled schema change consumer");
    }
}

void table_creation_description_contracts() {
    namespace command = lemo::execution::command;
    auto table = description_metadata(c::TableIdentifier("target", "db", "cat"));
    table.stats = c::CatalogStatistics{c::BigInt(12345), c::BigInt(100), {{"column", c::CatalogColumnStat{c::BigInt(7), std::string("min"), std::string("max"), c::BigInt(2), 3, 9,
        c::Histogram{1.5, {{0.0, 4.0, 7}}}, 2}}}};
    table.storage = {std::string{"relative"}, std::string{"input"}, std::string{"output"}, std::string{"serde"}, true, {{"Case", "Value"}}};
    table.bucket_spec = c::BucketSpec(3, {"column"}, {"column"}, 100);
    table.comment = "comment"; table.collation = "UTF8_BINARY"; table.unsupported_features = {"feature"};
    const auto expected = table;
    const auto create = make<command::CreateTableCommand>(table, true);
    const auto datasource = make<command::CreateDataSourceTableCommand>(table, false);
    table.identifier.table = "changed"; table.schema.fields.clear(); table.stats.reset(); table.storage.properties.clear(); table.ignored_properties.clear();
    check(create->table() == expected && datasource->table() == expected && create->ignore_if_exists() && !datasource->ignore_if_exists(),
        "table creation commands own complete catalog declarations and required existence flag");
    auto changed = expected; changed.ignored_properties["new"] = "value";
    check(!create->fast_equals(*make<command::CreateTableCommand>(changed, true)) &&
        !datasource->fast_equals(*make<command::CreateDataSourceTableCommand>(changed, false)) &&
        !create->fast_equals(*make<command::CreateTableCommand>(expected, false)), "all catalog metadata and flags participate in LP identity");
    for (const Ptr &plan : {Ptr(create), Ptr(datasource)}) {
        const auto clone = plan->clone();
        check(plan->children().empty() && plan->expressions().empty() && plan->output().empty() && plan->resolved() &&
            plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code() && plan->as_code().find("ignoredProperties") != std::string::npos &&
            plan->to_json().find("12345") != std::string::npos && plan->to_json().find("bucketColumnNames") != std::string::npos,
            "creation descriptions retain plain leaf/clone/hash and full catalog diagnostic fields");
        rejects([&] { cast<const command::RunnableCommand>(plan)->run({}); }, "no enabled table creation consumer");
    }
    check(datasource->table().table_type == c::CatalogTableType::VIEW && !datasource->table().provider,
        "source datasource run-only table-kind/provider assertions are not moved into LP construction");
}

void data_source_create_table_contracts() {
    namespace source = lemo::execution::datasources;
    namespace sql = lemo::sql;
    auto table = description_metadata();
    table.provider = "";
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"unresolved"});
    for (const auto mode : {sql::SaveMode::Append, sql::SaveMode::Overwrite, sql::SaveMode::ErrorIfExists, sql::SaveMode::Ignore}) {
        const auto plan = make<source::CreateTable>(table, mode, std::optional<Ptr>{unresolved});
        check(plan->table_desc() == table && plan->mode() == mode && plan->query().value() == unresolved &&
            plan->children().size() == 1 && plan->children()[0] == unresolved && plan->output().empty() && plan->expressions().empty() &&
            plan->inner_children().empty() && !plan->resolved() && !dynamic_cast<const c::Command *>(&*plan),
            "data-source CreateTable is an always-unresolved plain LP with an ordinary optional child and present-empty provider accepted");
        const auto replacement = make<c::OneRowRelation>();
        const auto copied = cast<const source::CreateTable>(plan->with_new_children({replacement}));
        const auto clone = cast<const source::CreateTable>(plan->clone());
        check(copied->query().value() == replacement && copied->mode() == mode && copied->table_desc() == table && !copied->resolved() &&
            clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(),
            "optional query rewrite/clone preserves table metadata/mode and never invents resolved state");
    }
    for (const auto mode : {sql::SaveMode::ErrorIfExists, sql::SaveMode::Ignore}) {
        const auto empty = make<source::CreateTable>(table, mode, std::optional<Ptr>{});
        check(!empty->query() && empty->children().empty() && !empty->resolved(), "no-query creation permits only source no-write modes");
    }
    for (const auto mode : {sql::SaveMode::Append, sql::SaveMode::Overwrite})
        rejects([&] { make<source::CreateTable>(table, mode, std::optional<Ptr>{}); }, "without data insertion");
    auto missing_provider = table;
    missing_provider.provider.reset();
    rejects([&] { make<source::CreateTable>(missing_provider, sql::SaveMode::Ignore, std::optional<Ptr>{}); }, "must have a provider");
    for (const auto &location : {std::string("relative/path"), std::string("/absolute/path"), std::string("//host/path"), std::string("./x:y")}) {
        auto with_location = table;
        with_location.storage.location_uri = location;
        check(!make<source::CreateTable>(with_location, sql::SaveMode::Ignore, std::optional<Ptr>{})->location_qualified_or_absent(),
            "URI qualification requires a scheme rather than an absolute path or authority");
    }
    for (const auto &location : {std::optional<std::string>{}, std::optional<std::string>{"hdfs://host/path"}, std::optional<std::string>{"file:/path"}, std::optional<std::string>{"urn:example"}}) {
        auto with_location = table;
        with_location.storage.location_uri = location;
        const auto plan = make<source::CreateTable>(with_location, sql::SaveMode::Ignore, std::optional<Ptr>{});
        check(plan->location_qualified_or_absent() && plan->as_code().find("Ignore") != std::string::npos &&
            (!location || plan->to_json().find(*location) != std::string::npos), "absent, hierarchical and opaque absolute URI metadata remain qualified and visible");
    }
}

void ctas_description_contracts() {
    namespace command = lemo::execution::command;
    namespace sql = lemo::sql;
    const auto table = description_metadata();
    const auto query = make<c::Range>(0, 3, 1, std::optional<int32_t>{1});
    const std::vector<std::string> names{"duplicate", "duplicate", ""};
    const auto plan = make<command::CreateDataSourceTableAsSelectCommand>(table, sql::SaveMode::Overwrite, query, names);
    const auto clone = cast<const command::CreateDataSourceTableAsSelectCommand>(plan->clone());
    check(plan->table() == table && plan->mode() == sql::SaveMode::Overwrite && plan->query() == query && plan->output_column_names() == names &&
        plan->children().empty() && plan->expressions().empty() && plan->output().empty() && plan->inner_children().size() == 1 &&
        plan->inner_children()[0] == query && plan->resolved() && clone->query() == query && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code(),
        "CTAS retains all fields and inner-only resolved query without output-name arity normalization");
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    rejects([&] { make<command::CreateDataSourceTableAsSelectCommand>(table, sql::SaveMode::Append, unresolved, names); }, "requires resolved query");
    const auto wrapped = cast<const command::CreateDataSourceTableAsSelectCommand>(plan->with_cte_defs({}));
    const auto cte = cast<const c::WithCTE>(wrapped->query());
    check(cte && cte->plan() == query && cte->cte_defs().empty() && wrapped->output_column_names() == names &&
        wrapped->mode() == plan->mode() && wrapped->table() == table && wrapped->children().empty(), "CTAS explicitly wraps inner query with empty CTE list");
    const auto unresolved_definition = make<c::CTERelationDef>(unresolved);
    rejects([&] { plan->with_cte_defs({unresolved_definition}); }, "requires resolved query");
    for (const auto mode : {sql::SaveMode::Append, sql::SaveMode::Overwrite, sql::SaveMode::ErrorIfExists, sql::SaveMode::Ignore}) {
        const auto candidate = make<command::CreateDataSourceTableAsSelectCommand>(table, mode, query, std::vector<std::string>{});
        check(candidate->mode() == mode && candidate->output_column_names().empty() && candidate->table().table_type == c::CatalogTableType::VIEW &&
            !candidate->table().provider, "CTAS keeps all source SaveModes and defers table-kind/provider checks to disabled run");
        rejects([&] { candidate->run({}); }, "no enabled CTAS consumer");
    }
    check(plan->as_code().find("duplicate") != std::string::npos && plan->to_json().find("outputColumnNames") != std::string::npos &&
        !plan->fast_equals(*make<command::CreateDataSourceTableAsSelectCommand>(table, sql::SaveMode::Overwrite, make<c::OneRowRelation>(), names)),
        "CTAS diagnostic and structural identity retain hidden query and output names");
}

class DescriptionSourceRelation final : public lemo::sql::sources::BaseRelation {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionSourceRelation>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionSourceRelation(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : BaseRelation(access) {}
    lemo::execution::QueryExecutionSession::Ptr spark_session() const override { throw std::logic_error("LP fixture must not access session"); }
    c::PlanSchema schema() const override { throw std::logic_error("LP fixture must not access schema"); }
};

void insert_data_source_description_contracts() {
    namespace source = lemo::execution::datasources;
    const auto provider = make<DescriptionSourceRelation>();
    const auto relation = make<source::LogicalRelation>(provider, Attrs{});
    const auto unresolved_query = make<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    const auto insert = make<source::InsertIntoDataSourceCommand>(relation, unresolved_query, true);
    const auto clone = cast<const source::InsertIntoDataSourceCommand>(insert->clone());
    check(insert->logical_relation() == relation && insert->query() == unresolved_query && insert->overwrite() &&
        insert->children().empty() && insert->expressions().empty() && insert->output().empty() && insert->resolved() &&
        insert->inner_children().size() == 1 && insert->inner_children()[0] == unresolved_query &&
        clone->logical_relation() == relation && clone->query() == unresolved_query && insert->fast_equals(*clone) && insert->hash_code() == clone->hash_code(),
        "insert-data-source retains two distinct hidden plan roles, leaf resolution, shared clone identities and overwrite flag");
    const auto wrapped = cast<const source::InsertIntoDataSourceCommand>(insert->with_cte_defs({}));
    const auto with = cast<const c::WithCTE>(wrapped->query());
    check(with && with->plan() == unresolved_query && with->cte_defs().empty() && wrapped->logical_relation() == relation && wrapped->overwrite(),
        "insert-data-source CTE wrapping only touches inner query, including empty definitions");
    int visits = 0;
    insert->transform_down([&](const Ptr &plan) { ++visits; return plan; });
    check(visits == 1 && !insert->fast_equals(*make<source::InsertIntoDataSourceCommand>(relation, make<c::OneRowRelation>(), true)) &&
        !insert->fast_equals(*make<source::InsertIntoDataSourceCommand>(relation, unresolved_query, false)) &&
        insert->as_code().find("missing") != std::string::npos && insert->to_json().find("logicalRelation") != std::string::npos,
        "insert source field structure is retained without ordinary traversal or provider/schema access");
    rejects([&] { insert->run({}); }, "no enabled insertable relation consumer");
}

void create_index_description_contracts() {
    const auto table = make<c::OneRowRelation>();
    const auto unresolved = make<c::UnresolvedFieldName>(std::vector<std::string>{"a", "b.c"});
    const auto resolved = make<c::ResolvedFieldName>(std::vector<std::string>{"a"}, c::StructField{"b.c", d::LogicalType::INTEGER, true, {}, {}});
    c::CreateIndex::Columns columns{{unresolved, {{"Case", "first"}}}, {unresolved, {{"Case", "second"}}}};
    c::CreateIndex::Properties properties{{"Case", "global"}};
    const auto plan = make<c::CreateIndex>(table, "index.name", "", true, columns, properties);
    columns.clear(); properties.clear();
    check(plan->table() == table && plan->index_name() == "index.name" && plan->index_type().empty() && plan->ignore_if_exists() &&
        plan->columns().size() == 2 && plan->columns()[0].second.at("Case") == "first" && plan->columns()[1].second.at("Case") == "second" &&
        plan->properties().at("Case") == "global" && plan->expressions().empty() && !plan->resolved() && plan->output().empty(),
        "CreateIndex owns ordered duplicate field/property tuples and separate global properties without normalizing raw index type");
    int expression_visits = 0;
    const auto untouched = plan->transform_expressions_down([&](const Expr &expr) { ++expression_visits; return expr == unresolved ? Expr(resolved) : expr; });
    check(untouched == plan && expression_visits == 0 && !untouched->resolved(), "CreateIndex tuple heads are hidden from generic expression traversal and rewrites");
    auto resolved_columns = plan->columns();
    for (auto &entry : resolved_columns) entry.first = resolved;
    const auto ready = make<c::CreateIndex>(plan->table(), plan->index_name(), plan->index_type(), plan->ignore_if_exists(), resolved_columns, plan->properties());
    check(ready->resolved() && ready->columns()[0].first == resolved && ready->columns()[1].first == resolved &&
        ready->columns()[0].second.at("Case") == "first" && ready->columns()[1].second.at("Case") == "second" && ready->table() == table,
        "CreateIndex explicit columns copy resolves typed tuple heads while preserving each property map");
    check(make<c::CreateIndex>(table, "", "", false, c::CreateIndex::Columns{}, c::CreateIndex::Properties{})->resolved() &&
        !make<c::CreateIndex>(make<c::UnresolvedRelation>(std::vector<std::string>{"missing"}), "i", "BTREE", false,
            c::CreateIndex::Columns{{resolved, {}}}, c::CreateIndex::Properties{})->resolved(), "CreateIndex resolved checks table and all fields, retaining legal empty columns");
    check(!ready->fast_equals(*make<c::CreateIndex>(table, "index.name", "", true,
        c::CreateIndex::Columns{{resolved, {{"Case", "different"}}}, {resolved, {{"Case", "second"}}}}, ready->properties())),
        "CreateIndex tuple property maps participate in structural identity");
    for (const Ptr &node : {Ptr(plan), Ptr(ready)}) {
        check(node->fast_equals(*node->clone()) && node->hash_code() == node->clone()->hash_code() &&
            node->as_code().find("second") != std::string::npos && node->to_json().find("global") != std::string::npos,
            "CreateIndex full Product clone/hash/diagnostics preserve both property scopes");
        check(node->expressions().empty(), "CreateIndex retains tuple-hidden expression contract before and after explicit field resolution");
    }
}

class DescriptionWindowHint final : public c::WindowHint {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionWindowHint>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionWindowHint(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : WindowHint(access) {}
};
void window_expand_description_contracts() {
    const auto child = make<c::Range>(0, 10, 1, std::optional<int32_t>{3});
    const auto key = child->output()[0];
    const auto order = make<c::SortOrder>(key, c::SortDirection::ascending(), c::NullOrdering::nulls_last());
    const auto result = make<c::Alias>(make<c::Literal>(d::Value::INTEGER(17)), "result");
    const auto hint = make<DescriptionWindowHint>();
    const auto window = make<c::Window>(c::Window::WindowExpressions{result}, Exprs{key}, c::SortOrder::Ordering{order}, child, hint);
    check(window->window_expressions().size() == 1 && window->partition_spec() == Exprs{key} && window->order_spec() == c::SortOrder::Ordering{order} &&
        window->hint() == hint && window->output().size() == 2 && window->output()[0] == key && window->output()[1]->expr_id() == result->expr_id() &&
        window->window_output_set().contains(*result->to_attribute()) && window->produced_attributes().contains(*result->to_attribute()) &&
        window->max_rows() == child->max_rows() && window->max_rows_per_partition() == window->max_rows() && window->output_ordering().empty() &&
        window->expressions().to_vector() == Exprs({result, key, order}), "Window preserves all fields, produced results, generic expression order and source bounds");
    const auto window_clone = cast<const c::Window>(window->clone());
    check(window_clone->hint() == hint && window->fast_equals(*window_clone) && window->hash_code() == window_clone->hash_code() &&
        !window->fast_equals(*make<c::Window>(window->window_expressions(), window->partition_spec(), window->order_spec(), child, make<DescriptionWindowHint>())) &&
        window->as_code().find("WindowHint@") != std::string::npos && window->to_json().find("windowExpressions") != std::string::npos,
        "Window clone preserves hint identity and diagnostics retain complete arrays and native opaque hint identity");
    const auto literal = make<c::Literal>(d::Value::INTEGER(1));
    rejects([&] { window->transform_expressions_down([&](const Expr &expr) { return expr == result ? Expr(literal) : expr; }); }, "requires NamedExpression outputs");
    rejects([&] { window->transform_expressions_down([&](const Expr &expr) { return expr == order ? Expr(literal) : expr; }); }, "requires SortOrder entries");
    const auto limit = make<c::WindowGroupLimit>(Exprs{key}, c::SortOrder::Ordering{order}, literal, 2, child);
    check(limit->partition_spec() == Exprs{key} && limit->order_spec() == c::SortOrder::Ordering{order} && limit->rank_like_function() == literal &&
        limit->limit() == 2 && limit->output() == child->output() && limit->max_rows() == child->max_rows() &&
        limit->max_rows_per_partition() == child->max_rows_per_partition() && limit->expressions().to_vector() == Exprs({key, order, literal}) &&
        limit->fast_equals(*limit->clone()) && limit->hash_code() == limit->clone()->hash_code() && limit->to_json().find("rankLikeFunction") != std::string::npos,
        "WindowGroupLimit retains source constructor's generic rank expression, all fields and child bounds without applying the limit to cardinality");
    rejects([&] { make<c::WindowGroupLimit>(Exprs{}, c::SortOrder::Ordering{}, literal, 2, child); }, "nonempty orderSpec");
    rejects([&] { make<c::WindowGroupLimit>(Exprs{}, c::SortOrder::Ordering{order}, literal, 0, child); }, "positive limit");
    const auto output = make<c::AttributeReference>("expanded", d::LogicalType::BIGINT, true);
    const auto expand = make<c::Expand>(c::Expand::Projections{{key}, {make<c::Literal>(d::Value(d::LogicalType::BIGINT))}}, Attrs{output}, child);
    check(expand->references().contains(*key) && !expand->references().contains(*output) && expand->produced_attributes().contains(*output) &&
        expand->metadata_output().empty() && expand->constraints({}).empty() && expand->max_rows() == 20 &&
        expand->max_rows_per_partition() == 8 && expand->fast_equals(*expand->clone()) && expand->hash_code() == expand->clone()->hash_code(),
        "Expand references only projection inputs, clears metadata/constraints and multiplies source bounds");
    Exprs wide;
    for (int i = 0; i < 25; ++i) wide.push_back(make<c::Literal>(d::Value::INTEGER(i)));
    wide.push_back(make<c::Literal>(d::Value::INTEGER(777)));
    const auto diagnostic = make<c::Expand>(c::Expand::Projections{wide}, Attrs{output}, child);
    check(diagnostic->as_code().find("777") != std::string::npos && diagnostic->to_json().find("777") != std::string::npos &&
        diagnostic->as_code().find("expanded") != std::string::npos && expand->to_json().find("projections") != std::string::npos,
        "Expand constructor diagnostics retain nested projection values and declared outputs beyond display field limits");
}

class ColumnDefinitionParser final : public c::ParserInterface {
public:
    Expr value;
    std::vector<std::string> calls;
    explicit ColumnDefinitionParser(Expr expression) : value(expression) {}
    Expr parse_expression(const std::string &text) override { calls.push_back(text); return value; }
    Ptr parse_plan(const std::string &) override { throw std::logic_error("unexpected plan parser"); }
    c::PlanSchema parse_routine_param(const std::string &) override { throw std::logic_error("unexpected routine parser"); }
    c::PlanSchema parse_table_schema(const std::string &) override { throw std::logic_error("unexpected schema parser"); }
    c::AnnotatedType parse_data_type(const std::string &) override { throw std::logic_error("unexpected type parser"); }
    void validate_routine_type(const c::AnnotatedType &) override { throw std::logic_error("unexpected routine validation"); }
    void validate_routine_schema(const c::PlanSchema &) override { throw std::logic_error("unexpected routine validation"); }
};
void column_definition_metadata_contracts() {
    const auto literal = make<c::Literal>(d::Value::INTEGER(1));
    const auto value = make<c::DefaultValueExpression>(literal, "1 + 0");
    const auto column = make<c::ColumnDefinition>("a", c::AnnotatedType(d::LogicalType::INTEGER), false, std::optional<std::string>{""}, value);
    check(column->name() == "a" && !column->nullable() && column->comment().has_value() && column->comment()->empty() && column->default_value() == value &&
        column->children().size() == 1 && column->children()[0] == value && column->resolved() && !column->foldable() && column->metadata().empty(),
        "ColumnDefinition preserves eight-field defaults and optional default expression as its only child");
    const auto v1 = column->to_v1_column();
    check(v1.name == "a" && v1.data_type == d::LogicalType::INTEGER && !v1.nullable && v1.metadata.get<std::string>("comment").empty() &&
        v1.metadata.get<std::string>("CURRENT_DEFAULT") == "1 + 0" && v1.metadata.get<std::string>("EXISTS_DEFAULT") == "1",
        "V1 column metadata keeps original default SQL and uses native literal SQL for existence default without evaluating an expression");
    const auto v2 = column->to_v2_column("CREATE TABLE");
    check(v2->name() == "a" && !v2->nullable() && v2->comment().has_value() && !v2->metadata_in_json() &&
        v2->default_value()->get_sql() == "1 + 0" && v2->default_value()->get_value()->value().GetValue<int32_t>() == 1,
        "V2 column conversion snapshots the already-bound native literal and omits only empty declaration metadata");
    ColumnDefinitionParser parser(literal);
    const auto round_trip = c::ColumnDefinition::from_v1_column(v1, parser);
    check(parser.calls == std::vector<std::string>{"1 + 0"} && round_trip->metadata().empty() && round_trip->comment().has_value() &&
        round_trip->default_value()->original_sql() == "1 + 0" && round_trip->default_value()->child() == literal,
        "V1 conversion invokes only the supplied call-scoped parser on CURRENT_DEFAULT and removes reserved metadata keys");
    for (const auto &null_key : {"CURRENT_DEFAULT", "EXISTS_DEFAULT"}) {
        const auto null_metadata = c::MetadataBuilder().with_metadata(v1.metadata)
            .put("comment", std::monostate{}).put(null_key, std::monostate{}).build();
        auto null_field = v1;
        null_field.metadata = null_metadata;
        const auto before = parser.calls.size();
        const auto converted = c::ColumnDefinition::from_v1_column(null_field, parser);
        check(!converted->comment() && !converted->default_value() && converted->metadata().empty() && parser.calls.size() == before,
            "null comment/default metadata follows StructField Option semantics without parsing and removes reserved keys");
    }
    auto null_generation = v1;
    null_generation.metadata = c::MetadataBuilder().put("GENERATION_EXPRESSION", std::monostate{}).build();
    rejects([&] { c::ColumnDefinition::from_v1_column(null_generation, parser); }, "Some(null)");
    const auto alias = make<c::Alias>(literal, "foldable_alias");
    const auto not_literal = make<c::DefaultValueExpression>(alias, "still not Literal");
    try { not_literal->to_v2("create table", "db.column"); throw std::runtime_error("nonliteral default accepted"); }
    catch (const c::AnalysisException &error) {
        check(error.condition == "INVALID_DEFAULT_VALUE.NOT_CONSTANT" && error.sql_state == "42623" &&
            error.parameters.at("statement") == "CREATE TABLE" && error.parameters.at("colName") == "`db`.`column`" &&
            error.parameters.at("defaultValue") == "still not Literal", "V2 default conversion preserves source structured error without folding a nonliteral expression");
    }
    const auto identity = std::make_shared<const c::IdentityColumnSpec>(-7, 0, true);
    const auto identity_column = make<c::ColumnDefinition>("identity", c::AnnotatedType(d::LogicalType::BIGINT), true, std::optional<std::string>{},
        c::PlanningBorrow<const c::DefaultValueExpression>{}, std::optional<std::string>{}, identity);
    const auto identity_v1 = identity_column->to_v1_column();
    check(identity_column->identity_column_spec() != identity && identity_column->identity_column_spec()->equals(*identity) &&
        identity_v1.metadata.get<int64_t>("identity.start") == -7 && identity_v1.metadata.get<int64_t>("identity.step") == 0 &&
        identity_v1.metadata.get<bool>("identity.allowExplicitInsert") && identity_column->to_v2_column("CREATE TABLE")->identity_column_spec()->equals(*identity),
        "identity declarations are closed owned values with source zero-step acceptance and exact metadata keys");
    rejects([&] { make<c::ColumnDefinition>("x", c::AnnotatedType(d::LogicalType::INTEGER), true, std::optional<std::string>{},
        c::PlanningBorrow<const c::DefaultValueExpression>{}, std::optional<std::string>{""}, identity); }, "cannot contain both");
    check(identity->to_string() == "IdentityColumnSpec{start=-7, step=0, allowExplicitInsert=true}" &&
        identity->hash_code() == c::IdentityColumnSpec(-7, 0, true).hash_code(), "identity value diagnostics/hash follow fixed source fields");
    const auto metadata = c::MetadataBuilder().put("integer", int64_t{2}).put("double", 1.0).put("bool", true).put("text", std::string("line\nquoted\""))
        .put("null", std::monostate{}).put("doubles", std::vector<double>{1.0, -0.0, 0.125}).put("integers", std::vector<int64_t>{})
        .put("booleans", std::vector<bool>{true, false}).put("strings", std::vector<std::string>{"a", "b"})
        .put("nested", c::MetadataBuilder().put("kept", int64_t{4}).build()).build();
    const auto annotated = make<c::ColumnDefinition>("metadata", c::AnnotatedType(d::LogicalType::INTEGER), true, std::optional<std::string>{},
        c::PlanningBorrow<const c::DefaultValueExpression>{}, std::optional<std::string>{}, std::shared_ptr<const c::IdentityColumnSpec>{}, metadata);
    const auto text = annotated->to_v2_column("CREATE TABLE")->metadata_in_json();
    check(text && c::CatalogV2Util::parse_column_metadata(*text) == metadata, "metadata-only JSON preserves native scalar/array/nested annotation types including integral doubles");
    const auto nonfinite_metadata = c::MetadataBuilder().put("unqualified", std::numeric_limits<double>::quiet_NaN()).build();
    const auto nonfinite = make<c::ColumnDefinition>("nonfinite", c::AnnotatedType(d::LogicalType::INTEGER), true, std::optional<std::string>{},
        c::PlanningBorrow<const c::DefaultValueExpression>{}, std::optional<std::string>{}, std::shared_ptr<const c::IdentityColumnSpec>{}, nonfinite_metadata);
    rejects([&] { nonfinite->to_v2_column("CREATE TABLE"); }, "non-finite ColumnDefinition metadata JSON formatter");
    for (const Expr &expression : {Expr(column), Expr(identity_column), Expr(annotated)})
        check(expression->fast_equals(*expression->clone()) && expression->hash_code() == expression->clone()->hash_code(), "column definition clones preserve all annotation/default/identity fields");
}

void v2_table_specification_contracts() {
    const auto first = make<c::Literal>(d::Value::INTEGER(1));
    const auto second = make<c::Literal>(d::Value::INTEGER(2));
    const auto options = make<c::OptionList>(c::OptionList::Options{{"duplicate", first}, {"duplicate", second}});
    check(options->children().size() == 2 && options->children()[0] == first && options->children()[1] == second &&
        options->options()[0].first == "duplicate" && options->options()[1].first == "duplicate" && options->resolved() && options->nullable() &&
        options->data_type() == d::LogicalType::MAP(d::LogicalType::VARCHAR, d::LogicalType::VARCHAR),
        "OptionList retains ordered duplicate keys and explicit expression children without prematurely coercing values");
    const auto rewritten = cast<const c::OptionList>(options->with_new_children({second, first}));
    check(rewritten->options()[0].second == second && rewritten->options()[1].second == first && rewritten->options()[0].first == "duplicate",
        "OptionList child replacement preserves positional keys and length");
    c::TableSpecBase::Properties properties{{"PASSWORD", "must disappear"}, {"normal", "value contains ToKeN"}, {"visible", "kept"}};
    const auto serde = make<c::SerdeInfo>();
    const auto spec = make<c::UnresolvedTableSpec>(properties, std::optional<std::string>{""}, options, std::optional<std::string>{""},
        std::optional<std::string>{}, std::optional<std::string>{"UTF8_BINARY"}, serde, true);
    const auto expected_properties = properties;
    properties.clear();
    const auto display = spec->simple_string();
    check(spec->properties() == expected_properties && spec->provider().has_value() && spec->provider()->empty() && spec->location().has_value() &&
        !spec->comment() && spec->collation() == "UTF8_BINARY" && spec->serde() == serde && spec->external() && spec->nullable() && spec->resolved() &&
        spec->option_expression() == options && display.find("must disappear") == std::string::npos && display.find("value contains ToKeN") == std::string::npos &&
        display.find("*********(redacted)") != std::string::npos && display.find("kept") != std::string::npos,
        "UnresolvedTableSpec owns all literal fields and redacts both matching keys and values only in display");
    try { spec->data_type(); throw std::runtime_error("unresolved table spec exposed a computational type"); }
    catch (const c::AnalysisException &error) { check(error.condition == "_LEGACY_ERROR_TEMP_3113", "unresolved specification retains source no-dataType condition"); }
    rejects([&] { spec->with_new_children({first}); }, "requires OptionList child");
    const auto custom = make<c::UnresolvedTableSpec>(c::TableSpecBase::Properties{{"spark.redaction.regex", "custom"}}, std::optional<std::string>{}, options,
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    rejects([&] { custom->simple_string(); }, "custom Java redaction regex is not qualified");
    for (const Expr &node : {Expr(options), Expr(spec)})
        check(node->fast_equals(*node->clone()) && node->hash_code() == node->clone()->hash_code(), "table specification expression clones preserve all metadata and children");
}
void v2_create_table_description_contracts() {
    const auto identifier = std::make_shared<const c::IdentifierImpl>(std::vector<std::string>{"ns"}, "table");
    const auto name = make<c::ResolvedIdentifier>(c::FakeSystemCatalog::instance(), identifier);
    const auto value = make<c::DefaultValueExpression>(make<c::Literal>(d::Value::INTEGER(1)), "1");
    const auto column = make<c::ColumnDefinition>("column", c::AnnotatedType(d::LogicalType::INTEGER), false, std::optional<std::string>{"comment"}, value);
    const auto options = make<c::OptionList>(c::OptionList::Options{{"option", make<c::Literal>(d::Value("value"))}});
    const auto unresolved_spec = make<c::UnresolvedTableSpec>(c::TableSpecBase::Properties{}, std::optional<std::string>{"native"}, options,
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const auto resolved_spec = make<c::TableSpec>(c::TableSpecBase::Properties{}, std::optional<std::string>{"native"}, c::TableSpecBase::Properties{{"option", "value"}},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"column"});
    const auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    const c::V2CreateTablePlan::Columns columns{column};
    const c::V2CreateTablePlan::Transforms partitioning{transform, transform};
    const auto create = make<c::CreateTable>(name, columns, partitioning, c::TableSpecification{unresolved_spec}, true);
    const auto replace = make<c::ReplaceTable>(name, columns, partitioning, c::TableSpecification{resolved_spec}, true);
    check(create->name() == name && create->ignore_if_exists() && replace->or_create() && create->columns() == columns && create->partitioning() == partitioning &&
        create->expressions().to_vector() == Exprs({column, unresolved_spec}) && replace->expressions().to_vector() == Exprs{column} &&
        create->resolved() && replace->resolved() && create->output().empty() && replace->output().empty(),
        "V2 create/replace preserve all constructor fields and include only expression-valued table specs in Product expression traversal");
    for (const Ptr &node : {Ptr(create), Ptr(replace)}) {
        const auto *role = dynamic_cast<const c::V2CreateTablePlan *>(node.operator->());
        check(role && role->table_name()->equals(*identifier) && role->table_schema().fields.size() == 1 && role->table_schema().fields[0] == column->to_v1_column(),
            "actual V2CreateTablePlan role resolves table identifier and lazily builds the full V1 schema annotations");
        auto returned = role->table_schema(); returned.fields.clear();
        check(role->table_schema().fields.size() == 1, "native table schema getter cannot mutate the owned cached schema");
        const auto changed = role->with_partitioning({});
        const auto *changed_role = dynamic_cast<const c::V2CreateTablePlan *>(changed.operator->());
        check(changed_role && changed_role->partitioning().empty() && changed_role->columns() == columns && changed_role->name() == name &&
            node->fast_equals(*node->clone()) && node->hash_code() == node->clone()->hash_code(), "V2 partition copy/clone preserve exact roles and metadata without sharing mutable schema caches");
    }
    rejects([&] { create->transform_expressions_down([&](const Expr &expression) { return expression == column ? Expr(make<c::Literal>(d::Value::INTEGER(3))) : expression; }); }, "requires ColumnDefinition entries");
    rejects([&] { create->transform_expressions_down([&](const Expr &expression) { return expression == unresolved_spec ? Expr(make<c::Literal>(d::Value::INTEGER(3))) : expression; }); }, "requires UnresolvedTableSpec");
    const auto unresolved_name = make<c::UnresolvedIdentifier>(std::vector<std::string>{"missing"});
    const auto pending = make<c::CreateTable>(unresolved_name, columns, c::V2CreateTablePlan::Transforms{}, c::TableSpecification{resolved_spec}, false);
    check(!pending->resolved(), "V2 table declaration does not resolve its target implicitly");
    rejects([&] { pending->table_name(); }, "must be resolved");
}

void v2_ctas_description_contracts() {
    const auto identifier = std::make_shared<const c::IdentifierImpl>(std::vector<std::string>{"ns"}, "table");
    const auto name = make<c::ResolvedIdentifier>(c::FakeSystemCatalog::instance(), identifier);
    const auto spec = make<c::TableSpec>(c::TableSpecBase::Properties{}, std::optional<std::string>{"native"}, c::TableSpecBase::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const auto metadata = c::MetadataBuilder().put("comment", std::string("query field")).put("CURRENT_DEFAULT", std::string("not parsed"))
        .put("EXISTS_DEFAULT", std::string("not parsed either")).put("GENERATION_EXPRESSION", std::string("metadata only")).build();
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false)->with_metadata(metadata);
    const auto nested_type = d::LogicalType::STRUCT({{"Inner", d::LogicalType::INTEGER}});
    const auto nested = make<c::AttributeReference>("s", nested_type);
    const auto query = make<TestLeaf>(998, Attrs{a, nested});
    const auto partition = [](std::vector<std::string> path) {
        const auto reference = make<c::connector::FieldReference>(std::move(path));
        return make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    };
    const auto transform = partition({"s", "Inner"});
    const c::V2CreateTablePlan::Transforms transforms{transform, transform};
    const c::TableSpecBase::Properties write_options{{"path", "write path"}, {"", ""}};
    c::Origin declared_origin; declared_origin.line = 37;
    c::Origin foreign_origin; foreign_origin.line = 88;
    const c::TreeNodeTag<std::string> clone_tag{"v2-ctas-clone"};
    const auto create = c::CurrentOrigin::with_origin(declared_origin, [&] { return make<c::CreateTableAsSelect>(name, transforms, query, c::TableSpecification{spec}, write_options, true); });
    const auto replace = c::CurrentOrigin::with_origin(declared_origin, [&] { return make<c::ReplaceTableAsSelect>(name, transforms, query, c::TableSpecification{spec}, write_options, true); });
    check(create->ignore_if_exists() && replace->or_create(), "CTAS and RTAS preserve their distinct existence flags");
    const auto context = make<c::AnalysisContext>();
    for (const Ptr &plan : {Ptr(create), Ptr(replace)}) {
        const auto *role = dynamic_cast<const c::V2CreateTableAsSelectPlan *>(&*plan);
        check(role && dynamic_cast<const c::AnalysisOnlyCommand *>(&*plan) && dynamic_cast<const c::V2CreateTablePlan *>(&*plan) &&
            dynamic_cast<const c::CTEInChildrenMarker *>(&*plan) && role->children().size() == 2 && role->children()[0] == name && role->children()[1] == query &&
            role->inner_children().empty() && !role->is_analyzed() && role->resolved() && role->output().empty() && role->expressions().empty() &&
            role->partitioning() == transforms && role->write_options() == write_options && role->table_name()->equals(*identifier),
            "V2 CTAS combines actual command/CTE/create roles with name/query ordinary children before analysis");
        const auto first_columns = role->columns(), next_columns = role->columns();
        check(first_columns.size() == 2 && first_columns[0] != next_columns[0] && first_columns[0]->name() == "a" && !first_columns[0]->nullable() &&
            first_columns[0]->comment() == "query field" && !first_columns[0]->default_value() && !first_columns[0]->generation_expression() &&
            !first_columns[0]->identity_column_spec() && first_columns[0]->metadata() == metadata && role->table_schema().fields == query->schema().fields,
            "CTAS derives fresh columns from query schema while preserving raw metadata and omitting default/generation/identity declarations");
        auto returned = role->table_schema(); returned.fields.clear();
        check(role->table_schema().fields.size() == 2, "CTAS query schema cache is owned and not mutable through its getter");
        plan->set_tag_value(clone_tag, std::string("unanalyzed"));
        const auto clone = c::CurrentOrigin::with_origin(foreign_origin, [&] { return plan->clone(); });
        check(clone->origin().line == declared_origin.line && clone->get_tag_value(clone_tag) == std::optional<std::string>{"unanalyzed"},
            "unanalyzed CTAS clone preserves root origin/tags under another current origin");
        check(clone != plan && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(),
            "unanalyzed CTAS cloning preserves all seven Product fields and rebuilds lazy caches");
        const auto analyzed = cast<const c::V2CreateTableAsSelectPlan>(c::CurrentOrigin::with_origin(declared_origin, [&] { return role->mark_as_analyzed(*context); }));
        check(analyzed && analyzed->is_analyzed() && analyzed->children().empty() && analyzed->children_to_analyze().size() == 2 &&
            analyzed->inner_children().size() == 2 && analyzed->inner_children()[0] == name && analyzed->inner_children()[1] == query && analyzed->resolved() &&
            analyzed->name() == name && analyzed->query() == query && !analyzed->fast_equals(*plan),
            "analysis transition hides both name and query as inner children and remains an immutable Product distinction");
        analyzed->set_tag_value(clone_tag, std::string("analyzed"));
        const auto analyzed_clone = cast<const c::V2CreateTableAsSelectPlan>(c::CurrentOrigin::with_origin(foreign_origin, [&] { return analyzed->clone(); }));
        check(analyzed_clone->origin().line == declared_origin.line && analyzed_clone->get_tag_value(clone_tag) == std::optional<std::string>{"analyzed"},
            "analyzed CTAS clone preserves root origin/tags without exposing hidden plans");
        check(analyzed_clone && analyzed_clone != analyzed && analyzed_clone->name() == name && analyzed_clone->query() == query &&
            analyzed_clone->fast_equals(*analyzed) && analyzed_clone->hash_code() == analyzed->hash_code(),
            "analyzed clone copies Product without invoking withNewChildren assertion or cloning hidden subplans");
        const auto wrapped = cast<const c::V2CreateTableAsSelectPlan>(analyzed->with_cte_defs({}));
        const auto cte = cast<const c::WithCTE>(wrapped->query());
        check(wrapped->is_analyzed() && wrapped->name() == name && wrapped->children().empty() && cte && cte->plan() == query && cte->cte_defs().empty(),
            "CTE method explicitly wraps only saved query even for an empty definition list and analyzed state");
        const auto rewritten = cast<const c::V2CreateTableAsSelectPlan>(role->with_partitioning({partition({"s", "inner"})}));
        check(!rewritten->resolved() && rewritten->name() == name && rewritten->query() == query && rewritten->write_options() == write_options,
            "partition reference existence uses source case-sensitive nested field resolution");
    }
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"pending"});
    const auto pending = make<c::CreateTableAsSelect>(name, c::V2CreateTablePlan::Transforms{}, unresolved, c::TableSpecification{spec}, write_options, false);
    check(!pending->resolved(), "ordinary unresolved query short-circuits CTAS schema/ref access before analysis");
    const auto hidden_pending = make<c::CreateTableAsSelect>(name, c::V2CreateTablePlan::Transforms{}, unresolved, c::TableSpecification{spec}, write_options, false, true);
    check(hidden_pending->resolved(), "source analyzed empty children and zero partition references do not eagerly read an unresolved saved query schema");
    const auto options = make<c::OptionList>(c::OptionList::Options{{"key", c::UnresolvedAttribute::quoted("pending")}});
    const auto unresolved_spec = make<c::UnresolvedTableSpec>(c::TableSpecBase::Properties{}, std::optional<std::string>{}, options,
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const auto expression_spec = make<c::CreateTableAsSelect>(name, c::V2CreateTablePlan::Transforms{}, query, c::TableSpecification{unresolved_spec}, write_options, false);
    check(expression_spec->resolved() && !unresolved_spec->resolved() && expression_spec->expressions().to_vector() == Exprs{unresolved_spec},
        "CTAS source resolved override depends on children and partition references, not on tableSpec expression resolution");
    rejects([&] { expression_spec->map_expressions([&](const Expr &) -> Expr { return make<c::Literal>(d::Value::INTEGER(1)); }); }, "requires UnresolvedTableSpec");
    const auto nonstruct = make<c::CreateTableAsSelect>(name, c::V2CreateTablePlan::Transforms{partition({"a", "field"})}, query, c::TableSpecification{spec}, write_options, false);
    try { nonstruct->resolved(); throw std::runtime_error("non-struct partition path accepted"); }
    catch (const c::AnalysisException &error) { check(error.condition == "INVALID_FIELD_NAME" && error.sql_state == "42000" && error.parameters.at("path") == "`a`", "non-struct field error retains source condition/parameters"); }
    const auto ambiguous_query = make<TestLeaf>(999, Attrs{a, a});
    const auto ambiguous = make<c::ReplaceTableAsSelect>(name, c::V2CreateTablePlan::Transforms{partition({"a"})}, ambiguous_query, c::TableSpecification{spec}, write_options, false);
    try { ambiguous->resolved(); throw std::runtime_error("ambiguous partition path accepted"); }
    catch (const c::AnalysisException &error) { check(error.condition == "AMBIGUOUS_COLUMN_OR_FIELD" && error.sql_state == "42702" && error.parameters.at("n") == "2", "duplicate query columns report source ambiguity rather than selecting first"); }
}

class ParsedLeafProbe final : public c::LeafParsedStatement {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct c::NodeFactory<ParsedLeafProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access) { return {capture_origin(), c::LeafLike<c::ParsedStatement>::prepare_children(access, {})}; }
public:
    ParsedLeafProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafParsedStatement(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "ParsedLeafProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { return make<ParsedLeafProbe>(); }
    Ptr copy_with_expressions(Exprs) const override { return make<ParsedLeafProbe>(); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
void insert_into_statement_contracts() {
    using Statement = c::InsertIntoStatement;
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER);
    const auto qm = make<c::AttributeReference>("query_metadata", d::LogicalType::INTEGER);
    const auto tm = make<c::AttributeReference>("table_metadata", d::LogicalType::INTEGER);
    const auto query = make<TestLeaf>(1200, Attrs{a}, Attrs{qm});
    const auto table = make<TestLeaf>(1201, Attrs{a}, Attrs{tm});
    const Statement::PartitionSpec partition{{"dynamic", std::nullopt}, {"static", ""}, {"PASSWORD", "secret retained inside Option"}};
    const std::vector<std::string> columns{"a", "a", ""};
    c::Origin declared; declared.line = 42;
    c::Origin foreign; foreign.line = 99;
    const auto statement = c::CurrentOrigin::with_origin(declared, [&] { return make<Statement>(table, partition, columns, query, false, false); });
    check(dynamic_cast<const c::ParsedStatement *>(&*statement) && dynamic_cast<const c::UnaryParsedStatement *>(&*statement) &&
        dynamic_cast<const c::CTEInChildrenMarker *>(&*statement) && statement->table() == table && statement->query() == query && statement->child() == query &&
        statement->partition_spec() == partition && statement->user_specified_cols() == columns && !statement->overwrite() && !statement->if_partition_not_exists() && !statement->by_name() &&
        statement->children().size() == 1 && statement->children()[0] == query && statement->inner_children().empty() && statement->expressions().empty() &&
        statement->output().empty() && !statement->resolved() && statement->metadata_output() == Attrs{qm} && !statement->max_rows(),
        "parsed INSERT preserves seven fields, query-only child/metadata traversal and always-unresolved source roles");
    const auto replacement = make<c::OneRowRelation>();
    const auto rewritten = cast<const Statement>(statement->with_new_children({replacement}));
    check(rewritten->table() == table && rewritten->query() == replacement && rewritten->partition_spec() == partition && rewritten->user_specified_cols() == columns &&
        !rewritten->resolved() && statement->query() == query, "ordinary child replacement changes only query and retains hidden table field");
    const auto wrapped = cast<const Statement>(statement->with_cte_defs({}));
    const auto cte = cast<const c::WithCTE>(wrapped->query());
    check(cte && cte->plan() == query && cte->cte_defs().empty() && wrapped->table() == table && wrapped->partition_spec() == partition,
        "ParsedStatement CTE role wraps only query even when definitions are empty");
    const c::TreeNodeTag<std::string> tag{"insert-clone"};
    statement->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<const Statement>(c::CurrentOrigin::with_origin(foreign, [&] { return statement->clone(); }));
    check(clone != statement && clone->table() == table && clone->query() != query && clone->fast_equals(*statement) && clone->hash_code() == statement->hash_code() &&
        clone->origin().line == declared.line && clone->get_tag_value(tag) == std::optional<std::string>{"kept"},
        "INSERT Product clone preserves unrelated hidden table identity and root origin/tags while cloning query");
    const auto same = make<Statement>(query, Statement::PartitionSpec{}, std::vector<std::string>{}, query, true, true, true);
    const auto same_clone = cast<const Statement>(same->clone());
    check(same_clone->table() != query && same_clone->query() != query && same_clone->table() != same_clone->query() && same_clone->fast_equals(*same),
        "source containsChild membership clones a hidden table equal to query independently from the query Product slot");
    const auto equal_table = query->clone();
    const auto equal = make<Statement>(equal_table, Statement::PartitionSpec{}, std::vector<std::string>{}, query, false, false);
    const auto equal_clone = cast<const Statement>(equal->clone());
    check(equal_table != query && equal_table->fast_equals(*query) && equal_clone->table() != equal_table && equal_clone->query() != query && equal_clone->fast_equals(*equal),
        "containsChild uses structural membership rather than pointer identity for hidden Product plan cloning");
    const auto statics = make<Statement>(table, Statement::PartitionSpec{{"p", ""}}, std::vector<std::string>{}, query, true, true);
    check(statics->if_partition_not_exists() && statics->partition_spec().at("p")->empty(), "Some(empty) is a static partition value, distinct from None");
    rejects([&] { make<Statement>(table, partition, columns, query, false, true); }, "only valid in INSERT OVERWRITE");
    rejects([&] { make<Statement>(table, partition, columns, query, true, true); }, "only valid with static partitions");
    rejects([&] { make<Statement>(table, partition, columns, query, false, false, true); }, "only valid without specified cols");
    check(statement->as_code().find("secret retained inside Option") != std::string::npos && statement->to_json().find("\"dynamic\":null") != std::string::npos &&
        statement->to_json().find("\"static\":\"\"") != std::string::npos,
        "Option[String] map values remain source non-string Product values, with None and Some(empty) distinct in native diagnostics");
    const auto leaf = make<ParsedLeafProbe>();
    check(dynamic_cast<const c::ParsedStatement *>(&*leaf) && leaf->children().empty() && leaf->output().empty() && !leaf->resolved() && leaf->with_cte_defs({}) == leaf,
        "LeafParsedStatement composes the same actual unresolved/empty-output/CTE base without inventing a runnable command");
}

void legacy_view_binding_contracts() {
    using Command = lemo::execution::command::AlterViewSchemaBindingCommand;
    const c::TableIdentifier name("view", "db", "catalog");
    for (const auto mode : {c::ViewSchemaMode::Binding, c::ViewSchemaMode::Compensation, c::ViewSchemaMode::TypeEvolution, c::ViewSchemaMode::Evolution, c::ViewSchemaMode::Unsupported}) {
        const auto plan = make<Command>(name, mode);
        const auto clone = cast<const Command>(plan->clone());
        check(plan->name() == name && plan->view_schema_mode() == mode && plan->children().empty() && plan->expressions().empty() && plan->output().empty() &&
            plan->inner_children().empty() && plan->resolved() && dynamic_cast<const lemo::execution::command::RunnableCommand *>(&*plan) &&
            clone != plan && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() &&
            plan->to_json().find("catalog") != std::string::npos, "view schema-binding command retains all modes and qualified identifier with actual runnable leaf role");
        rejects([&] { plan->run({}); }, "no enabled view catalog consumer");
    }
}

void legacy_analysis_view_contracts() {
    namespace command = lemo::execution::command;
    const c::TableIdentifier name("view", "db", "catalog");
    const auto query = make<c::UnresolvedRelation>(std::vector<std::string>{"not_analyzed"});
    const auto context = make<c::AnalysisContext>();
    const auto functions = context->values().referred_temp_function_names;
    functions->insert("z_function"); functions->insert("a_function");
    const command::CreateViewCommand::UserColumns columns{{"duplicate", std::nullopt}, {"duplicate", ""}, {"", "column comment"}};
    const std::map<std::string, std::string> properties{{"property", "value"}};
    c::Origin declared; declared.line = 43;
    c::Origin foreign; foreign.line = 91;
    const c::TreeNodeTag<std::string> tag{"view-clone"};
    for (const auto type : {c::ViewType::LocalTempView, c::ViewType::GlobalTempView, c::ViewType::PersistedView}) {
        const auto create = c::CurrentOrigin::with_origin(declared, [&] { return make<command::CreateViewCommand>(name, columns, std::optional<std::string>{""}, std::optional<std::string>{""},
            properties, std::optional<std::string>{}, query, true, true, type); });
        check(create->name() == name && create->user_specified_columns() == columns && create->comment() == "" && create->collation() == "" &&
            create->properties() == properties && !create->original_text() && create->plan() == query && create->allow_existing() && create->replace() &&
            create->view_type() == type && create->view_schema_mode() == c::ViewSchemaMode::Unsupported && !create->is_analyzed() && create->referred_temp_functions().empty() &&
            create->children().size() == 1 && create->children()[0] == query && create->inner_children().empty() && create->expressions().empty() && !create->resolved() &&
            create->json_fields().size() == 13 && dynamic_cast<const c::CreateTempView *>(&*create) && dynamic_cast<const command::RunnableCommandRole *>(&*create) &&
            dynamic_cast<const c::AnalysisOnlyCommand *>(&*create) && create->metrics({}).empty(),
            "CreateViewCommand retains thirteen fields/defaults and single-root analysis/runnable/collation roles without premature run checks");
        create->set_tag_value(tag, std::string("unanalyzed"));
        const auto create_clone = cast<const command::CreateViewCommand>(c::CurrentOrigin::with_origin(foreign, [&] { return create->clone(); }));
        check(create_clone->plan() != query && create_clone->fast_equals(*create) && create_clone->hash_code() == create->hash_code() &&
            create_clone->origin().line == declared.line && create_clone->get_tag_value(tag) == std::optional<std::string>{"unanalyzed"},
            "unanalyzed view clone copies current query child while preserving root origin/tags");
        const auto analyzed = cast<const command::CreateViewCommand>(create->mark_as_analyzed(*context));
        check(analyzed->is_analyzed() && analyzed->children().empty() && analyzed->inner_children().size() == 1 && analyzed->inner_children()[0] == query &&
            analyzed->plan() == query && analyzed->resolved() && analyzed->referred_temp_functions() == std::vector<std::string>({"a_function", "z_function"}) &&
            analyzed->user_specified_columns() == columns && analyzed->view_type() == type && create->referred_temp_functions().empty(),
            "view analysis transition snapshots supplied context functions and hides saved query without mutating the declaration");
        analyzed->set_tag_value(tag, std::string("kept"));
        const auto clone = cast<const command::CreateViewCommand>(c::CurrentOrigin::with_origin(foreign, [&] { return analyzed->clone(); }));
        check(clone != analyzed && clone->plan() == query && clone->fast_equals(*analyzed) && clone->hash_code() == analyzed->hash_code() &&
            clone->origin().line == analyzed->origin().line && clone->get_tag_value(tag) == std::optional<std::string>{"kept"},
            "analyzed view clone retains hidden query and root copy context/tags");
        const auto wrapped = cast<const command::CreateViewCommand>(analyzed->with_cte_defs({}));
        const auto cte = cast<const c::WithCTE>(wrapped->plan());
        check(cte && cte->plan() == query && cte->cte_defs().empty() && wrapped->is_analyzed() && wrapped->children().empty() && wrapped->referred_temp_functions() == analyzed->referred_temp_functions(),
            "view CTE copy explicitly wraps saved query in analyzed state and preserves captured function names");
        const auto replacement = make<c::OneRowRelation>();
        const auto copied = cast<const command::CreateViewCommand>(create->with_new_children({replacement}));
        check(copied->plan() == replacement && copied->user_specified_columns() == columns && copied->properties() == properties && copied->view_type() == type,
            "ordinary view child copy changes only query");
        rejects([&] { analyzed->run({}); }, "no enabled view catalog consumer");
        rejects([&] { create->run({}); }, "no enabled view catalog consumer");
    }
    const auto evolution = make<command::CreateViewCommand>(name, columns, std::optional<std::string>{}, std::optional<std::string>{}, properties,
        std::optional<std::string>{"sql"}, query, false, true, c::ViewType::PersistedView, c::ViewSchemaMode::Evolution, true, std::vector<std::string>{"dup", "dup", ""});
    check(evolution->view_schema_mode() == c::ViewSchemaMode::Evolution && evolution->referred_temp_functions() == std::vector<std::string>({"dup", "dup", ""}) &&
        evolution->user_specified_columns() == columns && evolution->children().empty(),
        "view evolution/user-column combinations and explicit function sequences remain declarations until the disabled run boundary");
    const auto alter = make<command::AlterViewAsCommand>(name, "", query);
    check(alter->name() == name && alter->original_text().empty() && alter->query() == query && !alter->is_analyzed() && alter->referred_temp_functions().empty() &&
        alter->json_fields().size() == 5 && !alter->resolved() && alter->children().size() == 1 && alter->expressions().empty() && alter->metrics({}).empty(),
        "ALTER VIEW AS preserves five-field defaults and permits empty original text until runtime validation");
    const auto captured = cast<const command::AlterViewAsCommand>(alter->mark_as_analyzed(*context));
    functions->insert("later_function");
    check(captured->referred_temp_functions() == std::vector<std::string>({"a_function", "z_function"}) && captured->children().empty() && captured->query() == query,
        "later context set changes cannot mutate an analyzed view's function snapshot");
    const auto captured_again = cast<const command::AlterViewAsCommand>(captured->mark_as_analyzed(*context));
    check(captured_again->referred_temp_functions() == std::vector<std::string>({"a_function", "later_function", "z_function"}) &&
        captured->referred_temp_functions() == std::vector<std::string>({"a_function", "z_function"}),
        "repeated markAsAnalyzed copies the actually supplied current metadata rather than retaining stale or ambient state");
    const auto explicit_names = make<command::AlterViewAsCommand>(name, "sql", query, true, std::vector<std::string>{"dup", "dup", ""});
    const auto explicit_clone = cast<const command::AlterViewAsCommand>(explicit_names->clone());
    check(explicit_clone->referred_temp_functions() == explicit_names->referred_temp_functions() && explicit_clone->fast_equals(*explicit_names) && explicit_clone->hash_code() == explicit_names->hash_code(),
        "explicit referred-function sequence preserves duplicates/order/empty slots through Product cloning");
    const auto leaf = make<command::AlterViewSchemaBindingCommand>(name, c::ViewSchemaMode::Binding);
    check(dynamic_cast<const command::RunnableCommandRole *>(&*leaf) && leaf->metrics({}).empty(), "existing runnable leaf retains behavior through the shared stateless interface");
    rejects([&] { captured->run({}); }, "no enabled view catalog consumer");
}
void create_temp_view_using_contracts() {
    namespace source = lemo::execution::datasources;
    const c::TableIdentifier name("view");
    const c::PlanSchema schema{{c::StructField{"column", d::LogicalType::INTEGER, false, c::MetadataBuilder().put("comment", std::string("schema comment")).build(), {}}}};
    const std::map<std::string, std::string> options{{"URL", "hidden endpoint"}, {"normal", "URL inside value"}, {"PASSWORD", "hidden credential"}, {"visible", "kept"}};
    const auto plan = make<source::CreateTempViewUsing>(name, std::optional<c::PlanSchema>{schema}, true, true, "HiVe", options);
    const auto clone = cast<const source::CreateTempViewUsing>(plan->clone());
    check(plan->table_ident() == name && plan->user_specified_schema()->fields == schema.fields && plan->replace() && plan->global() && plan->provider() == "HiVe" &&
        plan->options() == options && plan->children().empty() && plan->expressions().empty() && plan->resolved() && plan->json_fields().size() == 6 &&
        clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(),
        "data-source temp view retains six fields and does not perform Hive/provider checks, lookup or schema inference during construction");
    auto schema_copy = *plan->user_specified_schema(); schema_copy.fields.clear();
    check(plan->user_specified_schema()->fields.size() == 1, "temp-view schema getter cannot mutate owned qualified metadata");
    const auto absent = make<source::CreateTempViewUsing>(name, std::optional<c::PlanSchema>{}, false, false, "", std::map<std::string, std::string>{});
    const auto empty = make<source::CreateTempViewUsing>(name, std::optional<c::PlanSchema>{c::PlanSchema{}}, false, false, "", std::map<std::string, std::string>{});
    check(!absent->user_specified_schema() && empty->user_specified_schema() && empty->user_specified_schema()->fields.empty() && !absent->fast_equals(*empty),
        "None schema differs from Some(empty), and empty provider remains a declaration until runtime");
    const auto display = plan->arg_string(25);
    check(display.find("hidden endpoint") == std::string::npos && display.find("URL inside value") == std::string::npos && display.find("hidden credential") == std::string::npos &&
        display.find("kept") != std::string::npos && display.find("*********(redacted)") != std::string::npos && plan->options() == options,
        "temp-view short diagnostic applies actual SQLConf URL then secret redaction to keys/values without modifying original options");
    ConfScope{}.with_sql_conf({{"spark.sql.redaction.options.regex", ""}}, [&] {
        check(plan->arg_string(25).find("kept") == std::string::npos, "explicit empty redaction pattern redacts every value");
    });
    ConfScope{}.with_sql_conf({{"spark.sql.redaction.options.regex", "custom"}}, [&] {
        rejects([&] { plan->arg_string(25); }, "custom Java redaction regex");
        check(plan->options() == options, "unsupported diagnostic regex does not damage the declaration");
    });
    try { make<source::CreateTempViewUsing>(c::TableIdentifier("v`x", ""), std::optional<c::PlanSchema>{}, false, false, "parquet", options); throw std::runtime_error("qualified temp view accepted"); }
    catch (const c::AnalysisException &error) { check(error.condition == "_LEGACY_ERROR_TEMP_1292" && error.sql_state.empty() && error.parameters.at("tableIdent") == "``.`v``x`", "present-empty database still triggers source structured error with quoted identifier"); }
    rejects([&] { plan->run({}); }, "no enabled data-source view consumer");
}

void scripting_control_description_contracts() {
    const auto shared_names = make<c::ScriptingNameSet>();
    const auto triggers = make<c::ExceptionHandlerTriggers>(shared_names, shared_names);
    triggers->add_unique_condition("mixed");
    check(triggers->conditions() == shared_names && triggers->sql_states() == shared_names && shared_names->contains("MIXED"),
        "handler trigger sets retain source mutable-set sharing rather than copying aliased fields");
    c::Origin where; where.line = 19;
    try { c::CurrentOrigin::with_origin(where, [&] { triggers->add_unique_sql_state("mixed"); }); throw std::runtime_error("duplicate shared trigger accepted"); }
    catch (const c::SqlScriptingException &error) {
        check(error.condition == "INVALID_HANDLER_DECLARATION.DUPLICATE_SQLSTATE_IN_HANDLER_DECLARATION" && error.sql_state == "42K0Q" &&
            error.parameters.at("sqlState") == "MIXED" && error.origin.line == 19 && std::string(error.what()).find("{LINE:19}") != std::string::npos,
            "duplicate trigger diagnostics retain source condition/SQLstate/parameter/line and do not mutate the set");
    }
    check(shared_names->values() == std::set<std::string>{"MIXED"} && !triggers->sql_exception() && !triggers->not_found(),
        "duplicate trigger rejection preserves the exact shared set and unrelated flags");
    triggers->add_unique_sql_exception(); triggers->add_unique_not_found();
    check(triggers->sql_exception() && triggers->not_found(), "trigger metadata permits both flags; parser/runtime combination checks are separate");
    try { triggers->add_unique_sql_exception(); throw std::runtime_error("duplicate SQLEXCEPTION accepted"); }
    catch (const c::SqlScriptingException &error) { check(error.parameters.at("condition") == "SQLEXCEPTION", "duplicate special trigger names follow source spelling"); }
    try { triggers->add_unique_not_found(); throw std::runtime_error("duplicate NOT FOUND accepted"); }
    catch (const c::SqlScriptingException &error) { check(error.parameters.at("condition") == "NOT FOUND", "duplicate NOT FOUND uses condition payload"); }
    rejects([&] { triggers->add_unique_condition(u8"é"); }, "Unicode ROOT uppercase");
    check(shared_names->values() == std::set<std::string>{"MIXED"} && triggers->sql_exception() && triggers->not_found(),
        "rejected special/Unicode triggers preserve the complete prior handler state");
    const auto statement = make<c::SingleStatement>(make<c::OneRowRelation>());
    const auto leave = make<c::LeaveStatement>("label");
    const auto empty_body = make<c::CompoundBody>(Children{}, std::optional<std::string>{"else"}, false);
    const auto conditions = make<c::ScriptingConditions>(c::ScriptingConditions::Values{{"named", "45000"}});
    const auto handler = make<c::ExceptionHandler>(triggers, empty_body, c::ExceptionHandlerType::CONTINUE);
    const auto body = make<c::CompoundBody>(Children{statement, leave}, std::optional<std::string>{"scope"}, true, c::CompoundBody::HandlerRefs{handler}, conditions);
    check(dynamic_cast<const c::Command *>(&*body) && dynamic_cast<const c::CompoundPlanStatement *>(&*body) &&
        body->children().size() == 2 && body->collection() == Children({statement, leave}) && body->handlers() == c::CompoundBody::HandlerRefs{handler} &&
        body->conditions() == conditions && body->is_scope() && body->label() == "scope" && body->expressions().empty() && body->inner_children().empty() && body->output().empty() &&
        body->has_own_pattern(c::TreePattern::COMMAND) && handler->children().size() == 1 && handler->body() == empty_body && !handler->has_own_pattern(c::TreePattern::COMMAND),
        "CompoundBody is the actual single-root Command/scripting composition; handlers/conditions stay hidden Product fields");
    const auto replaced = cast<const c::CompoundBody>(body->with_new_children({statement, make<c::IterateStatement>("next")}));
    check(replaced->handlers().empty() && replaced->conditions() != conditions && replaced->conditions()->values().empty() && replaced->label() == body->label() && replaced->is_scope(),
        "CompoundBody withNewChildren intentionally restores hidden handlers/conditions constructor defaults");
    const c::TreeNodeTag<std::string> tag{"script-control-clone"}; body->set_tag_value(tag, std::string("kept"));
    const auto body_clone = cast<const c::CompoundBody>(body->clone());
    check(body_clone != body && body_clone->fast_equals(*body) && body_clone->hash_code() == body->hash_code() && body_clone->handlers()[0] == handler &&
        body_clone->conditions() != conditions && body_clone->conditions()->values() == conditions->values() && body_clone->get_tag_value(tag) == std::optional<std::string>{"kept"},
        "native Product clone preserves full hidden metadata, copies map values in managed representation and retains tags");
    body_clone->conditions()->put("clone_only", "42000");
    check(!conditions->values().count("clone_only"), "cloned condition-map values are not aliases of the original mutable map");
    const auto default_body = make<c::CompoundBody>(Children{}, std::optional<std::string>{}, false);
    check(default_body->conditions() != empty_body->conditions(), "default mutable condition map is fresh for every body");
    const auto second_triggers = make<c::ExceptionHandlerTriggers>(shared_names, shared_names, true, true);
    const auto other_handler = make<c::ExceptionHandler>(second_triggers, empty_body, c::ExceptionHandlerType::CONTINUE);
    check(!other_handler->fast_equals(*handler), "handler Product equality uses trigger object identity, not equal mutable field content");
    const auto while_statement = make<c::WhileStatement>(statement, body, std::optional<std::string>{""});
    const auto repeat = make<c::RepeatStatement>(statement, body, std::optional<std::string>{});
    const auto loop = make<c::LoopStatement>(body, std::optional<std::string>{"Mixed.Label"});
    const auto for_statement = make<c::ForStatement>(statement, std::optional<std::string>{""}, body, std::optional<std::string>{"for_label"});
    check(while_statement->condition() == statement && while_statement->body() == body && while_statement->label() == "" &&
        repeat->children()[0] == statement && repeat->children()[1] == body && !repeat->label() && loop->child() == body && loop->label() == "Mixed.Label" &&
        for_statement->query() == statement && for_statement->variable_name() == "" && for_statement->body() == body && for_statement->label() == "for_label",
        "while/repeat/loop/for keep exact source child order and optional labels/variable presence without runtime evaluation");
    rejects([&] { while_statement->with_new_children({leave, body}); }, "requires SingleStatement and CompoundBody");
    const auto if_statement = make<c::IfElseStatement>(c::IfElseStatement::Conditions{statement}, c::IfElseStatement::Bodies{body}, empty_body);
    const auto searched = make<c::SearchedCaseStatement>(c::SearchedCaseStatement::Conditions{statement}, c::SearchedCaseStatement::Bodies{body}, empty_body);
    const auto changed_then = make<c::CompoundBody>(Children{}, std::optional<std::string>{"changed then"}, false);
    const auto changed_else = make<c::CompoundBody>(Children{}, std::optional<std::string>{"changed else"}, false);
    const auto rewritten_if = cast<const c::IfElseStatement>(if_statement->with_new_children({statement, changed_then, changed_else}));
    const auto rewritten_search = cast<const c::SearchedCaseStatement>(searched->with_new_children({statement, changed_then, changed_else}));
    check(rewritten_if->else_body() == changed_then && rewritten_if->conditional_bodies()[0] == changed_then &&
        rewritten_search->else_body() == changed_then && rewritten_search->conditional_bodies()[0] == changed_then,
        "fixed Spark source drops the last body before selecting remaining last as else; preserve actual order rather than repairing it");
    const auto if_clone = cast<const c::IfElseStatement>(if_statement->clone());
    const auto searched_clone = cast<const c::SearchedCaseStatement>(searched->clone());
    check(if_clone->else_body()->fast_equals(*empty_body) && searched_clone->else_body()->fast_equals(*empty_body) &&
        if_clone->fast_equals(*if_statement) && searched_clone->fast_equals(*searched), "Product clone bypasses withNewChildren branch-selection logic");
    const auto empty_if = make<c::IfElseStatement>(c::IfElseStatement::Conditions{}, c::IfElseStatement::Bodies{}, empty_body);
    rejects([&] { empty_if->with_new_children({changed_else}); }, "last of empty conditionalBodies");
    const auto one = make<c::Literal>(d::Value::INTEGER(1)), two = make<c::Literal>(d::Value::INTEGER(2));
    const auto simple = make<c::SimpleCaseStatement>(one, Exprs{two}, c::SimpleCaseStatement::Bodies{body}, empty_body);
    check(simple->children().size() == 1 && simple->children()[0] == body && simple->else_body() == empty_body && simple->inner_children().empty() &&
        simple->expressions().to_vector() == Exprs({one, two}), "SIMPLE CASE exposes only bodies as plan children and scalar case/conditions as expressions; else stays hidden");
    const auto simple_clone = cast<const c::SimpleCaseStatement>(simple->clone());
    check(simple_clone->else_body() == empty_body && simple_clone->case_variable_expression() == one && simple_clone->fast_equals(*simple),
        "SIMPLE CASE Product clone retains unrelated hidden else and expression identity");
    const auto alias_else = make<c::SimpleCaseStatement>(one, Exprs{two}, c::SimpleCaseStatement::Bodies{body}, body);
    const auto alias_clone = cast<const c::SimpleCaseStatement>(alias_else->clone());
    check(alias_clone->else_body() != body && alias_clone->else_body() != alias_clone->conditional_bodies()[0] && alias_clone->fast_equals(*alias_else),
        "SIMPLE CASE hidden else equal to a current child is cloned independently under source containsChild membership");
    const auto new_case = make<c::Literal>(d::Value::INTEGER(3));
    const auto mapped_simple = cast<const c::SimpleCaseStatement>(simple->map_expressions([&](const Expr &expression) { return expression == one ? Expr(new_case) : expression; }));
    check(mapped_simple->case_variable_expression() == new_case && mapped_simple->condition_expressions()[0] == two && mapped_simple->else_body() == empty_body,
        "SIMPLE CASE expression rewrite retains plan metadata and slot order");
    rejects([&] { make<c::SimpleCaseStatement>(one, Exprs{}, c::SimpleCaseStatement::Bodies{}, c::PlanningBorrow<const c::CompoundBody>{}); }, "requires nonempty conditions");
    for (const Ptr &plan : {Ptr(handler), Ptr(while_statement), Ptr(repeat), Ptr(loop), Ptr(for_statement), Ptr(if_statement), Ptr(searched), Ptr(simple)}) {
        const auto clone = plan->clone();
        check(dynamic_cast<const c::CompoundPlanStatement *>(&*plan) && plan->output().empty() && plan->fast_equals(*clone) && plan->hash_code() == clone->hash_code() &&
            plan->as_code() == clone->as_code(), "control-statement clone/hash/complete diagnostic preserves actual source Product independently of runtime execution");
    }
}

class DescriptionExternalRunner final : public lemo::execution::command::ExternalCommandRunner {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<DescriptionExternalRunner>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionExternalRunner(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ExternalCommandRunner(access) {}
    mutable int calls = 0;
    std::vector<std::string> execute_command(const std::string &, const c::CaseInsensitiveStringMap &) const override { ++calls; return {}; }
};
void text_command_description_contracts() {
    namespace command = lemo::execution::command;
    using Mode = lemo::execution::ExplainMode;
    const auto input = make<c::UnresolvedRelation>(std::vector<std::string>{"supervised"});
    const auto replacement = make<c::OneRowRelation>();
    const c::TreeNodeTag<std::string> tag{"text-command-clone"};
    c::Origin declared; declared.line = 29;
    for (const auto mode : {Mode::Simple, Mode::Extended, Mode::Codegen, Mode::Cost, Mode::Formatted}) {
        const auto plan = c::CurrentOrigin::with_origin(declared, [&] { return make<command::ExplainCommand>(input, mode); });
        plan->set_tag_value(tag, std::string("kept"));
        const auto output = plan->output();
        check(plan->logical_plan() == input && plan->mode() == mode && plan->resolved() && plan->children().empty() &&
            plan->inner_children().empty() && plan->expressions().empty() && output.size() == 1 && output[0]->name() == "plan" &&
            output[0]->nullable() && output[0]->data_type() == duckdb::LogicalType::VARCHAR && plan->output()[0] == output[0] &&
            plan->has_own_pattern(c::TreePattern::COMMAND) && plan->stats({}) == c::Statistics::dummy(),
            "Explain is a supervising command leaf; unresolved hidden plan does not block LP resolution");
        check(lemo::execution::explain_mode_from_string(lemo::execution::explain_mode_name(mode)) == mode &&
            plan->as_code().find(lemo::execution::explain_mode_name(mode)) != std::string::npos &&
            plan->to_json().find("supervised") != std::string::npos, "all five modes and hidden plan enter full Product diagnostics");
        const auto clone = cast<const command::ExplainCommand>(plan->clone());
        check(clone && clone->logical_plan() == input && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() &&
            clone->origin().line == declared.line && clone->get_tag_value(tag) == "kept" && clone->output()[0]->expr_id() != output[0]->expr_id(),
            "Explain clone preserves hidden plan identity/tags/origin and rebuilds non-Product output attributes");
        const auto transformed = cast<const command::ExplainCommand>(plan->with_transformed_supervised_plan([&](const Ptr &value) {
            check(value == input, "supervising transform receives exact hidden plan"); return replacement;
        }));
        check(transformed && transformed->logical_plan() == replacement && transformed->mode() == mode &&
            !transformed->fast_equals(*plan), "supervising transform changes only the hidden plan Product field");
        rejects([&] { plan->run({}); }, "no installed text result backend");
    }
    check(lemo::execution::explain_mode_from_string("ExTeNdEd") == Mode::Extended, "source explain ASCII keyword case folding");
    rejects([] { lemo::execution::explain_mode_from_string("unknown"); }, "Unknown explain mode");
    const auto runner = make<DescriptionExternalRunner>();
    const std::map<std::string, std::string> options{{"PaTh", "Case/Path"}, {"empty", ""}};
    const auto external = make<command::ExternalCommandExecutor>(runner, "opaque\ncommand", options);
    check(external->runner() == runner && external->command() == "opaque\ncommand" && external->options() == options &&
        external->output()[0]->name() == "command_output" && external->output()[0]->nullable() &&
        external->output()[0]->expr_id() != external->output()[0]->expr_id() && external->children().empty() &&
        external->expressions().empty() && external->resolved(), "external command keeps case-sensitive options and fresh def output identity");
    const auto clone = external->clone();
    check(clone->fast_equals(*external) && clone->hash_code() == external->hash_code() &&
        external->as_code().find("Case/Path") != std::string::npos && external->to_json().find("runnerIdentity") != std::string::npos &&
        !external->fast_equals(*make<command::ExternalCommandExecutor>(make<DescriptionExternalRunner>(), external->command(), options)) &&
        !external->fast_equals(*make<command::ExternalCommandExecutor>(runner, external->command(), std::map<std::string, std::string>{{"path", "Case/Path"}, {"empty", ""}})),
        "external Product compares actual runner identity and original options, and diagnoses every field");
    rejects([&] { external->run({}); }, "no installed text result backend");
    check(runner->calls == 0, "description refusal occurs before external plugin execution");
}

void unresolved_data_source_description_contracts() {
    using Source = c::UnresolvedDataSource;
    const auto metadata = c::MetadataBuilder().put("note", std::string("source\nmetadata")).build();
    const auto nested_type = duckdb::LogicalType::STRUCT({{"native", duckdb::LogicalType::INTEGER}});
    const auto facts = c::TypeAnnotations::struct_type(nested_type, {{"native", duckdb::LogicalType::INTEGER, false, metadata}});
    c::PlanSchema schema{{{"duplicate", nested_type, false, metadata, facts}, {"duplicate", duckdb::LogicalType::VARCHAR, true, {}}}};
    const auto original_schema = schema;
    const std::vector<std::string> paths{"first\npath", "", "first\npath"};
    const c::CaseInsensitiveStringMap options({{"PaTh", "conflicting/path"}, {"custom", "OpaqueCase"}});
    c::Origin where; where.line = 51;
    const auto plan = c::CurrentOrigin::with_origin(where, [&] { return make<Source>("hive", std::optional<c::PlanSchema>(schema), options, false, paths); });
    schema.fields[0].name = "caller-mutated";
    check(plan->format() == "hive" && plan->user_specified_schema()->fields == original_schema.fields &&
        plan->options().as_case_sensitive_map() == options.as_case_sensitive_map() && plan->options().get("PATH") == "conflicting/path" &&
        plan->paths() == paths && !plan->is_streaming() && !plan->resolved() && plan->output().empty() &&
        plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty(),
        "unresolved source owns five declarations; provider/path/schema policies are deferred to actual analysis");
    const auto expected = "UnresolvedDataSource format: hive, isStreaming: false, paths: 3 provided";
    check(plan->to_string() == expected && plan->simple_string(0) == expected && plan->simple_string(1000) == expected &&
        plan->as_code().find("OpaqueCase") != std::string::npos && plan->to_json().find("containsNull") != std::string::npos &&
        plan->to_json().find("source\\u000ametadata") != std::string::npos && plan->to_json().find("first\\u000apath") != std::string::npos,
        "source simpleString reports only count while native full Product diagnostics retain schema annotations/options/paths");
    const c::TreeNodeTag<std::string> tag{"unresolved-source-clone"}; plan->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<const Source>(plan->clone());
    check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->origin().line == where.line &&
        clone->get_tag_value(tag) == "kept" && clone->as_code() == plan->as_code(), "source leaf clone preserves all Product fields and Origin/tags");
    const auto absent = make<Source>("", std::optional<c::PlanSchema>{}, c::CaseInsensitiveStringMap{}, false, std::vector<std::string>{});
    const auto empty = make<Source>("", std::optional<c::PlanSchema>(c::PlanSchema{}), c::CaseInsensitiveStringMap{}, false, std::vector<std::string>{});
    check(!absent->user_specified_schema() && empty->user_specified_schema() && empty->user_specified_schema()->fields.empty() &&
        !absent->fast_equals(*empty) && absent->simple_string() == "UnresolvedDataSource format: , isStreaming: false, paths: 0 provided",
        "None schema is distinct from Some(empty), empty format/paths remain legal declarations");
    const auto equivalent = make<Source>("hive", std::optional<c::PlanSchema>(original_schema),
        c::CaseInsensitiveStringMap({{"path", "conflicting/path"}, {"CUSTOM", "OpaqueCase"}}), false, paths);
    check(plan->fast_equals(*equivalent) && plan->hash_code() == equivalent->hash_code() &&
        !plan->fast_equals(*make<Source>("parquet", std::optional<c::PlanSchema>(original_schema), options, false, paths)) &&
        !plan->fast_equals(*make<Source>("hive", std::optional<c::PlanSchema>(original_schema), options, false, std::vector<std::string>{""})),
        "folded options equality and format/ordered duplicate paths participate in Product identity");
    rejects([&] { make<Source>("parquet", std::optional<c::PlanSchema>{}, c::CaseInsensitiveStringMap{}, true, paths); }, "streaming UnresolvedDataSource");
}

c::PlanningBorrow<const c::LocalRelationData> partition_identity_data(const lemo::NativePlanningConnection &owner, const std::string &sql) {
    auto result = owner.get()->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
    std::vector<std::reference_wrapper<duckdb::DataChunk>> references;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    for (auto &chunk : chunks) references.emplace_back(*chunk);
    return lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(owner, result->GetTypes(), references));
}
void v2_partition_description_contracts() {
    using Spec = c::UnresolvedPartitionSpec;
    using Resolved = c::ResolvedPartitionSpec;
    using Parts = c::partition_command_detail::Parts;
    const auto unresolved = make<Spec>(Spec::Spec{{"B", "raw"}, {"a", ""}}, std::optional<std::string>{""});
    const auto no_location = make<Spec>(unresolved->spec());
    check(!unresolved->resolved() && unresolved->children().empty() && unresolved->location() && unresolved->location()->empty() &&
        !no_location->location() && !no_location->fast_equals(*unresolved), "partition expression retains case-sensitive raw values and None/Some(empty) location");
    rejects([&] { unresolved->data_type(); }, "PartitionSpec.dataType should not be called");
    rejects([&] { unresolved->nullable(); }, "PartitionSpec.nullable should not be called");
    auto database = std::make_shared<duckdb::DuckDB>(nullptr);
    auto owner = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(*database));
    const auto identity = partition_identity_data(owner, "VALUES (7::INTEGER, NULL::VARCHAR)");
    const auto equal_identity = partition_identity_data(owner, "VALUES (7::INTEGER, NULL::VARCHAR)");
    const auto different_identity = partition_identity_data(owner, "VALUES (8::INTEGER, NULL::VARCHAR)");
    const std::vector<std::string> names{"a", "a"};
    const auto resolved = make<Resolved>(names, identity);
    const auto equal_spec = make<Resolved>(names, equal_identity);
    const auto different_spec = make<Resolved>(names, different_identity);
    check(resolved->resolved() && resolved->ident() == identity && resolved->names() == names && !resolved->location() &&
        resolved->fast_equals(*equal_spec) && resolved->hash_code() == equal_spec->hash_code() &&
        !resolved->fast_equals(*different_spec) && resolved->hash_code() == different_spec->hash_code(),
        "partition native identity uses exact existing batch equality, never shape/hash-only equality");
    check(make<Resolved>(std::vector<std::string>{}, identity)->resolved(), "source descriptor adds no name/value arity validation");
    rejects([&] { make<Resolved>(names, partition_identity_data(owner, "SELECT 1 WHERE false")); }, "exactly one record");
    rejects([&] { make<Resolved>(names, partition_identity_data(owner, "VALUES (1), (2)")); }, "exactly one record");
    rejects([&] { resolved->data_type(); }, "PartitionSpec.dataType should not be called");
    rejects([&] { resolved->nullable(); }, "PartitionSpec.nullable should not be called");
    const auto expression_clone = cast<const Resolved>(resolved->clone());
    check(expression_clone && expression_clone->ident() == identity && expression_clone->fast_equals(*resolved), "partition expression clone shares immutable native identity");
    const auto table = make<c::OneRowRelation>();
    const auto replacement = make<c::Range>(0, 3, 1, 1);
    const auto show_table = make<c::ShowTablePartition>(table, unresolved);
    const auto add = make<c::AddPartitions>(table, Parts{unresolved, resolved, unresolved}, true);
    const auto drop = make<c::DropPartitions>(table, Parts{resolved, resolved}, true, true);
    const auto rename = make<c::RenamePartitions>(table, unresolved, resolved);
    const auto truncate = make<c::TruncatePartition>(table, resolved);
    const auto show = make<c::ShowPartitions>(table, std::optional<c::PartitionSpec::Ref>{unresolved});
    const auto show_all = make<c::ShowPartitions>(table, std::optional<c::PartitionSpec::Ref>{});
    check(show_table->output().size() == 4 && show_table->output()[0]->name() == "namespace" &&
        show_table->output()[1]->name() == "tableName" && show_table->output()[2]->data_type() == duckdb::LogicalType::BOOLEAN &&
        !show_table->output()[3]->nullable() && show_table->expressions().size() == 5 && show_table->expressions()[0] == unresolved,
        "ShowTablePartition uses ShowTablesUtils default output after its spec Product expression");
    check(add->if_not_exists() && add->parts() == Parts({unresolved, resolved, unresolved}) &&
        drop->if_exists() && drop->purge() && drop->parts() == Parts({resolved, resolved}) && rename->from() == unresolved && rename->to() == resolved &&
        !add->allow_partial_partition_spec() && !drop->allow_partial_partition_spec() && !rename->allow_partial_partition_spec() &&
        !show_table->allow_partial_partition_spec() && truncate->allow_partial_partition_spec() && show->allow_partial_partition_spec(),
        "partition fields preserve repeated specs, flags and exactly the source partial-spec allowances");
    check(show->output().size() == 1 && show->output()[0]->name() == "partition" && !show->output()[0]->nullable() &&
        show->pattern() && *show->pattern() == unresolved && !show_all->pattern() && show_all->resolved() &&
        !show->resolved() && !add->resolved() && !rename->resolved() && truncate->resolved() && drop->resolved(),
        "optional pattern and expression resolution remain separate from resolved table child");
    check(make<c::AddPartitions>(table, Parts{}, false)->resolved() && make<c::DropPartitions>(table, Parts{}, false, false)->resolved() &&
        make<c::ShowTablePartition>(table, resolved, c::LogicalPlan::Attributes{})->output().empty() &&
        make<c::ShowPartitions>(table, std::optional<c::PartitionSpec::Ref>{}, c::LogicalPlan::Attributes{})->output().empty(),
        "source allows empty parts and caller-supplied empty output sequences");
    const c::TreeNodeTag<std::string> tag{"partition-command-clone"};
    for (const Ptr &plan : {Ptr(show_table), Ptr(add), Ptr(drop), Ptr(rename), Ptr(truncate), Ptr(show), Ptr(show_all)}) {
        plan->set_tag_value(tag, std::string("kept"));
        const auto typed = dynamic_cast<const c::V2PartitionCommand *>(&*plan);
        check(typed && typed->table() == table && plan->children().size() == 1 && plan->inner_children().empty() &&
            plan->has_own_pattern(c::TreePattern::COMMAND) && plan->stats({}) == c::Statistics::dummy(), "real UnaryCommand family and table child contracts");
        const auto clone = plan->clone();
        const auto copied = plan->with_new_children({replacement});
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "kept" &&
            copied->children()[0] == replacement && copied->with_new_children({table})->fast_equals(*plan) &&
            !copied->with_new_children({make<c::UnresolvedRelation>(std::vector<std::string>{"unresolved"})})->resolved() &&
            plan->to_json().find("table") != std::string::npos, "partition copy/clone keeps all Product values/output identities and propagates child resolution");
    }
    const auto rewritten_add = cast<const c::AddPartitions>(add->map_expressions([&](const c::Expression::Ptr &expression) {
        return cast<const c::PartitionSpec>(expression) ? c::Expression::Ptr(resolved) : expression;
    }));
    check(rewritten_add && rewritten_add->resolved() && rewritten_add->parts() == Parts({resolved, resolved, resolved}) && rewritten_add->if_not_exists(),
        "partition expression rewrite changes resolution and retains declaration flags");
    const auto renamed_show = cast<const c::ShowTablePartition>(show_table->map_expressions([&](const c::Expression::Ptr &expression) {
        if (const auto attribute = cast<const c::Attribute>(expression)) return c::Expression::Ptr(attribute->with_name("renamed"));
        return c::Expression::Ptr(resolved);
    }));
    Attrs expected_show_output;
    for (const auto &attribute : show_table->output()) expected_show_output.push_back(attribute->with_name("renamed"));
    check(renamed_show && renamed_show->resolved() && renamed_show->partition_spec() == resolved &&
        same_attrs(renamed_show->output(), expected_show_output), "spec and every output expression slot rewrite in Product order");
    rejects([&] { add->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(duckdb::Value::INTEGER(1)); }); }, "must be PartitionSpec");
}

void merge_rows_description_contracts() {
    using Merge = c::MergeRows;
    const auto truth = make<c::Literal>(duckdb::Value::BOOLEAN(true));
    const auto falsehood = make<c::Literal>(duckdb::Value::BOOLEAN(false));
    c::LogicalPlan::Attributes attrs;
    c::Expression::Children values;
    for (size_t i = 0; i < 26; ++i) {
        const auto attr = make<c::AttributeReference>("merge_field_" + std::to_string(i), duckdb::LogicalType::INTEGER, false);
        attrs.push_back(attr); values.push_back(attr);
    }
    const auto upper_row = make<c::AttributeReference>("__ROW_ID", duckdb::LogicalType::BIGINT, false);
    const auto exact_row = make<c::AttributeReference>("__row_id", duckdb::LogicalType::BIGINT, false);
    auto input_attrs = attrs; input_attrs.push_back(upper_row); input_attrs.push_back(exact_row);
    const auto child = make<c::LocalRelation>(input_attrs);
    const auto keep = make<Merge::Keep>(truth, values);
    const auto discard = make<Merge::Discard>(falsehood);
    const auto split = make<Merge::Split>(truth, c::Expression::Children{attrs[0]}, c::Expression::Children{attrs[1]});
    const auto other_boundary = make<Merge::Split>(truth, c::Expression::Children{attrs[0], attrs[1]}, c::Expression::Children{});
    check(keep->children().size() == 27 && keep->outputs().size() == 1 && discard->outputs().empty() &&
        split->children().size() == 3 && split->outputs().size() == 2 && !split->fast_equals(*other_boundary) &&
        split->as_code() != other_boundary->as_code(), "instruction full Product preserves condition, output groups and Split boundaries");
    check(keep->as_code().find("merge_field_25") != std::string::npos && keep->to_json().find("merge_field_25") != std::string::npos &&
        split->to_json().find("otherOutput") != std::string::npos && discard->to_json().find("condition") != std::string::npos,
        "instruction code/JSON is not a maxFields=25 rendering or count-only surrogate");
    const auto produced = make<c::AttributeReference>("new_merge_output", duckdb::LogicalType::INTEGER, false);
    auto output = attrs; output.push_back(produced);
    const auto plan = make<Merge>(truth, falsehood, Merge::Instructions{keep}, Merge::Instructions{discard}, Merge::Instructions{split}, true, output, child);
    check(plan->instructions() == Merge::Instructions({keep, discard, split}) && plan->outputs().size() == 3 &&
        plan->produced_attributes().contains(*produced) && !plan->references().contains(*produced) &&
        plan->references().contains(*upper_row) && !plan->references().contains(*exact_row) && plan->references().contains(*attrs.back()),
        "three ordered instruction groups, produced attributes and first resolver row ID preserve source references");
    check(plan->as_code().find("merge_field_25") != std::string::npos && plan->to_json().find("notMatchedBySourceInstructions") != std::string::npos &&
        plan->to_json().find("new_merge_output") != std::string::npos && plan->simple_string(1).find("merge_field_25") == std::string::npos,
        "complete eight-field native Product diagnostics are separate from source truncated simpleString");
    const auto clone = plan->clone();
    check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(), "MergeRows full Product clone preserves diagnostic content");
    const auto moved_groups = make<Merge>(truth, falsehood, Merge::Instructions{keep, discard}, Merge::Instructions{}, Merge::Instructions{split}, true, output, child);
    check(!moved_groups->fast_equals(*plan) && moved_groups->as_code() != plan->as_code(), "instruction group boundaries enter identity and full diagnostics");
    const auto sensitive = ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] {
        return make<Merge>(truth, falsehood, Merge::Instructions{}, Merge::Instructions{}, Merge::Instructions{}, true, c::LogicalPlan::Attributes{}, child);
    });
    check(sensitive->options().case_sensitive && sensitive->references().contains(*exact_row) && !sensitive->references().contains(*upper_row),
        "source default constructor captures current query case-sensitive policy instead of hardcoded false");
    const auto explicit_insensitive = ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] {
        return make<Merge>(truth, falsehood, Merge::Instructions{}, Merge::Instructions{}, Merge::Instructions{}, true, c::LogicalPlan::Attributes{}, child, Merge::Options{false});
    });
    check(!explicit_insensitive->options().case_sensitive && explicit_insensitive->references().contains(*upper_row), "explicit caller policy remains independently available");
    const auto unicode_row = make<c::AttributeReference>(u8"__row_ıd", duckdb::LogicalType::BIGINT, false);
    const auto unicode_child = make<c::LocalRelation>(c::LogicalPlan::Attributes{unicode_row});
    const auto unicode_merge = make<Merge>(truth, falsehood, Merge::Instructions{}, Merge::Instructions{}, Merge::Instructions{}, true,
        c::LogicalPlan::Attributes{}, unicode_child, Merge::Options{false});
    rejects([&] { unicode_merge->references(); }, "Unicode row-ID case comparison");
    const auto unchecked_unicode = make<Merge>(truth, falsehood, Merge::Instructions{}, Merge::Instructions{}, Merge::Instructions{}, false,
        c::LogicalPlan::Attributes{}, unicode_child, Merge::Options{false});
    check(unchecked_unicode->references().empty(), "disabled cardinality does not perform an unnecessary Unicode resolver check");
    const auto no_row = cast<const Merge>(plan->with_new_children({make<c::OneRowRelation>()}));
    rejects([&] { no_row->references(); }, "Cannot find row ID attr");
}

class AsOfResolutionProbe final : public c::LeafExpression {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct c::NodeFactory<AsOfResolutionProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access) { return {capture_origin(), prepare_children(access, {})}; }
public:
    AsOfResolutionProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExpression(access, std::move(args.origin), std::move(args.children)), calls_(std::tuple<int>{0}) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); calls_.Trace(visitor); }
    bool resolved() const override { ++calls_.get<0>(); return true; }
    int calls() const { return calls_.get<0>(); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "AsOfResolutionProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("probe leaf"); return make<AsOfResolutionProbe>(); }
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    mutable c::PlanningFields<int> calls_;
};
void lateral_asof_description_contracts() {
    const auto left_attr = make<c::AttributeReference>("lateral_left", duckdb::LogicalType::INTEGER, false);
    const auto right_attr = make<c::AttributeReference>("lateral_right", duckdb::LogicalType::INTEGER, false);
    const auto left = make<c::LocalRelation>(Attrs{left_attr});
    const auto right = make<c::LocalRelation>(Attrs{right_attr});
    const auto truth = make<c::Literal>(duckdb::Value::BOOLEAN(true));
    const auto order = make<c::Literal>(duckdb::Value::INTEGER(17));
    const auto probe = make<AsOfResolutionProbe>();
    const auto asof = make<c::AsOfJoin>(left, right, probe, std::optional<Expr>{truth}, make<c::LeftOuter>(), order, std::optional<Expr>{truth});
    check(asof->resolved() && asof->resolved() && probe->calls() == 1 && asof->duplicate_resolved() && asof->expressions().size() == 4 &&
        asof->output()[1]->nullable() && asof->output()[1]->expr_id() == right_attr->expr_id() && !right_attr->nullable(),
        "AsOf source lazy resolved evaluates once, exposes all expression fields and relaxes only right output");
    const auto cloned_asof = cast<const c::AsOfJoin>(asof->clone());
    check(cloned_asof && cloned_asof->resolved() && probe->calls() == 2 && cloned_asof->fast_equals(*asof) &&
        cloned_asof->hash_code() == asof->hash_code() && cloned_asof->as_code() == asof->as_code(), "AsOf clone resets derived resolution cache and retains seven Product fields");
    check(asof->to_json().find("orderExpression") != std::string::npos && asof->to_json().find("toleranceAssertion") != std::string::npos &&
        asof->as_code().find("17") != std::string::npos && asof->arg_string(25).find("17") == std::string::npos,
        "AsOf full code/JSON retains order/assertion while source stringArgs intentionally omits them");
    c::Expression::Children outer, joins;
    for (size_t i = 0; i < 26; ++i) {
        outer.push_back(make<c::AttributeReference>("lateral_outer_" + std::to_string(i), duckdb::LogicalType::INTEGER, false));
        joins.push_back(make<c::Literal>(duckdb::Value::BOOLEAN(true)));
    }
    auto process_id = c::ExprId::current_process_id(); process_id[0] ^= 0xff;
    const c::ExprId id{7654321, process_id};
    const auto hint = std::make_shared<const c::HintInfo>(c::HintInfo{c::BROADCAST});
    const auto lateral_subquery = make<c::LateralSubquery>(right, outer, id, joins, hint);
    const auto lateral = make<c::LateralJoin>(left, lateral_subquery, make<c::LeftOuter>(), std::optional<Expr>{truth});
    check(lateral->children().size() == 1 && lateral->child() == left && lateral->right() == lateral_subquery && lateral->expressions().size() == 2 &&
        lateral->children_resolved() && lateral->resolved() && lateral->produced_attributes().contains(*right_attr) &&
        lateral->output()[1]->nullable() && !lateral->all_attributes()[1]->nullable(), "Lateral right is an expression-held plan; output vs allAttributes preserve outer join semantics");
    check(lateral->as_code().find("lateral_outer_25") != std::string::npos && lateral->as_code().find("lateral_right") != std::string::npos &&
        lateral->to_json().find("\"plan\"") != std::string::npos && lateral->to_json().find("LocalRelation") != std::string::npos &&
        lateral_subquery->as_code().find("7654321") != std::string::npos && lateral_subquery->to_json().find("processId") != std::string::npos &&
        lateral_subquery->to_json().find("joinCond") != std::string::npos && lateral_subquery->to_json().find("broadcast") != std::string::npos,
        "full Lateral/Subquery Product diagnostics retain held plan, nontruncated expressions, complete ExprId and hint");
    const auto clone = lateral->clone();
    check(clone->fast_equals(*lateral) && clone->hash_code() == lateral->hash_code() && clone->as_code() == lateral->as_code(), "Lateral clone retains the held expression Product");
    const auto canonical = cast<const c::LateralSubquery>(lateral_subquery->canonicalized());
    check(canonical && canonical->expr_id().id == 0 && !canonical->hint() && canonical->outer_attrs().size() == 26 && canonical->join_cond().size() == 26,
        "source lateral canonicalization normalizes held plan/expressions/id and removes hint");
}

class ResolvedDescriptionCatalog final : public c::CatalogPlugin, public c::TableCatalog {
    struct GCArgs {};
    friend struct c::NodeFactory<ResolvedDescriptionCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    ResolvedDescriptionCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); TableCatalog::Trace(visitor); }
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("description catalog initialization forbidden"); }
    std::string name() const override { return "catalog.a"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_tables(const std::vector<std::string> &) const override { throw std::logic_error("description catalog listing forbidden"); }
    TablePtr load_table(const c::Identifier &) const override { throw std::logic_error("description catalog loading forbidden"); }
    TablePtr alter_table(const c::Identifier &, const std::vector<c::TableChange::Ptr> &) const override { throw std::logic_error("description catalog mutation forbidden"); }
    bool drop_table(const c::Identifier &) const override { throw std::logic_error("description catalog mutation forbidden"); }
    void rename_table(const c::Identifier &, const c::Identifier &) const override { throw std::logic_error("description catalog mutation forbidden"); }
};
class ResolvedDescriptionTable final : public c::Table {
    using StoredColumns = std::vector<cppgc::Member<const c::Column>>;
    struct GCArgs { std::tuple<StoredColumns, int> fields; };
    friend struct c::NodeFactory<ResolvedDescriptionTable>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, const std::vector<c::Column::Ptr> &columns) {
        StoredColumns stored; for (const auto &column : columns) stored.push_back(access.member(column)); return {{std::move(stored), 0}};
    }
public:
    ResolvedDescriptionTable(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); fields_.Trace(visitor); }
    std::string name() const override { return "opaque table"; }
    c::PlanSchema schema() const override { throw std::logic_error("factory must use V2 columns rather than schema"); }
    std::vector<c::Column::Ptr> columns() const override {
        ++fields_.get<1>(); auto access = c::CurrentAccess::get(); return c::FieldRead<StoredColumns>::read(access, fields_.get<0>());
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
    int column_reads() const { return fields_.get<1>(); }
private:
    mutable c::PlanningFields<StoredColumns, int> fields_;
};
void resolved_table_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto catalog = make<ResolvedDescriptionCatalog>();
    const auto identifier = c::Identifier::of({"", "a.b"}, "t`x");
    const auto literal = make<c::connector::LiteralValue>(d::Value::INTEGER(42), c::AnnotatedType(d::LogicalType::INTEGER));
    const auto defaults = make<c::ColumnDefaultValue>("must_not_be_evaluated()", literal);
    const auto first = c::Column::create(access, "duplicate", c::AnnotatedType(d::LogicalType::INTEGER), false,
        std::optional<std::string>{"new comment"}, defaults, std::optional<std::string>{R"({"comment":"old comment","CURRENT_DEFAULT":"old","custom":true})"});
    const auto nested_type = d::LogicalType::STRUCT({{"inner", d::LogicalType::VARCHAR}});
    const auto annotation = c::TypeAnnotations::struct_type(nested_type, {{"inner", d::LogicalType::VARCHAR, false, {}}});
    const auto second = c::Column::create(access, "duplicate", c::AnnotatedType(nested_type, annotation), true);
    const auto table = make<ResolvedDescriptionTable>(std::vector<c::Column::Ptr>{first, second});
    c::Origin where; where.line = 61;
    const auto node = c::CurrentOrigin::with_origin(where, [&] { return c::ResolvedTable::create(access, catalog, identifier, table); });
    check(table->column_reads() == 1 && node->catalog() == catalog && node->table() == table && node->identifier() != identifier &&
        node->identifier()->equals(*identifier) && node->output_attributes().size() == 2 && node->output_attributes()[0]->qualifier().empty(),
        "ResolvedTable factory consumes V2 columns once, owns identifier values and retains service identities");
    const auto attrs = node->output_attributes();
    check(attrs[0]->name() == "duplicate" && !attrs[0]->nullable() && attrs[0]->metadata().get<std::string>("comment") == "new comment" &&
        attrs[0]->metadata().get<std::string>("CURRENT_DEFAULT") == "must_not_be_evaluated()" &&
        attrs[0]->metadata().get<std::string>("EXISTS_DEFAULT") == "42" && attrs[0]->metadata().get<bool>("custom") &&
        c::same_type_annotations(attrs[1]->type_annotations(), annotation), "factory preserves source column comments/default facts/custom metadata/nested annotation without SQL evaluation");
    const std::vector<std::string> qualifier{"catalog.a", "", "a.b", "t`x"};
    check(node->name() == "`catalog.a`.``.`a.b`.`t``x`" && node->output()[0]->qualifier() == qualifier &&
        node->output()[0]->expr_id() == attrs[0]->expr_id() && node->children().empty() && node->expressions().size() == 2 &&
        node->resolved() && node->stats({}) == c::Statistics::dummy(), "resolved leaf qualifier/name/output/expressions and dummy stats match source");
    const c::TreeNodeTag<std::string> tag{"resolved-table-clone"}; node->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<const c::ResolvedTable>(node->clone());
    check(clone && clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->catalog() == catalog && clone->table() == table &&
        clone->get_tag_value(tag) == "kept" && clone->origin().line == where.line && table->column_reads() == 1 &&
        node->as_code().find("duplicate") != std::string::npos && node->to_json().find("namespace") != std::string::npos,
        "raw Product cloning does not reload provider columns and retains complete native declaration diagnostics");
    const auto empty_table = make<ResolvedDescriptionTable>(std::vector<c::Column::Ptr>{});
    const auto empty = c::ResolvedTable::create(access, catalog, identifier, empty_table);
    check(empty->output().empty() && empty->resolved() && empty_table->column_reads() == 1, "source factory accepts empty columns");
    const auto malformed = c::Column::create(access, "bad", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, std::optional<std::string>{"not JSON"});
    rejects([&] { c::ResolvedTable::create(access, catalog, identifier, make<ResolvedDescriptionTable>(std::vector<c::Column::Ptr>{malformed})); }, "invalid metadata column JSON");
    rejects([&] { c::ResolvedTable::create(access, c::PlanningBorrow<const c::TableCatalog>{}, identifier, table); }, "ResolvedTable dependency");
    check(table->column_reads() == 1, "invalid factory dependencies fail before provider callbacks");
    const auto raw_char = c::Column::create(access, "unqualified_char", c::AnnotatedType(d::LogicalType(d::LogicalTypeId::CHAR)), true);
    rejects([&] { c::ResolvedTable::create(access, catalog, identifier, make<ResolvedDescriptionTable>(std::vector<c::Column::Ptr>{raw_char})); }, "source CHAR length metadata conversion");
}

class DescriptionBatchWrite final : public c::connector::BatchWrite {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionBatchWrite>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionBatchWrite(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : BatchWrite(access) {}
    mutable int calls = 0;
    std::shared_ptr<lemo::connector::DataWriterFactory> create_batch_writer_factory(c::connector::PhysicalWriteInfo::Ptr) const override { ++calls; throw std::logic_error("description cannot create writer factory"); }
    bool use_commit_coordinator() const override { ++calls; return true; }
    void on_data_writer_commit(std::shared_ptr<lemo::connector::WriterCommitMessage>) const override { ++calls; throw std::logic_error("description cannot commit writer"); }
    void commit(lemo::connector::WriterCommitMessageArray::Ptr) const override { ++calls; throw std::logic_error("description cannot commit"); }
    void abort(lemo::connector::WriterCommitMessageArray::Ptr) const override { ++calls; throw std::logic_error("description cannot abort"); }
};
class DescriptionCustomMetric final : public c::connector::CustomMetric {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionCustomMetric>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionCustomMetric(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CustomMetric(access) {}
    mutable int calls = 0;
    std::string name() const override { ++calls; return "opaque metric"; }
    std::string description() const override { ++calls; return "opaque metric description"; }
    std::string aggregate_task_metrics(const std::vector<int64_t> &) const override { ++calls; throw std::logic_error("description cannot aggregate metrics"); }
};
void write_v2_description_contracts() {
    using Write = lemo::execution::datasources::v2::WriteToDataSourceV2;
    auto access = c::CurrentAccess::get();
    const auto query = make<c::OneRowRelation>();
    const auto writer = make<DescriptionBatchWrite>();
    const auto first = make<DescriptionCustomMetric>(), second = make<DescriptionCustomMetric>();
    const std::vector<c::PlanningBorrow<const c::connector::CustomMetric>> metrics{first, second, first};
    const auto table = make<ResolvedDescriptionTable>(std::vector<c::Column::Ptr>{});
    const auto relation = make<c::DataSourceV2Relation>(table, c::LogicalPlan::Attributes{});
    c::Origin origin; origin.line = 85;
    const auto node = c::CurrentOrigin::with_origin(origin, [&] { return make<Write>(relation, writer, query, metrics); });
    check(node->relation() == relation && node->batch_write() == writer && node->query() == query && node->custom_metrics() == metrics &&
        node->children().size() == 1 && node->children().front() == query && node->inner_children().empty() && node->expressions().empty() &&
        node->output().empty() && node->resolved(), "four Product fields retain query as sole child, relation is hidden and metrics preserve order/duplicates");
    const c::TreeNodeTag<std::string> tag{"write-v2-tag"}; node->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<const Write>(node->clone());
    check(clone && clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->batch_write() == writer &&
        clone->relation() == relation && clone->custom_metrics() == metrics && clone->origin().line == 85 && clone->get_tag_value(tag) == "kept", "clone retains service identity and hidden relation while copying query and tree metadata");
    const auto none = make<Write>(c::PlanningBorrow<const c::DataSourceV2Relation>{}, writer, query, metrics);
    check(!none->fast_equals(*node) && !none->relation(), "source absent relation is distinct from present empty-output relation");
    check(!node->fast_equals(*make<Write>(relation, make<DescriptionBatchWrite>(), query, metrics)) &&
        !node->fast_equals(*make<Write>(relation, writer, query, std::vector<c::PlanningBorrow<const c::connector::CustomMetric>>{second, first, first})), "writer identity and metric identity/order participate in Product equality");
    const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"not_bound"});
    const auto replaced = cast<const Write>(node->with_new_children({unresolved}));
    check(replaced && replaced->relation() == relation && replaced->batch_write() == writer && replaced->query() == unresolved &&
        replaced->custom_metrics() == metrics && !replaced->resolved(), "query replacement propagates resolution and preserves other Product fields");
    const auto aliased = make<Write>(relation, writer, relation, metrics);
    const auto aliased_clone = cast<const Write>(aliased->clone());
    check(aliased_clone && aliased_clone->relation() != relation && aliased_clone->query() != relation &&
        aliased_clone->relation()->fast_equals(*relation) && aliased_clone->query()->fast_equals(*relation), "source structural containsChild clone also copies hidden Some(relation) equal to query");
    check(node->as_code().find("WriteToDataSourceV2") != std::string::npos && node->to_json().find("batchWrite") != std::string::npos &&
        node->to_json().find("customMetrics") != std::string::npos && none->to_json().find("null") != std::string::npos, "complete native four-field diagnostics preserve optional relation and opaque providers");
    rejects([&] { make<Write>(relation, c::connector::BatchWrite::Ptr{}, query, metrics); }, "actual BatchWrite");
    check(writer->calls == 0 && first->calls == 0 && second->calls == 0 && table->column_reads() == 0,
        "LP descriptions never create writers, invoke metrics, access provider columns or commit/abort");
}

void python_group_diagnostic_contracts() {
    const auto function = make<c::AttributeReference>("diagnostic_function", d::LogicalType::INTEGER);
    Attrs groups, output;
    for (int i = 0; i < 27; ++i) {
        groups.push_back(make<c::AttributeReference>("diagnostic_group_" + std::to_string(i), d::LogicalType::INTEGER));
        output.push_back(make<c::AttributeReference>("diagnostic_output_" + std::to_string(i), d::LogicalType::INTEGER));
    }
    const auto child = make<TestLeaf>(801, groups, Attrs{}, c::Statistics(8, 1));
    const auto other_child = make<TestLeaf>(802, groups, Attrs{}, c::Statistics(8, 1));
    const auto verify = [&](auto sample) {
        using Node = std::remove_const_t<std::remove_reference_t<decltype(*sample)>>;
        const auto node = sample;
        auto changed_groups = groups; changed_groups.back() = groups.back()->with_name("different_group");
        auto changed_output = output; changed_output.back() = output.back()->with_name("different_output");
        const auto code = node->as_code();
        check(code.find("diagnostic_group_26") != std::string::npos && code.find("diagnostic_output_26") != std::string::npos &&
            code.find("diagnostic_function") != std::string::npos && code.find(child->as_code()) != std::string::npos,
            "source Product code retains all four fields, including grouping/output beyond25");
        check(code != make<Node>(changed_groups, function, output, child)->as_code() &&
            code != make<Node>(groups, function, changed_output, child)->as_code() &&
            code != make<Node>(groups, function, output, other_child)->as_code(),
            "same function cannot erase grouping/output/query Product differences in code");
        check(code == node->clone()->as_code() && node->to_json().find("diagnostic_group_26") != std::string::npos &&
            node->to_json().find("diagnostic_output_26") != std::string::npos && node->to_json().find("functionExpr") != std::string::npos &&
            node->to_json().find("child") != std::string::npos, "clone preserves full code and native JSON includes all four fields");
    };
    verify(make<c::FlatMapGroupsInPandas>(groups, function, output, child));
    verify(make<c::FlatMapGroupsInArrow>(groups, function, output, child));
}

void inline_tvf_transpose_diagnostic_contracts() {
    std::vector<std::string> names;
    Attrs output;
    Exprs values;
    for (int i = 0; i < 27; ++i) {
        names.push_back("inline_name_" + std::to_string(i));
        output.push_back(make<c::AttributeReference>("inline_output_" + std::to_string(i), d::LogicalType::VARCHAR));
        values.push_back(make<c::Literal>(d::Value("inline_value_" + std::to_string(i))));
    }
    const c::UnresolvedInlineTable::Rows rows{values, values};
    const auto unresolved = make<c::UnresolvedInlineTable>(names, rows);
    const auto resolved = make<c::ResolvedInlineTable>(rows, output);
    auto renamed = names; renamed.back() = "different_inline_name";
    auto different_rows = rows; different_rows.back().back() = make<c::Literal>(d::Value("different_inline_value"));
    auto changed_output = output; changed_output.back() = output.back()->with_name("different_inline_output");
    check(unresolved->as_code().find("inline_name_26") != std::string::npos && unresolved->as_code().find("inline_value_26") != std::string::npos &&
        unresolved->to_json().find("inline_name_26") != std::string::npos && unresolved->to_json().find("inline_value_26") != std::string::npos &&
        unresolved->as_code() != make<c::UnresolvedInlineTable>(renamed, rows)->as_code() &&
        unresolved->as_code() != make<c::UnresolvedInlineTable>(names, different_rows)->as_code(), "unresolved inline table retains full names and expression rows rather than rowCount only");
    check(resolved->as_code().find("inline_output_26") != std::string::npos && resolved->as_code().find("inline_value_26") != std::string::npos &&
        resolved->to_json().find("inline_output_26") != std::string::npos && resolved->to_json().find("inline_value_26") != std::string::npos &&
        resolved->as_code() != make<c::ResolvedInlineTable>(different_rows, output)->as_code() &&
        resolved->as_code() != make<c::ResolvedInlineTable>(rows, changed_output)->as_code(), "resolved inline table retains complete rows/output Product in source order");
    const auto child = make<TestLeaf>(901, output, Attrs{}, c::Statistics(8, 1));
    const auto tvf = make<c::UnresolvedTableValuedFunction>(std::vector<std::string>{"diag_tvf"}, values);
    const auto aliases = make<c::UnresolvedTVFAliases>(std::vector<std::string>{"diag_tvf"}, child, names);
    const auto transpose = make<c::UnresolvedTranspose>(values, child);
    check(tvf->as_code().find("inline_value_26") != std::string::npos && tvf->code_arguments().find(",false") != std::string::npos &&
        tvf->as_code() != make<c::UnresolvedTableValuedFunction>(std::vector<std::string>{"diag_tvf"}, different_rows.back())->as_code(),
        "TVF code preserves name, every full function argument and default batch flag");
    check(aliases->code_arguments().find(child->as_code()) < aliases->code_arguments().find("inline_name_26") &&
        aliases->as_code() != make<c::UnresolvedTVFAliases>(std::vector<std::string>{"diag_tvf"}, child, renamed)->as_code(),
        "TVF aliases code follows source name/child/outputNames order without truncating names");
    check(transpose->as_code().find("inline_value_26") != std::string::npos && transpose->as_code().find(child->as_code()) != std::string::npos &&
        transpose->as_code() != make<c::UnresolvedTranspose>(different_rows.back(), child)->as_code(), "transpose code preserves every index expression and child");
    for (const Ptr &node : {Ptr(unresolved), Ptr(resolved), Ptr(tvf), Ptr(aliases), Ptr(transpose)})
        check(node->as_code() == node->clone()->as_code(), "clone retains complete diagnostic Product");
    const auto empty_rows = make<c::UnresolvedInlineTable>(std::vector<std::string>{}, c::UnresolvedInlineTable::Rows{});
    const auto one_empty_row = make<c::UnresolvedInlineTable>(std::vector<std::string>{}, c::UnresolvedInlineTable::Rows{c::Expression::Children{}});
    check(empty_rows->as_code() != one_empty_row->as_code() && empty_rows->to_json() != one_empty_row->to_json(), "empty row collection and one empty expression row remain distinct");
}

class DescriptionResourceProfile final : public c::ResourceProfileDescription {
    struct GCArgs { std::tuple<int> fields; };
    friend struct c::NodeFactory<DescriptionResourceProfile>;
    static GCArgs prepare(c::PlanningOwnerAccess &, int identity) { return {{identity}}; }
public:
    DescriptionResourceProfile(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ResourceProfileDescription(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { ResourceProfileDescription::Trace(visitor); fields_.Trace(visitor); }
    mutable int metadata_calls = 0;
    bool same_profile(const c::ResourceProfileDescription &other) const override {
        ++metadata_calls;
        const auto *profile = dynamic_cast<const DescriptionResourceProfile *>(&other);
        return profile && fields_.get<0>() == profile->fields_.get<0>();
    }
    size_t profile_hash() const override { ++metadata_calls; return 0; }
private:
    c::PlanningFields<int> fields_;
};
void python_batch_map_contracts() {
    const auto input = make<c::AttributeReference>("batch_input", d::LogicalType::INTEGER);
    const auto child = make<TestLeaf>(1001, Attrs{input}, Attrs{}, c::Statistics(8, 1));
    const auto function = input;
    Attrs output;
    for (int i = 0; i < 27; ++i) output.push_back(make<c::AttributeReference>("batch_output_" + std::to_string(i), d::LogicalType::INTEGER));
    const auto profile = make<DescriptionResourceProfile>(1), equivalent = make<DescriptionResourceProfile>(1), different = make<DescriptionResourceProfile>(2);
    const auto verify = [&](auto sample) {
        using Node = std::remove_const_t<std::remove_reference_t<decltype(*sample)>>;
        const auto plan = make<Node>(function, output, child, true, profile);
        check(plan->function_expr() == function && plan->output() == output && plan->child() == child && plan->is_barrier() && plan->profile() == profile &&
            plan->expressions().size() == 28 && plan->expressions().front() == function && plan->produced_attributes() == c::AttributeSet::from_expressions(Exprs(output.begin(), output.end())) &&
            plan->references() == c::AttributeSet::from_expressions({input}), "batch map retains five source fields, function/output expression order and produced/reference contracts");
        const c::TreeNodeTag<std::string> tag{"batch-map-tag"}; plan->set_tag_value(tag, std::string("kept"));
        const auto clone = cast<const Node>(plan->clone());
        check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->profile() == profile && clone->get_tag_value(tag) == "kept" &&
            clone->as_code() == plan->as_code(), "clone preserves profile view identity and complete source Product with tree metadata");
        const auto equal = make<Node>(function, output, child, true, equivalent);
        const auto unequal = make<Node>(function, output, child, true, different);
        check(plan->fast_equals(*equal) && plan->hash_code() == equal->hash_code() && !plan->fast_equals(*unequal) && plan->hash_code() == unequal->hash_code(),
            "profile metadata equality delegates source class/id/resources semantics, not view identity or hash-only comparison");
        const auto none = make<Node>(function, output, child, true, c::PlanningBorrow<const c::ResourceProfileDescription>{});
        check(!none->profile() && !plan->fast_equals(*none) && !plan->fast_equals(*make<Node>(function, output, child, false, profile)), "barrier and profile absence remain independent Product fields");
        const auto literal = make<c::Literal>(d::Value::INTEGER(3));
        const auto rewritten = cast<const Node>(plan->map_expressions([&](const Expr &expression) { return expression == function ? Expr(literal) : expression; }));
        check(rewritten && rewritten->function_expr() == literal && rewritten->output() == output && rewritten->profile() == profile && rewritten->references().empty(), "function rewrite preserves declared outputs and profile, without UDF evaluation");
        const auto unresolved = make<c::UnresolvedRelation>(std::vector<std::string>{"batch_unresolved"});
        check(!plan->with_new_children({unresolved})->resolved(), "batch map resolution follows actual child and expression metadata");
        check(plan->as_code().find("batch_output_26") != std::string::npos && plan->to_json().find("batch_output_26") != std::string::npos &&
            plan->to_json().find("isBarrier") != std::string::npos && plan->to_json().find("profile") != std::string::npos, "native diagnostics retain complete output and five fields");
    };
    verify(make<c::MapInPandas>(function, output, child, false, c::PlanningBorrow<const c::ResourceProfileDescription>{}));
    verify(make<c::MapInArrow>(function, output, child, false, c::PlanningBorrow<const c::ResourceProfileDescription>{}));
}

template<class Role> class DescriptionObjectFunction final : public Role {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionObjectFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionObjectFunction(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : Role(access) {}
};
class DescriptionObjectClass final : public c::ObjectClassDescription {
    struct GCArgs { bool primitive; }; friend struct c::NodeFactory<DescriptionObjectClass>;
    static GCArgs prepare(c::PlanningOwnerAccess &, bool primitive) { return {primitive}; }
public:
    DescriptionObjectClass(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ObjectClassDescription(access), primitive_(args.primitive) {}
    bool is_primitive() const override { return primitive_; }
private: bool primitive_;
};
class DescriptionEncoderPlan final : public c::ObjectEncoderPlan {
    using Stored = std::vector<cppgc::Member<const c::NamedExpression>>;
    using Fields = c::PlanningFields<cppgc::Member<const c::Expression>, Stored, cppgc::Member<const c::ObjectClassDescription>, c::QualifiedNative<c::PlanSchema>>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<DescriptionEncoderPlan>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Expr deserializer, std::vector<c::NamedExpressionPtr> serializer, c::PlanningBorrow<const c::ObjectClassDescription> cls, c::PlanSchema schema) {
        Stored stored; for (auto expression : serializer) stored.push_back(access.member(expression));
        return {Fields({access.member(deserializer), std::move(stored), access.member(cls), c::qualify_native(std::move(schema))})};
    }
public:
    DescriptionEncoderPlan(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ObjectEncoderPlan(access), fields_(std::move(args.fields)) {}
    Expr deserializer() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    std::vector<c::NamedExpressionPtr> named_expressions() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<1>()); }
    c::PlanningBorrow<const c::ObjectClassDescription> runtime_class() const override { return c::CurrentAccess::get().local(fields_.get<2>()); }
    const c::PlanSchema &schema() const override { return fields_.get<3>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { ObjectEncoderPlan::Trace(visitor); fields_.Trace(visitor); }
private: Fields fields_;
};
void object_mapping_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("object_input", d::LogicalType::INTEGER, true);
    const auto b = make<c::AttributeReference>("other", d::LogicalType::INTEGER, false);
    const auto child = make<TestLeaf>(1010, Attrs{a}, Attrs{}, c::Statistics(8, 1));
    const auto wide = make<TestLeaf>(1011, Attrs{a, b}, Attrs{}, c::Statistics(8, 1));
    const auto iterator = make<DescriptionObjectFunction<c::IteratorMappingFunctionDescription>>();
    const auto element = make<DescriptionObjectFunction<c::ElementMappingFunctionDescription>>();
    const auto primitive = make<DescriptionObjectClass>(true), boxed = make<DescriptionObjectClass>(false);
    c::PlanSchema schema; schema.fields.push_back({"input", d::LogicalType::INTEGER, true, c::MetadataBuilder().put("note", std::string("retained")).build()});
    const auto in = make<DescriptionEncoderPlan>(a, std::vector<c::NamedExpressionPtr>{a}, primitive, schema);
    const auto out = make<DescriptionEncoderPlan>(b, std::vector<c::NamedExpressionPtr>{b}, boxed, schema);
    const auto generated = c::object_plan_description::generate_object_attribute(access, out);
    const auto generated_again = c::object_plan_description::generate_object_attribute(access, out);
    check(generated->name() == "obj" && generated->nullable() && generated->data_type() == b->data_type() && generated->expr_id() != generated_again->expr_id() &&
        !c::object_plan_description::generate_object_attribute(access, in)->nullable(), "CatalystSerde creates fresh object IDs and uses primitive class metadata for nullability");
    const auto partitions = make<c::MapPartitions>(iterator, generated, child);
    const auto elements = make<c::MapElements>(element, boxed, schema, generated, child);
    for (const Ptr &plan : {Ptr(partitions), Ptr(elements)}) {
        check(plan->output() == Attrs{generated} && plan->produced_attributes() == c::AttributeSet(generated) && plan->references() == c::AttributeSet(a) &&
            plan->expressions().to_vector() == Exprs{generated}, "object consumer references all input columns and producer contributes exactly its declared object output");
        const c::TreeNodeTag<std::string> tag{"object-map-tag"}; plan->set_tag_value(tag, std::string("kept"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "object mapping clone preserves fields, reference identity and tags");
        bool rejected = false; try { plan->with_new_children({wide}); } catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "source ObjectConsumer requires exactly one child output");
        const auto rewritten = plan->map_expressions([&](const Expr &expr) { return expr == generated ? Expr(b) : expr; });
        check(rewritten->output() == Attrs{b}, "object output expression rewrite retains typed attribute contract");
        check(plan->to_json().find("outputObjAttr") != std::string::npos && plan->as_code().find(child->as_code()) != std::string::npos, "mapping diagnostics include output and child");
    }
    check(!partitions->fast_equals(*make<c::MapPartitions>(make<DescriptionObjectFunction<c::IteratorMappingFunctionDescription>>(), generated, child)), "iterator function equality is reference identity");
    check(!elements->fast_equals(*make<c::MapElements>(element, primitive, schema, generated, child)), "argument class equality is reference identity");
    check(elements->argument_schema().fields == schema.fields && elements->to_json().find("retained") != std::string::npos, "MapElements keeps full schema annotations in Product diagnostics");
    for (const Ptr &serialized : {c::MapPartitions::apply(access, iterator, wide, in, out), c::MapElements::apply(access, element, wide, in, out)}) {
        const auto serializer = cast<const c::SerializeFromObject>(serialized);
        const auto mapping = cast<const c::UnaryNode>(serializer->child());
        const auto deserializer = cast<const c::DeserializeToObject>(mapping->child());
        const auto unresolved = cast<const c::UnresolvedDeserializer>(deserializer->deserializer());
        check(serializer->serializer() == std::vector<c::NamedExpressionPtr>{b} && deserializer->child() == wide && unresolved && unresolved->child() == a &&
            unresolved->input_attributes().empty() && !serialized->resolved(), "source companion composes DeserializeToObject, mapping and SerializeFromObject without evaluation");
    }
    auto non_finite_schema = schema;
    non_finite_schema.fields[0].metadata = c::MetadataBuilder().put("infinity", std::numeric_limits<double>::infinity()).build();
    const auto non_finite = make<c::MapElements>(element, boxed, non_finite_schema, generated, child);
    const auto non_finite_clone = non_finite->clone();
    check(non_finite_clone->fast_equals(*non_finite) && non_finite_clone->hash_code() == non_finite->hash_code(), "schema equality/hash/clone do not evaluate the restricted diagnostic formatter");
    const auto unresolved = make<c::UnresolvedDeserializer>(a, Attrs{a, b});
    check(!unresolved->resolved() && !unresolved->foldable() && unresolved->children().to_vector() == Exprs{a} && unresolved->references() == c::AttributeSet(a) &&
        unresolved->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_DESERIALIZER), "UnresolvedDeserializer hides input binding attributes from ordinary expression traversal");
    const auto cloned = cast<const c::UnresolvedDeserializer>(unresolved->clone());
    check(cloned->input_attributes()[0] != a && cloned->input_attributes()[0]->fast_equals(*a) && cloned->input_attributes()[1] == b, "source Product clone clones hidden attributes only when structurally contained in children");
    bool type_rejected = false, nullable_rejected = false, attrs_rejected = false;
    try { unresolved->data_type(); } catch (const std::logic_error &) { type_rejected = true; }
    try { unresolved->nullable(); } catch (const std::logic_error &) { nullable_rejected = true; }
    try { make<c::UnresolvedDeserializer>(a, Attrs{make<c::UnresolvedAttribute>(std::vector<std::string>{"unresolved"})}); } catch (const std::invalid_argument &) { attrs_rejected = true; }
    check(type_rejected && nullable_rejected && attrs_rejected, "unresolved deserializer rejects type/nullability access and unresolved binding attributes");
}

void object_group_description_contracts() {
    auto access = c::CurrentAccess::get();
    Attrs left_fields, right_fields;
    for (int i = 0; i < 27; ++i) {
        left_fields.push_back(make<c::AttributeReference>("group_field_" + std::to_string(i), d::LogicalType::INTEGER, true));
        right_fields.push_back(make<c::AttributeReference>("group_field_" + std::to_string(i), d::LogicalType::INTEGER, true));
    }
    const auto left = make<TestLeaf>(1021, left_fields, Attrs{}, c::Statistics(8, 1));
    const auto right = make<TestLeaf>(1022, right_fields, Attrs{}, c::Statistics(8, 1));
    const auto output = make<c::AttributeReference>("group_obj", d::LogicalType::INTEGER, true);
    const auto group_function = make<DescriptionObjectFunction<c::GroupMappingFunctionDescription>>();
    const auto co_function = make<DescriptionObjectFunction<c::CoGroupMappingFunctionDescription>>();
    const auto left_order = make<c::SortOrder>(left_fields.back(), c::SortDirection::ascending(), c::NullOrdering::nulls_first());
    const auto right_order = make<c::SortOrder>(right_fields.back(), c::SortDirection::descending(), c::NullOrdering::nulls_last());
    const auto group = make<c::MapGroups>(group_function, left_fields[0], left_fields[1], left_fields, Attrs{left_fields[1]}, c::SortOrder::Ordering{left_order}, output, left);
    const auto cogroup = make<c::CoGroup>(co_function, left_fields[0], left_fields[1], right_fields[1], left_fields, right_fields, Attrs{left_fields[1]}, Attrs{right_fields[1]},
        c::SortOrder::Ordering{left_order}, c::SortOrder::Ordering{right_order}, output, left, right);
    check(group->expressions().size() == 32 && group->expressions()[0] == left_fields[0] && group->expressions()[1] == left_fields[1] && group->expressions()[29] == left_fields[1] && group->expressions()[30] == left_order && group->expressions()[31] == output,
        "MapGroups eight fields preserve complete source expression traversal order");
    check(cogroup->expressions().size() == 62 && cogroup->expressions()[0] == left_fields[0] && cogroup->expressions()[1] == left_fields[1] && cogroup->expressions()[2] == right_fields[1] && cogroup->expressions()[59] == left_order && cogroup->expressions()[60] == right_order && cogroup->expressions()[61] == output,
        "CoGroup thirteen fields preserve left/right grouping/data/order boundaries");
    for (const Ptr &plan : {Ptr(group), Ptr(cogroup)}) {
        check(plan->output() == Attrs{output} && plan->produced_attributes() == c::AttributeSet(output), "group object producer output and produced attributes");
        const c::TreeNodeTag<std::string> tag{"object-group-tag"}; plan->set_tag_value(tag, std::string("kept"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "group clone retains opaque function identity and all Product fields/tags");
        check(plan->as_code().find("group_field_26") != std::string::npos && plan->to_json().find("group_field_26") != std::string::npos, "group diagnostics do not truncate attributes");
        const auto replacement = make<c::AttributeReference>("new_group_obj", d::LogicalType::INTEGER, true);
        const auto rewritten = plan->map_expressions([&](const Expr &expression) { return expression == output ? Expr(replacement) : expression; });
        auto expected_expressions = plan->expressions().to_vector();
        expected_expressions.back() = replacement;
        check(rewritten->output() == Attrs{replacement} && rewritten->expressions().to_vector() == expected_expressions,
            "group expression rewrite preserves every grouping/data/order slot and replaces only output");
    }
    const auto swapped_group = make<c::MapGroups>(group_function, left_fields[0], left_fields[1], Attrs{left_fields[0]}, left_fields, c::SortOrder::Ordering{left_order}, output, left);
    check(!group->fast_equals(*swapped_group), "same flattened expression kinds do not collapse distinct grouping/data sequence boundaries");
    const auto replaced_right = cast<const c::CoGroup>(cogroup->with_new_children({left, left}));
    check(replaced_right->right() == left && replaced_right->right_order() == c::SortOrder::Ordering{right_order}, "binary child replacement preserves distinct order descriptors");
    check(cogroup->references().contains(*left_fields.back()) && cogroup->references().contains(*right_fields.back()), "CoGroup references both actual attribute domains");
    const auto cls = make<DescriptionObjectClass>(false);
    const auto key_encoder = make<DescriptionEncoderPlan>(left_fields[0], std::vector<c::NamedExpressionPtr>{left_fields[0]}, cls, c::PlanSchema{});
    const auto left_encoder = make<DescriptionEncoderPlan>(left_fields[1], std::vector<c::NamedExpressionPtr>{left_fields[1]}, cls, c::PlanSchema{});
    const auto right_encoder = make<DescriptionEncoderPlan>(right_fields[1], std::vector<c::NamedExpressionPtr>{right_fields[1]}, cls, c::PlanSchema{});
    const auto out_encoder = make<DescriptionEncoderPlan>(output, std::vector<c::NamedExpressionPtr>{output}, cls, c::PlanSchema{});
    const auto serialized = cast<const c::SerializeFromObject>(c::CoGroup::apply(access, co_function, left_fields, right_fields, Attrs{left_fields[1]}, Attrs{right_fields[1]},
        c::SortOrder::Ordering{left_order}, c::SortOrder::Ordering{right_order}, left, right, key_encoder, left_encoder, right_encoder, out_encoder));
    const auto unresolved = cast<const c::CoGroup>(serialized->child());
    check(unresolved && !serialized->resolved() && cast<const c::UnresolvedDeserializer>(unresolved->key_deserializer())->input_attributes() == left_fields &&
        cast<const c::UnresolvedDeserializer>(unresolved->right_deserializer())->input_attributes() == Attrs{right_fields[1]} && serialized->output() == Attrs{output}, "source CoGroup factory wraps each deserializer with its own binding attributes");
    auto mismatched = right_fields; mismatched[0] = make<c::AttributeReference>("different_group_name", d::LogicalType::INTEGER, true);
    bool rejected = false;
    try { c::CoGroup::apply(access, co_function, left_fields, mismatched, Attrs{}, Attrs{}, {}, {}, left, right, key_encoder, left_encoder, right_encoder, out_encoder); }
    catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "CoGroup source schema equality includes field names rather than only types/count or expression IDs");
}

void r_object_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("r_input", d::LogicalType::INTEGER, true);
    const auto other = make<c::AttributeReference>("r_other", d::LogicalType::INTEGER, false);
    const auto object = make<c::AttributeReference>("r_object", d::LogicalType::INTEGER, true);
    const auto foreign = make<c::AttributeReference>("r_foreign", d::LogicalType::INTEGER, true);
    const auto one = make<TestLeaf>(1030, Attrs{a}, Attrs{}, c::Statistics(8, 1));
    const auto two = make<TestLeaf>(1031, Attrs{a, other}, Attrs{}, c::Statistics(8, 1));
    const auto function = make<c::RByteArrayDescription>(std::vector<int8_t>{1, 2, 3});
    const auto same_bytes = make<c::RByteArrayDescription>(std::vector<int8_t>{1, 2, 3});
    const auto packages = make<c::RByteArrayDescription>(std::vector<int8_t>{});
    const auto broadcast = make<DescriptionObjectFunction<c::RBroadcastDescription>>();
    const auto broadcasts = make<c::RBroadcastArrayDescription>(std::vector<c::PlanningBorrow<const c::RBroadcastDescription>>{broadcast});
    c::PlanSchema input_schema; input_schema.fields.push_back({"input_field", d::LogicalType::INTEGER, true, {}});
    c::PlanSchema output_schema;
    Attrs arrow_output; std::vector<c::NamedExpressionPtr> serializers;
    for (int i = 0; i < 27; ++i) {
        output_schema.fields.push_back({"r_output_" + std::to_string(i), d::LogicalType::VARCHAR, true, {}});
        const auto field = make<c::AttributeReference>("r_output_" + std::to_string(i), d::LogicalType::VARCHAR, true);
        arrow_output.push_back(field); serializers.push_back(field);
    }
    const auto map = make<c::MapPartitionsInR>(function, packages, broadcasts, input_schema, output_schema, object, one);
    const auto arrow_map = make<c::MapPartitionsInRWithArrow>(function, packages, broadcasts, input_schema, arrow_output, two);
    const auto group = make<c::FlatMapGroupsInR>(function, packages, broadcasts, input_schema, output_schema, a, other, Attrs{a}, Attrs{other}, object, two);
    const auto arrow_group = make<c::FlatMapGroupsInRWithArrow>(function, packages, broadcasts, input_schema, arrow_output, foreign, Attrs{a}, two);
    for (const Ptr &plan : {Ptr(map), Ptr(group)}) {
        check(plan->schema().fields == output_schema.fields && plan->output() == Attrs{object}, "generic LogicalPlan schema dispatch retains R outputSchema rather than deriving the singleton object output");
        check(plan->schema().fields == output_schema.fields, "R outputSchema is cached consistently through generic LP metadata API");
        check(plan->produced_attributes() == c::AttributeSet(object), "R ObjectProducer output contributes the object attribute");
    }
    for (const Ptr &plan : {Ptr(arrow_map), Ptr(arrow_group)}) {
        check(plan->output() == arrow_output && plan->schema().fields == output_schema.fields && plan->references() == c::AttributeSet::from_expressions({a, other}) &&
            plan->produced_attributes() == c::AttributeSet::from_expressions(Exprs(arrow_output.begin(), arrow_output.end())), "R Arrow descriptions declare output fields and reference all child columns independent of hidden function/key metadata");
    }
    const auto map_clone = cast<const c::MapPartitionsInR>(map->clone());
    const auto hash_before = map->hash_code();
    function->set(0, 9); broadcasts->set(0, {});
    check(map_clone->func() == function && map_clone->func()->bytes()[0] == 9 && !map_clone->broadcast_vars()->values()[0] && map->hash_code() == hash_before && map_clone->fast_equals(*map),
        "source Array clone shares mutable reference identity; byte payload changes do not become Product value equality/hash");
    check(!map->fast_equals(*make<c::MapPartitionsInR>(same_bytes, packages, broadcasts, input_schema, output_schema, object, one)), "distinct arrays with equal bytes remain different LP Product references");
    for (const Ptr &plan : {Ptr(map), Ptr(arrow_map), Ptr(group), Ptr(arrow_group)}) {
        const c::TreeNodeTag<std::string> tag{"r-map-tag"}; plan->set_tag_value(tag, std::string("kept"));
        const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "R clone preserves all fields, shared arrays and tags");
        check(plan->as_code().find("r_output_26") != std::string::npos && plan->to_json().find("r_output_26") != std::string::npos && plan->to_json().find("broadcastVars") != std::string::npos,
            "R code and JSON preserve full schema/output and opaque payload fields");
        const auto replacement = make<c::AttributeReference>("r_rewritten", d::LogicalType::INTEGER, true);
        const auto target = (plan == Ptr(map) || plan == Ptr(group)) ? object : arrow_output.back();
        const auto rewritten = plan->map_expressions([&](const Expr &expression) { return expression == target ? Expr(replacement) : expression; });
        auto expected_output = plan->output();
        expected_output.back() = replacement;
        check(same_attrs(rewritten->output(), expected_output), "R typed output rewriting preserves every unaffected output slot");
    }
    bool invalid_width = false; try { map->with_new_children({two}); } catch (const std::invalid_argument &) { invalid_width = true; }
    check(invalid_width && group->children().size() == 1 && group->child() == two, "only source R MapPartitions ObjectConsumer enforces one object field");
    const auto cls = make<DescriptionObjectClass>(false);
    const auto input_encoder = make<DescriptionEncoderPlan>(a, std::vector<c::NamedExpressionPtr>{a}, cls, input_schema);
    const auto output_encoder = make<DescriptionEncoderPlan>(object, serializers, cls, output_schema);
    const auto original_conf = lemo::sql::internal::SQLConf::get();
    const auto conf = original_conf->clone();
    const std::string key = "spark.sql.execution.arrow.sparkr.enabled";
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        conf->unset_conf(key); check(!conf->arrow_spark_r_enabled(), "SparkR Arrow LP selection defaults false");
        const auto serialized_map = cast<const c::SerializeFromObject>(c::MapPartitionsInR::apply(access, function, packages, broadcasts, output_schema, input_encoder, output_encoder, two));
        const auto selected_map = cast<const c::MapPartitionsInR>(serialized_map->child());
        check(selected_map && cast<const c::DeserializeToObject>(selected_map->child())->child() == two && serialized_map->output() == arrow_output && !serialized_map->resolved(),
            "R nonArrow companion composes deserializer, object mapping and serializer ASTs");
        const auto serialized_group = cast<const c::SerializeFromObject>(c::FlatMapGroupsInR::apply(access, function, packages, broadcasts, output_schema, a, other, input_schema, Attrs{a}, Attrs{other}, two, output_encoder));
        const auto selected_group = cast<const c::FlatMapGroupsInR>(serialized_group->child());
        check(selected_group && cast<const c::UnresolvedDeserializer>(selected_group->key_deserializer())->input_attributes() == Attrs{a} &&
            cast<const c::UnresolvedDeserializer>(selected_group->value_deserializer())->input_attributes() == Attrs{other}, "R nonArrow group factory binds key and value domains separately");
        conf->set_conf_string(key, "true");
        const auto selected_arrow = cast<const c::MapPartitionsInRWithArrow>(c::MapPartitionsInR::apply(access, function, packages, broadcasts, output_schema, input_encoder, {}, two));
        const auto selected_arrow_group = cast<const c::FlatMapGroupsInRWithArrow>(c::FlatMapGroupsInR::apply(access, function, packages, broadcasts, output_schema, a, {}, input_schema, Attrs{a}, {}, two, {}));
        check(selected_arrow && selected_arrow_group && selected_arrow->child() == two && selected_arrow_group->child() == two && selected_arrow->schema().fields == output_schema.fields &&
            !selected_arrow_group->resolved() && cast<const c::UnresolvedDeserializer>(selected_arrow_group->key_deserializer())->input_attributes() == Attrs{a}, "R Arrow factories avoid unused value/output encoder AST and retain schema fields with fresh attribute IDs");
        conf->set_conf_string(key, "false");
        bool mismatched = false;
        try { c::MapPartitionsInR::apply(access, function, packages, broadcasts, input_schema, input_encoder, output_encoder, two); } catch (const std::invalid_argument &) { mismatched = true; }
        check(mismatched, "explicit native output Encoder AST must match source-created output schema");
        bool invalid_boolean = false; try { conf->set_conf_string(key, "invalid"); } catch (const std::invalid_argument &) { invalid_boolean = true; }
        check(invalid_boolean, "R Arrow LP configuration retains existing typed SQLConf validation");
    });
    check(lemo::sql::internal::SQLConf::get() == original_conf,
        "R Arrow selection scope restores the original SQLConf identity");
}

class DescriptionProcedureCatalog final : public c::ProcedureCatalogDescription {
    struct GCArgs { std::tuple<std::string> fields; }; friend struct c::NodeFactory<DescriptionProcedureCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &, std::string name) { return {{std::move(name)}}; }
public:
    DescriptionProcedureCatalog(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ProcedureCatalogDescription(access), fields_(std::move(args.fields)) {}
    mutable int calls = 0;
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++calls; throw std::logic_error("unexpected procedure catalog initialization"); }
    std::string name() const override { ++calls; return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { ProcedureCatalogDescription::Trace(visitor); fields_.Trace(visitor); }
private: c::PlanningFields<std::string> fields_;
};
class DescriptionUnboundProcedure final : public c::ProcedureDescription {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionUnboundProcedure>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public: DescriptionUnboundProcedure(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ProcedureDescription(access) {}
};
class DescriptionBoundProcedure final : public c::BoundProcedureDescription {
    using Stored = std::vector<c::QualifiedNative<c::AnnotatedType>>;
    struct GCArgs { std::tuple<Stored> fields; }; friend struct c::NodeFactory<DescriptionBoundProcedure>;
    static GCArgs prepare(c::PlanningOwnerAccess &, std::vector<c::AnnotatedType> types) { Stored stored; for (auto &type : types) stored.push_back(c::qualify_native(std::move(type))); return {{std::move(stored)}}; }
public:
    DescriptionBoundProcedure(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BoundProcedureDescription(access), fields_(std::move(args.fields)) {}
    mutable int calls = 0;
    std::vector<c::AnnotatedType> parameter_types() const override { ++calls; std::vector<c::AnnotatedType> result; for (const auto &type : fields_.get<0>()) result.push_back(type.get()); return result; }
    void Trace(cppgc::Visitor *visitor) const override { BoundProcedureDescription::Trace(visitor); fields_.Trace(visitor); }
private: c::PlanningFields<Stored> fields_;
};
void procedure_description_contracts() {
    const auto catalog = make<DescriptionProcedureCatalog>("proc-cat");
    const auto identifier = c::Identifier::of({"n.s"}, "p`x");
    const auto bound = make<DescriptionBoundProcedure>(std::vector<c::AnnotatedType>{c::AnnotatedType(d::LogicalType::INTEGER)});
    const auto unbound = make<DescriptionUnboundProcedure>();
    const auto procedure = make<c::ResolvedProcedure>(catalog, identifier, bound);
    const auto unresolved = make<c::UnresolvedProcedure>(std::vector<std::string>{"proc-cat", "n.s", "p`x"});
    const auto argument = make<c::Literal>(d::Value::INTEGER(1));
    const auto call = make<c::Call>(procedure, Exprs{argument});
    check(procedure->resolved() && procedure->output().empty() && procedure->expressions().empty() && procedure->stats(c::StatisticsOptions{}) == c::Statistics::dummy(),
        "ResolvedProcedure retains LeafNodeWithoutStats and no expression/output contract");
    rejects([&] { procedure->compute_stats(c::StatisticsOptions{}); }, "_LEGACY_ERROR_TEMP_3114");
    check(call->resolved() && call->bound() && call->execute() && call->args() == Exprs{argument} && call->check_arg_types().is_success(), "CALL source binding and argument metadata check");
    const auto explanation = cast<const c::Call>(call->stage_for_explain());
    check(explanation && !explanation->execute() && explanation->procedure() == procedure && explanation->args() == call->args() && explanation->bound(), "CALL explanation changes only execute flag");
    check(call->simple_string(25).find("`proc-cat`.`n.s`.`p``x`") != std::string::npos && make<c::Call>(unresolved, Exprs{argument})->simple_string(25).find("`proc-cat`.`n.s`.`p``x`") != std::string::npos,
        "resolved/unresolved CALL names retain multipart identity and quote embedded punctuation");
    const auto unbound_call = make<c::Call>(make<c::ResolvedProcedure>(catalog, identifier, unbound), Exprs{argument});
    bool unbound_rejected = false, unresolved_rejected = false, count_rejected = false;
    try { unbound_call->check_arg_types(); } catch (const std::invalid_argument &) { unbound_rejected = true; }
    try { make<c::Call>(unresolved, Exprs{argument})->check_arg_types(); } catch (const std::invalid_argument &) { unresolved_rejected = true; }
    try { make<c::Call>(procedure, Exprs{})->check_arg_types(); } catch (const std::invalid_argument &) { count_rejected = true; }
    check(!unbound_call->bound() && unbound_rejected && unresolved_rejected && count_rejected, "CALL rejects unbound/unresolved checks and post-binding arity mismatch");
    const auto mismatch = make<c::Call>(procedure, Exprs{make<c::Literal>(d::Value("text"))})->check_arg_types();
    check(mismatch.kind == c::TypeCheckResult::Kind::DataTypeMismatch && mismatch.message == "UNEXPECTED_INPUT_TYPE" && mismatch.parameters.at("paramIndex") == "first" &&
        mismatch.parameters.at("requiredType") == "\"INTEGER\"" && mismatch.parameters.count("inputSql") && mismatch.parameters.count("inputType"), "CALL mismatched type preserves source error kind/ordinal/parameter fields with native type rendering");
    const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const c::AnnotatedType non_null_list(list, c::TypeAnnotations::collection(list, false)), nullable_list(list, c::TypeAnnotations::collection(list, true));
    const auto map = d::LogicalType::MAP(d::LogicalType::VARCHAR, list);
    const c::AnnotatedType non_null_map(map, c::TypeAnnotations::map(map, false, {}, non_null_list.annotations));
    const c::AnnotatedType nullable_map(map, c::TypeAnnotations::map(map, true, {}, nullable_list.annotations));
    check(c::procedure_description::compatible_nullability(non_null_list, nullable_list) && !c::procedure_description::compatible_nullability(nullable_list, non_null_list) &&
        c::procedure_description::compatible_nullability(non_null_map, nullable_map) && !c::procedure_description::compatible_nullability(nullable_map, non_null_map), "array/map compatibility is directional for nested nullable annotations");
    const auto structure = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto required = c::TypeAnnotations::struct_type(structure, {{"field", d::LogicalType::INTEGER, false, {}}});
    const auto optional = c::TypeAnnotations::struct_type(structure, {{"field", d::LogicalType::INTEGER, true, c::MetadataBuilder().put("annotation", std::string("ignored")).build()}});
    check(c::procedure_description::compatible_nullability(c::AnnotatedType(structure, required), c::AnnotatedType(structure, optional)) &&
        !c::procedure_description::compatible_nullability(c::AnnotatedType(structure, optional), c::AnnotatedType(structure, required)), "struct compatibility ignores metadata but enforces nullable direction");
    const auto nested_provider = make<DescriptionBoundProcedure>(std::vector<c::AnnotatedType>{c::AnnotatedType(structure, required)});
    const auto nested_arg = make<c::AttributeReference>("nested", structure, true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, optional);
    check(make<c::Call>(make<c::ResolvedProcedure>(catalog, identifier, nested_provider), Exprs{nested_arg})->check_arg_types().is_failure(), "actual CALL checks nested annotation mismatch without evaluating argument");
    const c::TreeNodeTag<std::string> tag{"call-description-tag"}; call->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<const c::Call>(call->clone());
    check(clone && clone->fast_equals(*call) && clone->hash_code() == call->hash_code() && clone->get_tag_value(tag) == "kept" && clone->as_code() == call->as_code(), "CALL clone preserves provider identities and complete Product/tag contract");
    check(!call->fast_equals(*explanation) && !procedure->fast_equals(*make<c::ResolvedProcedure>(catalog, c::Identifier::of({"n", "s"}, "p`x"), bound)), "execute and segmented identifier are distinct equality fields");
    Exprs many; for (int i = 0; i < 27; ++i) many.push_back(make<c::AttributeReference>("call_arg_" + std::to_string(i), d::LogicalType::INTEGER));
    const auto full = make<c::Call>(procedure, many, false);
    check(full->as_code().find("call_arg_26") != std::string::npos && full->to_json().find("call_arg_26") != std::string::npos && full->expressions().size() == 27 &&
        full->simple_string(2).find("...") != std::string::npos, "CALL code/JSON preserve all arguments independently of bounded display");
    const auto replacement_argument = make<c::Literal>(d::Value::INTEGER(2));
    const auto rewritten = cast<const c::Call>(call->map_expressions([&](const Expr &expr) { return expr == argument ? Expr(replacement_argument) : expr; }));
    check(rewritten && rewritten->procedure() == procedure && rewritten->execute() && rewritten->args() == Exprs{replacement_argument}, "CALL argument rewriting keeps procedure child and execute flag");
}

class DescriptionRDDSession final : public lemo::execution::QueryExecutionSession {
    struct GCArgs { std::tuple<c::QualifiedNative<c::NativeSQLConfLease>> fields; }; friend struct c::NodeFactory<DescriptionRDDSession>;
    static GCArgs prepare(c::PlanningOwnerAccess &, int64_t default_size) { auto lease = c::NativeSQLConfLease::create(); lease.get()->set_conf_string("spark.sql.defaultSizeInBytes", std::to_string(default_size)); return {{c::qualify_native(std::move(lease))}}; }
public:
    DescriptionRDDSession(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args.fields)) {}
    mutable int conf_reads = 0;
    std::unique_ptr<ActiveScope> activate() const override { throw std::logic_error("unexpected RDD session activation"); }
    c::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("unexpected RDD analyzer"); }
    c::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("unexpected RDD optimizer"); }
    c::PlanningBorrow<const lemo::execution::SparkPlanner> planner() const override { throw std::logic_error("unexpected RDD planner"); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { ++conf_reads; return fields_.get<0>().get().get(); }
    LogicalRules plan_normalization_rules() const override { throw std::logic_error("unexpected RDD normalization rules"); }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw std::logic_error("unexpected RDD batch checker"); }
    void analysis_error(c::PlanningBorrow<const lemo::execution::QueryExecution>, c::PlanningFailure::Ptr) const override { throw std::logic_error("unexpected RDD analysis error"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private: c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>> fields_;
};
class DescriptionRDDPartitioningExec final : public lemo::execution::LeafExecNode {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::Partitioning>> fields; }; friend struct c::NodeFactory<DescriptionRDDPartitioningExec>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::PartitioningPtr p) { return {prepare_base(access), {access.member(p)}}; }
public:
    DescriptionRDDPartitioningExec(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return {}; }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    std::string node_name() const override { return "DescriptionRDDPartitioning"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    lemo::execution::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("metadata-only RDD PP fixture must never execute"); }
    Expressions expression_arguments() const override { auto a = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning()); return a ? Expressions{a} : Expressions{}; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("fixture leaf"); auto a = c::CurrentAccess::get(); return c::NodeFactory<DescriptionRDDPartitioningExec>::make(a, output_partitioning()); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const lemo::execution::SparkPlan &other) const override { return *output_partitioning() == *static_cast<const DescriptionRDDPartitioningExec &>(other).output_partitioning(); }
    size_t parameter_hash() const override { return 0; }
private: c::PlanningFields<cppgc::Member<const c::Partitioning>> fields_;
};
class DescriptionRDDDataset final : public lemo::execution::LogicalRDDDatasetDescription {
    using Fields = c::PlanningFields<cppgc::Member<const c::LogicalPlan>, cppgc::Member<const c::LogicalPlan>, cppgc::Member<const lemo::execution::SparkPlan>, cppgc::Member<const lemo::execution::QueryExecutionSession>>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<DescriptionRDDDataset>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::LogicalPlan::Ptr logical, c::LogicalPlan::Ptr optimized, lemo::execution::SparkPlan::Ptr executed, lemo::execution::QueryExecutionSession::Ptr session) { return {Fields({access.member(logical), access.member(optimized), access.member(executed), access.member(session)})}; }
public:
    using Ptr = c::LogicalPlan::Ptr;
    DescriptionRDDDataset(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LogicalRDDDatasetDescription(access), fields_(std::move(args.fields)) {}
    Ptr logical_plan() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    Ptr optimized_plan() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    lemo::execution::SparkPlan::Ptr executed_plan() const override { return c::CurrentAccess::get().local(fields_.get<2>()); }
    lemo::execution::QueryExecutionSession::Ptr session() const override { return c::CurrentAccess::get().local(fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { LogicalRDDDatasetDescription::Trace(visitor); fields_.Trace(visitor); }
private: Fields fields_;
};
void existing_rdd_description_contracts() {
    namespace e = lemo::execution;
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("rdd_key", d::LogicalType::INTEGER, true);
    const auto b = make<c::AttributeReference>("rdd_data", d::LogicalType::INTEGER, false);
    const auto outside = make<c::AttributeReference>("outside", d::LogicalType::INTEGER, true);
    const auto object = make<c::AttributeReference>("rdd_object", d::LogicalType::INTEGER, true);
    const auto rdd = make<DescriptionObjectFunction<e::InternalRowRDDDescription>>();
    const auto external = make<DescriptionObjectFunction<e::ExternalObjectRDDDescription>>();
    const auto session = make<DescriptionRDDSession>(123), different_session = make<DescriptionRDDSession>(999);
    const auto partitioning = make<c::HashPartitioning>(Exprs{a}, 4);
    const auto order = make<c::SortOrder>(a, c::SortDirection::ascending());
    c::ColumnStat stat; stat.distinct_count = 7; stat.null_count = 1;
    const c::Statistics stats(200, c::BigInt(10), c::AttributeMap<c::ColumnStat>({{a, stat}, {outside, stat}}), true);
    const auto predicate = make<c::IsNotNull>(a);
    const auto subquery_plan = make<TestLeaf>(1040, Attrs{a}, Attrs{}, c::Statistics(4, 1));
    const auto subquery = make<c::ScalarSubquery>(subquery_plan);
    const auto subquery_predicate = make<c::IsNotNull>(subquery);
    check(predicate->deterministic() && subquery_predicate->deterministic(), "RDD constraint fixture uses deterministic predicates");
    const c::ExpressionSet constraints({predicate, subquery_predicate});
    const auto logical = make<e::LogicalRDD>(Attrs{a, a, b}, rdd, partitioning, c::SortOrder::Ordering{order}, false, c::PlanningBorrow<const c::SparkDataStream>{}, session,
        std::optional<c::Statistics>(stats), std::optional<c::ExpressionSet>(constraints));
    check(logical->children().empty(), "LogicalRDD is a leaf");
    check(logical->expressions().size() == 5, "LogicalRDD six Product fields expose output, expression partitioning and ordering only");
    check(logical->origin_stats()->is_runtime, "LogicalRDD retains secondary runtime statistics");
    check(logical->origin_constraints()->contains(subquery_predicate), "LogicalRDD retains deterministic subquery constraint in semantic membership");
    check(logical->origin_constraints()->iterator().size() == 2 && logical->origin_constraints()->iterator()[1]->fast_equals(*subquery_predicate), "LogicalRDD retains secondary origin constraints including subqueries");
    const auto filtered_constraints = logical->constraints(c::ConstraintOptions{});
    const auto constraint_diagnostic = std::string("LogicalRDD constraint filtering: size=") + std::to_string(filtered_constraints.size()) +
        ", predicate=" + std::to_string(filtered_constraints.contains(predicate)) + ", subquery=" + std::to_string(filtered_constraints.contains(subquery_predicate)) +
        ", deterministic=" + std::to_string(subquery_predicate->deterministic()) + ", original=" + std::to_string(constraints.contains(subquery_predicate));
    check(filtered_constraints.contains(predicate) && !filtered_constraints.contains(subquery_predicate) && filtered_constraints.size() == 1, constraint_diagnostic.c_str());
    check(logical->compute_stats(c::StatisticsOptions{}) == stats && session->conf_reads == 0, "origin stats bypass fallback session configuration");
    const auto fresh = cast<const e::LogicalRDD>(logical->new_instance());
    check(fresh && fresh->rdd() == rdd && fresh->session() == session && fresh->output()[0]->expr_id() != a->expr_id() && fresh->output()[0] == fresh->output()[1], "LogicalRDD newInstance freshens source structural map keys and preserves repeated output slots/source/session");
    const auto fresh_hash = cast<const c::HashPartitioning>(fresh->output_partitioning());
    check(fresh_hash && fresh_hash->expressions()[0]->references().contains(*fresh->output()[0]) && fresh->output_ordering()[0]->references().contains(*fresh->output()[0]) &&
        fresh->origin_stats()->attribute_stats.get(*fresh->output()[0]) == std::optional<c::ColumnStat>(stat) && fresh->origin_stats()->attribute_stats.get(*outside) == std::optional<c::ColumnStat>(stat), "LogicalRDD newInstance rewrites partition/order/statistics attributes while retaining unmatched source stats keys");
    check(fresh->constraints(c::ConstraintOptions{}).iterator()[0]->references().contains(*fresh->output()[0]), "LogicalRDD newInstance rewrites constraints to new output identity");
    const auto other_context = make<e::LogicalRDD>(Attrs{a, a, b}, rdd, partitioning, c::SortOrder::Ordering{order}, false, c::PlanningBorrow<const c::SparkDataStream>{}, different_session,
        std::optional<c::Statistics>{}, std::optional<c::ExpressionSet>{});
    check(other_context->fast_equals(*logical) && other_context->hash_code() == logical->hash_code() && other_context->as_code() == logical->as_code() &&
        other_context->compute_stats(c::StatisticsOptions{}).size_in_bytes == 999, "source secondary copy args are retained but excluded from Product equality/hash/code");
    const auto object_scan = make<e::ExternalRDD>(object, external, session);
    const auto object_fresh = cast<const e::ExternalRDD>(object_scan->new_instance());
    check(object_scan->output() == Attrs{object} && object_scan->produced_attributes() == c::AttributeSet(object) && object_fresh->output_obj_attr()->expr_id() != object->expr_id() &&
        object_fresh->rdd() == external && object_scan->compute_stats(c::StatisticsOptions{}).size_in_bytes == 123, "ExternalRDD object producer/newInstance/default-size contract");
    const auto cls = make<DescriptionObjectClass>(false);
    const auto encoder = make<DescriptionEncoderPlan>(object, std::vector<c::NamedExpressionPtr>{a}, cls, c::PlanSchema{});
    const auto serialized = cast<const c::SerializeFromObject>(e::ExternalRDD::apply(access, external, session, encoder));
    check(serialized && cast<const e::ExternalRDD>(serialized->child()) && serialized->output() == Attrs{a}, "ExternalRDD source companion composes object attribute and serializer AST only");
    const auto destination = make<c::AttributeReference>("rdd_key", d::LogicalType::INTEGER, false, c::MetadataBuilder().put("changed", std::string("yes")).build());
    const auto assoc = e::LogicalRDD::build_output_assoc_for_rewrite({a}, {destination});
    check(assoc && assoc->size() == 1 && !e::LogicalRDD::build_output_assoc_for_rewrite({a}, {b}) && !e::LogicalRDD::build_output_assoc_for_rewrite({a, a}, {destination, destination}), "output association compares name/type but ignores top-level nullability/metadata/ExprId, and rejects collapsed duplicate structural source keys");
    const auto logical_origin = make<TestLeaf>(1041, Attrs{destination}, Attrs{}, c::Statistics(8, 1));
    const auto optimized = make<e::LogicalRDD>(Attrs{a}, rdd, make<c::UnknownPartitioning>(0), c::SortOrder::Ordering{}, false, c::PlanningBorrow<const c::SparkDataStream>{}, session,
        std::optional<c::Statistics>(stats), std::optional<c::ExpressionSet>(c::ExpressionSet({predicate})));
    const auto unknown = make<c::UnknownPartitioning>(4);
    const auto collection = make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{make<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{unknown, partitioning}), partitioning});
    const auto executed = make<DescriptionRDDPartitioningExec>(collection);
    const auto dataset = make<DescriptionRDDDataset>(logical_origin, optimized, executed, session);
    const auto from_dataset = cast<const e::LogicalRDD>(e::LogicalRDD::from_dataset(access, rdd, dataset));
    check(from_dataset && from_dataset->output() == Attrs{destination} && from_dataset->output_partitioning() == unknown && from_dataset->origin_stats()->attribute_stats.get(*destination).has_value() &&
        from_dataset->origin_constraints()->iterator()[0]->references().contains(*destination), "LogicalRDD fromDataset uses actual supplied plan trio and first partitioning leaf, rewriting inherited statistics and constraints");
    const auto missing = e::LogicalRDD::rewrite_stats_and_constraints(make<TestLeaf>(1042, Attrs{b}, Attrs{}, c::Statistics(8, 1)), optimized);
    check(!missing.first && !missing.second, "source incompatible origin output gives no inherited stats or constraints");
    for (const Ptr &plan : {Ptr(logical), Ptr(object_scan)}) {
        const c::TreeNodeTag<std::string> tag{"rdd-description-tag"}; plan->set_tag_value(tag, std::string("kept")); const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "RDD LP clone retains source/session identities and tags without allocating runtime RDD state");
    }
}

class DescriptionHiveFileFormat final : public lemo::execution::datasources::FileFormat {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionHiveFileFormat>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionHiveFileFormat(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileFormat(access) {}
    mutable int calls = 0;
    std::optional<c::PlanSchema> infer_schema(lemo::execution::QueryExecutionSession::Ptr, const std::map<std::string, std::string> &, const std::vector<lemo::execution::datasources::FileFormatFileStatus> &) const override { ++calls; throw std::logic_error("unexpected Hive schema callback"); }
    lemo::execution::datasources::OutputWriterFactory::Ptr prepare_write(lemo::execution::QueryExecutionSession::Ptr, lemo::execution::datasources::FileWriteJobContext &, const c::CaseInsensitiveStringMap &, const c::PlanSchema &) const override { ++calls; throw std::logic_error("unexpected Hive write callback"); }
};
void write_files_source_contracts() {
    namespace ds = lemo::execution::datasources;
    auto access = c::CurrentAccess::get();
    Attrs attrs; std::vector<std::string> names;
    ds::WriteFilesOptions options;
    for (int i = 0; i < 27; ++i) {
        names.push_back("file_" + std::to_string(i));
        attrs.push_back(make<c::AttributeReference>(names.back(), d::LogicalType::INTEGER));
        options.emplace("option_" + std::to_string(i), "value_" + std::to_string(i));
    }
    const auto input = make<c::LocalRelation>(attrs);
    const auto order = make<c::SortOrder>(attrs.front(), c::SortDirection::ascending())
        ->with_native_binding({d::LogicalType::INTEGER, d::LogicalType::INTEGER});
    const auto child = make<c::Sort>(c::SortOrder::Ordering{order}, false, input);
    const auto format = make<DescriptionHiveFileFormat>();
    const Attrs columns{attrs[0], attrs[1]};
    const c::BucketSpec bucket(8, names, {}, 100);
    const ds::TablePartitionSpec partitions{{"empty", ""}, {"part", "value"}};
    const auto node = make<ds::WriteFiles>(child, format, columns, bucket, options, partitions);
    check(node->children().size() == 1 && node->child() == child && node->output() == child->output() &&
        node->expressions().size() == 2 && node->expressions()[0] == columns[0] && node->expressions()[1] == columns[1] &&
        node->references().size() == 2 && node->missing_input().empty() && node->resolved() &&
        !child->output_ordering().empty() && node->output_ordering().empty(),
        "WriteFiles retains its output/partition expression scope without inheriting child ordering");
    check(node->arg_string(0).empty() && node->arg_string(100).empty() && node->simple_string(1) == "WriteFiles",
        "source stringArgs contains only the excluded ordinary child");
    const auto code = node->code_arguments();
    check(code.find("FileFormat@") != std::string::npos && code.find("Some(BucketSpec(8,") != std::string::npos &&
        code.find("option_26") != std::string::npos && code.find("value_26") != std::string::npos &&
        code.find("\"part\":\"value\"") != std::string::npos,
        "asCode includes all six Product fields and untruncated maps independently of stringArgs");
    const auto original_conf = lemo::sql::internal::SQLConf::get();
    const auto conf = original_conf->clone();
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        const std::string limit_key = "spark.sql.debug.maxToStringFields";
        conf->set_conf_string(limit_key, "1");
        const auto fields = node->json_fields();
        check(fields.size() == 6 && fields[0].first == "child" && fields[0].second == child->to_json() &&
            fields[1] == std::make_pair(std::string("fileFormat"), std::string("null")) &&
            fields[2].first == "partitionColumns" && fields[2].second.find("file_1") != std::string::npos &&
            fields[3].first == "bucketSpec" && fields[3].second.find("[file_0, ... 26 more fields]") != std::string::npos &&
            fields[3].second.find("\"sortColumnNames\":[]") != std::string::npos &&
            fields[4] == std::make_pair(std::string("options"), std::string("null")) &&
            fields[5] == std::make_pair(std::string("staticPartitions"), std::string("null")) &&
            node->code_arguments().find("option_26") != std::string::npos &&
            node->code_arguments().find("Some(BucketSpec(8,[\"file_0\",\"file_1\"") != std::string::npos,
            "source JSON preserves opaque fields as null and truncates only nonempty BucketSpec string sequences");
        conf->set_conf_string(limit_key, "0");
        check(node->json_fields()[3].second.find("[... 27 more fields]") != std::string::npos,
            "BucketSpec JSON uses global zero limit while ordinary argString stays empty");
    });
    check(lemo::sql::internal::SQLConf::get() == original_conf,
        "configuration scope restores the original SQLConf identity");
    const auto none = make<ds::WriteFiles>(child, format, Attrs{}, std::nullopt, ds::WriteFilesOptions{}, ds::TablePartitionSpec{});
    check(none->json_fields()[2].second == "[]" && none->json_fields()[3].second == "null" &&
        none->json_fields()[4].second == "null" && none->code_arguments().find(",None,{},{}") != std::string::npos &&
        !node->fast_equals(*none), "empty maps, empty partition columns and no bucket keep their source Product meanings");
    const auto changed_format = make<ds::WriteFiles>(child, make<DescriptionHiveFileFormat>(), columns, bucket, options, partitions);
    const auto changed_columns = make<ds::WriteFiles>(child, format, Attrs{attrs[1], attrs[0]}, bucket, options, partitions);
    auto other_options = options; other_options["option_26"] = "changed";
    const auto changed_options = make<ds::WriteFiles>(child, format, columns, bucket, other_options, partitions);
    auto other_partitions = partitions; other_partitions["empty"] = "changed";
    const auto changed_partitions = make<ds::WriteFiles>(child, format, columns, bucket, options, other_partitions);
    check(!node->fast_equals(*changed_format) && !node->fast_equals(*changed_columns) &&
        !node->fast_equals(*changed_options) && !node->fast_equals(*changed_partitions),
        "FileFormat identity, partition sequence and the two map fields remain independent parameters");
    const c::TreeNodeTag<std::string> tag{"write-files-source-contract"}; node->set_tag_value(tag, std::string("retained"));
    const auto clone = cast<const ds::WriteFiles>(node->clone());
    check(clone && clone != node && clone->child() != child && clone->child()->fast_equals(*child) &&
        clone->file_format() == format && clone->partition_columns() == columns && clone->bucket_spec() == node->bucket_spec() &&
        clone->options() == options && clone->static_partitions() == partitions && !clone->analyzed() &&
        clone->get_tag_value(tag) == std::optional<std::string>("retained") && clone->fast_equals(*node) && clone->hash_code() == node->hash_code(),
        "clone copies only the logical child, retains hidden descriptors and preserves structural equality/hash/tags");
    node->set_analyzed();
    const auto analyzed_clone = cast<const ds::WriteFiles>(node->clone());
    const auto copy = cast<const ds::WriteFiles>(node->make_copy({input}));
    check(analyzed_clone->analyzed() && analyzed_clone->child()->analyzed() && copy && !copy->analyzed() && copy->child() == input &&
        copy->file_format() == format && copy->partition_columns() == columns && copy->options() == options && copy->static_partitions() == partitions,
        "clone restores analyzed; explicit child copy keeps fields while rebuilding root analysis state");
    const auto renamed = attrs[0]->with_name("rewritten_partition");
    const auto rewritten = cast<const ds::WriteFiles>(node->map_expressions([&](const Expr &value) -> Expr {
        return value == columns[0] ? Expr(renamed) : value;
    }));
    check(rewritten && rewritten->child() == child && rewritten->partition_columns() == Attrs({renamed, attrs[1]}) &&
        rewritten->file_format() == format && rewritten->bucket_spec() == node->bucket_spec() &&
        rewritten->options() == options && rewritten->static_partitions() == partitions,
        "expression rewrite changes only the actual partition attribute list");
    rejects([&] { node->map_expressions([](const Expr &) -> Expr { return make<c::Literal>(d::Value::INTEGER(1)); }); }, "require Attributes");
    rejects([&] { node->make_copy({}); }, "exactly one logical child");
    rejects([&] { make<ds::WriteFiles>(Ptr{}, format, columns, bucket, options, partitions); }, "actual child and FileFormat");
    rejects([&] { make<ds::WriteFiles>(child, ds::FileFormat::Ptr{}, columns, bucket, options, partitions); }, "actual child and FileFormat");
    rejects([&] { make<ds::WriteFiles>(child, format, Attrs{c::AttributePtr{}}, bucket, options, partitions); }, "actual partition Attributes");
    check(format->calls == 0, "LP diagnostics, metadata, hashing and rewrites never invoke the file-format provider");
}
class LogicalRelationSourceProbe final : public lemo::sql::sources::BaseRelation {
    struct GCArgs { std::tuple<c::QualifiedNative<c::PlanSchema>, int64_t> fields; };
    friend struct c::NodeFactory<LogicalRelationSourceProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::PlanSchema schema, int64_t bytes) {
        return {{c::qualify_native(std::move(schema)), bytes}};
    }
public:
    LogicalRelationSourceProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseRelation(access), fields_(std::move(args.fields)) {}
    mutable int schema_calls = 0, session_calls = 0, size_calls = 0, description_calls = 0;
    mutable bool fail_schema = false, fail_size = false;
    lemo::execution::QueryExecutionSession::Ptr spark_session() const override { ++session_calls; throw std::logic_error("unexpected relation Session"); }
    c::PlanSchema schema() const override { ++schema_calls; if (fail_schema) throw std::logic_error("schema probe failure"); return fields_.get<0>().get(); }
    int64_t size_in_bytes() const override { ++size_calls; if (fail_size) throw std::logic_error("size probe failure"); return fields_.get<1>(); }
    std::string to_string() const override { ++description_calls; return "SourceRelationFixture"; }
    void Trace(cppgc::Visitor *v) const override { BaseRelation::Trace(v); fields_.Trace(v); }
private:
    c::PlanningFields<c::QualifiedNative<c::PlanSchema>, int64_t> fields_;
};
class LogicalRelationIndexProbe final : public lemo::execution::datasources::FileIndex {
    struct GCArgs {}; friend struct c::NodeFactory<LogicalRelationIndexProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    LogicalRelationIndexProbe(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileIndex(access) {}
    mutable int refresh_calls = 0;
    std::vector<std::string> root_paths() const override { throw std::logic_error("unexpected root discovery"); }
    std::vector<lemo::execution::QualifiedCachePath> root_paths(const lemo::execution::QualifiedCachePath &) const override { throw std::logic_error("unexpected qualified root discovery"); }
    std::vector<lemo::execution::datasources::PartitionDirectory> list_files(const Expressions &, const Expressions &) const override { throw std::logic_error("unexpected file discovery"); }
    std::vector<std::string> input_files() const override { throw std::logic_error("unexpected input files"); }
    int64_t size_in_bytes() const override { throw std::logic_error("unexpected index size"); }
    c::PlanSchema partition_schema() const override { throw std::logic_error("unexpected partition schema"); }
    void refresh() const override { ++refresh_calls; }
};
class LogicalRelationMetadataFormat final : public lemo::execution::datasources::FileFormat {
    struct GCArgs {}; friend struct c::NodeFactory<LogicalRelationMetadataFormat>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    LogicalRelationMetadataFormat(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileFormat(access) {}
    mutable int metadata_reads = 0, forbidden_calls = 0;
    mutable bool fail_metadata = false;
    std::vector<c::StructField> metadata_schema_fields() const override {
        ++metadata_reads; if (fail_metadata) throw std::logic_error("metadata probe failure");
        return FileFormat::metadata_schema_fields();
    }
    std::optional<c::PlanSchema> infer_schema(lemo::execution::QueryExecutionSession::Ptr, const std::map<std::string, std::string> &, const std::vector<lemo::execution::datasources::FileFormatFileStatus> &) const override { ++forbidden_calls; throw std::logic_error("unexpected format inference"); }
    lemo::execution::datasources::OutputWriterFactory::Ptr prepare_write(lemo::execution::QueryExecutionSession::Ptr, lemo::execution::datasources::FileWriteJobContext &, const c::CaseInsensitiveStringMap &, const c::PlanSchema &) const override { ++forbidden_calls; throw std::logic_error("unexpected format writer"); }
};
void logical_relation_source_contracts() {
    namespace ds = lemo::execution::datasources;
    auto access = c::CurrentAccess::get();
    const auto original_conf = lemo::sql::internal::SQLConf::get();
    const auto conf = original_conf->clone();
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        const std::vector<std::string> keys{"spark.sql.cbo.enabled", "spark.sql.cbo.planStats.enabled", "spark.sql.caseSensitive", "spark.test.noSerdeInExplain"};
        conf->set_conf_string(keys[3], "false");
        c::PlanSchema schema;
        for (int i = 0; i < 27; ++i) schema.fields.push_back({"relation_col_" + std::to_string(i), d::LogicalType::INTEGER, i != 0, {}, {}});
        const auto nested_type = d::LogicalType::STRUCT({{"nested", d::LogicalType::INTEGER}});
        const auto nested_facts = c::TypeAnnotations::struct_type(nested_type, {c::StructField{"nested", d::LogicalType::INTEGER, false, {}, {}}});
        schema.fields[0] = c::StructField{"relation_col_0", nested_type, false, {}, nested_facts};
        const auto raw = c::MetadataBuilder{}.put("__CHAR_VARCHAR_TYPE_STRING", std::string("varchar(12)")).build();
        schema.fields.back() = c::StructField{"relation_col_26", d::LogicalType::VARCHAR, true, raw, {}};
        const auto provider = make<LogicalRelationSourceProbe>(schema, 321);
        const auto plain = ds::LogicalRelation::from_relation(access, provider);
        check(provider->schema_calls == 1 && plain->output().size() == 27 && !plain->catalog_table() && !plain->is_streaming() && !plain->get_stream() &&
            c::same_type_annotations(plain->output()[0]->type_annotations(), nested_facts) && !plain->output()[0]->nullable() &&
            plain->output().back()->metadata() == raw && plain->output().back()->data_type() == d::LogicalType::VARCHAR,
            "factory reads already-qualified schema once and preserves nested facts and raw character annotations");
        auto table = description_metadata(c::TableIdentifier("source", "db", "cat"));
        table.schema = {}; table.storage.serde = "FixtureSerde";
        table.stats = c::CatalogStatistics{c::BigInt(256), c::BigInt(7), {}};
        const auto node = ds::LogicalRelation::from_relation(access, provider, table);
        check(provider->schema_calls == 2 && node->catalog_table() == std::optional<c::CatalogTable>(table) && node->children().empty() &&
            node->expressions().size() == 27 && node->output()[1]->expr_id() != plain->output()[1]->expr_id(),
            "table factory still uses relation schema and creates fresh attributes, not catalog schema");
        provider->fail_schema = true;
        rejects([&] { ds::LogicalRelation::from_relation(access, provider); }, "schema probe failure");
        provider->fail_schema = false;
        const auto recovered_factory = ds::LogicalRelation::from_relation(access, provider);
        check(provider->schema_calls == 4 && recovered_factory->output().size() == 27, "factory failure propagates and does not prevent a later schema acquisition");
        provider->fail_schema = true;
        const auto attrs = node->output();
        const auto last_same_id = attrs[1]->with_name("later_same_id");
        const auto duplicate_ids = make<ds::LogicalRelation>(provider, Attrs{attrs[1], last_same_id});
        const auto last_mapping = duplicate_ids->attribute_map().get(*attrs[1]);
        check(last_mapping && *last_mapping == last_same_id, "attributeMap source map construction keeps the last value for a repeated ExprId");
        const auto mapped = node->attribute_map().get(*attrs[1]->with_name("different_capitalization"));
        check(mapped && *mapped == attrs[1] && node->attribute_map().get(*attrs[2]) == std::optional<c::PlanningBorrow<const c::AttributeReference>>(cast<const c::AttributeReference>(attrs[2])),
            "attributeMap retains original attribute objects and uses ExprId rather than display name");
        check(node->simple_string(0) == "Relation cat.db.source[... 27 more fields] SourceRelationFixture" &&
            node->simple_string(1) == "Relation cat.db.source[" + attrs[0]->simple_string(1) + ",... 26 more fields] SourceRelationFixture" &&
            plain->simple_string(0) == "Relation [... 27 more fields] SourceRelationFixture",
            "custom Relation simpleString includes unquoted catalog identity and exact truncation count");
        check(node->arg_string(1).find("SourceRelationFixture, [") == 0 && node->arg_string(1).find("FixtureSerde") != std::string::npos &&
            node->code_arguments().find("relation_col_26") != std::string::npos && node->code_arguments().find("FixtureSerde") != std::string::npos,
            "generic Product argString and full code stay separate from custom simpleString");
        const auto json = node->json_fields();
        check(json.size() == 5 && json[0] == std::make_pair(std::string("relation"), std::string("null")) &&
            json[1].first == "output" && json[1].second.find("relation_col_26") != std::string::npos &&
            json[2].first == "catalogTable" && json[2].second.find("FixtureSerde") != std::string::npos &&
            json[3] == std::make_pair(std::string("isStreaming"), std::string("false")) &&
            json[4] == std::make_pair(std::string("stream"), std::string("null")), "JSON retains all five Product fields with opaque provider/stream descriptors");
        conf->set_conf_string(keys[3], "true");
        check(node->arg_string(1).find("FixtureSerde") == std::string::npos && node->simple_string(0).find("cat.db.source") != std::string::npos &&
            node->code_arguments().find("FixtureSerde") != std::string::npos, "test serde display flag does not erase full Product diagnostics");
        conf->set_conf_string(keys[3], "TrUe");
        check(node->arg_string(1).find("FixtureSerde") == std::string::npos, "serde flag follows Scala case-insensitive true");
        conf->set_conf_string(keys[3], u8"fal\u017fe");
        check(node->arg_string(1).find("FixtureSerde") != std::string::npos, "Java LONG S fold remains false in the fixed Scala boolean grammar");
        conf->set_conf_string(keys[3], " false ");
        rejects([&] { node->arg_string(1); }, "invalid boolean");
        conf->set_conf_string(keys[3], "invalid");
        rejects([&] { node->arg_string(1); }, "invalid boolean");
        check(node->simple_string(0).find("Relation cat.db.source[") == 0, "custom simpleString does not read the generic CatalogTable serde flag");
        conf->set_conf_string(keys[3], "false");
        conf->set_conf_string(keys[0], "false"); conf->set_conf_string(keys[1], "false");
        const auto stats_node = make<ds::LogicalRelation>(provider, Attrs{attrs[1]}, table);
        provider->fail_size = true;
        check(stats_node->compute_stats({}).size_in_bytes == c::BigInt(256) && !stats_node->compute_stats({}).row_count,
            "catalog stats bypass provider size and Session when estimation flags are off");
        conf->set_conf_string(keys[1], "true");
        check(stats_node->compute_stats({}).row_count == c::BigInt(7), "planStats flag uses active query SQLConf rather than provider Session");
        conf->set_conf_string(keys[1], "false"); conf->set_conf_string(keys[0], "true");
        check(stats_node->compute_stats({}).row_count == c::BigInt(7), "CBO flag independently enables catalog row statistics");
        provider->fail_size = false;
        check(plain->compute_stats({}).size_in_bytes == c::BigInt(321) && provider->size_calls == 1 && provider->session_calls == 0,
            "absent catalog statistics alone use the provider's size estimate");
        check(plain->metadata_output().empty() && plain->with_metadata_columns() == plain, "non-file relation has no metadata output and keeps identity");
        const c::TreeNodeTag<std::string> tag{"logical-relation-source-contract"}; node->set_tag_value(tag, std::string("retained")); node->set_analyzed();
        const auto clone = cast<const ds::LogicalRelation>(node->clone());
        const auto fresh = cast<const ds::LogicalRelation>(node->new_instance());
        check(clone && clone != node && clone->relation() == provider && clone->output() == attrs && clone->analyzed() &&
            clone->get_tag_value(tag) == std::optional<std::string>("retained") && clone->fast_equals(*node) && clone->hash_code() == node->hash_code(),
            "ordinary leaf clone shares output objects and provider while preserving tags/analyzed/equality/hash");
        check(fresh && fresh->relation() == provider && fresh->catalog_table() == node->catalog_table() && !fresh->analyzed() && !fresh->get_tag_value(tag) &&
            fresh->output()[1]->expr_id() != attrs[1]->expr_id() && fresh->output()[1]->name() == attrs[1]->name() &&
            c::same_type_annotations(fresh->output()[0]->type_annotations(), attrs[0]->type_annotations()), "newInstance freshens every ExprId with source plain-copy tag/analysis semantics");
        const auto canonical = cast<const ds::LogicalRelation>(node->canonicalized());
        check(canonical && canonical->relation() == provider && !canonical->catalog_table() && canonical->output()[0]->expr_id().id == 0 &&
            canonical->fast_equals(*fresh->canonicalized()), "canonicalization ignores catalog metadata and normalizes output identity");
        const auto without_table = make<ds::LogicalRelation>(provider, attrs);
        const auto different_provider = make<ds::LogicalRelation>(make<LogicalRelationSourceProbe>(schema, 321), attrs, table);
        check(!node->fast_equals(*without_table) && !node->fast_equals(*different_provider) &&
            node->canonicalized()->fast_equals(*without_table->canonicalized()),
            "catalog presence and provider equality affect Product identity while canonicalization removes catalog only");
        const auto found = ds::LogicalRelationWithTable::unapply(node);
        check(found && found->first == provider && found->second == node->catalog_table() && !ds::LogicalRelationWithTable::unapply(make<c::OneRowRelation>()),
            "LogicalRelationWithTable extracts the original provider and optional catalog only for this role");
        node->refresh(); check(provider->session_calls == 0, "ordinary BaseRelation refresh does not consult a Session");
        conf->set_conf_string(keys[2], "false");
        const auto session = make<DescriptionRDDSession>(99);
        const auto index = make<LogicalRelationIndexProbe>();
        const auto format = make<LogicalRelationMetadataFormat>();
        c::PlanSchema file_schema; file_schema.fields.push_back({"_METADATA", d::LogicalType::INTEGER, false, {}, {}});
        const auto fs = make<ds::HadoopFsRelation>(index, c::PlanSchema{}, file_schema, std::nullopt, format, ds::WriteOptions{}, session);
        const auto session_reads = session->conf_reads;
        const auto user = make<c::AttributeReference>("_METADATA", d::LogicalType::INTEGER, false);
        const auto file_node = make<ds::LogicalRelation>(fs, Attrs{user});
        file_node->set_tag_value(tag, std::string("file"));
        const auto file_hash = file_node->hash_code();
        conf->set_conf_string(keys[2], "true"); format->fail_metadata = true;
        rejects([&] { file_node->metadata_output(); }, "metadata probe failure");
        format->fail_metadata = false;
        const auto metadata = file_node->metadata_output();
        check(metadata.size() == 1 && metadata[0]->name() == "_metadata" && format->metadata_reads == 2 &&
            file_node->metadata_output() == metadata && session->conf_reads == session_reads,
            "metadata lazy failure retries and then caches using query case sensitivity without provider Session reads");
        check(file_node->hash_code() == file_hash && file_node->fast_equals(*make<ds::LogicalRelation>(fs, Attrs{user})),
            "derived metadata cache is excluded from equality and hash");
        conf->set_conf_string(keys[2], "false");
        check(file_node->metadata_output() == metadata && format->metadata_reads == 2, "cached metadata is not recomputed when later query configuration changes");
        const auto insensitive = make<ds::LogicalRelation>(fs, Attrs{user});
        check(insensitive->metadata_output()[0]->name() == "__metadata", "fresh instance resolves case-insensitive metadata conflict by prefix");
        const auto extended = cast<const ds::LogicalRelation>(file_node->with_metadata_columns());
        check(extended && extended != file_node && extended->output().size() == 2 && extended->output()[1] == metadata[0] &&
            extended->get_tag_value(tag) == std::optional<std::string>("file") && extended->with_metadata_columns() == extended,
            "metadata extension preserves tags and becomes identity-idempotent by actual metadata ExprId");
        const auto file_clone = cast<const ds::LogicalRelation>(file_node->clone());
        const auto before_clone_metadata = format->metadata_reads;
        check(file_clone->metadata_output()[0]->expr_id() != metadata[0]->expr_id() && format->metadata_reads == before_clone_metadata + 1,
            "ordinary leaf clone rebuilds derived metadata lazy state");
        file_node->refresh();
        check(index->refresh_calls == 1 && format->forbidden_calls == 0 && session->conf_reads == session_reads,
            "file refresh delegates once to the index and never enumerates files or initializes a writer");
        rejects([&] { make<ds::LogicalRelation>(lemo::sql::sources::BaseRelation::Ptr{}, attrs); }, "actual BaseRelation");
        rejects([&] { make<ds::LogicalRelation>(provider, Attrs{c::AttributePtr{}}); }, "AttributeReference");
        rejects([&] { node->map_expressions([](const Expr &) -> Expr { return make<c::Literal>(d::Value::INTEGER(1)); }); }, "requires AttributeReference");
        rejects([&] { node->make_copy({plain}); }, "is a leaf");
        check(provider->session_calls == 0 && provider->schema_calls == 4, "pure LP helpers do not re-read provider schema or Session");
    });
    check(lemo::sql::internal::SQLConf::get() == original_conf,
        "configuration scope restores the original SQLConf identity");
}
void insert_hadoop_source_contracts() {
    namespace ds = lemo::execution::datasources;
    namespace e = lemo::execution;
    Attrs attrs; std::vector<std::string> names;
    ds::WriteOptions options{{"url", "private-value"}, {"PASSWORD", "credential-value"}, {"keep", "visible"}};
    for (int i = 0; i < 27; ++i) {
        names.push_back("insert_" + std::to_string(i));
        attrs.push_back(make<c::AttributeReference>(names.back(), d::LogicalType::INTEGER));
    }
    const auto input = make<c::LocalRelation>(attrs);
    const auto order = make<c::SortOrder>(attrs.front(), c::SortDirection::ascending())
        ->with_native_binding({d::LogicalType::INTEGER, d::LogicalType::INTEGER});
    const auto query = make<c::Sort>(c::SortOrder::Ordering{order}, false, input);
    const auto format = make<DescriptionHiveFileFormat>();
    const auto index = make<LogicalRelationIndexProbe>();
    const Attrs partitions{attrs[0], attrs[1]};
    const ds::TablePartitionSpec statics{{names[0], ""}};
    auto table = description_metadata(c::TableIdentifier("destination", "db", "cat"));
    table.storage.serde = "InsertFixtureSerde";
    const c::BucketSpec bucket(8, {names[2]}, {names[3]}, 100);
    const auto build = [&](const ds::WriteOptions &opts, lemo::sql::SaveMode mode = lemo::sql::SaveMode::Overwrite,
                           const ds::TablePartitionSpec &fixed = ds::TablePartitionSpec{}) {
        return make<ds::InsertIntoHadoopFsRelationCommand>("/source/path", fixed, true, partitions,
            std::optional<c::BucketSpec>{}, format, opts, query, mode, std::optional<c::CatalogTable>{},
            e::CacheFileIndex::Ptr{}, names);
    };
    const auto node = make<ds::InsertIntoHadoopFsRelationCommand>("/source/path", statics, true, partitions,
        bucket, format, options, query, lemo::sql::SaveMode::Overwrite, table, index, names);
    check(dynamic_cast<const ds::V1WriteCommand *>(node.operator->()) && node->query() == query && node->child() == query &&
        node->children().to_vector() == c::LogicalPlan::Children{query}, "Hadoop insert retains its V1 unary query child");
    check(node->output().empty() && node->resolved(), "Hadoop insert must resolve with empty result output");
    check(node->expressions().size() == 2 && node->expressions()[0] == attrs[0] && node->expressions()[1] == attrs[1],
        "Hadoop insert must expose both partition expressions");
    check(node->references().size() == 2 && node->missing_input().empty(),
        "Hadoop insert references must come from both partition expressions");
    check(node->output_ordering().empty(), "Hadoop insert must have empty result ordering");
    check(node->output_path() == "/source/path" && node->static_partitions() == statics && node->if_partition_not_exists() &&
        node->partition_columns() == partitions && node->bucket_spec() == bucket && node->file_format() == format &&
        node->options() == options && node->mode() == lemo::sql::SaveMode::Overwrite && node->catalog_table() == table &&
        node->file_index() == index && node->output_column_names() == names && !node->host() &&
        node->output_columns().size() == names.size() && node->output_columns().back()->name() == names.back(),
        "all twelve source constructor fields and native uninstalled host are retained");
    const c::TreeNodeTag<std::string> tag{"insert-hadoop-source"}; node->set_tag_value(tag, std::string("kept")); node->set_analyzed();
    const auto clone = cast<const ds::InsertIntoHadoopFsRelationCommand>(node->clone());
    const auto copy = cast<const ds::InsertIntoHadoopFsRelationCommand>(node->make_copy({input}));
    check(clone && clone != node && clone->query() != query && clone->query()->fast_equals(*query) && clone->analyzed() &&
        clone->get_tag_value(tag) == "kept" && clone->file_format() == format && clone->file_index() == index &&
        clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && copy && !copy->analyzed() &&
        copy->query() == input && copy->static_partitions() == statics && copy->bucket_spec() == bucket &&
        copy->catalog_table() == table && copy->options() == options && copy->output_column_names() == names,
        "clone restores analyzed and tags; ordinary child copy retains all hidden fields and starts fresh analysis state");
    const auto renamed = attrs[0]->with_name("rewritten_partition");
    const auto rewritten = cast<const ds::InsertIntoHadoopFsRelationCommand>(node->map_expressions([&](const Expr &value) -> Expr {
        return value == attrs[0] ? Expr(renamed) : value;
    }));
    check(rewritten && rewritten->query() == query && rewritten->partition_columns() == Attrs({renamed, attrs[1]}) &&
        rewritten->static_partitions() == statics && rewritten->bucket_spec() == bucket && rewritten->file_index() == index &&
        rewritten->options() == options && rewritten->catalog_table() == table && !rewritten->fast_equals(*node),
        "partition expression rewrite does not rewrite static map keys or other source fields");
    const auto original_conf = lemo::sql::internal::SQLConf::get();
    const auto conf = original_conf->clone();
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        const std::vector<std::string> keys{"spark.sql.sources.partitionOverwriteMode", "spark.sql.maxConcurrentOutputFileWriters",
            "spark.sql.debug.maxToStringFields", "spark.sql.redaction.options.regex", "spark.test.noSerdeInExplain"};
        conf->set_conf_string(keys[0], "DYNAMIC"); conf->set_conf_string(keys[1], "0"); conf->set_conf_string(keys[4], "false");
        const auto lazy = build({});
        check(lazy->dynamic_partition_overwrite(), "dynamic overwrite uses current query configuration on first evaluation");
        conf->set_conf_string(keys[0], "STATIC");
        check(lazy->dynamic_partition_overwrite() && !build({})->dynamic_partition_overwrite() &&
            build({{"PARTITIONOVERWRITEMODE", "dYnAmIc"}})->dynamic_partition_overwrite() &&
            !build({{"partitionOverwriteMode", "STATIC"}})->dynamic_partition_overwrite(),
            "successful lazy value is retained, fresh nodes see configuration, case-insensitive option overrides config");
        check(!build({{"partitionOverwriteMode", "DYNAMIC"}}, lemo::sql::SaveMode::Append)->dynamic_partition_overwrite() &&
            !build({{"partitionOverwriteMode", "DYNAMIC"}}, lemo::sql::SaveMode::Ignore)->dynamic_partition_overwrite() &&
            !build({{"partitionOverwriteMode", "DYNAMIC"}}, lemo::sql::SaveMode::Overwrite, {{names[0], "a"}, {names[1], "b"}})->dynamic_partition_overwrite(),
            "dynamic overwrite requires overwrite mode and at least one nonstatic partition column");
        const auto invalid = build({{"partitionOverwriteMode", "unsupported"}});
        rejects([&] { invalid->dynamic_partition_overwrite(); }, "Unknown partitionOverwriteMode");
        rejects([&] { invalid->dynamic_partition_overwrite(); }, "Unknown partitionOverwriteMode");
        const auto no_bucket = build({}, lemo::sql::SaveMode::Overwrite, statics);
        const auto ordering = no_bucket->required_ordering();
        check(ordering.size() == 1 && ordering[0]->child()->fast_equals(*attrs[1]),
            "required ordering delegates the actual output and static-prefix count to V1WritesUtils");
        conf->set_conf_string(keys[1], "1");
        check(no_bucket->required_ordering().empty(), "qualified concurrent-writer option suppresses ordinary partition ordering");
        rejects([&] { node->required_ordering(); }, "bucket");
        const auto short_text = node->arg_string(1);
        check(short_text.find("/source/path") != std::string::npos && short_text.find("... 26 more fields") != std::string::npos &&
            short_text.find("8 buckets, bucket columns: [insert_2], sort columns: [insert_3]") != std::string::npos &&
            short_text.find("InsertFixtureSerde") != std::string::npos && short_text.find("credential-value") == std::string::npos &&
            short_text.find("*********(redacted)") != std::string::npos && short_text.find("Sort ") == std::string::npos,
            "human Product display redacts maps then truncates lists, keeps bucket/catalog and omits the query child");
        conf->set_conf_string(keys[4], "true");
        check(node->arg_string(100).find("InsertFixtureSerde") == std::string::npos && node->options() == options,
            "serde control and display redaction leave stored fields unchanged");
        const auto code = node->code_arguments();
        check(code.find("insert_26") != std::string::npos && code.find("InsertFixtureSerde") != std::string::npos &&
            code.find("credential-value") != std::string::npos && code.find("Some(FileIndex@") != std::string::npos &&
            code.find(query->as_code()) != std::string::npos && code.find("Some(BucketSpec(8,") != std::string::npos,
            "full code preserves twelve source fields without human truncation or provider invocation");
        conf->set_conf_string(keys[2], "1");
        const auto fields = node->json_fields();
        check(fields.size() == 12 && fields[0] == std::make_pair(std::string("outputPath"), std::string("null")) &&
            fields[1].second == "null" && fields[2].second == "true" && fields[3].second.find("insert_1") != std::string::npos &&
            fields[4].second.find("numBuckets") != std::string::npos && fields[5].second == "null" && fields[6].second == "null" &&
            fields[7].second == query->to_json() && fields[8].second == "null" && fields[9].second.find("InsertFixtureSerde") != std::string::npos &&
            fields[10].second == "null" && fields[11].second == "\"[insert_0, ... 26 more fields]\"",
            "source JSON uses opaque nulls/maps and global string-sequence limit, with native expanded child/catalog descriptors");
        conf->set_conf_string(keys[3], "custom");
        rejects([&] { node->arg_string(25); }, "custom Java SQLConf option redaction regex");
        check(!node->code_arguments().empty(), "full code does not depend on human Java regex qualification");
        const auto physical = make<DescriptionRDDPartitioningExec>(make<c::UnknownPartitioning>(0));
        const auto session = make<DescriptionRDDSession>(99);
        rejects([&] { node->run(session, physical); }, "actual file-relation insert Session/filesystem/catalog host unavailable");
        check(index->refresh_calls == 0 && format->calls == 0 && session->conf_reads == 0,
            "uninstalled native host refuses before filesystem/catalog/format/Session side effects");
        rejects([&] { node->make_copy({}); }, "one logical query child");
        rejects([&] { node->map_expressions([](const Expr &) -> Expr { return make<c::Literal>(d::Value::INTEGER(1)); }); }, "not an Attribute");
        rejects([&] { make<ds::InsertIntoHadoopFsRelationCommand>("", statics, false, partitions, std::nullopt, format,
            options, query, lemo::sql::SaveMode::Overwrite, std::nullopt, e::CacheFileIndex::Ptr{}, names); }, "actual output path");
    });
    check(lemo::sql::internal::SQLConf::get() == original_conf,
        "configuration scope restores the original SQLConf identity");
}

void save_hive_description_contracts() {
    namespace ds = lemo::execution::datasources;
    namespace h = lemo::execution::hive;
    auto access = c::CurrentAccess::get();
    Attrs attributes; std::vector<std::string> names;
    for (int i = 0; i < 27; ++i) { names.push_back("hive_out_" + std::to_string(i)); attributes.push_back(make<c::AttributeReference>(names.back(), d::LogicalType::INTEGER)); }
    const auto query = make<c::LocalRelation>(attributes);
    const auto provider = make<DescriptionObjectFunction<ds::CreatableRelationProviderDescription>>();
    const auto options = ds::SaveIntoDataSourceCommand::Options(ds::SaveIntoDataSourceCommand::Map{{"password", "private-value"}, {"url", "connection-target"}, {"driver", "visible-driver"}});
    const auto save = make<ds::SaveIntoDataSourceCommand>(query, provider, options, lemo::sql::SaveMode::Overwrite);
    const auto display = save->simple_string();
    check(display.find("private-value") == std::string::npos && display.find("connection-target") == std::string::npos && display.find("visible-driver") != std::string::npos && save->option("password") == "private-value",
        "SaveIntoDataSourceCommand applies both source SQLConf redaction patterns to display only");
    const auto ci_options = ds::SaveIntoDataSourceCommand::Options(c::qualify_native(c::CaseInsensitiveStringMap({{"MixedCase", "kept"}})));
    const auto ci_save = make<ds::SaveIntoDataSourceCommand>(query, provider, ci_options, lemo::sql::SaveMode::Append);
    const c::TreeNodeTag<std::string> parent_tag{"save-parent-tag"}, query_tag{"save-query-tag"};
    ci_save->set_tag_value(parent_tag, std::string("parent")); query->set_tag_value(query_tag, std::string("child"));
    const auto clone = cast<const ds::SaveIntoDataSourceCommand>(ci_save->clone());
    check(clone && clone->options().index() == 1 && clone->option("MIXEDCASE") == "kept" && clone->data_source() == provider && clone->query() != query && clone->query()->fast_equals(*query) &&
        clone->query()->get_tag_value(query_tag) == "child" && !clone->get_tag_value(parent_tag), "source custom Save clone preserves map container kind and clones hidden query, without copying parent tags");
    check(save->children().empty() && save->inner_children().size() == 1 && save->expressions().empty() && save->output().empty() && save->resolved(), "Save has hidden inner query rather than ordinary child or expression");
    const auto cte_save = cast<const ds::SaveIntoDataSourceCommand>(save->with_cte_defs({}));
    const auto saved_query = cast<const c::WithCTE>(cte_save->query());
    check(saved_query && saved_query->plan() == query && saved_query->cte_defs().empty() &&
        cte_save->data_source() == provider && cte_save->options().index() == save->options().index(),
        "Save CTE wrapping retains the exact hidden query and empty definitions");
    rejects([&] { save->run({}); }, "no enabled creatable provider/cache consumer");
    ConfScope{}.with_sql_conf({{"spark.sql.redaction.options.regex", "custom-pattern"}}, [&] {
        rejects([&] { save->simple_string(); }, "custom Java SQLConf option redaction regex is not qualified");
    });
    auto table = description_metadata(c::TableIdentifier("hive_target", "db", "cat")); table.table_type = c::CatalogTableType::MANAGED;
    table.storage = {std::string("relative-hive-output"), std::string("input"), std::string("output"), std::string("serde"), true, {{"format-option", "retained"}}};
    table.schema.fields.clear();
    const auto ctas = make<h::CreateHiveTableAsSelectCommand>(table, query, names, lemo::sql::SaveMode::ErrorIfExists);
    const auto directory = make<h::InsertIntoHiveDirCommand>(true, table.storage, query, true, names);
    const auto format = make<DescriptionHiveFileFormat>();
    const auto path = make<DescriptionObjectFunction<h::HiveTempPathDescription>>();
    using Value = h::hive_write_description::PartitionValue;
    h::InsertIntoHiveTable::PartitionMap partitions{{"dynamic", Value{}}, {"null", Value(std::in_place, std::nullopt)}, {"empty", Value(std::in_place, std::string{})}, {"value", Value(std::in_place, std::string("v"))}};
    const auto insert = make<h::InsertIntoHiveTable>(table, partitions, query, true, true, names, Attrs{attributes.back()}, std::optional<c::BucketSpec>{}, ds::WriteOptions{{"key", "value"}}, format, path);
    const auto normalized = h::V1WritesHiveUtils::get_partition_spec(partitions);
    check(normalized.at("dynamic").empty() && normalized.at("empty").empty() && normalized.at("null") == "__HIVE_DEFAULT_PARTITION__" && normalized.at("value") == "v" &&
        insert->partition().at("dynamic") != insert->partition().at("empty") && insert->partition().at("empty") != insert->partition().at("null"), "Hive source None/Some(null)/Some(empty) remain distinct metadata while getPartitionSpec follows source conversion");
    rejects([&] { insert->static_partitions(); }, "Some(null) is not representable");
    auto non_null = partitions; non_null.erase("null");
    const auto static_insert = make<h::InsertIntoHiveTable>(table, non_null, query, false, false, names, Attrs{attributes.back()}, std::optional<c::BucketSpec>{}, ds::WriteOptions{}, format, path);
    check(static_insert->static_partitions().count("dynamic") == 0 && static_insert->static_partitions().at("empty").empty() && static_insert->static_partitions().at("value") == "v", "Hive static partitions filter only outer Option presence, retaining static empty values");
    const auto ordering = static_insert->required_ordering();
    check(ordering.size() == 1 && ordering[0]->references().contains(*attributes.back()) && format->calls == 0, "Hive requiredOrdering reuses existing V1 metadata helper without file-format callbacks");
    check(dynamic_cast<const h::SaveAsHiveFileRole *>(&*directory) && dynamic_cast<const h::SaveAsHiveFileRole *>(&*insert) && dynamic_cast<const ds::V1WriteCommand *>(&*insert), "Hive write trait composes with real DataWritingCommand/V1WriteCommand families");
    static_assert(std::is_abstract_v<ds::V1WriteCommand>, "V1 write metadata does not instantiate a command");
    static_assert(std::is_base_of_v<lemo::execution::command::DataWritingCommand, ds::V1WriteCommand>,
        "V1 metadata composes with source DataWritingCommand");
    const auto v1 = cast<const ds::V1WriteCommand>(static_insert);
    check(v1 && v1->file_format() == format && v1->partition_columns() == Attrs{attributes.back()} &&
        v1->static_partitions() == ds::TablePartitionSpec({{"empty", ""}, {"value", "v"}}) &&
        !v1->bucket_spec() && v1->options().empty() && v1->required_ordering().size() == 1 &&
        v1->required_ordering()[0]->references().contains(*attributes.back()) && v1->query() == query && v1->child() == query,
        "all six V1 methods dispatch through the actual abstract role and retain query/child identity");
    const auto v1_copy = cast<const ds::V1WriteCommand>(v1->make_copy({query}));
    check(v1_copy && v1_copy != v1 && v1_copy->file_format() == format &&
        v1_copy->partition_columns() == v1->partition_columns() && v1_copy->static_partitions() == v1->static_partitions() &&
        !v1_copy->bucket_spec() && v1_copy->options() == v1->options() && format->calls == 0,
        "V1 copy retains concrete descriptors without calling the file-format provider");
    const auto bucket = c::BucketSpec(4, {names[0]}, {}, 100);
    const auto bucketed_v1 = cast<const ds::V1WriteCommand>(make<h::InsertIntoHiveTable>(table, non_null,
        query, false, false, names, Attrs{attributes.back()}, bucket, ds::WriteOptions{{"MixedCase", "retained"}}, format, path));
    check(bucketed_v1->bucket_spec() && *bucketed_v1->bucket_spec() == bucket &&
        bucketed_v1->options().at("MixedCase") == "retained" && !bucketed_v1->options().count("mixedcase") && format->calls == 0,
        "V1 optional bucket and case-sensitive option map remain metadata without requiring a writer");
    check(h::V1WritesHiveUtils::get_options_with_hive_bucket_write(bucket).at("__hive_compatible_bucketed_table_insertion__") == "true" && h::V1WritesHiveUtils::get_options_with_hive_bucket_write({}).empty(), "Hive bucket-write option helper preserves source key and optional presence");
    for (const Ptr &plan : {Ptr(ctas), Ptr(directory), Ptr(insert), Ptr(save)}) check(plan->as_code().find("hive_out_26") != std::string::npos && plan->to_json().find("hive_out_26") != std::string::npos, "Hive and Save diagnostics preserve every query/output-name Product field");
    const auto ctas_clone = cast<const h::CreateHiveTableAsSelectCommand>(ctas->clone());
    const auto directory_clone = cast<const h::InsertIntoHiveDirCommand>(directory->clone());
    const auto insert_clone = cast<const h::InsertIntoHiveTable>(insert->clone());
    check(ctas_clone->query() == query && ctas_clone->fast_equals(*ctas) && directory_clone->query() != query && directory_clone->query()->fast_equals(*query) && insert_clone->file_format() == format &&
        insert_clone->hive_tmp_path() == path && insert_clone->fast_equals(*insert) && insert_clone->hash_code() == insert->hash_code(), "Hive leaf hidden query versus ordinary write child clone semantics retain provider references");
    insert->set_tag_value(h::InsertIntoHiveTable::by_ctas, std::monostate{});
    check(insert->get_tag_value(h::InsertIntoHiveTable::by_ctas).has_value(), "Hive BY_CTAS unit tag remains planning metadata");
    rejects([&] { ctas->run({}); }, "no enabled catalog/create/insert/cleanup consumer");
    rejects([&] { directory->run({}, {}); }, "no enabled write/staging/cleanup consumer");
    rejects([&] { insert->run({}, {}); }, "no enabled write/catalog/staging/cleanup consumer");
    rejects([&] { h::InsertIntoHiveTable::apply(access, table, partitions, query, true, false, names); }, "unported Hive file-format/Hadoop/temporary-path preparation");
    rejects([&] { make<h::CreateHiveTableAsSelectCommand>(table, make<c::UnresolvedRelation>(std::vector<std::string>{"unresolved"}), names, lemo::sql::SaveMode::Ignore); }, "query must be resolved");
    check(format->calls == 0, "missing Hive backend refuses before any file-format discovery/write callback");
}

class DescriptionDefaultColumnAnalysis final : public c::DefaultColumnAnalysisDescription {
    using Fields = c::PlanningFields<cppgc::Member<const c::Expression>, cppgc::Member<const c::connector::Literal>, std::vector<std::string>>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<DescriptionDefaultColumnAnalysis>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Expr expression, c::PlanningBorrow<const c::connector::Literal> value) { return {Fields({access.member(expression), access.member(value), {}})}; }
public:
    DescriptionDefaultColumnAnalysis(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : DefaultColumnAnalysisDescription(access), fields_(std::move(args.fields)) {}
    mutable int analyses = 0, evaluations = 0;
    Expr analyze(const std::string &column, const c::AnnotatedType &, const std::string &sql, const std::string &statement) const override {
        ++analyses; fields_.get<2>().push_back(column + '|' + sql + '|' + statement); return c::CurrentAccess::get().local(fields_.get<0>());
    }
    c::PlanningBorrow<const c::connector::Literal> evaluate_foldable(Expr) const override { ++evaluations; return c::CurrentAccess::get().local(fields_.get<1>()); }
    const std::vector<std::string> &calls() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { DefaultColumnAnalysisDescription::Trace(visitor); fields_.Trace(visitor); }
private: mutable Fields fields_;
};
void v2_column_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto old = make<c::AttributeReference>("old", d::LogicalType::INTEGER, true);
    const auto other = make<c::AttributeReference>("other", d::LogicalType::VARCHAR, true);
    const auto table = make<TestLeaf>(1060, Attrs{old, other}, Attrs{}, c::Statistics(20, 1));
    const auto field = make<c::ResolvedFieldName>(std::vector<std::string>{"nested"}, c::StructField{"old", d::LogicalType::INTEGER, true, {}});
    const auto unresolved_field = make<c::UnresolvedFieldName>(std::vector<std::string>{"nested"});
    const auto first = make<c::ResolvedFieldPosition>(c::TableChange::ColumnPosition::first(access));
    const auto after = make<c::ResolvedFieldPosition>(c::TableChange::ColumnPosition::after(access, "previous"));
    const auto unresolved_position = make<c::UnresolvedFieldPosition>(c::TableChange::ColumnPosition::after(access, "unresolved"));
    bool dtype_rejected = false, nullable_rejected = false;
    try { first->data_type(); } catch (const c::CatalystInternalError &) { dtype_rejected = true; }
    try { first->nullable(); } catch (const c::CatalystInternalError &) { nullable_rejected = true; }
    check(first->resolved() && !unresolved_position->resolved() && dtype_rejected && nullable_rejected, "FieldPosition source resolution and internal-error contracts");
    const auto top = make<c::QualifiedColType>(c::PlanningBorrow<const c::FieldName>{}, "added", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>("comment"), c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>{});
    const auto nested = make<c::QualifiedColType>(field, "added", c::AnnotatedType(d::LogicalType::INTEGER), false,
        std::optional<std::string>{}, after, std::optional<std::string>{});
    const auto unresolved = make<c::QualifiedColType>(unresolved_field, "added", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, unresolved_position, std::optional<std::string>{});
    check(top->resolved() && nested->name() == std::vector<std::string>({"nested", "old", "added"}) && !unresolved->resolved(), "QualifiedColType plain Product derives name/resolved from hidden field and position metadata");
    const auto add = make<c::AddColumns>(table, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{top, nested});
    const auto added = add->changes();
    const auto added_top = cast<const c::TableChange::AddColumn>(added[0]), added_nested = cast<const c::TableChange::AddColumn>(added[1]);
    check(add->resolved() && add->expressions().empty() && added_top->field_names()->apply(0) == "added" && added_nested->field_names()->length() == 3 &&
        added_nested->position() == after->position() && !added_top->default_value(), "ADD COLUMNS builds actual TableChanges and leaves plain QualifiedColType nested expressions outside QueryPlan traversal");
    const auto bad_add = make<c::AddColumns>(table, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{unresolved});
    check(!bad_add->resolved(), "unresolved hidden column metadata controls ADD resolution");
    rejects([&] { bad_add->changes(); }, "FieldName should be resolved");
    const auto replace = make<c::ReplaceColumns>(table, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{top});
    const auto replaced = replace->changes();
    check(replaced.size() == 3 && cast<const c::TableChange::DeleteColumn>(replaced[0])->field_names()->apply(0) == "old" &&
        !cast<const c::TableChange::DeleteColumn>(replaced[0])->if_exists()->boolean_value() && cast<const c::TableChange::DeleteColumn>(replaced[1])->field_names()->apply(0) == "other" &&
        cast<const c::TableChange::AddColumn>(replaced[2])->field_names()->apply(0) == "added", "REPLACE COLUMNS deletes every existing field in schema order before adding new fields");
    rejects([&] { make<c::ReplaceColumns>(table, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{nested})->changes(); }, "top-level columns without positions");
    const auto literal = make<c::Literal>(d::Value::INTEGER(42));
    const auto native_literal = make<c::connector::LiteralValue>(d::Value::INTEGER(42), c::AnnotatedType(d::LogicalType::INTEGER));
    const auto analyzer = make<DescriptionDefaultColumnAnalysis>(literal, native_literal);
    const auto with_default = make<c::QualifiedColType>(c::PlanningBorrow<const c::FieldName>{}, "added", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>("42"));
    rejects([&] { with_default->get_v2_default(); }, "analysis/evaluation provider is unavailable");
    const auto default_value = with_default->get_v2_default(analyzer);
    check(default_value->get_sql() == "42" && default_value->get_value() == native_literal && analyzer->analyses == 1 && analyzer->evaluations == 1 && analyzer->calls()[0] == "added|42|ALTER TABLE", "QualifiedColType relays source default analysis/foldability/evaluation boundaries without implementing SQL evaluation");
    const auto invalid_analyzer = make<DescriptionDefaultColumnAnalysis>(old, native_literal);
    rejects([&] { with_default->get_v2_default(invalid_analyzer); }, "resolved and foldable");
    check(invalid_analyzer->evaluations == 0, "non-foldable default AST refuses before evaluator callback");
    const auto top_field = make<c::ResolvedFieldName>(std::vector<std::string>{}, c::StructField{"old", d::LogicalType::INTEGER, true, {}});
    const auto spec = make<c::AlterColumnSpec>(top_field, std::optional<c::AnnotatedType>(c::AnnotatedType(d::LogicalType::INTEGER)), std::optional<bool>(false),
        std::optional<std::string>("updated comment"), after, std::optional<std::string>("42"));
    const auto new_column = make<c::ResolvedFieldName>(std::vector<std::string>{}, c::StructField{"replacement", d::LogicalType::INTEGER, true, {}});
    const auto changed_children = cast<const c::AlterColumnSpec>(spec->with_new_children({new_column, first}));
    const auto cloned_spec = cast<const c::AlterColumnSpec>(spec->clone());
    check(changed_children->column() == new_column && changed_children->new_position() == after && cloned_spec->column() != top_field && cloned_spec->new_position() != after &&
        cloned_spec->new_position()->fast_equals(*after), "AlterColumnSpec preserves source rewrite-only-column quirk while private Product clone clones both actual expression children");
    const auto alter = make<c::AlterColumns>(table, std::vector<c::PlanningBorrow<const c::AlterColumnSpec>>{spec});
    rejects([&] { alter->changes(); }, "default-column analysis provider is unavailable");
    const auto updates = alter->changes_with_analyzer(analyzer);
    check(updates.size() == 5, "ALTER COLUMNS emits exactly five requested changes");
    const auto type_change = cast<const c::TableChange::UpdateColumnType>(updates[0]);
    const auto nullability_change = cast<const c::TableChange::UpdateColumnNullability>(updates[1]);
    const auto comment_change = cast<const c::TableChange::UpdateColumnComment>(updates[2]);
    const auto position_change = cast<const c::TableChange::UpdateColumnPosition>(updates[3]);
    const auto default_change = cast<const c::TableChange::UpdateColumnDefaultValue>(updates[4]);
    check(type_change && type_change->new_data_type() == c::AnnotatedType(d::LogicalType::INTEGER) &&
        nullability_change && !nullability_change->nullable() && comment_change && comment_change->new_comment() == "updated comment" &&
        position_change && position_change->position() == after->position() && default_change && default_change->new_default_value() == "42" &&
        analyzer->calls().back() == "old|42|ALTER TABLE ALTER COLUMN" && analyzer->evaluations == 1,
        "ALTER COLUMNS preserves every requested payload in source order and only validates nonempty default SQL");
    for (const auto &update : updates) {
        const auto column_change = cast<const c::TableChange::ColumnChange>(update);
        check(column_change && column_change->field_names()->length() == 1 && column_change->field_names()->apply(0) == "old",
            "every ALTER payload targets exactly the declared column path");
    }
    const auto clear_default = make<c::AlterColumnSpec>(top_field, std::optional<c::AnnotatedType>{}, std::optional<bool>{}, std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>(""));
    const auto clear = make<c::AlterColumns>(table, std::vector<c::PlanningBorrow<const c::AlterColumnSpec>>{clear_default})->changes();
    check(clear.size() == 1 && cast<const c::TableChange::UpdateColumnDefaultValue>(clear[0])->new_default_value().empty(), "empty default removal bypasses unavailable SQL analysis");
    std::vector<c::PlanningBorrow<const c::QualifiedColType>> many;
    for (int i = 0; i < 27; ++i) many.push_back(make<c::QualifiedColType>(c::PlanningBorrow<const c::FieldName>{}, "column_" + std::to_string(i), c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>{}));
    const auto many_add = make<c::AddColumns>(table, many);
    check(many_add->as_code().find("column_26") != std::string::npos && many_add->to_json().find("column_26") != std::string::npos, "column command diagnostics retain all plain metadata products");
    for (const Ptr &plan : {Ptr(add), Ptr(replace), Ptr(alter), Ptr(many_add)}) {
        const c::TreeNodeTag<std::string> tag{"v2-column-tag"}; plan->set_tag_value(tag, std::string("kept")); const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "column commands clone their real child and preserve plain descriptor references/value identity");
    }
    const auto interval = make<c::QualifiedColType>(c::PlanningBorrow<const c::FieldName>{}, "interval", c::AnnotatedType(d::LogicalType::INTERVAL), true,
        std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>{});
    rejects([&] { make<c::AddColumns>(table, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{interval}); }, "does not distinguish Spark calendar and ANSI interval");
}
void cluster_by_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto spec = c::ClusterBySpec::from_property(access, "[[\"Top\",\"Inner\"],[\"array\",\"item\"]]");
    check(spec->to_json() == "[[\"Top\",\"Inner\"],[\"array\",\"item\"]]" && c::ClusterBySpec::from_property(access, spec->to_json())->equals(*spec), "clustering property preserves ordered multipart names and JSON roundtrip");
    const auto structure = d::LogicalType::STRUCT({{"Inner", d::LogicalType::INTEGER}});
    const auto item = d::LogicalType::STRUCT({{"Item", d::LogicalType::INTEGER}});
    c::PlanSchema schema{{{"TOP", structure, true, {}}, {"Array", d::LogicalType::LIST(item), true, {}}}};
    const c::FieldNameEquality insensitive = [](const std::string &a, const std::string &b) { return d::Identifier(a) == d::Identifier(b); };
    const auto normalized = c::ClusterBySpec::normalize(access, schema, spec, insensitive);
    check(normalized->to_json() == "[[\"TOP\",\"Inner\"],[\"Array\",\"Item\"]]" && c::ClusterBySpec::to_property(access, schema, spec, insensitive).first == "clusteringColumns", "clustering normalization resolves struct and array-of-struct names without adding element components");
    const auto duplicates = c::ClusterBySpec::from_property(access, "[[\"top\",\"inner\"],[\"TOP\",\"Inner\"]]");
    rejects([&] { c::ClusterBySpec::normalize(access, schema, duplicates, insensitive); }, "duplicate clustering column");
    check(c::ClusterBySpec::normalize(access, c::PlanSchema{}, duplicates, {}) == duplicates, "source empty schema bypasses normalization and duplicate validation");
    rejects([&] { c::ClusterBySpec::from_property(access, "[[1]]"); }, "non-null string parts");
    rejects([&] { c::ClusterBySpec::from_property(access, "{}"); }, "arrays of string arrays");
    rejects([&] { c::ClusterBySpec::normalize(access, schema, {}, insensitive); }, "missing clustering specification");
    rejects([&] { c::ClusterBySpec::normalize(access, schema, spec, {}); }, "missing clustering name resolver");
    const auto empty_path = c::ClusterBySpec::from_property(access, "[[]]");
    rejects([&] { c::ClusterBySpec::normalize(access, schema, empty_path, insensitive); }, "clusterBy column path is empty");
    for (const auto &path : {"[[\"missing\"]]", "[[\"TOP\",\"missing\"]]"}) {
        const auto missing = c::ClusterBySpec::from_property(access, path);
        try {
            c::ClusterBySpec::normalize(access, schema, missing, insensitive);
            throw std::runtime_error("missing clustering path accepted");
        } catch (const c::AnalysisException &error) {
            check(error.condition == "_LEGACY_ERROR_TEMP_3060" && error.parameters.count("i") == 1 &&
                  error.parameters.count("schema") == 1, "missing clustering field retains path and schema diagnostics");
        }
    }
    const auto scalar_path = c::ClusterBySpec::from_property(access, "[[\"TOP\",\"Inner\",\"child\"]]");
    try {
        c::ClusterBySpec::normalize(access, schema, scalar_path, insensitive);
        throw std::runtime_error("clustering path descended through scalar");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_3061" &&
              error.parameters.at("e").find("_LEGACY_ERROR_TEMP_3062") == 0 && error.parameters.count("schema") == 1,
              "non-struct clustering descent preserves distinct diagnostic identity");
    }
    check(spec->to_json() == "[[\"Top\",\"Inner\"],[\"array\",\"item\"]]",
          "failed clustering normalization leaves original ordered paths unchanged");
    const auto transform = c::ClusterBySpec::extract_cluster_by_transform(access, schema, spec, insensitive);
    const auto ignored = make<c::connector::ApplyTransform>("unknown", c::connector::Expression::Children{});
    const auto extracted = c::ClusterBySpec::extract_cluster_by_spec(access, {ignored, transform});
    check(transform->name() == "cluster_by" && extracted && extracted->equals(*normalized), "source ClusterByTransform extractor matches generic transform name/arguments, not just one concrete C++ class");
    const auto parsed = c::ClusterBySpec::from_column_names(access, {"Top.Inner"}, [](const std::string &name) { return c::UnresolvedAttribute::parse_attribute_name(name); });
    check(parsed->to_json() == "[[\"Top\",\"Inner\"]]", "fromColumnNames uses explicit existing frontend identifier parser boundary");
    rejects([&] { c::ClusterBySpec::from_column_names(access, {"Top.Inner"}, {}); }, "identifier parser is not provided");
    const auto table = make<TestLeaf>(1070, Attrs{}, Attrs{}, c::Statistics(1, 0));
    const auto none = make<c::AlterTableClusterBy>(table, c::ClusterBySpec::Ptr{}), empty = make<c::AlterTableClusterBy>(table, make<c::ClusterBySpec>(std::vector<c::PlanningBorrow<const c::connector::NamedReference>>{}));
    const auto some = make<c::AlterTableClusterBy>(table, spec);
    const auto change = cast<const c::TableChange::ClusterBy>(some->changes()[0]);
    check(change && change->clustering_columns()->length() == 2 && change->clustering_columns()->apply(0)->field_names() == std::vector<std::string>({"Top", "Inner"}) && some->expressions().empty() &&
        cast<const c::TableChange::ClusterBy>(none->changes()[0])->clustering_columns()->length() == 0 && !none->fast_equals(*empty), "ALTER CLUSTER BY preserves optional spec identity, empty-array NONE change and non-Catalyst expression metadata");
    check(some->clone()->fast_equals(*some) && some->clone()->as_code() == some->as_code(), "cluster specification value identity survives LP clone");
}

void shape_description_contracts() {
    const auto key = make<c::AttributeReference>("shape_key", d::LogicalType::INTEGER, false);
    const auto aggregate = make<c::AttributeReference>("shape_aggregate", d::LogicalType::BIGINT, false);
    const auto child = make<c::LocalRelation>(Attrs{key, aggregate});
    Exprs values; c::Unpivot::Values rows; c::Unpivot::Aliases aliases;
    for (int i = 0; i < 27; ++i) {
        const auto attr = make<c::AttributeReference>("shape_value_" + std::to_string(i), d::LogicalType::INTEGER, true);
        values.push_back(attr); rows.push_back(c::Unpivot::NamedList{attr}); aliases.emplace_back("shape_alias_" + std::to_string(i));
    }
    aliases[0] = std::nullopt; aliases[1] = "";
    const auto pivot = make<c::Pivot>(std::optional<c::Pivot::NamedList>(c::Pivot::NamedList{key}), key, values, Exprs{aggregate}, child);
    const auto output = pivot->output(), second_output = pivot->output();
    check(!pivot->resolved() && output.size() == 28 && output[0] == key && output.back()->name() == values.back()->simple_string() && output.back()->nullable() &&
        output.back()->data_type() == d::LogicalType::BIGINT && output.back()->expr_id() != second_output.back()->expr_id(), "Pivot source output preserves group identity and freshly creates nullable aggregate columns on every access");
    const auto multiple = make<c::Pivot>(std::optional<c::Pivot::NamedList>{}, key, Exprs{values.back()}, Exprs{aggregate, key}, child);
    check(multiple->output().size() == 2 && multiple->output()[1]->name() == values.back()->simple_string() + "_" + key->sql(), "Pivot multiple aggregates use value plus aggregate SQL output names");
    const auto unpivot = make<c::Unpivot>(std::optional<c::Unpivot::NamedList>(c::Unpivot::NamedList{key}), std::optional<c::Unpivot::Values>(rows),
        std::optional<c::Unpivot::Aliases>(aliases), "shape_variable", std::vector<std::string>{"shape_result"}, child);
    check(!unpivot->resolved() && unpivot->can_be_coercioned() && unpivot->values_type_coercioned() && unpivot->metadata_output().empty(), "Unpivot stays unresolved while fully bound equal value types are eligible for coercion");
    const auto missing_ids = make<c::Unpivot>(std::optional<c::Unpivot::NamedList>{}, std::optional<c::Unpivot::Values>(rows), std::optional<c::Unpivot::Aliases>{}, "v", std::vector<std::string>{"x"}, child);
    check(!missing_ids->can_be_coercioned(), "Unpivot defers value alias coercion until id inference is complete");
    rejects([&] { make<c::Unpivot>(std::optional<c::Unpivot::NamedList>{}, std::optional<c::Unpivot::Values>{}, std::optional<c::Unpivot::Aliases>{}, "v", std::vector<std::string>{"x"}, child); }, "at least one");
    const auto upper_type = d::LogicalType::STRUCT({{"Inner", d::LogicalType::INTEGER}}), lower_type = d::LogicalType::STRUCT({{"inner", d::LogicalType::INTEGER}});
    const auto upper = make<c::AttributeReference>("upper", upper_type), lower = make<c::AttributeReference>("lower", lower_type);
    const auto nested = make<c::Unpivot>(std::optional<c::Unpivot::NamedList>(c::Unpivot::NamedList{}), std::optional<c::Unpivot::Values>(c::Unpivot::Values{{upper}, {lower}}), std::optional<c::Unpivot::Aliases>{}, "v", std::vector<std::string>{"x"}, child);
    check(ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "false"}}, [&] { return nested->values_type_coercioned(); }) &&
        !ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] { return nested->values_type_coercioned(); }), "Unpivot sameType follows current SQLConf for nested field names");
    const auto transpose = make<c::Transpose>(Attrs{key, aggregate});
    check(transpose->children().empty() && transpose->output() == Attrs({key, aggregate}) && !transpose->data() && transpose->expressions().size() == 2, "completed Transpose exposes output Product expressions without an input plan or transpose computation");
    const auto loop = make<c::UnionLoop>(77, child, child, std::optional<int32_t>(0));
    check(loop->anchor() == child && loop->recursion() == child && loop->limit() == 0 && loop->expressions().empty(), "UnionLoop preserves two ordered branches and Some(0) metadata without introducing recursive runtime");
    for (const Ptr &plan : {Ptr(pivot), Ptr(unpivot), Ptr(transpose), Ptr(loop)}) {
        const c::TreeNodeTag<std::string> tag{"shape-tag"}; plan->set_tag_value(tag, std::string("kept")); const auto clone = plan->clone();
        check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code() && clone->get_tag_value(tag) == "kept", "shape nodes preserve Product equality/hash/code and tags during clone");
    }
    check(pivot->as_code().find("shape_value_26") != std::string::npos && pivot->to_json().find("shape_value_26") != std::string::npos &&
        pivot->to_json().find("shape_aggregate") != std::string::npos && pivot->to_json().find("groupByExprsOpt") != std::string::npos, "Pivot diagnostics preserve all five complete Product fields beyond display truncation");
    check(unpivot->as_code().find("shape_alias_26") != std::string::npos && unpivot->to_json().find("shape_result") != std::string::npos &&
        unpivot->to_json().find("shape_value_26") != std::string::npos && unpivot->to_json().find("[null,\"\"") != std::string::npos, "Unpivot diagnostics preserve six fields and nested None/Some(empty) alias boundaries");
    check(transpose->to_json().find("shape_aggregate") != std::string::npos && transpose->to_json().find("nativeRowCount") != std::string::npos &&
        loop->as_code().find(child->as_code()) != std::string::npos && loop->to_json().find("anchor") != std::string::npos && loop->to_json().find("recursion") != std::string::npos, "Transpose and UnionLoop retain output/data and both branch Product fields");
}

void source_set_description_contracts() {
    check(lemo::sql::internal::SQLConf::get()->lazy_set_operator_output(), "source set-output cache config defaults true");
    auto access = c::CurrentAccess::get();
    const auto upper_type = d::LogicalType::STRUCT({{"Name", d::LogicalType::INTEGER}});
    const auto lower_type = d::LogicalType::STRUCT({{"name", d::LogicalType::INTEGER}});
    const auto renamed_type = d::LogicalType::STRUCT({{"other", d::LogicalType::INTEGER}});
    const auto a = make<c::AttributeReference>("left", upper_type, false);
    const auto b = make<c::AttributeReference>("right", lower_type, true);
    const auto renamed = make<c::AttributeReference>("renamed", renamed_type, true);
    const auto left = make<c::LocalRelation>(Attrs{a}), right = make<c::LocalRelation>(Attrs{b}), other = make<c::LocalRelation>(Attrs{renamed});
    check(ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "false"}}, [&] { return make<c::Intersect>(left, right, false)->resolved() && make<c::Except>(left, right, true)->resolved(); }),
        "SetOperation sameType ignores nested name case when SQLConf is insensitive");
    check(ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] { return !make<c::Intersect>(left, right, false)->resolved() && !make<c::Except>(left, right, false)->resolved(); }),
        "SetOperation sameType retains exact nested field names when SQLConf is sensitive");
    check(!make<c::Intersect>(left, other, false)->resolved(), "SetOperation rejects structurally equal fields with genuinely different names");
    const auto union_plan = make<c::Union>(c::LogicalPlan::Children{left, other});
    check(union_plan->resolved() && union_plan->output()[0]->data_type() == upper_type && union_plan->output()[0]->expr_id() == a->expr_id() &&
        union_plan->output()[0]->name() == "left" && union_plan->output()[0]->nullable(), "Union positional structural type equality ignores nested names and output keeps first schema and identity");
    const auto integer = make<c::AttributeReference>("i", d::LogicalType::INTEGER), text = make<c::AttributeReference>("t", d::LogicalType::VARCHAR);
    check(!make<c::Union>(c::LogicalPlan::Children{make<c::LocalRelation>(Attrs{integer}), make<c::LocalRelation>(Attrs{text})})->resolved(), "Union structural helper must still reject different primitive computational types");
    const auto decimal5 = make<c::AttributeReference>("decimal", d::LogicalType::DECIMAL(5, 2), false);
    const auto decimal10 = make<c::AttributeReference>("ignored", d::LogicalType::DECIMAL(10, 2), true);
    const auto merged_decimal = c::Union::merge_child_outputs({Attrs{decimal5}, Attrs{decimal10}});
    check(merged_decimal[0]->data_type() == d::LogicalType::DECIMAL(10, 2) && merged_decimal[0]->expr_id() == decimal5->expr_id() && merged_decimal[0]->name() == "decimal" && merged_decimal[0]->nullable(), "source unionLikeMerge widens equal-scale DECIMAL precision without performing a value cast");
    const auto decimal_other_scale = make<c::AttributeReference>("d", d::LogicalType::DECIMAL(10, 3));
    rejects([&] { c::Union::merge_child_outputs({Attrs{decimal5}, Attrs{decimal_other_scale}}); }, "incompatible scales");
    c::Metadata left_metadata = c::MetadataBuilder{}.put("owner", std::string("left")).build();
    c::Metadata right_metadata = c::MetadataBuilder{}.put("owner", std::string("right")).build();
    const auto left_facts = c::TypeAnnotations::struct_type(upper_type, {c::StructField{"Name", d::LogicalType::INTEGER, false, left_metadata}});
    const auto right_facts = c::TypeAnnotations::struct_type(renamed_type, {c::StructField{"other", d::LogicalType::INTEGER, true, right_metadata}});
    const auto annotated_a = a->with_type_annotations(left_facts), annotated_b = renamed->with_type_annotations(right_facts);
    const auto merged_struct = c::Union::merge_child_outputs({Attrs{annotated_a}, Attrs{annotated_b}})[0];
    check(merged_struct->type_annotations()->fields()[0].name == "Name" && merged_struct->type_annotations()->fields()[0].nullable && merged_struct->type_annotations()->fields()[0].metadata == left_metadata,
        "unionLikeMerge preserves left nested field names/metadata and ORs nullability");
    const auto array_a = make<c::AttributeReference>("array", d::LogicalType::LIST(upper_type), false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, c::TypeAnnotations::collection(d::LogicalType::LIST(upper_type), false, left_facts));
    const auto array_b = make<c::AttributeReference>("array_b", d::LogicalType::LIST(renamed_type), true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, c::TypeAnnotations::collection(d::LogicalType::LIST(renamed_type), true, right_facts));
    const auto merged_array = c::Union::merge_child_outputs({Attrs{array_a}, Attrs{array_b}})[0];
    check(*merged_array->type_annotations()->contains_null() && merged_array->type_annotations()->children()[0]->fields()[0].nullable && merged_array->data_type() == array_a->data_type(), "Union recursively merges array/struct annotations with native first-branch type names");
    const auto duplicate_children = make<c::Union>(c::LogicalPlan::Children{left, left->clone(), other});
    check(duplicate_children->to_json().find("\"children\":[0,0,2]") != std::string::npos, "Union Product child JSON points to first structurally equal branch index");
    const auto l = make<c::Range>(0, 5), r = make<c::Range>(0, 9);
    check(make<c::Intersect>(l, r, true)->max_rows() == 5 && make<c::Except>(l, r, false)->max_rows() == 5 && make<c::Union>(c::LogicalPlan::Children{l, r})->max_rows() == 14,
        "set-operator row bounds follow minimum, left and overflow-aware sum contracts");
    const auto nullable = make<c::AttributeReference>("n", d::LogicalType::INTEGER, true), nonnull = make<c::AttributeReference>("n", d::LogicalType::INTEGER, false);
    const auto intersect = make<c::Intersect>(make<c::LocalRelation>(Attrs{nullable}), make<c::LocalRelation>(Attrs{nonnull}), false);
    ConfScope{}.with_sql_conf({{"spark.sql.lazySetOperatorOutput.enabled", "false"}}, [&] {
        check(intersect->output()[0] != intersect->output()[0], "disabled source set-output cache recomputes changed attributes on each access");
    });
    ConfScope{}.with_sql_conf({{"spark.sql.lazySetOperatorOutput.enabled", "true"}}, [&] {
        check(intersect->output()[0] == intersect->output()[0], "enabled source set-output cache returns cached attributes for an existing node");
        const auto explicit_eager = make<c::Intersect>(intersect->left(), intersect->right(), false, c::SetOperationOptions{false});
        check(explicit_eager->output()[0] != explicit_eager->output()[0] && !explicit_eager->options().lazy_output && !explicit_eager->options().use_current_conf, "explicit native output policy remains stable independently of SQLConf");
    });
    for (const Ptr &plan : {Ptr(union_plan), Ptr(duplicate_children), Ptr(intersect), Ptr(make<c::Except>(l, r, true))}) {
        const auto clone = plan->clone(); check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(), "set Product clones preserve flags, branches and configuration policy");
    }
    const auto loop = make<c::UnionLoop>(99, left, other);
    check(loop->output()[0]->data_type() == upper_type && loop->output()[0]->nullable(), "UnionLoop inherits the same positional source schema merge");
}
void metadata_resolution_origin_contracts() {
    c::Origin origin; origin.line = 31; origin.start_index = 4; origin.stop_index = 9;
    const auto external_sql = std::make_shared<const std::u16string>(u"metadata source A"); origin.sql_text = external_sql;
    const auto metadata = c::MetadataAttribute::create("candidate.path", d::LogicalType::INTEGER);
    const auto leaf = c::CurrentOrigin::with_origin(origin, [&] { return make<TestLeaf>(1090, Attrs{}, Attrs{metadata}); });
    c::Origin other; other.line = 88; other.sql_text = std::make_shared<const std::u16string>(u"current B");
    bool caught = false;
    c::CurrentOrigin::with_origin(other, [&] {
        try { leaf->get_metadata_attribute_by_name("missing.path", resolver); }
        catch (const c::NameResolutionError &error) {
            caught = true;
            check(error.parameters.at("objectName") == "`missing`.`path`" && error.parameters.at("proposal") == "`candidate`.`path`", "metadata error uses parsed multipart SQL identifiers");
            check(error.origin.line == 31 && error.origin.start_index == 4 && error.origin.stop_index == 9 && error.origin.sql_text && *error.origin.sql_text == *external_sql && error.origin.sql_text != external_sql,
                "metadata error preserves originating plan location with owned SQL text instead of current thread origin");
        }
    });
    check(caught, "missing metadata must throw the structured source error");
    const auto generated = c::MetadataAttribute::create("__auto_generated_subquery_name.proposal", d::LogicalType::INTEGER);
    const auto generated_leaf = make<TestLeaf>(1091, Attrs{}, Attrs{generated});
    try { generated_leaf->get_metadata_attribute_by_name("__auto_generated_subquery_name.missing", resolver); throw std::runtime_error("missing generated name accepted"); }
    catch (const c::NameResolutionError &error) {
        check(error.parameters.at("objectName") == "`missing`" && error.parameters.at("proposal") == "`proposal`", "source SQL identifier formatter hides only a leading generated subquery qualifier");
    }

}

class DescriptionOpaqueObjectFunction final : public c::NativeFunctionDefinition {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionOpaqueObjectFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionOpaqueObjectFunction(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : NativeFunctionDefinition(access) {}
    bool equals(const c::NativeFunctionDefinition &other) const override { return this == &other; }
    size_t hash_code() const override { return c::CurrentAccess::get().identity_hash(local_self<DescriptionOpaqueObjectFunction>()); }
};
class DescriptionTypedObjectFunction final : public c::NativeScalarCallable {
    using Fields = c::PlanningFields<c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::ExprId, std::string, bool>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<DescriptionTypedObjectFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::AnnotatedType input, c::AnnotatedType output, bool deterministic = true) {
        return {Fields({c::qualify_native(std::move(input)), c::qualify_native(std::move(output)), c::ExprId::new_expr_id(), std::string("object native description"), deterministic})};
    }
public:
    DescriptionTypedObjectFunction(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : NativeScalarCallable(access), fields_(std::move(args.fields)) {}
    c::ExprId identity() const override { return fields_.get<2>(); }
    const c::AnnotatedType &argument_type() const override { ++type_reads; return fields_.get<0>().get(); }
    const c::AnnotatedType &result_type() const override { ++type_reads; return fields_.get<1>().get(); }
    const std::string &debug_name() const override { return fields_.get<3>(); }
    bool deterministic() const override { return fields_.get<4>(); }
    bool throwable() const override { return false; }
    bool equals(const c::NativeScalarCallable &other) const override { return identity() == other.identity(); }
    size_t hash_code() const override { return identity().hash_code(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeScalarCallable::Trace(visitor); fields_.Trace(visitor); }
    mutable int type_reads = 0;
private: Fields fields_;
};
// Encoder metadata observation fixture: it cannot evaluate or serialize any object.
class DescriptionTypedFilterEncoder final : public c::ObjectEncoderPlan {
    using Fields = c::PlanningFields<cppgc::Member<const c::Expression>, cppgc::Member<const c::ObjectClassDescription>,
        c::QualifiedNative<c::PlanSchema>, std::vector<std::string>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<DescriptionTypedFilterEncoder>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Expr expression, c::ObjectArgumentClassPtr cls,
                          c::PlanSchema schema, std::string fail = {}) {
        return {Fields(std::make_tuple(access.member(expression), access.member(cls), c::qualify_native(std::move(schema)),
            std::vector<std::string>{}, std::move(fail)))};
    }
    void observe(const std::string &name) const {
        fields_.get<3>().push_back(name);
        if (fields_.get<4>() == name) throw std::runtime_error("typed encoder failed: " + name);
    }
public:
    DescriptionTypedFilterEncoder(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ObjectEncoderPlan(access), fields_(std::move(args.fields)) {}
    Expr deserializer() const override { observe("deserializer"); return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::ObjectArgumentClassPtr runtime_class() const override { observe("class"); return c::CurrentAccess::get().local(fields_.get<1>()); }
    const c::PlanSchema &schema() const override { observe("schema"); return fields_.get<2>().get(); }
    std::vector<c::NamedExpressionPtr> named_expressions() const override { throw std::runtime_error("TypedFilter must not request serializer ASTs"); }
    const std::vector<std::string> &calls() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *v) const override { ObjectEncoderPlan::Trace(v); fields_.Trace(v); }
private:
    mutable Fields fields_;
};
class DescriptionAppendOutputEncoder final : public c::ObjectEncoderPlan {
    using Stored = std::vector<cppgc::Member<const c::NamedExpression>>;
    using Fields = c::PlanningFields<cppgc::Member<const DescriptionTypedFilterEncoder>, Stored, bool, int>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<DescriptionAppendOutputEncoder>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::PlanningBorrow<const DescriptionTypedFilterEncoder> input,
                          std::vector<c::NamedExpressionPtr> expressions, bool fail = false) {
        Stored stored; for (const auto &expression : expressions) stored.push_back(access.member(expression));
        return {Fields(std::make_tuple(access.member(input), std::move(stored), fail, 0))};
    }
public:
    DescriptionAppendOutputEncoder(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ObjectEncoderPlan(access), fields_(std::move(args.fields)) {}
    std::vector<c::NamedExpressionPtr> named_expressions() const override {
        ++fields_.get<3>(); auto access = c::CurrentAccess::get();
        if (access.local(fields_.get<0>())->calls() != std::vector<std::string>{"class", "schema", "deserializer"})
            throw std::runtime_error("output serializer observed before input metadata");
        if (fields_.get<2>()) throw std::runtime_error("append output serializer unavailable");
        return c::FieldRead<Stored>::read(access, fields_.get<1>());
    }
    Expr deserializer() const override { throw std::runtime_error("AppendColumns must not request output deserializer"); }
    c::ObjectArgumentClassPtr runtime_class() const override { throw std::runtime_error("AppendColumns must not request output class"); }
    const c::PlanSchema &schema() const override { throw std::runtime_error("AppendColumns must not request output schema"); }
    int reads() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *v) const override { ObjectEncoderPlan::Trace(v); fields_.Trace(v); }
private: mutable Fields fields_;
};
void object_tail_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto function = make<DescriptionOpaqueObjectFunction>();
    const auto cls = make<DescriptionObjectClass>(false), other_cls = make<DescriptionObjectClass>(false);
    const auto input = make<c::AttributeReference>("object_input", d::LogicalType::INTEGER, false);
    const auto object = make<c::AttributeReference>("object_output", d::LogicalType::INTEGER, true);
    const auto child = make<c::LocalRelation>(Attrs{input});
    c::PlanSchema schema; std::vector<c::NamedExpressionPtr> serializer;
    for (int i = 0; i < 27; ++i) {
        schema.fields.push_back({"object_schema_" + std::to_string(i), d::LogicalType::INTEGER, true, {}});
        serializer.push_back(make<c::Alias>(input, "object_serialized_" + std::to_string(i)));
    }
    const auto input_encoder = make<DescriptionEncoderPlan>(input, std::vector<c::NamedExpressionPtr>{input}, cls, schema);
    const auto output_encoder = make<DescriptionEncoderPlan>(input, serializer, cls, schema);
    const auto typed = c::TypedFilter::from_encoder(access, function, input_encoder, child);
    const auto unbound = cast<const c::UnresolvedDeserializer>(typed->deserializer());
    check(typed->func() == function && typed->argument_class() == cls && unbound && unbound->input_attributes().empty() && !typed->resolved() && typed->output() == child->output(),
        "TypedFilter source factory stores opaque function/Class and unresolved encoder AST without querying a native binding");
    rejects([&] { typed->typed_condition(input); }, "has no native callable binding");
    const auto append = c::AppendColumns::from_encoders(access, function, input_encoder, output_encoder, child, Attrs{input});
    const auto append_deserializer = cast<const c::UnresolvedDeserializer>(append->deserializer());
    check(append->func() == function && append->argument_class() == cls && append_deserializer->input_attributes() == Attrs{input} && append->output().size() == 28 &&
        append->new_columns().back()->expr_id() == serializer.back()->expr_id() && !append->resolved(), "AppendColumns companion preserves explicit input bindings and all output serializer ASTs");
    const auto append_default = c::AppendColumns::from_encoders(access, function, input_encoder, output_encoder, child);
    check(cast<const c::UnresolvedDeserializer>(append_default->deserializer())->input_attributes().empty(), "AppendColumns no-input-attributes factory keeps source default empty binding list");
    const auto direct = make<c::AppendColumns>(function, cls, schema, input, serializer, child);
    const auto class_changed = make<c::AppendColumns>(function, other_cls, schema, input, serializer, child);
    check(!direct->fast_equals(*class_changed) && direct->output()[0] == input && direct->new_columns().size() == 27 && direct->produced_attributes().empty(), "AppendColumns source class identity, inherited production and original-then-new output remain separate");
    const auto deserialized = make<c::DeserializeToObject>(input, object, child);
    const auto with_object = make<c::AppendColumnsWithObject>(function, std::vector<c::NamedExpressionPtr>{input}, serializer, deserialized);
    check(with_object->output().size() == 28 && with_object->output()[0] == input && with_object->input_obj_attr() == object && with_object->references().contains(*object), "AppendColumnsWithObject exposes both serializer groups and retains object-consumer references");
    const auto serialized = make<c::SerializeFromObject>(serializer, deserialized);
    check(serialized->as_code().find("object_serialized_26") != std::string::npos && serialized->as_code().find(deserialized->as_code()) != std::string::npos &&
        deserialized->as_code().find(child->as_code()) != std::string::npos, "object serde asCode preserves full child Product fields beyond display truncation");
    check(typed->to_json().find("object_schema_26") != std::string::npos && typed->as_code().find(child->as_code()) != std::string::npos &&
        direct->as_code().find("object_serialized_26") != std::string::npos && direct->to_json().find("object_schema_26") != std::string::npos &&
        with_object->to_json().find("newColumnsSerializer") != std::string::npos && with_object->as_code().find("object_serialized_26") != std::string::npos,
        "all object Product fields preserve complete schemas, serializer groups and actual child plans");
    const auto native = make<DescriptionTypedObjectFunction>(c::AnnotatedType(d::LogicalType::INTEGER), c::AnnotatedType(d::LogicalType::BOOLEAN));
    const auto native_unresolved = make<c::TypedFilter>(native, d::LogicalType::INTEGER, schema, typed->deserializer(), child);
    check(native->type_reads == 0 && !native_unresolved->resolved(), "qualified native overload no longer reads unresolved deserializer or function types during LP construction");
    rejects([&] { native_unresolved->argument_class()->is_primitive(); }, "does not identify an object primitive class");
    const auto native_filter = make<c::TypedFilter>(native, d::LogicalType::INTEGER, schema, input, child);
    const auto condition = native_filter->typed_condition(input);
    check(condition->data_type() == d::LogicalType::BOOLEAN && cast<const c::Filter>(native_filter->with_object_producer_child(child))->child() == child,
        "native typedCondition still requires and constructs the existing qualified Boolean expression");
    const auto not_boolean = make<DescriptionTypedObjectFunction>(c::AnnotatedType(d::LogicalType::INTEGER), c::AnnotatedType(d::LogicalType::VARCHAR));
    const auto wrong_input = make<DescriptionTypedObjectFunction>(c::AnnotatedType(d::LogicalType::BIGINT), c::AnnotatedType(d::LogicalType::BOOLEAN));
    const auto combine = make<c::CombineTypedFilters>();
    const auto inner = make<c::TypedFilter>(native, d::LogicalType::INTEGER, schema, input, child);
    for (const auto &candidate : std::vector<c::ObjectFunctionPtr>{function, not_boolean, wrong_input}) {
        const auto outer = make<c::TypedFilter>(candidate, cls, schema, input, inner);
        check(combine->apply(outer) == outer, "opaque, nonBoolean or mismatched native function keeps the conservative two-filter plan");
    }
    check(combine->apply(make<c::TypedFilter>(native, d::LogicalType::INTEGER, schema, typed->deserializer(), inner))->children()[0] == inner,
        "unresolved deserializer is not an eligible native filter-composition candidate");
    const auto combined = cast<const c::TypedFilter>(combine->apply(make<c::TypedFilter>(native, d::LogicalType::INTEGER, schema, input, inner)));
    check(combined->child() == child && cast<const c::OrderedFilterCallable>(combined->func()), "eligible existing native functions preserve ordered filter composition");
    for (const Ptr &plan : {Ptr(typed), Ptr(append), Ptr(direct), Ptr(with_object), Ptr(serialized), Ptr(native_filter)}) {
        const auto clone = plan->clone(); check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->as_code() == plan->as_code(), "object cloning preserves generic functions/Class roles and complete Product diagnostics");
    }
    check(!direct->deterministic() && !typed->deterministic(), "unknown object-function volatility retains native conservative optimizer qualification");
}


void typed_filter_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto function = make<DescriptionOpaqueObjectFunction>();
    const auto cls = make<DescriptionObjectClass>(false);
    const auto input = make<c::AttributeReference>("typed_input", d::LogicalType::INTEGER, false);
    const auto other = make<c::AttributeReference>("other_input", d::LogicalType::INTEGER, true);
    const auto child = make<c::LocalRelation>(Attrs{input, other});
    const auto metadata = c::MetadataBuilder{}.put("typed_schema_metadata", std::string("retained")).build();
    const c::PlanSchema schema{{{"typed_schema_field", d::LogicalType::INTEGER, false, metadata}}};
    const auto encoder = make<DescriptionTypedFilterEncoder>(input, cls, schema);
    const auto typed = c::TypedFilter::from_encoder(access, function, encoder, child);
    const auto unresolved = cast<const c::UnresolvedDeserializer>(typed->deserializer());
    check(encoder->calls() == std::vector<std::string>{"class", "schema", "deserializer"} && typed->func() == function && typed->argument_class() == cls &&
        typed->argument_schema().fields == schema.fields && unresolved && unresolved->deserializer() == input && unresolved->input_attributes().empty(),
        "source TypedFilter companion observes class/schema/decoder exactly once in order and retains default unresolved bindings");
    check(typed->output() == child->output() && typed->expressions().to_vector() == Exprs{unresolved} && !typed->resolved() &&
        typed->produced_attributes().empty() && !dynamic_cast<const c::ObjectConsumer *>(typed.operator->()) && !dynamic_cast<const c::ObjectProducer *>(typed.operator->()) &&
        typed->has_own_pattern(c::TreePattern::TYPED_FILTER) && !typed->max_rows() && !typed->max_rows_per_partition(),
        "TypedFilter remains an ordinary unary node with pass-through output and one expression, without an object input-width constraint");
    for (const auto &failure : std::vector<std::string>{"class", "schema", "deserializer"}) {
        const auto failing = make<DescriptionTypedFilterEncoder>(input, cls, schema, failure);
        rejects([&] { (void)c::TypedFilter::from_encoder(access, function, failing, child); }, "typed encoder failed: " + failure);
        const auto expected = failure == "class" ? std::vector<std::string>{"class"} :
            failure == "schema" ? std::vector<std::string>{"class", "schema"} : std::vector<std::string>{"class", "schema", "deserializer"};
        check(failing->calls() == expected, "source provider errors stop later encoder observations and propagate unchanged");
    }
    rejects([&] { (void)c::TypedFilter::from_encoder(access, function, {}, child); }, "missing TypedFilter encoder AST");
    const auto direct = make<c::TypedFilter>(function, cls, schema, input, child);
    check(direct->resolved() && direct->references() == c::AttributeSet(input) && direct->output() == child->output() && !direct->deterministic(),
        "structural resolution and deserializer references remain distinct from unknown native function volatility/consumer qualification");
    const auto rewritten = cast<const c::TypedFilter>(typed->map_expressions([&](const Expr &expression) { return expression == unresolved ? Expr(other) : expression; }));
    check(rewritten->deserializer() == other && rewritten->resolved() && rewritten->func() == function && rewritten->argument_class() == cls &&
        rewritten->argument_schema().fields == schema.fields && rewritten->child() == child && rewritten->references() == c::AttributeSet(other),
        "deserializer rewrite preserves opaque function/class/schema and rebuilds derived reference/resolution facts");
    const auto empty_child = make<c::OneRowRelation>();
    const auto copied = cast<const c::TypedFilter>(direct->with_new_children({empty_child}));
    check(copied->output().empty() && copied->deserializer() == input && copied->func() == function && copied->argument_class() == cls,
        "child copy permits source ordinary-unary input widths and never patches missing input bindings");
    const auto duplicate = make<c::TypedFilter>(function, cls, schema, input, child);
    auto changed_schema = schema; changed_schema.fields[0].nullable = true;
    check(direct->fast_equals(*duplicate) && direct->hash_code() == duplicate->hash_code() &&
        !direct->fast_equals(*make<c::TypedFilter>(make<DescriptionOpaqueObjectFunction>(), cls, schema, input, child)) &&
        !direct->fast_equals(*make<c::TypedFilter>(function, make<DescriptionObjectClass>(false), schema, input, child)) &&
        !direct->fast_equals(*make<c::TypedFilter>(function, cls, changed_schema, input, child)),
        "function/class identity and complete schema facts participate in TypedFilter Product equality");
    const c::TreeNodeTag<std::string> tag{"typed-filter-source-copy"};
    direct->set_tag_value(tag, std::string("kept"));
    const auto clone = direct->clone();
    const auto function_identity = std::to_string(access.identity_hash(function));
    const auto class_identity = std::to_string(access.identity_hash(cls));
    check(clone->fast_equals(*direct) && clone->hash_code() == direct->hash_code() && clone->get_tag_value(tag) == "kept" &&
        direct->arg_string(0).find(function_identity) != std::string::npos && direct->arg_string(0).find(class_identity) != std::string::npos &&
        direct->arg_string(1).find("[StructField(\"typed_schema_field\",INTEGER,false)]") != std::string::npos && direct->arg_string(0).find("[... 1 more fields]") != std::string::npos && direct->arg_string(0).find(input->simple_string(0)) != std::string::npos &&
        direct->arg_string(0).find("typed_schema_metadata") == std::string::npos && direct->as_code().find("typed_schema_metadata") != std::string::npos &&
        direct->as_code().find(child->as_code()) != std::string::npos && direct->to_json().find("argumentSchema") != std::string::npos,
        "all four nonchild fields survive human diagnostics, full Product code/JSON and clone/tags");
    const auto empty_schema = make<c::TypedFilter>(function, cls, c::PlanSchema{}, input, child);
    check(empty_schema->arg_string(0) == "{\"identity\":" + function_identity + "}, {\"identity\":" + class_identity + "}, " + input->simple_string(0),
        "empty StructType is omitted by TreeNode's Seq branch without a placeholder or extra comma");
    auto non_finite_schema = schema;
    non_finite_schema.fields[0].metadata = c::MetadataBuilder{}.put("infinity", std::numeric_limits<double>::infinity()).build();
    check(make<c::TypedFilter>(function, cls, non_finite_schema, input, child)->arg_string(0) == direct->arg_string(0),
        "source schema human rendering does not read metadata, including legal non-finite metadata values");
    const auto native = make<DescriptionTypedObjectFunction>(c::AnnotatedType(d::LogicalType::INTEGER), c::AnnotatedType(d::LogicalType::BOOLEAN));
    const auto native_filter = make<c::TypedFilter>(native, cls, schema, input, child);
    const auto condition = cast<const c::ApplyFunctionExpression>(native_filter->typed_condition(input));
    check(condition && condition->function() == native && condition->children().to_vector() == Exprs{input} && condition->data_type() == d::LogicalType::BOOLEAN,
        "native adaptation retains actual callable identity and a single exact argument without executing it");
    rejects([&] { (void)direct->typed_condition(input); }, "has no native callable binding");
    rejects([&] { (void)native_filter->typed_condition({}); }, "native rebinding");
    rejects([&] { (void)native_filter->typed_condition(make<c::AttributeReference>("wrong", d::LogicalType::BIGINT)); }, "native rebinding");
    const auto not_boolean = make<DescriptionTypedObjectFunction>(c::AnnotatedType(d::LogicalType::INTEGER), c::AnnotatedType(d::LogicalType::VARCHAR));
    rejects([&] { (void)make<c::TypedFilter>(not_boolean, cls, schema, input, child)->typed_condition(input); }, "native rebinding");
    const auto struct_type = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto required_facts = c::TypeAnnotations::struct_type(struct_type, {{"field", d::LogicalType::INTEGER, false, {}}});
    const auto actual_facts = c::TypeAnnotations::struct_type(struct_type, {{"field", d::LogicalType::INTEGER, true, {}}});
    const auto complex_function = make<DescriptionTypedObjectFunction>(c::AnnotatedType(struct_type, required_facts), c::AnnotatedType(d::LogicalType::BOOLEAN));
    const auto complex_input = make<c::AttributeReference>("annotated_input", struct_type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, actual_facts);
    const auto complex_filter = make<c::TypedFilter>(complex_function, cls, schema, complex_input, child);
    rejects([&] { (void)complex_filter->typed_condition(complex_input); }, "native rebinding");
    const auto one = make<c::LocalRelation>(Attrs{input});
    const auto ordinary_filter = cast<const c::Filter>(native_filter->with_object_producer_child(one));
    check(ordinary_filter && ordinary_filter->child() == one && cast<const c::ApplyFunctionExpression>(ordinary_filter->condition())->children()[0] == input,
        "withObjectProducerChild builds the standard Filter over the supplied single output without requiring an ObjectProducer marker");
    rejects([&] { (void)native_filter->with_object_producer_child(child); }, "one object output");
    rejects([&] { (void)native_filter->with_object_producer_child(empty_child); }, "one object output");
}


void append_columns_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto function = make<DescriptionOpaqueObjectFunction>();
    const auto cls = make<DescriptionObjectClass>(false);
    const auto a = make<c::AttributeReference>("append_a", d::LogicalType::INTEGER, false);
    const auto b = make<c::AttributeReference>("append_b", d::LogicalType::INTEGER, true);
    const auto child = make<c::LocalRelation>(Attrs{a, b});
    const auto metadata = c::MetadataBuilder{}.put("append_metadata", std::string("preserved")).build();
    const c::PlanSchema schema{{{"append_schema", d::LogicalType::INTEGER, true, metadata}}};
    const auto alias = make<c::Alias>(b, "appended", c::ExprId::new_expr_id(), std::vector<std::string>{"append_qualifier"}, std::optional<c::Metadata>(metadata));
    const c::AppendColumns::Serializer serializer{alias, alias};
    const auto input = make<DescriptionTypedFilterEncoder>(a, cls, schema);
    const auto output = make<DescriptionAppendOutputEncoder>(input, serializer);
    const auto append = c::AppendColumns::from_encoders(access, function, input, output, child);
    const auto unresolved = cast<const c::UnresolvedDeserializer>(append->deserializer());
    check(input->calls() == std::vector<std::string>{"class", "schema", "deserializer"} && output->reads() == 1 &&
        append->func() == function && append->argument_class() == cls && append->argument_schema().fields == schema.fields && unresolved &&
        unresolved->deserializer() == a && unresolved->input_attributes().empty() && !append->resolved(),
        "AppendColumns source companion reads input class/schema/AST before output namedExpressions, without eager native type binding");
    const auto actual = append->output(); const auto added = append->new_columns();
    check(actual.size() == 4 && actual[0] == a && actual[1] == b && actual[2]->expr_id() == alias->expr_id() && actual[3]->expr_id() == alias->expr_id() &&
        added.size() == 2 && added[0]->metadata() == metadata && added[0]->qualifier() == alias->qualifier() && added[0]->nullable() &&
        append->expressions().to_vector() == Exprs({unresolved, alias, alias}) && append->produced_attributes().empty(),
        "source appends ordered duplicate serializer attributes after original columns and retains expression field boundaries/default production");
    const auto explicit_input = make<DescriptionTypedFilterEncoder>(a, cls, schema);
    const auto explicit_output = make<DescriptionAppendOutputEncoder>(explicit_input, serializer);
    const auto explicit_plan = c::AppendColumns::from_encoders(access, function, explicit_input, explicit_output, child, Attrs{b, a});
    check(cast<const c::UnresolvedDeserializer>(explicit_plan->deserializer())->input_attributes() == Attrs({b, a}), "explicit input attribute order survives the companion without derivation from child output");
    for (const auto &failure : std::vector<std::string>{"class", "schema", "deserializer"}) {
        const auto failing = make<DescriptionTypedFilterEncoder>(a, cls, schema, failure);
        const auto unused_output = make<DescriptionAppendOutputEncoder>(failing, serializer);
        rejects([&] { (void)c::AppendColumns::from_encoders(access, function, failing, unused_output, child); }, "typed encoder failed: " + failure);
        check(unused_output->reads() == 0, "input encoder failure never observes output serializer metadata");
    }
    const auto failed_input = make<DescriptionTypedFilterEncoder>(a, cls, schema);
    const auto failed_output = make<DescriptionAppendOutputEncoder>(failed_input, serializer, true);
    rejects([&] { (void)c::AppendColumns::from_encoders(access, function, failed_input, failed_output, child); }, "append output serializer unavailable");
    check(failed_output->reads() == 1, "real output encoder failure propagates after the complete input observation sequence");
    const auto invalid_input = make<DescriptionTypedFilterEncoder>(a, cls, schema);
    const auto unused_output = make<DescriptionAppendOutputEncoder>(invalid_input, serializer);
    const auto pending = make<c::UnresolvedAttribute>(std::vector<std::string>{"pending_input"});
    rejects([&] { (void)c::AppendColumns::from_encoders(access, function, invalid_input, unused_output, child, Attrs{pending}); }, "Input attributes must all be resolved");
    check(unused_output->reads() == 0, "UnresolvedDeserializer validates explicit bindings before output encoder metadata is requested");
    const auto direct = make<c::AppendColumns>(function, cls, schema, a, serializer, child);
    check(direct->resolved() && direct->references().contains(*a) && direct->references().contains(*b) && !direct->deterministic() && !direct->max_rows(),
        "source expression references and structural resolved do not certify opaque function volatility or execution");
    const auto rewritten = cast<const c::AppendColumns>(direct->map_expressions([&](const Expr &expression) { return expression == a ? Expr(b) : expression; }));
    check(rewritten->deserializer() == b && rewritten->serializer() == serializer && rewritten->func() == function && rewritten->argument_class() == cls,
        "deserializer rewrite keeps serializer sequence and nonexpression Product roles");
    rejects([&] { (void)direct->map_expressions([&](const Expr &expression) { return expression == alias ? Expr(make<c::Literal>(d::Value::INTEGER(1))) : expression; }); }, "serializer requires NamedExpression");
    const auto replacement = make<c::OneRowRelation>();
    const auto copied = cast<const c::AppendColumns>(direct->with_new_children({replacement}));
    check(copied->output().size() == 2 && copied->serializer() == serializer && copied->deserializer() == a && copied->argument_schema().fields == schema.fields,
        "source child replacement recomputes original-plus-new output without a single-object input restriction");
    check(!direct->fast_equals(*make<c::AppendColumns>(function, cls, schema, a, c::AppendColumns::Serializer{alias}, child)) &&
        direct->fast_equals(*make<c::AppendColumns>(function, cls, schema, a, serializer, child)), "serializer multiplicity is part of AppendColumns Product equality");
    const c::TreeNodeTag<std::string> tag{"append-source-contract"}; direct->set_tag_value(tag, std::string("kept"));
    const auto clone = direct->clone();
    check(clone->fast_equals(*direct) && clone->hash_code() == direct->hash_code() && clone->get_tag_value(tag) == "kept" &&
        direct->arg_string(1).find("append_schema") != std::string::npos && direct->arg_string(0).find("[... 1 more fields]") != std::string::npos && direct->arg_string(0).find("[... 2 more fields]") != std::string::npos &&
        direct->arg_string(1).find(alias->simple_string(1) + ", ... 1 more fields]") != std::string::npos && direct->as_code().find(child->as_code()) != std::string::npos &&
        direct->to_json().find("append_metadata") != std::string::npos, "AppendColumns diagnostics retain schema and bounded serializer separately from full Product fields");
    const auto empty = make<c::AppendColumns>(function, cls, schema, a, c::AppendColumns::Serializer{}, child);
    check(empty->output() == child->output() && empty->new_columns().empty() && empty->arg_string(1).find("more fields") == std::string::npos &&
        empty->arg_string(1).find("[StructField(\"append_schema\",INTEGER,true)]") != std::string::npos,
        "empty serializer leaves original output and is omitted from source human argument sequence");
    const auto no_schema = make<c::AppendColumns>(function, cls, c::PlanSchema{}, a, c::AppendColumns::Serializer{}, child);
    check(no_schema->arg_string(0) == "{\"identity\":" + std::to_string(access.identity_hash(function)) + "}, {\"identity\":" +
        std::to_string(access.identity_hash(cls)) + "}, " + a->simple_string(0), "both empty source sequences are omitted independently in AppendColumns diagnostics");
    rejects([&] { (void)c::AppendColumns::from_encoders(access, function, {}, output, child); }, "input/output encoder AST");
}


void append_with_object_source_contracts() {
    const auto function = make<DescriptionOpaqueObjectFunction>();
    const auto input = make<c::AttributeReference>("object_slot", d::LogicalType::INTEGER, false);
    const auto child = make<c::LocalRelation>(Attrs{input});
    const auto metadata = c::MetadataBuilder{}.put("object_append_metadata", std::string("retained")).build();
    const auto a = make<c::Alias>(input, "old_column", c::ExprId::new_expr_id(), std::vector<std::string>{"object_scope"}, std::optional<c::Metadata>(metadata));
    const auto b = make<c::Alias>(make<c::Literal>(d::Value(d::LogicalType::INTEGER)), "new_column");
    using Serializer = c::AppendColumnsWithObject::Serializer;
    const auto node = make<c::AppendColumnsWithObject>(function, Serializer{a, a}, Serializer{b}, child);
    const auto output = node->output();
    check(node->func() == function && node->child_serializer() == Serializer({a, a}) && node->new_columns_serializer() == Serializer{b} &&
        output.size() == 3 && output[0]->expr_id() == a->expr_id() && output[1]->expr_id() == a->expr_id() && output[2]->expr_id() == b->expr_id() &&
        output[0]->metadata() == metadata && output[0]->qualifier() == a->qualifier() && !output[0]->nullable() && output[2]->nullable(),
        "two ordered serializer groups determine output identity, duplicates, metadata, qualifier and actual NULL facts");
    check(node->expressions().to_vector() == Exprs({a, a, b}) && node->input_obj_attr() == input && node->references() == child->output_set() &&
        node->produced_attributes().empty() && dynamic_cast<const c::ObjectConsumer *>(node.operator->()) && !dynamic_cast<const c::ObjectProducer *>(node.operator->()) &&
        !node->has_own_pattern(c::TreePattern::APPEND_COLUMNS) && !node->max_rows() && !node->max_rows_per_partition(),
        "source object append keeps ObjectConsumer references and no invented producer, APPEND_COLUMNS intrinsic pattern or row bounds");
    const auto left_only = make<c::AppendColumnsWithObject>(function, Serializer{a}, Serializer{}, child);
    const auto right_only = make<c::AppendColumnsWithObject>(function, Serializer{}, Serializer{a}, child);
    check(left_only->output()[0]->expr_id() == right_only->output()[0]->expr_id() && left_only->expressions().to_vector() == right_only->expressions().to_vector() &&
        !left_only->fast_equals(*right_only), "equal flattened output/expressions must not erase the Product boundary between old and new serializers");
    const auto changed = make<c::Alias>(input, "changed");
    const auto rewritten = cast<const c::AppendColumnsWithObject>(node->map_expressions([&](const Expr &e) { return e == a ? Expr(changed) : e; }));
    check(rewritten->child_serializer() == Serializer({changed, changed}) && rewritten->new_columns_serializer() == Serializer{b} && rewritten->func() == function,
        "expression rewrite restores both named groups at the original boundary");
    rejects([&] { (void)node->map_expressions([&](const Expr &e) { return e == b ? Expr(make<c::Literal>(d::Value::INTEGER(1))) : e; }); }, "requires named serializers");
    const auto replacement_attr = make<c::AttributeReference>("replacement_object", d::LogicalType::INTEGER, true);
    const auto replacement = make<c::LocalRelation>(Attrs{replacement_attr});
    const auto copied = cast<const c::AppendColumnsWithObject>(node->with_new_children({replacement}));
    check(copied->child_serializer() == node->child_serializer() && copied->new_columns_serializer() == node->new_columns_serializer() && copied->input_obj_attr() == replacement_attr &&
        copied->references() == replacement->output_set() && !copied->references().contains(*input), "child replacement preserves both lists and rebuilds all-column references");
    rejects([&] { (void)node->with_new_children({make<c::OneRowRelation>()}); }, "exactly one object field");
    rejects([&] { (void)make<c::AppendColumnsWithObject>(function, Serializer{}, Serializer{}, make<c::LocalRelation>(Attrs{input, replacement_attr})); }, "exactly one object field");
    const auto pending = make<c::UnresolvedAttribute>(std::vector<std::string>{"unresolved_serializer"});
    const auto unresolved = make<c::AppendColumnsWithObject>(function, Serializer{pending}, Serializer{}, child);
    check(!unresolved->resolved() && unresolved->child_serializer()[0] == pending && unresolved->references() == child->output_set(),
        "unresolved named serializer is retained without reading its type and references still belong to child");
    const auto empty = make<c::AppendColumnsWithObject>(function, Serializer{}, Serializer{}, child);
    check(empty->output().empty() && empty->expressions().empty() && empty->references() == child->output_set() && empty->input_obj_attr() == input,
        "two empty serializers remain legal but do not remove mandatory input object or its references");
    auto access = c::CurrentAccess::get();
    const auto function_text = "{\"identity\":" + std::to_string(access.identity_hash(function)) + '}';
    check(node->arg_string(0) == function_text + ", [... 2 more fields], [... 1 more fields]" && node->arg_string(-1) == node->arg_string(0) &&
        node->arg_string(1) == function_text + ", [" + a->simple_string(1) + ", ... 1 more fields], [" + b->simple_string(1) + ']' &&
        left_only->arg_string(0) == function_text + ", [... 1 more fields]" && right_only->arg_string(0) == left_only->arg_string(0) && empty->arg_string(0) == function_text,
        "source human diagnostics independently truncate and omit each serializer sequence without collapsing its Product identity");
    const c::TreeNodeTag<std::string> tag{"append-with-object-source"}; node->set_tag_value(tag, std::string("saved"));
    const auto clone = node->clone();
    check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->get_tag_value(tag) == "saved" &&
        !node->fast_equals(*make<c::AppendColumnsWithObject>(make<DescriptionOpaqueObjectFunction>(), Serializer{a, a}, Serializer{b}, child)) &&
        node->as_code() == "AppendColumnsWithObject(" + function_text + ",[" + a->as_code() + ',' + a->as_code() + "],[" + b->as_code() + "]," + child->as_code() + ')' &&
        node->to_json().find("\"childSerializer\":[" + a->to_json() + ',' + a->to_json() + ']') != std::string::npos &&
        node->to_json().find("\"newColumnsSerializer\":[" + b->to_json() + ']') != std::string::npos,
        "complete four-field code/JSON, distinct function identity and clone/hash/tags are separate from bounded human display");
    check(!node->deterministic(), "opaque native function volatility remains conservatively unknown");
}


void project_schema_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto conf = lemo::sql::internal::SQLConf::get();
    const auto original = c::MetadataBuilder{}.put("a", std::string("left")).put("b", std::string("old")).build();
    const auto target = c::MetadataBuilder{}.put("b", std::string("new")).put("c", std::string("right")).build();
    const auto a = make<c::AttributeReference>("schema_a", d::LogicalType::INTEGER, false, original);
    const auto b = make<c::AttributeReference>("schema_b", d::LogicalType::VARCHAR, true);
    const auto input = make<c::LocalRelation>(Attrs{a, b});
    c::PlanSchema schema{{{"schema_b", d::LogicalType::VARCHAR, true, {}}, {"schema_a", d::LogicalType::INTEGER, true, target}, {"missing", d::LogicalType::BIGINT, true, {}}}};
    const auto project = c::Project::match_schema(access, input, schema, conf);
    const auto output = project->output();
    check(output.size() == 3 && output[0]->expr_id() == b->expr_id() && output[1]->expr_id() == a->expr_id() && !output[1]->nullable() &&
        output[1]->metadata() == c::MetadataBuilder{}.put("a", std::string("left")).put("b", std::string("new")).put("c", std::string("right")).build() && output[2]->nullable() && output[2]->data_type() == d::LogicalType::BIGINT,
        "Project.matchSchema follows target order, preserves actual nullability/ExprIds and merges metadata with target precedence");
    const auto absent = cast<const c::Alias>(project->project_list()[2]);
    check(absent && cast<const c::Literal>(absent->child())->value().IsNull(), "missing nullable schema field is a typed null Alias");
    const auto expect_error = [&](const c::PlanSchema &wanted, const char *condition, const char *state) {
        try { (void)c::Project::match_schema(access, input, wanted, conf); }
        catch (const c::AnalysisException &error) { check(error.condition == condition && error.sql_state == state, "schema reconciliation preserves structured source error condition and SQLSTATE"); return; }
        throw std::runtime_error("Project schema must reject invalid contract");
    };
    expect_error(c::PlanSchema{{{"schema_b", d::LogicalType::VARCHAR, false, {}}}}, "NULLABLE_COLUMN_OR_FIELD", "42000");
    expect_error(c::PlanSchema{{{"schema_missing", d::LogicalType::INTEGER, false, {}}}}, "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703");
    const auto duplicate = make<c::LocalRelation>(Attrs{a, make<c::AttributeReference>(a->name(), d::LogicalType::INTEGER, false)});
    bool ambiguous = false;
    try { (void)c::Project::match_schema(access, duplicate, c::PlanSchema{{{"schema_a", d::LogicalType::INTEGER, true, {}}}}, conf); }
    catch (const c::AnalysisException &error) { ambiguous = true; check(error.condition == "AMBIGUOUS_COLUMN_OR_FIELD" && error.sql_state == "42702", "ambiguous source field reports 42702"); }
    check(ambiguous, "ambiguous source columns must not be silently chosen");
    rejects([&] { (void)c::Project::match_schema(access, input, c::PlanSchema{{{"schema_a", d::LogicalType::BIGINT, true, {}}}}, conf); }, "qualified native expression AST provider");
    const auto empty = c::Project::match_schema(access, input, c::PlanSchema{}, conf);
    check(empty->output().empty() && empty->child() == input, "empty target schema preserves child under an empty Project");
    // Scalar native_empty is nullptr, so there are no distinct scalar annotation containers to fabricate.
    check(!c::TypeAnnotations::native_empty(d::LogicalType::INTEGER), "scalar native types carry no nested annotation facts");
    const auto scalar = make<c::AttributeReference>("scalar", d::LogicalType::INTEGER, false);
    const auto scalar_input = make<c::LocalRelation>(Attrs{scalar});
    const auto scalar_project = c::Project::match_schema(access, scalar_input,
        c::PlanSchema{{{"scalar", d::LogicalType::INTEGER, true, {}}}}, conf);
    check(scalar_project->output()[0]->expr_id() == scalar->expr_id() && !scalar_project->output()[0]->nullable(),
        "exact scalar DataType equality preserves identity and actual nullability without requesting a provider");

}

void project_nested_schema_contracts() {
    auto access = c::CurrentAccess::get();
    struct SchemaConf final : lemo::sql::internal::SQLConf {
        std::string session_local_time_zone() const override { return "UTC"; }
    };
    auto conf = std::make_shared<SchemaConf>();
    conf->set_conf_string("spark.sql.caseSensitive", "false");
    const auto provider = make<lemo::test::ProjectSchemaDescription>();
    const auto original = c::MetadataBuilder{}.put("old", std::string("kept")).put("replace", std::string("old")).build();
    const auto updated = c::MetadataBuilder{}.put("replace", std::string("new")).build();
    const auto source_type = d::LogicalType::STRUCT({{"first", d::LogicalType::INTEGER}, {"second", d::LogicalType::VARCHAR}});
    const auto source_facts = c::TypeAnnotations::struct_type(source_type, {
        {"first", d::LogicalType::INTEGER, false, original}, {"second", d::LogicalType::VARCHAR, true, {}}});
    const auto target_type = d::LogicalType::STRUCT({{"SECOND", d::LogicalType::VARCHAR}, {"first", d::LogicalType::INTEGER}, {"added", d::LogicalType::BIGINT}});
    const auto target_facts = c::TypeAnnotations::struct_type(target_type, {
        {"SECOND", d::LogicalType::VARCHAR, true, {}}, {"first", d::LogicalType::INTEGER, true, updated}, {"added", d::LogicalType::BIGINT, true, {}}});
    const auto reconcile = [&](const d::LogicalType &from, c::TypeAnnotationsPtr facts, bool nullable,
                               const d::LogicalType &to, c::TypeAnnotationsPtr expected, bool target_nullable = true) {
        const auto attr = make<c::AttributeReference>("root", from, nullable, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, facts);
        const auto input = make<c::LocalRelation>(Attrs{attr});
        return c::Project::match_schema(access, input, c::PlanSchema{{{"root", to, target_nullable, {}, expected}}}, conf, provider);
    };
    const auto body = [&](const auto &project) { return cast<const c::Alias>(project->project_list()[0])->child(); };
    const auto nested = reconcile(source_type, source_facts, true, target_type, target_facts);
    const auto guard = cast<const c::If>(body(nested));
    check(guard && cast<const c::IsNull>(guard->predicate()) && cast<const c::Literal>(guard->true_value())->value().IsNull() &&
        guard->true_value()->data_type() == target_type && c::same_type_annotations(guard->true_value()->type_annotations(), target_facts),
        "nullable STRUCT retains the source NULL guard with the exact target typed-null annotations");
    const auto structure = cast<const c::CreateNamedStruct>(guard->false_value());
    const auto values = structure->val_exprs();
    const auto second = cast<const c::Alias>(values[0]);
    const auto first = cast<const c::Alias>(values[1]);
    const auto extract = cast<const c::GetStructField>(first->child());
    const auto second_extract = cast<const c::GetStructField>(second->child());
    check(values.size() == 3 && second->name() == "SECOND" && first->name() == "first" && extract && extract->ordinal() == 0 &&
        second_extract && second_extract->ordinal() == 1 && second_extract->child()->fast_equals(*extract->child()) &&
        cast<const c::KnownNotNull>(extract->child()) && !first->nullable() &&
        first->metadata() == c::MetadataBuilder{}.put("old", std::string("kept")).put("replace", std::string("new")).build() &&
        cast<const c::Literal>(cast<const c::Alias>(values[2])->child())->value().IsNull(),
        "nested target order, positional extraction, actual field nullability, metadata precedence and missing nullable field follow source");
    check(provider->calls() == std::vector<std::string>{"field:0:known", "field:1:known", "struct", "guard"},
        "all source fields are extracted before reordering and nullable guard construction");
    provider->clear();
    const auto nonnull = reconcile(source_type, source_facts, false, target_type, target_facts);
    check(cast<const c::CreateNamedStruct>(body(nonnull)) && provider->calls() == std::vector<std::string>{"field:0:plain", "field:1:plain", "struct"},
        "nonnull STRUCT has neither KnownNotNull wrappers nor a NULL guard");

    provider->clear();
    const auto list_type = d::LogicalType::LIST(source_type);
    const auto target_list = d::LogicalType::LIST(target_type);
    const auto list = reconcile(list_type, c::TypeAnnotations::collection(list_type, false, source_facts), false,
        target_list, c::TypeAnnotations::collection(target_list, true, target_facts));
    const auto transform = cast<const c::ArrayTransform>(body(list));
    const auto lambda = cast<const c::LambdaFunction>(transform->function());
    const auto parameter = cast<const c::NamedLambdaVariable>(lambda->arguments()[0]);
    const auto transformed_struct = cast<const c::CreateNamedStruct>(lambda->function());
    const auto transformed_field = cast<const c::GetStructField>(cast<const c::Alias>(transformed_struct->val_exprs()[1])->child());
    check(parameter && parameter->name() == "x" && !parameter->nullable() && c::same_type_annotations(parameter->type_annotations(), source_facts) &&
        transformed_field->child() == parameter && provider->calls() == std::vector<std::string>{"lambda:x:nonnull", "field:0:plain", "field:1:plain", "struct", "transform"},
        "ARRAY body captures the same named parameter and retains actual element NULL facts");

    provider->clear();
    const auto map_type = d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER);
    const auto target_map = d::LogicalType::MAP(d::LogicalType::BIGINT, d::LogicalType::BIGINT);
    const auto map = reconcile(map_type, c::TypeAnnotations::map(map_type, true), true,
        target_map, c::TypeAnnotations::map(target_map, true));
    const auto from_arrays = cast<const c::MapFromArrays>(body(map));
    const auto key_transform = cast<const c::ArrayTransform>(from_arrays->left());
    const auto value_transform = cast<const c::ArrayTransform>(from_arrays->right());
    const auto key_function = cast<const c::LambdaFunction>(key_transform->function());
    const auto value_function = cast<const c::LambdaFunction>(value_transform->function());
    const auto key = cast<const c::NamedLambdaVariable>(key_function->arguments()[0]);
    const auto value = cast<const c::NamedLambdaVariable>(value_function->arguments()[0]);
    const auto zone = conf->session_local_time_zone();
    check(key->name() == "key" && !key->nullable() && value->name() == "value" && value->nullable() && key->expr_id() != value->expr_id() &&
        cast<const c::MapKeys>(key_transform->argument()) && cast<const c::MapValues>(value_transform->argument()) &&
        cast<const c::Cast>(key_function->function())->child() == key && cast<const c::Cast>(value_function->function())->child() == value &&
        provider->calls() == std::vector<std::string>{"lambda:key:nonnull", "lambda:value:nullable", "policy", "cast:" + zone,
            "policy", "cast:" + zone, "keys", "transform", "values", "transform", "map"},
        "MAP reconciles key and value before building parallel transforms, with separate identities and current timezone");
    check(!from_arrays->definition() && !cast<const c::Cast>(key_function->function())->native_binding(),
        "AST fixture never publishes a native MAP or cast execution binding");

    const auto expect = [&](auto action, const std::string &condition, const std::string &parameter_name, const std::string &parameter_value) {
        try { action(); }
        catch (const c::AnalysisException &error) {
            check(error.condition == condition && error.parameters.at(parameter_name) == parameter_value, "nested errors preserve source condition and complete path parameters");
            return;
        }
        throw std::runtime_error("expected nested schema error");
    };
    provider->clear();
    expect([&] { (void)reconcile(list_type, c::TypeAnnotations::collection(list_type, true, source_facts), false,
        target_list, c::TypeAnnotations::collection(target_list, false, target_facts)); }, "NOT_NULL_CONSTRAINT_VIOLATION.ARRAY_ELEMENT", "columnPath", "`root`");
    expect([&] { (void)reconcile(map_type, c::TypeAnnotations::map(map_type, true), true,
        target_map, c::TypeAnnotations::map(target_map, false)); }, "NOT_NULL_CONSTRAINT_VIOLATION.MAP_VALUE", "columnPath", "`root`");
    check(provider->calls().empty(), "collection NULL narrowing fails before lambda allocation or cast-policy access");
    const auto missing_type = d::LogicalType::STRUCT({{"missing", d::LogicalType::INTEGER}});
    expect([&] { (void)reconcile(source_type, source_facts, false, missing_type,
        c::TypeAnnotations::struct_type(missing_type, {{"missing", d::LogicalType::INTEGER, false, {}}})); },
        "UNRESOLVED_FIELD.WITH_SUGGESTION", "columnPath", "`root`");
    provider->clear();
    expect([&] { (void)reconcile(d::LogicalType::VARCHAR, {}, false, d::LogicalType::INTEGER, {}); },
        "INVALID_COLUMN_OR_FIELD_DATA_TYPE", "name", "`root`");
    check(provider->calls() == std::vector<std::string>{"policy"}, "denied ANSI store assignment must not request a cast");
    const auto failing = make<lemo::test::ProjectSchemaDescription>(true);
    const auto scalar = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("root", d::LogicalType::INTEGER, false)});
    rejects([&] { (void)c::Project::match_schema(access, scalar, c::PlanSchema{{{"root", d::LogicalType::BIGINT, true, {}}}}, conf, failing); }, "fixture cast failed");
    rejects([&] { (void)c::Project::match_schema(access, Ptr{}, c::PlanSchema{}, conf); }, "resolved input plan");
    rejects([&] { (void)c::Project::match_schema(access, scalar, c::PlanSchema{}, {}); }, "actual SQLConf");

    const auto flat = c::Project::match_schema(access, scalar, c::PlanSchema{{{"ROOT", d::LogicalType::INTEGER, true, {}}}}, conf);
    check(flat->output()[0]->expr_id() == scalar->output()[0]->expr_id(), "current case-insensitive resolver preserves source field identity");
    conf->set_conf_string("spark.sql.caseSensitive", "true");
    expect([&] { (void)c::Project::match_schema(access, scalar, c::PlanSchema{{{"ROOT", d::LogicalType::INTEGER, false, {}}}}, conf); },
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", "objectName", "`ROOT`");
    const auto attrs = nested->child()->output();
    const auto display = make<c::Project>(c::Project::ProjectList{attrs[0], attrs[0]}, nested->child());
    check(display->arg_string(0) == "[... 2 more fields]" && display->arg_string(-1) == display->arg_string(0) &&
        display->arg_string(1) == "[" + attrs[0]->simple_string(1) + ", ... 1 more fields]" &&
        make<c::Project>(c::Project::ProjectList{}, scalar)->arg_string(0).empty(), "Project short diagnostics preserve source empty/truncation rules");
    const auto clone = display->clone();
    check(clone->fast_equals(*display) && clone->hash_code() == display->hash_code() && clone->as_code() == display->as_code() &&
        display->as_code().find(attrs[0]->as_code()) != std::string::npos && display->to_json().find("projectList") != std::string::npos,
        "Project complete Product diagnostics and cloning remain independent of short-display limits");
}

// Schema-only probes of the abstract V2 write role. No write/commit provider.
class V2NamedRelationProbe final : public c::LeafNode, public c::NamedRelation {
    using Stored = std::vector<cppgc::Member<const c::Attribute>>;
    using Fields = c::PlanningFields<Stored, bool, bool, bool, int>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct c::NodeFactory<V2NamedRelationProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Attrs attrs, bool skip = false, bool ready = true, bool fail_output = false) {
        Stored stored; for (auto attr : attrs) stored.push_back(access.member(attr));
        return {capture_origin(), prepare_children(access, {}), Fields(std::make_tuple(std::move(stored), skip, ready, fail_output, 0))};
    }
public:
    V2NamedRelationProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attrs output() const override { ++fields_.get<4>(); if (fields_.get<3>()) throw std::runtime_error("unexpected V2 schema read"); auto access = c::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<0>()); }
    bool skip_schema_resolution() const override { return fields_.get<1>(); }
    bool resolved() const override { return fields_.get<2>(); }
    int output_reads() const { return fields_.get<4>(); }
    std::string name() const override { return "V2 table probe"; }
    std::string node_name() const override { return "V2NamedRelationProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { c::LeafNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { auto access = c::CurrentAccess::get(); return make<V2NamedRelationProbe>(c::FieldRead<Stored>::read(access, fields_.get<0>()), fields_.get<1>(), fields_.get<2>(), fields_.get<3>()); }
    bool same_parameters(const c::LogicalPlan &p) const override {
        const auto &other = static_cast<const V2NamedRelationProbe &>(p); auto access = c::CurrentAccess::get();
        const auto a = c::FieldRead<Stored>::read(access, fields_.get<0>()), b = c::FieldRead<Stored>::read(access, other.fields_.get<0>());
        if (a.size() != b.size() || fields_.get<1>() != other.fields_.get<1>() || fields_.get<2>() != other.fields_.get<2>() || fields_.get<3>() != other.fields_.get<3>()) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { auto access = c::CurrentAccess::get(); size_t h = size_t(fields_.get<1>()) + 2 * size_t(fields_.get<2>()) + 4 * size_t(fields_.get<3>()); for (auto a : c::FieldRead<Stored>::read(access, fields_.get<0>())) h = h * 31U + a->hash_code(); return h; }
private: mutable Fields fields_;
};
class V2WriteProbe final : public c::V2WriteCommand {
    struct GCArgs { GCBase base; bool fail_once; }; friend struct c::NodeFactory<V2WriteProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Ptr table, Ptr query, bool by_name = false, bool fail_once = false) {
        return {prepare_write(access, table, query, by_name), fail_once};
    }
public:
    V2WriteProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2WriteCommand(access, std::move(args.base)), observations_(std::make_tuple(0, args.fail_once)) {}
    static bool compatible(const Attrs &input, const Attrs &target) { return are_compatible(input, target); }
    bool output_resolved() const override {
        ++observations_.get<0>();
        if (observations_.get<1>()) { observations_.get<1>() = false; throw std::runtime_error("V2 output fact unavailable"); }
        return V2WriteCommand::output_resolved();
    }
    int output_checks() const { return observations_.get<0>(); }
    Ptr with_new_query(Ptr value) const override { return make<V2WriteProbe>(table(), value, is_by_name()); }
    Ptr with_new_table(Ptr value) const override { return make<V2WriteProbe>(value, query(), is_by_name()); }
    c::PlanningBorrow<const c::Command> store_analyzed_query() const override { throw std::logic_error("probe does not implement a concrete analyzed-query Product"); }
    std::string node_name() const override { return "V2WriteProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { c::V2WriteCommand::Trace(v); observations_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return with_new_query(query()); }
    Ptr copy_with_children(Children children) const override { return with_new_query(children.at(0)); }
    bool same_parameters(const c::LogicalPlan &p) const override { const auto &other = static_cast<const V2WriteProbe &>(p); return table()->fast_equals(*other.table()) && is_by_name() == other.is_by_name(); }
    size_t parameter_hash() const override { return table()->hash_code() + size_t(is_by_name()); }
private: mutable c::PlanningFields<int, bool> observations_;
};
// An opaque logical Write token; no execution or metric qualification.
class AppendWriteProbe final : public c::connector::Write {
    struct GCArgs {};
    friend struct c::NodeFactory<AppendWriteProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AppendWriteProbe(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : Write(access) {}
    std::string description() const override { throw std::logic_error("AppendData diagnostics must not invoke Write"); }
};
void append_data_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    const auto table = make<V2NamedRelationProbe>(Attrs{a});
    const auto query = make<c::LocalRelation>(Attrs{a});
    const auto replacement = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("b", d::LogicalType::INTEGER)});
    const c::V2WriteOptions options{{"a", "retained"}, {"password", "dummy-value"}, {"z", "last"}};
    const auto by_name = c::AppendData::by_name(table, query, options);
    const auto positional = c::AppendData::by_position(table, query, options);
    check(by_name->is_by_name() && !positional->is_by_name() && !by_name->write() && !by_name->analyzed_query() &&
        by_name->write_options() == options && !by_name->fast_equals(*positional), "AppendData factories preserve mode, options and absent optional defaults");
    check(by_name->children().to_vector() == c::LogicalPlan::Children{query} && by_name->output().empty() &&
        by_name->expressions().empty() && by_name->resolved(), "AppendData has only query child, empty command output/expressions and inherited schema resolution");
    const auto write = make<AppendWriteProbe>();
    const auto command = make<c::AppendData>(table, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(query));
    const auto saved = cast<const c::AppendData>(by_name->store_analyzed_query());
    const auto changed = cast<const c::AppendData>(saved->with_new_query(replacement));
    check(saved->analyzed_query() == std::optional<c::LogicalPlan::Ptr>(query) && changed->analyzed_query() == saved->analyzed_query() &&
        changed->query() == replacement && changed->table() == table && changed->write_options() == options && changed->is_by_name(),
        "stored analyzed input remains frozen when optimizer replaces ordinary query");
    const auto resaved = cast<const c::AppendData>(changed->store_analyzed_query());
    check(resaved->analyzed_query() == std::optional<c::LogicalPlan::Ptr>(replacement), "explicit storeAnalyzedQuery captures current query each time");
    const auto rewritten = cast<const c::AppendData>(command->with_new_children({replacement}));
    const auto table2 = make<V2NamedRelationProbe>(Attrs{a}, true);
    const auto retabled = cast<const c::AppendData>(command->with_new_table(table2));
    const auto write2 = make<AppendWriteProbe>();
    const auto prepared = cast<const c::AppendData>(command->with_write_and_query(write2, replacement));
    check(rewritten->query() == replacement && rewritten->table() == table && rewritten->write() == write && rewritten->analyzed_query() == command->analyzed_query() &&
        retabled->table() == table2 && retabled->query() == query && retabled->write() == write && retabled->analyzed_query() == command->analyzed_query() &&
        prepared->write() == write2 && prepared->query() == replacement && prepared->analyzed_query() == command->analyzed_query(),
        "ordinary child/table/write preparation copies preserve all untouched Product fields");
    const auto cte = cast<const c::AppendData>(command->with_cte_defs({}));
    const auto cte_query = cast<const c::WithCTE>(cte->query());
    check(cte_query && cte_query->plan() == query && cte_query->cte_defs().empty() && cte->table() == table &&
        cte->analyzed_query() == command->analyzed_query(), "CTE wrapping preserves the exact query and empty definitions");
    const c::TreeNodeTag<std::string> tag{"append-data-copy"}; command->set_tag_value(tag, std::string("kept"));
    check(!command->analyzed() && !command->clone()->analyzed(), "unanalysed write clone does not invent an analyzed marker");
    command->set_analyzed();
    const auto clone = cast<const c::AppendData>(command->clone());
    check(clone->analyzed() && clone->query()->analyzed() && clone->fast_equals(*command) && clone->hash_code() == command->hash_code() && clone->table() == table && clone->write() == write &&
        !access.same_identity(clone->query(), query) && !access.same_identity(*clone->analyzed_query(), query) &&
        !access.same_identity(clone->query(), *clone->analyzed_query()) && clone->get_tag_value(tag) == command->get_tag_value(tag),
        "source clone independently clones each Product occurrence structurally contained in children, preserving tags and opaque write identity");
    const auto equal_query = query->clone();
    const auto equal_saved = make<c::AppendData>(table, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(equal_query));
    check(equal_saved->arg_string(25) != command->arg_string(25) &&
        !access.same_identity(*cast<const c::AppendData>(equal_saved->clone())->analyzed_query(), equal_query),
        "human child omission uses identity while clone membership uses structural equality");
    const auto different_saved = make<c::AppendData>(table, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(replacement));
    check(cast<const c::AppendData>(different_saved->clone())->analyzed_query() == different_saved->analyzed_query(), "clone retains non-child saved plan when not structurally equal to query");
    const auto alias_table = make<c::AppendData>(table, table, c::V2WriteOptions{}, false);
    const auto alias_clone = cast<const c::AppendData>(alias_table->clone());
    check(alias_table->arg_string(25) == "false" && !access.same_identity(alias_clone->table(), table) &&
        !access.same_identity(alias_clone->table(), alias_clone->query()), "table alias of query is omitted in human output and independently cloned per Product occurrence");
    check(command->arg_string(1).find("... 2 more fields") != std::string::npos && command->arg_string(25).find("*********(redacted)") != std::string::npos &&
        command->arg_string(25).find("dummy-value") == std::string::npos && command->write_options() == options,
        "human options redact then truncate without changing immutable options");
    check(command->code_arguments().find("dummy-value") != std::string::npos && command->code_arguments().find("Some(") != std::string::npos &&
        command->to_json().find("writeOptions") != std::string::npos && command->to_json().find("analyzedQuery") != std::string::npos &&
        command->to_json().find("identity") != std::string::npos && command->to_json() != by_name->to_json(),
        "complete compiler diagnostics retain all six fields and opaque write presence without invoking provider methods");
    c::V2WriteOptions many_options;
    for (int i = 0; i < 30; ++i) many_options.emplace("key" + std::to_string(i), "value" + std::to_string(i));
    const auto many = c::AppendData::by_position(table, query, many_options);
    check(many->arg_string(0).find("... 30 more fields") != std::string::npos &&
        many->code_arguments().find("value29") != std::string::npos && many->to_json().find("value29") != std::string::npos,
        "full Product diagnostics preserve option fields beyond the default human display limit");
    ConfScope{}.with_sql_conf({{"spark.sql.redaction.options.regex", "custom"}}, [&] {
        rejects([&] { command->arg_string(25); }, "custom Java SQLConf option redaction regex is not qualified");
        check(!command->code_arguments().empty(), "full compiler diagnostics do not depend on human redaction qualification");
    });
    const auto another_write = make<c::AppendData>(table, query, options, true, write2, command->analyzed_query());
    check(!command->fast_equals(*another_write) && !command->fast_equals(*by_name), "Product equality observes opaque write identity and optional saved input");
    rejects([&] { make<c::AppendData>(table, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(c::LogicalPlan::Ptr{})); }, "analyzedQuery must be a non-null plan");
    rejects([&] { make<c::AppendData>(query, query, options, true); }, "actual NamedRelation");
    rejects([&] { command->with_new_query({}); }, "actual query");
}

class OverwriteResolutionProbe final : public c::LeafExpression {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; bool ready; bool fail_once; };
    friend struct c::NodeFactory<OverwriteResolutionProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, bool ready = true, bool fail_once = false) {
        return {capture_origin(), prepare_children(access, {}), ready, fail_once};
    }
public:
    OverwriteResolutionProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::make_tuple(args.ready, args.fail_once, 0)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); fields_.Trace(visitor); }
    bool resolved() const override {
        ++fields_.get<2>();
        if (fields_.get<1>() && fields_.get<2>() == 1) throw std::runtime_error("overwrite predicate resolution unavailable");
        return fields_.get<0>();
    }
    int calls() const { return fields_.get<2>(); }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "OverwriteResolutionProbe"; }
    std::string arg_string(int32_t) const override { return fields_.get<0>() ? "true" : "false"; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ready", fields_.get<0>() ? "true" : "false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("overwrite probe leaf"); return make<OverwriteResolutionProbe>(fields_.get<0>(), fields_.get<1>()); }
    bool same_parameters(const c::Expression &other) const override { const auto &p = static_cast<const OverwriteResolutionProbe &>(other); return fields_.get<0>() == p.fields_.get<0>() && fields_.get<1>() == p.fields_.get<1>(); }
    size_t parameter_hash() const override { return size_t(fields_.get<0>()) * 31U + size_t(fields_.get<1>()); }
private:
    mutable c::PlanningFields<bool, bool, int> fields_;
};
void overwrite_expression_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("a", d::LogicalType::BOOLEAN, false);
    const auto q = make<c::AttributeReference>("a", d::LogicalType::BOOLEAN, false);
    const auto table = make<V2NamedRelationProbe>(Attrs{a});
    const auto query = make<c::LocalRelation>(Attrs{q});
    const auto query2 = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("b", d::LogicalType::BOOLEAN)});
    const auto truth = make<c::Literal>(d::Value::BOOLEAN(true));
    const c::V2WriteOptions options{{"a", "retained"}, {"password", "dummy-value"}, {"z", "last"}};
    const auto by_name = c::OverwriteByExpression::by_name(table, query, a, options);
    const auto positional = c::OverwriteByExpression::by_position(table, query, a, options);
    check(by_name->is_by_name() && !positional->is_by_name() && !by_name->write() && !by_name->analyzed_query() &&
        by_name->delete_expr() == a && by_name->write_options() == options && !by_name->fast_equals(*positional),
        "overwrite factories retain seven fields/defaults and select name/position mode only");
    check(by_name->children().to_vector() == c::LogicalPlan::Children{query} && by_name->expressions().size() == 1 &&
        by_name->expressions()[0] == a && by_name->output().empty() && by_name->input_set().contains(*a) && !by_name->input_set().contains(*q) &&
        by_name->missing_input().empty(), "deleteExpr is the sole expression and binds table identity rather than the query's same-named output");
    const auto wrong_scope = c::OverwriteByExpression::by_position(table, query, q);
    check(wrong_scope->missing_input().contains(*q), "query-only reference remains missing from overwrite table input domain");
    const auto write = make<AppendWriteProbe>();
    const auto full = make<c::OverwriteByExpression>(table, a, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(query));
    const auto moved = cast<const c::OverwriteByExpression>(full->with_new_query(query2));
    const auto moved_child = cast<const c::OverwriteByExpression>(full->with_new_children({query2}));
    const auto table2 = make<V2NamedRelationProbe>(Attrs{a}, true);
    const auto retabled = cast<const c::OverwriteByExpression>(full->with_new_table(table2));
    const auto write2 = make<AppendWriteProbe>();
    const auto prepared = cast<const c::OverwriteByExpression>(full->with_write_and_query(write2, query2));
    const auto mapped = cast<const c::OverwriteByExpression>(full->map_expressions([&](const Expr &) -> Expr { return truth; }));
    check(moved->query() == query2 && moved_child->query() == query2 && moved->delete_expr() == a && moved->table() == table && moved->write() == write && moved->analyzed_query() == full->analyzed_query() &&
        retabled->table() == table2 && retabled->delete_expr() == a && retabled->query() == query && retabled->analyzed_query() == full->analyzed_query() &&
        prepared->write() == write2 && prepared->query() == query2 && prepared->delete_expr() == a && prepared->analyzed_query() == full->analyzed_query() &&
        mapped->delete_expr() == truth && mapped->query() == query && mapped->write() == write && mapped->write_options() == options && mapped->analyzed_query() == full->analyzed_query(),
        "query/table/write/expression copy paths retain all untouched Product fields");
    const auto saved = cast<const c::OverwriteByExpression>(positional->store_analyzed_query());
    const auto resaved = cast<const c::OverwriteByExpression>(moved->store_analyzed_query());
    const auto cte = cast<const c::OverwriteByExpression>(full->with_cte_defs({}));
    const auto cte_query = cast<const c::WithCTE>(cte->query());
    check(saved->analyzed_query() == std::optional<c::LogicalPlan::Ptr>(query) && resaved->analyzed_query() == std::optional<c::LogicalPlan::Ptr>(query2) &&
        cte_query && cte_query->plan() == query && cte_query->cte_defs().empty() && cte->delete_expr() == a && cte->table() == table && cte->analyzed_query() == full->analyzed_query(), "save captures current query and CTE touches query only");
    const c::TreeNodeTag<std::string> tag{"overwrite-copy"}; full->set_tag_value(tag, std::string("kept"));
    check(!full->analyzed() && !full->clone()->analyzed(), "unanalysed write clone does not invent an analyzed marker");
    full->set_analyzed();
    const auto clone = cast<const c::OverwriteByExpression>(full->clone());
    check(clone->analyzed() && clone->query()->analyzed() && clone->fast_equals(*full) && clone->hash_code() == full->hash_code() && clone->delete_expr() == a && clone->write() == write && clone->table() == table &&
        !access.same_identity(clone->query(), query) && !access.same_identity(*clone->analyzed_query(), query) &&
        !access.same_identity(clone->query(), *clone->analyzed_query()) && clone->get_tag_value(tag) == full->get_tag_value(tag),
        "source Product clone independently copies structurally contained plans while retaining expression/write identities and tags");
    const auto equal_saved = make<c::OverwriteByExpression>(table, a, query, options, true, write, std::optional<c::LogicalPlan::Ptr>(query->clone()));
    check(equal_saved->arg_string(25) != full->arg_string(25) && cast<const c::OverwriteByExpression>(moved->clone())->analyzed_query() == moved->analyzed_query(),
        "human child omission uses identity; clone retains a saved plan no longer structurally equal to query");
    check(full->arg_string(1).find(a->simple_string(1)) != std::string::npos && full->arg_string(1).find("... 2 more fields") != std::string::npos &&
        full->arg_string(25).find("dummy-value") == std::string::npos && full->arg_string(25).find("*********(redacted)") != std::string::npos && full->write_options() == options,
        "short overwrite diagnostics retain delete expression and redact/truncate options without mutating fields");
    check(full->code_arguments().find("dummy-value") != std::string::npos && full->code_arguments().find(a->as_code()) != std::string::npos &&
        full->code_arguments().find("Some(") != std::string::npos && full->to_json().find("deleteExpr") != std::string::npos &&
        full->to_json().find("writeOptions") != std::string::npos && full->to_json().find("analyzedQuery") != std::string::npos && full->to_json().find("identity") != std::string::npos,
        "full compiler code/JSON retain seven fields without invoking Write provider");
    const auto probe = make<OverwriteResolutionProbe>();
    const auto lazy = c::OverwriteByExpression::by_position(table, query, probe);
    check(lazy->resolved() && lazy->resolved() && probe->calls() == 1, "complete source resolved result includes deleteExpr in one cached true evaluation");
    const auto lazy_copy = cast<const c::OverwriteByExpression>(lazy->with_new_query(query));
    check(lazy_copy->resolved() && probe->calls() == 2, "copy resets source resolved cache without changing predicate identity");
    const auto no = make<OverwriteResolutionProbe>(false);
    const auto unresolved = c::OverwriteByExpression::by_position(table, query, no);
    check(!unresolved->resolved() && !unresolved->resolved() && no->calls() == 1, "complete false predicate result is also cached");
    const auto fail_once = make<OverwriteResolutionProbe>(true, true);
    const auto retry_table = make<V2NamedRelationProbe>(Attrs{a});
    const auto retry = c::OverwriteByExpression::by_position(retry_table, query, fail_once);
    rejects([&] { retry->resolved(); }, "overwrite predicate resolution unavailable");
    check(retry->resolved() && retry->resolved() && fail_once->calls() == 2 && retry_table->output_reads() == 2,
        "failed deleteExpr lazy initialization retries the whole expression including outputResolved, then caches");
    const auto blocked = make<OverwriteResolutionProbe>();
    const auto unready_table = make<V2NamedRelationProbe>(Attrs{a}, false, false);
    const auto early = c::OverwriteByExpression::by_position(unready_table, query, blocked);
    const auto mismatch = c::OverwriteByExpression::by_position(table, query2, blocked);
    check(!early->resolved() && !mismatch->resolved() && blocked->calls() == 0 && unready_table->output_reads() == 0,
        "unresolved table or incompatible output short-circuits before predicate resolution");
    const auto order_table = make<V2NamedRelationProbe>(Attrs{a});
    const auto failed_query = make<V2NamedRelationProbe>(Attrs{a}, false, true, true);
    const auto order = c::OverwriteByExpression::by_position(order_table, failed_query, blocked);
    rejects([&] { order->resolved(); }, "unexpected V2 schema read");
    check(order_table->output_reads() == 0 && blocked->calls() == 0,
        "outputResolved observes query output before table output and predicate, preserving source failure order");
    rejects([&] { c::OverwriteByExpression::by_position(table, query, {}); }, "requires its delete expression");
}

void overwrite_dynamic_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    const auto table = make<V2NamedRelationProbe>(Attrs{a});
    const auto query = make<c::LocalRelation>(Attrs{a});
    const auto query2 = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("b", d::LogicalType::INTEGER)});
    const c::V2WriteOptions options{{"a", "retained"}, {"password", "dummy-value"}, {"z", "last"}};
    const auto by_name = c::OverwritePartitionsDynamic::by_name(table, query, options);
    const auto positional = c::OverwritePartitionsDynamic::by_position(table, query, options);
    check(by_name->is_by_name() && !positional->is_by_name() && !by_name->write() && !by_name->analyzed_query() &&
        by_name->write_options() == options && !by_name->fast_equals(*positional), "dynamic overwrite factories retain five fields and mode/defaults");
    check(by_name->children().to_vector() == c::LogicalPlan::Children{query} && by_name->expressions().empty() && by_name->output().empty() &&
        by_name->resolved(), "dynamic overwrite inherits command/schema/CTE roles with sole query child and no delete expression");
    check(access.same_identity(by_name->store_analyzed_query(), by_name) && !by_name->analyzed_query(),
        "dynamic overwrite has no V1 fallback: storeAnalyzedQuery returns this without a saved query");
    const auto write = make<AppendWriteProbe>();
    const auto full = make<c::OverwritePartitionsDynamic>(table, query, options, true, write);
    const auto moved = cast<const c::OverwritePartitionsDynamic>(full->with_new_query(query2));
    const auto moved_child = cast<const c::OverwritePartitionsDynamic>(full->with_new_children({query2}));
    const auto table2 = make<V2NamedRelationProbe>(Attrs{a}, true);
    const auto retabled = cast<const c::OverwritePartitionsDynamic>(full->with_new_table(table2));
    const auto write2 = make<AppendWriteProbe>();
    const auto prepared = cast<const c::OverwritePartitionsDynamic>(full->with_write_and_query(write2, query2));
    check(moved->query() == query2 && moved_child->query() == query2 && moved->table() == table && moved->write() == write && moved->write_options() == options && moved->is_by_name() &&
        retabled->table() == table2 && retabled->query() == query && retabled->write() == write && retabled->write_options() == options && retabled->is_by_name() &&
        prepared->table() == table && prepared->query() == query2 && prepared->write() == write2 && prepared->write_options() == options && prepared->is_by_name() &&
        !moved->analyzed_query() && !retabled->analyzed_query() && !prepared->analyzed_query() && access.same_identity(prepared->store_analyzed_query(), prepared),
        "query/table/write copies retain untouched fields without manufacturing analyzedQuery storage");
    const auto cte = cast<const c::OverwritePartitionsDynamic>(full->with_cte_defs({}));
    const auto cte_query = cast<const c::WithCTE>(cte->query());
    check(cte_query && cte_query->plan() == query && cte_query->cte_defs().empty() && cte->table() == table && cte->write() == write && cte->write_options() == options &&
        !cte->analyzed_query() && access.same_identity(cte->store_analyzed_query(), cte), "CTE wrapping touches query only and preserves no-fallback identity behavior");
    const c::TreeNodeTag<std::string> tag{"dynamic-overwrite-copy"}; full->set_tag_value(tag, std::string("kept"));
    check(!full->analyzed() && !full->clone()->analyzed(), "unanalysed write clone does not invent an analyzed marker");
    full->set_analyzed();
    const auto clone = cast<const c::OverwritePartitionsDynamic>(full->clone());
    check(clone->analyzed() && clone->query()->analyzed() && clone->fast_equals(*full) && clone->hash_code() == full->hash_code() && clone->table() == table && clone->write() == write &&
        !access.same_identity(clone->query(), query) && !clone->analyzed_query() && clone->get_tag_value(tag) == full->get_tag_value(tag),
        "dynamic overwrite clone preserves all five fields/tags, clones query and shares non-child table/write");
    const auto alias_table = make<c::OverwritePartitionsDynamic>(table, table, c::V2WriteOptions{}, false, write);
    const auto alias_clone = cast<const c::OverwritePartitionsDynamic>(alias_table->clone());
    check(!access.same_identity(alias_clone->table(), table) && !access.same_identity(alias_clone->query(), table) &&
        !access.same_identity(alias_clone->table(), alias_clone->query()) && alias_clone->table()->fast_equals(*table),
        "source structural containsChild independently clones table/query Product occurrences when they alias");
    const auto equal_table_query = table->clone();
    const auto equal_table = make<c::OverwritePartitionsDynamic>(table, equal_table_query, c::V2WriteOptions{}, false);
    check(equal_table->arg_string(25) == table->simple_string(25) + ", false" &&
        !access.same_identity(cast<const c::OverwritePartitionsDynamic>(equal_table->clone())->table(), table),
        "short diagnostic uses identity omission while clone uses structural membership");
    check(c::OverwritePartitionsDynamic::by_position(table, table)->arg_string(25) == "false" &&
        full->arg_string(1).find("... 2 more fields") != std::string::npos && full->arg_string(25).find("dummy-value") == std::string::npos &&
        full->arg_string(25).find("*********(redacted)") != std::string::npos && full->write_options() == options,
        "human display omits child/empty fields and redacts then truncates options");
    check(full->json_fields().size() == 5 && full->code_arguments().find("dummy-value") != std::string::npos &&
        full->to_json().find("writeOptions") != std::string::npos && full->to_json().find("identity") != std::string::npos &&
        full->to_json().find("analyzedQuery") == std::string::npos && full->to_json().find("deleteExpr") == std::string::npos,
        "complete diagnostics preserve exactly five Product fields without provider calls or invented fallback/delete fields");
    const auto other_write = make<c::OverwritePartitionsDynamic>(table, query, options, true, write2);
    check(!full->fast_equals(*other_write), "Product equality observes write identity");
    const auto counting_table = make<V2NamedRelationProbe>(Attrs{a});
    const auto lazy = c::OverwritePartitionsDynamic::by_position(counting_table, query);
    check(lazy->resolved() && lazy->resolved() && counting_table->output_reads() == 1, "dynamic overwrite uses inherited lazy schema resolution");
    const auto lazy_copy = cast<const c::OverwritePartitionsDynamic>(lazy->with_new_query(query));
    check(lazy_copy->resolved() && counting_table->output_reads() == 2, "new copy resets derived source resolution cache");
    rejects([&] { full->with_new_query({}); }, "actual query");
    rejects([&] { full->with_new_table(query); }, "actual NamedRelation");
}

// Pure metadata provider; scan/write forbidden, command available only when explicitly supplied.
class RowMetadataOperationProbe final : public c::connector::RowLevelOperation {
    using Stored = std::vector<cppgc::Member<const c::connector::NamedReference>>;
    struct GCArgs { Stored refs; bool fail; std::optional<Command> command; };
    friend struct c::NodeFactory<RowMetadataOperationProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, References refs, bool fail = false, std::optional<Command> command = {}) {
        Stored stored; for (auto ref : refs) stored.push_back(access.member(ref));
        return {std::move(stored), fail, command};
    }
public:
    RowMetadataOperationProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelOperation(access), fields_(std::make_tuple(std::move(args.refs), args.fail, 0, args.command, 0)) {}
    References required_metadata_attributes() const override {
        ++fields_.get<2>();
        if (fields_.get<1>()) throw std::runtime_error("row metadata refs unavailable");
        auto access = c::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<0>());
    }
    int reads() const { return fields_.get<2>(); }
    Command command() const override {
        ++fields_.get<4>();
        if (fields_.get<3>()) return *fields_.get<3>();
        throw std::logic_error("metadata helper must not read operation command");
    }
    int command_reads() const { return fields_.get<4>(); }
    c::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override { throw std::logic_error("no row scan provider"); }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr) const override { throw std::logic_error("no row write provider"); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable c::PlanningFields<Stored, bool, int, std::optional<Command>, int> fields_;
};
class RowLevelWriteProbe final : public c::RowLevelWrite {
    struct GCArgs { GCBase base; cppgc::Member<const c::connector::RowLevelOperation> operation; };
    friend struct c::NodeFactory<RowLevelWriteProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Ptr table, Expr condition, Ptr query, Ptr original,
            c::connector::RowLevelOperation::Ptr operation, bool by_name = false) {
        if (!operation) throw std::invalid_argument("row probe requires metadata operation");
        return {prepare_row_level(access, table, condition, query, original, by_name), access.member(operation)};
    }
public:
    RowLevelWriteProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelWrite(access, std::move(args.base)), fields_(std::make_tuple(args.operation, 0, 0)) {}
    c::connector::RowLevelOperation::Ptr operation() const override { ++fields_.get<1>(); return operation_value(); }
    Ptr original_table() const override { ++fields_.get<2>(); return RowLevelWrite::original_table(); }
    int original_reads() const { return fields_.get<2>(); }
    int operation_reads() const { return fields_.get<1>(); }
    bool check_operation() const { return operation_resolved(); }
    Attrs metadata_attributes() const { return projected_metadata_attrs(); }
    Ptr with_new_query(Ptr query) const override { return make<RowLevelWriteProbe>(table(), condition(), query, RowLevelWrite::original_table(), operation_value(), is_by_name()); }
    Ptr with_new_table(Ptr table) const override { return make<RowLevelWriteProbe>(table, condition(), query(), RowLevelWrite::original_table(), operation_value(), is_by_name()); }
    c::PlanningBorrow<const c::Command> store_analyzed_query() const override { return cast<const c::Command>(self()); }
    std::string node_name() const override { return "RowLevelWriteProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { RowLevelWrite::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {condition()}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("row probe child arity"); return with_new_query(children[0]); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (expressions.size() != 1) throw std::invalid_argument("row probe expression arity"); return make<RowLevelWriteProbe>(table(), expressions[0], query(), RowLevelWrite::original_table(), operation_value(), is_by_name()); }
    bool same_parameters(const c::LogicalPlan &other) const override { const auto &p = static_cast<const RowLevelWriteProbe &>(other); return same_row_level_parameters(p) && c::CurrentAccess::get().same_identity(operation_value(), p.operation_value()); }
    size_t parameter_hash() const override { return row_level_parameter_hash() ^ c::CurrentAccess::get().identity_hash(operation_value()); }
private:
    c::connector::RowLevelOperation::Ptr operation_value() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    mutable c::PlanningFields<cppgc::Member<const c::connector::RowLevelOperation>, int, int> fields_;
};
void row_level_write_source_contracts() {
    const auto meta1 = make<c::AttributeReference>("meta1", d::LogicalType::INTEGER, false);
    const auto meta2 = make<c::AttributeReference>("meta2", d::LogicalType::VARCHAR, true);
    const auto original = make<V2NamedRelationProbe>(Attrs{meta1, meta2});
    const auto target = make<V2NamedRelationProbe>(Attrs{});
    const auto operation_attr = make<c::AttributeReference>(c::RowDeltaUtils::OPERATION_COLUMN, d::LogicalType::INTEGER, false);
    const auto query = make<c::LocalRelation>(Attrs{operation_attr});
    const auto ref1 = make<c::connector::FieldReference>(std::vector<std::string>{"meta1"});
    const auto ref2 = make<c::connector::FieldReference>(std::vector<std::string>{"meta2"});
    const auto provider = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{ref2, ref1, ref1});
    const auto role = make<RowLevelWriteProbe>(target, meta1, query, original, provider);
    check(dynamic_cast<const c::SupportsSubquery *>(role.operator->()) && role->children().to_vector() == c::LogicalPlan::Children{query} &&
        role->output().empty() && !role->is_by_name() && role->check_operation(), "abstract row write composes V2WriteCommand/SupportsSubquery and helper reads first query operation attribute");
    const auto named_role = make<RowLevelWriteProbe>(target, meta1, query, original, provider, true);
    check(named_role->is_by_name() && cast<const RowLevelWriteProbe>(named_role->with_new_query(query))->is_by_name(),
        "abstract RowLevelWrite does not impose concrete ReplaceData/WriteDelta isByName=false");
    check(role->references().contains(*meta1) && !role->references().contains(*operation_attr), "abstract role retains ordinary expression references rather than imposing concrete query-output references");
    const auto metadata = role->metadata_attributes();
    check(metadata == Attrs{meta2, meta1, meta1} && metadata[1]->nullable() == meta1->nullable() &&
        role->operation_reads() == 1 && provider->reads() == 1 && role->original_reads() == 1,
        "metadata helper dispatches actual abstract operation, resolves against originalTable and preserves order/duplicates/identities/nullability");
    check(role->metadata_attributes() == metadata && provider->reads() == 2, "projectedMetadataAttrs remains a method, not a cached abstract property");
    const auto malformed = [&](const std::string &name, const d::LogicalType &type, bool nullable) {
        const auto attr = make<c::AttributeReference>(name, type, nullable);
        return make<RowLevelWriteProbe>(target, meta1, make<c::LocalRelation>(Attrs{attr, operation_attr}), original, provider);
    };
    check(!malformed("other", d::LogicalType::INTEGER, false)->check_operation() &&
        !malformed(c::RowDeltaUtils::OPERATION_COLUMN, d::LogicalType::BIGINT, false)->check_operation() &&
        !malformed(c::RowDeltaUtils::OPERATION_COLUMN, d::LogicalType::INTEGER, true)->check_operation(),
        "operationResolved checks only head exact name/IntegerType/non-null, not later matching attributes");
    bool empty_failed = false;
    try { make<RowLevelWriteProbe>(target, meta1, make<c::LocalRelation>(Attrs{}), original, provider)->check_operation(); }
    catch (const std::out_of_range &) { empty_failed = true; }
    check(empty_failed, "empty operation output throws native head-access failure instead of returning false");
    const auto failure = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{}, true);
    const auto failed = make<RowLevelWriteProbe>(target, meta1, query, original, failure);
    rejects([&] { failed->metadata_attributes(); }, "row metadata refs unavailable");
    check(failed->original_reads() == 0, "source evaluates requiredMetadataAttributes before originalTable accessor");
    const auto missing = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{make<c::connector::FieldReference>(std::vector<std::string>{"absent"})});
    rejects([&] { make<RowLevelWriteProbe>(target, meta1, query, original, missing)->metadata_attributes(); }, "Cannot resolve");
    const auto upper = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{make<c::connector::FieldReference>(std::vector<std::string>{"META1"})});
    ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "false"}}, [&] {
        const auto resolved = make<RowLevelWriteProbe>(target, meta1, query, original, upper)->metadata_attributes();
        check(resolved.size() == 1 && resolved[0]->expr_id() == meta1->expr_id() &&
            resolved[0]->data_type() == meta1->data_type() && resolved[0]->nullable() == meta1->nullable(),
            "metadata resolution consumes SQLConf insensitive resolver and retains the source slot");
    });
    ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] {
        rejects([&] { make<RowLevelWriteProbe>(target, meta1, query, original, upper)->metadata_attributes(); }, "Cannot resolve");
    });
    const auto ambiguous_original = make<V2NamedRelationProbe>(Attrs{meta1, make<c::AttributeReference>("meta1", d::LogicalType::INTEGER)});
    const auto ambiguous_provider = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{ref1});
    bool ambiguous_failed = false;
    try { make<RowLevelWriteProbe>(target, meta1, query, ambiguous_original, ambiguous_provider)->metadata_attributes(); }
    catch (const c::NameResolutionError &error) { ambiguous_failed = error.condition == "AMBIGUOUS_REFERENCE"; }
    check(ambiguous_failed, "ambiguous metadata resolution propagates analysis failure rather than selecting an arbitrary attribute");
    const auto null_ref = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{c::PlanningBorrow<const c::connector::NamedReference>{}});
    rejects([&] { make<RowLevelWriteProbe>(target, meta1, query, original, null_ref)->metadata_attributes(); }, "missing connector NamedReference");
    const auto empty_provider = make<RowMetadataOperationProbe>(c::connector::RowLevelOperation::References{});
    check(make<RowLevelWriteProbe>(target, meta1, query, original, empty_provider)->metadata_attributes().empty(), "empty required metadata remains empty without fabricated fields");
    const auto replacement = make<c::ReplaceData>(target, meta1, query, original,
        c::ReplaceDataProjections{c::ProjectingInternalRow(c::PlanSchema{}, {}), {}});
    const auto delta = make<c::WriteDelta>(target, meta1, query, original,
        c::WriteDeltaProjections{{}, c::ProjectingInternalRow(c::PlanSchema{}, {}), {}});
    check(replacement->references().contains(*operation_attr) && delta->references().contains(*operation_attr) &&
        !replacement->references().contains(*meta1) && !delta->references().contains(*meta1),
        "concrete ReplaceData/WriteDelta retain their own source query-output reference override");
    rejects([&] { replacement->operation(); }, "Cannot obtain row-level operation");
    rejects([&] { delta->operation(); }, "Cannot obtain row-level operation");
}

class RewriteUpdateBuilderProbe final : public c::connector::RowLevelOperationBuilder {
    struct GCArgs { cppgc::Member<const c::connector::RowLevelOperation> operation; };
    friend struct c::NodeFactory<RewriteUpdateBuilderProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::connector::RowLevelOperation::Ptr operation) {
        return {access.member(operation)};
    }
public:
    RewriteUpdateBuilderProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelOperationBuilder(access), operation_(args.operation) {}
    c::connector::RowLevelOperation::Ptr build() const override {
        return c::CurrentAccess::get().local(operation_);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        RowLevelOperationBuilder::Trace(visitor);
        visitor->Trace(operation_);
    }
private:
    cppgc::Member<const c::connector::RowLevelOperation> operation_;
};
class ReplaceTargetTableProbe final : public c::Table, public c::SupportsRowLevelOperations {
    using Command = c::connector::RowLevelOperation::Command;
    struct GCArgs { bool skip; cppgc::Member<const c::connector::RowLevelOperationBuilder> builder; Command command; };
    friend struct c::NodeFactory<ReplaceTargetTableProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, bool skip = false,
            c::connector::RowLevelOperationBuilder::Ptr builder = {}, Command command = Command::UPDATE) {
        return {skip, access.member(builder), command};
    }
public:
    ReplaceTargetTableProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Table(access), skip_(args.skip), builder_(args.builder), command_(args.command) {}
    std::string name() const override { return "replace-target"; }
    c::PlanSchema schema() const override { throw std::logic_error("metadata relation already supplies actual attributes"); }
    std::set<c::TableCapability> capabilities() const override { return skip_ ? std::set<c::TableCapability>{c::TableCapability::ACCEPT_ANY_SCHEMA} : std::set<c::TableCapability>{}; }
    c::connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(c::connector::RowLevelOperationInfo::Ptr info) const override {
        if (!builder_) throw std::logic_error("no row-operation builder in metadata fixture");
        check(info->command() == command_, "rewrite requests the configured row operation");
        return c::CurrentAccess::get().local(builder_);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Table::Trace(visitor);
        c::SupportsRowLevelOperations::Trace(visitor);
        visitor->Trace(builder_);
    }
private:
    bool skip_;
    cppgc::Member<const c::connector::RowLevelOperationBuilder> builder_;
    Command command_;
};
void rewrite_single_insert_merge_contracts() {
    const auto target_id = make<c::AttributeReference>("id", d::LogicalType::INTEGER, false);
    const auto source_id = make<c::AttributeReference>("incoming_id", d::LogicalType::INTEGER, false);
    const auto target = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(), Attrs{target_id});
    const auto source = make<c::LocalRelation>(Attrs{source_id});
    c::NativeComparisonBinding binding;
    binding.input_type = d::LogicalType::INTEGER;
    binding.consistent = true;
    binding.volatile_expression = false;
    binding.can_throw = false;
    const auto on = make<c::EqualTo>(target_id, source_id, binding);
    const auto only_insert = c::Literal::false_literal();
    const auto insertion = make<c::InsertAction>(std::optional<Expr>{only_insert},
        c::MergeAction::Assignments{make<c::Assignment>(target_id, source_id)});
    const auto merge = make<c::MergeIntoTable>(target, source, on, c::MergeIntoTable::Actions{},
        c::MergeIntoTable::Actions{insertion}, c::MergeIntoTable::Actions{}, false);
    const auto append = cast<const c::AppendData>(make<c::RewriteMergeIntoTable>()->apply(merge));
    check(append && append->table() == target && !append->is_by_name(),
        "single insert MERGE appends by target position without building a row-level operation");
    const auto project = cast<const c::Project>(append->query());
    const auto anti = cast<const c::Join>(project->child());
    const auto filter = cast<const c::Filter>(anti->left());
    const auto value = cast<const c::Alias>(project->project_list().front());
    check(cast<const c::LeftAnti>(anti->join_type()) && anti->right() == target &&
        anti->condition() == std::optional<Expr>{on} && filter->child() == source &&
        filter->condition() == only_insert && value->child() == source_id && value->name() == target_id->name(),
        "single insert MERGE filters source rows, removes matches and projects target columns");

    const auto default_insert = make<c::InsertAction>(std::optional<Expr>{},
        c::MergeAction::Assignments{make<c::Assignment>(target_id, source_id)});
    const auto multi_merge = make<c::MergeIntoTable>(target, source, on, c::MergeIntoTable::Actions{},
        c::MergeIntoTable::Actions{insertion, default_insert}, c::MergeIntoTable::Actions{}, false);
    const auto multi_append = cast<const c::AppendData>(make<c::RewriteMergeIntoTable>()->apply(multi_merge));
    check(multi_append && multi_append->resolved(), "multiple inserts MERGE yields resolved AppendData");
    const auto rows = cast<const c::MergeRows>(multi_append->query());
    const auto multi_anti = cast<const c::Join>(rows->child());
    const auto instructions = rows->not_matched_instructions();
    check(!rows->check_cardinality() && multi_anti->left() == source && instructions.size() == 2 &&
        instructions.front()->condition() == only_insert &&
        instructions.back()->condition()->fast_equals(*c::Literal::true_literal()),
        "multiple inserts retain both ordered predicates above the unfiltered anti join");

}
void rewrite_group_merge_contracts() {
    using Op = c::connector::RowLevelOperation;
    const auto operation = make<RowMetadataOperationProbe>(Op::References{}, false, std::optional<Op::Command>(Op::Command::MERGE));
    const auto target = make<c::DataSourceV2Relation>(
        make<ReplaceTargetTableProbe>(false, make<RewriteUpdateBuilderProbe>(operation), Op::Command::MERGE),
        Attrs{make<c::AttributeReference>("id", d::LogicalType::INTEGER, false)});
    const auto source = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("incoming_id", d::LogicalType::INTEGER, false)});
    c::NativeComparisonBinding binding;
    binding.input_type = d::LogicalType::INTEGER;
    binding.consistent = true;
    binding.volatile_expression = false;
    binding.can_throw = false;
    const auto condition = make<c::EqualTo>(target->output()[0], source->output()[0], binding);
    const auto remove = make<c::DeleteAction>(std::optional<Expr>{});
    const auto merge = make<c::MergeIntoTable>(target, source, condition, c::MergeIntoTable::Actions{remove},
        c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{}, false);
    const auto rule = make<c::RewriteMergeIntoTable>();
    const auto write = cast<const c::ReplaceData>(rule->apply(merge));
    check(write && write->resolved() && write->operation() == operation && write->group_filter_condition(),
        "unconditional matched DELETE MERGE rewrites to resolved ReplaceData with a group filter");
    const auto rows = cast<const c::MergeRows>(write->query());
    const auto join = cast<const c::Join>(rows->child());
    check(cast<const c::LeftOuter>(join->join_type()) && !rows->check_cardinality() &&
        rows->matched_instructions().size() == 2 &&
        cast<const c::MergeRows::Discard>(rows->matched_instructions().front()) &&
        cast<const c::MergeRows::Keep>(rows->not_matched_by_source_instructions().front()),
        "unconditional matched DELETE discards matches and copies unchanged target rows");

    const auto insert = make<c::InsertAction>(std::optional<Expr>{},
        c::MergeAction::Assignments{make<c::Assignment>(target->output()[0], source->output()[0])});
    const auto delete_and_insert = make<c::MergeIntoTable>(target, source, condition, c::MergeIntoTable::Actions{remove},
        c::MergeIntoTable::Actions{insert}, c::MergeIntoTable::Actions{}, false);
    const auto with_insert = cast<const c::ReplaceData>(rule->apply(delete_and_insert));
    check(with_insert && with_insert->resolved(), "group replacement with unmatched inserts resolves");
    const auto insert_rows = cast<const c::MergeRows>(with_insert->query());
    const auto insert_join = cast<const c::Join>(insert_rows->child());
    const auto insert_step = cast<const c::MergeRows::Keep>(insert_rows->not_matched_instructions().front());
    check(cast<const c::FullOuter>(insert_join->join_type()) &&
        cast<const c::Literal>(insert_step->output().front())->value().GetValue<int32_t>() == c::RowDeltaUtils::WRITE_OPERATION,
        "unmatched inserts retain source rows and carry the data-only write marker");

    const auto by_source = make<c::MergeIntoTable>(target, source, condition, c::MergeIntoTable::Actions{},
        c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{remove}, false);
    const auto all_groups = cast<const c::ReplaceData>(rule->apply(by_source));
    check(all_groups && all_groups->condition()->fast_equals(*c::Literal::true_literal()) &&
        !all_groups->group_filter_condition(), "NOT MATCHED BY SOURCE disables target group filtering");

    const auto user_id = make<c::AttributeReference>(c::MergeRows::row_id, d::LogicalType::INTEGER, false);
    const auto checked_target = make<c::DataSourceV2Relation>(target->table(), Attrs{user_id});
    const auto checked_on = make<c::EqualTo>(user_id, source->output()[0], binding);
    const auto update = make<c::UpdateAction>(std::optional<Expr>{},
        c::MergeAction::Assignments{make<c::Assignment>(user_id, source->output()[0])});
    const auto checked = make<c::MergeIntoTable>(checked_target, source, checked_on, c::MergeIntoTable::Actions{update},
        c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{}, false);
    const auto updated = cast<const c::ReplaceData>(rule->apply(checked));
    check(updated && updated->resolved(), "matched UPDATE MERGE resolves with a synthetic target row ID");
    const auto checked_rows = cast<const c::MergeRows>(updated->query());
    const auto checked_join = cast<const c::Join>(checked_rows->child());
    const auto target_project = cast<const c::Project>(checked_join->left());
    const auto row_id = cast<const c::Alias>(target_project->project_list().front());
    check(checked_rows->check_cardinality() && row_id->data_type() == d::LogicalType::BIGINT &&
        row_id->expr_id() != user_id->expr_id() && cast<const c::MonotonicallyIncreasingID>(row_id->child()) &&
        checked_join->hint().left_hint->strategy == c::NO_BROADCAST_AND_REPLICATION,
        "MERGE numbers the target before the join, ahead of any same-named user column");
}

void rewrite_update_copy_on_write_contracts() {
    using Op = c::connector::RowLevelOperation;
    const auto operation = make<RowMetadataOperationProbe>(Op::References{}, false, std::optional<Op::Command>(Op::Command::UPDATE));
    const auto builder = make<RewriteUpdateBuilderProbe>(operation);
    const auto table = make<ReplaceTargetTableProbe>(false, builder);
    const auto row = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto relation = make<c::DataSourceV2Relation>(table, Attrs{row});
    const auto condition = c::Literal::false_literal();
    const auto value = make<c::Literal>(d::Value::INTEGER(42));
    const c::MergeAction::Assignments assignments{make<c::Assignment>(row, value)};
    const auto update = make<c::UpdateTable>(relation, assignments, std::optional<Expr>{condition});
    const auto replacement = cast<const c::ReplaceData>(make<c::RewriteUpdateTable>()->apply(update));
    check(replacement && replacement->operation() == operation && replacement->original_table() == relation &&
        replacement->group_filter_condition() == std::optional<Expr>{condition} && replacement->resolved(),
        "aligned COW UPDATE becomes resolved ReplaceData using its connector operation");
    const auto project = cast<const c::Project>(replacement->query());
    const auto updated = cast<const c::Alias>(project->project_list()[1]);
    const auto conditional = cast<const c::If>(updated->child());
    check(conditional->predicate() == condition && conditional->true_value() == value && conditional->false_value() == row &&
        replacement->projections().row_projection.col_ordinals == std::vector<int32_t>{1},
        "COW UPDATE keeps unmatched rows and projects data after the operation marker");

    const auto predicate_column = make<c::AttributeReference>("matched", d::LogicalType::BOOLEAN, true);
    const auto subquery = make<c::ScalarSubquery>(make<c::LocalRelation>(Attrs{predicate_column}));
    const auto update_with_subquery = make<c::UpdateTable>(relation, assignments, std::optional<Expr>{subquery});
    const auto combined = cast<const c::ReplaceData>(make<c::RewriteUpdateTable>()->apply(update_with_subquery));
    check(combined && combined->resolved(), "COW UPDATE with a scalar predicate produces resolved ReplaceData");
    const auto branches = cast<const c::Union>(cast<const c::Project>(combined->query())->child());
    check(branches && branches->duplicate_resolved(), "COW UPDATE UNION keeps the two output identities disjoint");
    const auto unchanged = cast<const c::Filter>(branches->children()[1]);
    const auto complement = cast<const c::Not>(unchanged->condition());
    const auto coalesce = cast<const c::Coalesce>(complement->child());
    check(coalesce && coalesce->children()[1]->fast_equals(*c::Literal::false_literal()),
        "COW UPDATE retains unmatched rows for false and null scalar predicates");
}
void replace_data_source_contracts() {
    auto access = c::CurrentAccess::get();
    using Op = c::connector::RowLevelOperation;
    const auto row = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto operation_attr = make<c::AttributeReference>(c::RowDeltaUtils::OPERATION_COLUMN, d::LogicalType::INTEGER, false);
    const auto query = make<c::LocalRelation>(Attrs{operation_attr, row});
    const auto condition = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto filter = make<c::Literal>(d::Value::BOOLEAN(false));
    const auto meta = make<c::AttributeReference>("meta", d::LogicalType::INTEGER, false,
        c::MetadataBuilder().put("__preserve_on_update", false).build());
    const auto original = make<V2NamedRelationProbe>(Attrs{meta});
    const auto metadata_ref = make<c::connector::FieldReference>(std::vector<std::string>{"meta"});
    const auto provider = make<RowMetadataOperationProbe>(Op::References{metadata_ref}, false, std::optional<Op::Command>(Op::Command::UPDATE));
    const auto original_target = make<ReplaceTargetTableProbe>();
    const auto operation_table = make<c::connector::RowLevelOperationTable>(original_target, provider);
    const auto table = make<c::DataSourceV2Relation>(operation_table, Attrs{row});
    c::PlanSchema row_schema; row_schema.fields = {{"value", d::LogicalType::INTEGER, false, {}, {}}};
    c::PlanSchema metadata_schema; metadata_schema.fields = {{"meta", d::LogicalType::INTEGER, true, {}, {}}};
    const c::ReplaceDataProjections projections{c::ProjectingInternalRow(row_schema, {1}), c::ProjectingInternalRow(metadata_schema, {2})};
    const auto write = make<AppendWriteProbe>();
    const auto full = make<c::ReplaceData>(table, condition, query, original, projections, std::optional<Expr>(filter), write);
    check(!full->is_by_name() && full->children().to_vector() == c::LogicalPlan::Children{query} && full->output().empty() &&
        full->expressions().size() == 2 && full->expressions()[0] == condition && full->expressions()[1] == filter &&
        full->references() == query->output_set() && access.same_identity(full->store_analyzed_query(), full),
        "ReplaceData keeps seven fields, two ordered expressions, query references, false by-name and no V1 fallback");
    check(full->operation() == provider && full->output_resolved() && full->resolved(),
        "operation-table metadata and row schema resolve while UPDATE relaxes unpreserved metadata nullability");
    const auto query2 = make<c::LocalRelation>(Attrs{operation_attr});
    const auto moved = cast<const c::ReplaceData>(full->with_new_query(query2));
    const auto moved_child = cast<const c::ReplaceData>(full->with_new_children({query2}));
    const auto table2 = make<V2NamedRelationProbe>(Attrs{row});
    const auto retabled = cast<const c::ReplaceData>(full->with_new_table(table2));
    const auto write2 = make<AppendWriteProbe>();
    const auto prepared = cast<const c::ReplaceData>(full->with_write_and_query(write2, query2));
    const auto mapped = cast<const c::ReplaceData>(full->map_expressions([&](const Expr &expr) -> Expr { return expr == condition ? filter : condition; }));
    check(moved->query() == query2 && moved_child->query() == query2 && moved->condition() == condition && moved->original_table() == original && moved->projections() == projections && moved->group_filter_condition() == full->group_filter_condition() && moved->write() == write &&
        retabled->table() == table2 && retabled->query() == query && retabled->original_table() == original && retabled->write() == write &&
        prepared->write() == write2 && prepared->query() == query2 && prepared->original_table() == original && prepared->projections() == projections && prepared->group_filter_condition() == full->group_filter_condition() &&
        mapped->condition() == filter && *mapped->group_filter_condition() == condition && mapped->query() == query && mapped->write() == write,
        "query/table/write/expression copy paths retain all untouched ReplaceData fields");
    const auto cte = cast<const c::ReplaceData>(full->with_cte_defs({}));
    const auto cte_query = cast<const c::WithCTE>(cte->query());
    check(cte_query && cte_query->plan() == query && cte_query->cte_defs().empty() && cte->table() == table &&
        cte->original_table() == original && cte->group_filter_condition() == full->group_filter_condition(), "ReplaceData CTE retains the exact query and empty definitions");
    const c::TreeNodeTag<std::string> tag{"replace-clone"}; full->set_tag_value(tag, std::string("kept"));
    check(!full->clone()->analyzed(), "unanalysed ReplaceData clone stays unanalysed");
    full->set_analyzed();
    const auto clone = cast<const c::ReplaceData>(full->clone());
    check(clone->fast_equals(*full) && clone->hash_code() == full->hash_code() && clone->analyzed() && clone->query()->analyzed() &&
        clone->table() == table && clone->original_table() == original && clone->condition() == condition && clone->write() == write &&
        clone->group_filter_condition() == full->group_filter_condition() && !access.same_identity(clone->query(), query) && clone->get_tag_value(tag) == full->get_tag_value(tag),
        "clone preserves fields/opaque identities/tags/analyzed while independently cloning ordinary query");
    const auto alias = make<c::ReplaceData>(original, condition, original, original, projections);
    const auto alias_clone = cast<const c::ReplaceData>(alias->clone());
    check(!access.same_identity(alias_clone->table(), original) && !access.same_identity(alias_clone->original_table(), original) &&
        !access.same_identity(alias_clone->query(), alias_clone->table()) && !access.same_identity(alias_clone->query(), alias_clone->original_table()) &&
        !access.same_identity(alias_clone->table(), alias_clone->original_table()), "source clone handles table/query/originalTable occurrences independently when structurally contained");
    check(alias->arg_string(0).empty() && full->arg_string(25) == table->simple_string(25) + ", " + full->json_fields().back().second,
        "source stringArgs exposes only non-child table and opaque write, not condition/projections/group filter or by-name");
    const auto fields = full->json_fields();
    check(fields.size() == 7 && full->to_json().find("originalTable") != std::string::npos && full->to_json().find("groupFilterCondition") != std::string::npos &&
        full->to_json().find("metadataProjection") != std::string::npos && full->to_json().find("colOrdinals") != std::string::npos &&
        full->code_arguments().find("ReplaceDataProjections") != std::string::npos && full->code_arguments().find("Some(") != std::string::npos,
        "complete code/JSON preserve all seven fields and both schema/ordinal projections");
    const auto no_filter = make<c::ReplaceData>(table, condition, query, original, projections);
    const auto with_other_write = make<c::ReplaceData>(table, condition, query, original, projections, std::optional<Expr>(filter), write2);
    auto ordinal_projections = projections; ordinal_projections.row_projection.col_ordinals = {9};
    const auto other_projection = make<c::ReplaceData>(table, condition, query, original, ordinal_projections, std::optional<Expr>(filter), write);
    check(no_filter->expressions().size() == 1 && !no_filter->group_filter_condition() && !no_filter->write() &&
        !full->fast_equals(*no_filter) && !full->fast_equals(*with_other_write) && !full->fast_equals(*other_projection) &&
        full->code_arguments() != other_projection->code_arguments(), "optional presence, write identity and projection ordinals remain distinct Product fields");
    c::PlanSchema wide_schema; std::vector<int32_t> wide_ordinals;
    for (int32_t i = 0; i < 30; ++i) { wide_schema.fields.push_back({"field" + std::to_string(i), d::LogicalType::INTEGER, false, {}, {}}); wide_ordinals.push_back(i); }
    const auto wide = make<c::ReplaceData>(table, condition, query, original,
        c::ReplaceDataProjections{c::ProjectingInternalRow(wide_schema, wide_ordinals), {}});
    check(wide->to_json().find("field29") != std::string::npos && wide->code_arguments().find("field29") != std::string::npos &&
        wide->arg_string(1).find("field29") == std::string::npos, "complete projection metadata stays independent of short-display limits");
    const auto with_floating_metadata = [&](double value) {
        auto annotated = projections;
        annotated.row_projection.schema.fields[0].metadata = c::MetadataBuilder().put("number", value).build();
        return make<c::ReplaceData>(table, condition, query, original, annotated);
    };
    const auto positive_zero = with_floating_metadata(0.0);
    const auto negative_zero = with_floating_metadata(-0.0);
    check(positive_zero->fast_equals(*negative_zero) && positive_zero->hash_code() == negative_zero->hash_code(),
        "equal signed-zero metadata preserves structural Product hash agreement independently of diagnostic spelling");
    const auto non_finite = with_floating_metadata(std::numeric_limits<double>::infinity());
    const auto non_finite_clone = non_finite->clone();
    check(non_finite_clone->fast_equals(*non_finite) && non_finite_clone->hash_code() == non_finite->hash_code(),
        "legal non-finite metadata equality/hash/clone do not call the restricted JSON diagnostic formatter");
    rejects([&] { non_finite->to_json(); }, "non-finite ColumnDefinition metadata JSON formatter");
    const auto make_mode = [&](Op::Command command, Attrs original_attrs, bool skip = false) {
        const auto op = make<RowMetadataOperationProbe>(Op::References{metadata_ref}, false, std::optional<Op::Command>(command));
        const auto base = make<ReplaceTargetTableProbe>(skip);
        const auto wrapped = make<c::connector::RowLevelOperationTable>(base, op);
        const auto relation = make<c::DataSourceV2Relation>(wrapped, Attrs{row});
        return make<c::ReplaceData>(relation, condition, query, make<V2NamedRelationProbe>(original_attrs), projections);
    };
    check(!make_mode(Op::Command::DELETE, Attrs{meta})->output_resolved() && make_mode(Op::Command::MERGE, Attrs{meta})->output_resolved(),
        "DELETE preserves metadata non-nullability while MERGE follows preservation-on-update flag");
    const auto bad_preservation = make<c::AttributeReference>("meta", d::LogicalType::INTEGER, false,
        c::MetadataBuilder().put("__preserve_on_update", std::string("not-a-boolean")).build());
    check(!make_mode(Op::Command::DELETE, Attrs{bad_preservation})->output_resolved(),
        "DELETE short-circuits preserve-on-update marker access even for malformed marker metadata");
    const auto preserved = make<c::AttributeReference>("meta", d::LogicalType::INTEGER, false);
    check(!make_mode(Op::Command::UPDATE, Attrs{preserved})->output_resolved(), "absent preserve-on-update marker defaults to preserving metadata NULL constraint");
    const auto failing_provider = make<RowMetadataOperationProbe>(Op::References{}, true);
    const auto failing_table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(original_target, failing_provider), Attrs{row});
    const auto bad_query = make<c::LocalRelation>(Attrs{row});
    check(!make<c::ReplaceData>(failing_table, condition, bad_query, original, projections)->output_resolved() && failing_provider->reads() == 0,
        "bad operation head short-circuits before row/metadata validation");
    auto bad_row = projections; bad_row.row_projection.schema.fields[0].name = "wrong";
    check(!make<c::ReplaceData>(failing_table, condition, query, original, bad_row)->output_resolved() && failing_provider->reads() == 0,
        "row mismatch short-circuits before operation metadata is requested");
    const auto empty_provider = make<RowMetadataOperationProbe>(Op::References{}, false, std::optional<Op::Command>(Op::Command::UPDATE));
    const auto skip_table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(make<ReplaceTargetTableProbe>(true), empty_provider), Attrs{row});
    const c::ReplaceDataProjections empty_projections{c::ProjectingInternalRow(c::PlanSchema{}, {}), {}};
    check(make<c::ReplaceData>(skip_table, condition, query, original, empty_projections)->output_resolved(), "skipSchemaResolution skips row match, empty optional metadata remains empty");
    const c::ReplaceDataProjections some_empty_metadata{c::ProjectingInternalRow(c::PlanSchema{}, {}), c::ProjectingInternalRow(c::PlanSchema{}, {})};
    const auto none_meta = make<c::ReplaceData>(skip_table, condition, query, original, empty_projections);
    const auto some_meta = make<c::ReplaceData>(skip_table, condition, query, original, some_empty_metadata);
    check(!none_meta->fast_equals(*some_meta) && none_meta->to_json() != some_meta->to_json(), "None and Some(empty metadata projection) remain distinct Product metadata");
    const auto unresolved_query = make<c::UnresolvedRelation>(std::vector<std::string>{"unresolved-input"});
    rejects([&] { make<c::ReplaceData>(table, condition, unresolved_query, original, projections)->output_resolved(); }, "both resolved");
    rejects([&] { make<c::ReplaceData>(table, condition, query, original, projections, std::optional<Expr>(Expr{})); }, "groupFilterCondition must be a non-null expression");
}

class DeltaOperationProbe final : public c::connector::SupportsDelta {
    using Stored = std::vector<cppgc::Member<const c::connector::NamedReference>>;
    struct GCArgs { cppgc::Member<const RowMetadataOperationProbe> delegate; Stored ids; bool split; bool fail_ids; };
    friend struct c::NodeFactory<DeltaOperationProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::PlanningBorrow<const RowMetadataOperationProbe> delegate,
            References ids, bool split = false, bool fail_ids = false) {
        Stored stored; for (auto id : ids) stored.push_back(access.member(id));
        return {access.member(delegate), std::move(stored), split, fail_ids};
    }
public:
    DeltaOperationProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SupportsDelta(access), fields_(std::make_tuple(args.delegate, std::move(args.ids), args.split, args.fail_ids, 0, 0)) {}
    Command command() const override { return delegate()->command(); }
    References required_metadata_attributes() const override { return delegate()->required_metadata_attributes(); }
    References row_id() const override {
        ++fields_.get<5>();
        if (fields_.get<3>()) throw std::runtime_error("delta row IDs unavailable");
        auto access = c::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<1>());
    }
    bool represent_update_as_delete_and_insert() const override { ++fields_.get<4>(); return fields_.get<2>(); }
    int split_reads() const { return fields_.get<4>(); }
    int id_reads() const { return fields_.get<5>(); }
    c::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override { throw std::logic_error("no delta scan provider"); }
    c::connector::DeltaWriteBuilder::Ptr new_delta_write_builder(c::connector::LogicalWriteInfo::Ptr) const override { throw std::logic_error("no delta write provider"); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    c::PlanningBorrow<const RowMetadataOperationProbe> delegate() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    mutable c::PlanningFields<cppgc::Member<const RowMetadataOperationProbe>, Stored, bool, bool, int, int> fields_;
};
void rewrite_delta_merge_contracts() {
    using Op = c::connector::RowLevelOperation;
    const auto id = make<c::AttributeReference>("id", d::LogicalType::INTEGER, false);
    const auto incoming = make<c::AttributeReference>("incoming", d::LogicalType::INTEGER, false);
    const auto source = make<c::LocalRelation>(Attrs{incoming});
    const auto value = make<c::Literal>(d::Value::INTEGER(42));
    const auto id_ref = make<c::connector::FieldReference>(std::vector<std::string>{"id"});
    const auto provider = make<RowMetadataOperationProbe>(Op::References{}, false,
        std::optional<Op::Command>{Op::Command::MERGE});
    const auto update = make<c::UpdateAction>(std::optional<Expr>{},
        c::MergeAction::Assignments{make<c::Assignment>(id, value)});
    const auto insert = make<c::InsertAction>(std::optional<Expr>{},
        c::MergeAction::Assignments{make<c::Assignment>(id, incoming)});
    for (const bool split : {false, true}) {
        const auto operation = make<DeltaOperationProbe>(provider, Op::References{id_ref}, split);
        const auto table = make<ReplaceTargetTableProbe>(false, make<RewriteUpdateBuilderProbe>(operation), Op::Command::MERGE);
        const auto relation = make<c::DataSourceV2Relation>(table, Attrs{id});
        const auto merge = make<c::MergeIntoTable>(relation, source, c::Literal::false_literal(),
            c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{insert}, c::MergeIntoTable::Actions{update}, false);
        const auto delta = cast<const c::WriteDelta>(make<c::RewriteMergeIntoTable>()->apply(merge));
        check(delta && delta->resolved() && delta->delta_operation() == operation &&
            delta->projections().row_id_projection.col_ordinals == std::vector<int32_t>{split ? 1 : 2},
            "delta MERGE uses the original target ID and its connector's split mode");
        const auto rows = cast<const c::MergeRows>(delta->query());
        const auto join = cast<const c::Join>(rows->child());
        check(cast<const c::FullOuter>(join->join_type()) && !rows->check_cardinality() &&
            rows->matched_instructions().empty() && rows->not_matched_instructions().size() == 1 &&
            rows->not_matched_by_source_instructions().front()->outputs().size() == (split ? 2u : 1u),
            "delta MERGE retains both unmatched domains and emits only changes");
    }
}
void rewrite_update_delta_contracts() {
    using Op = c::connector::RowLevelOperation;
    const auto id = make<c::AttributeReference>("id", d::LogicalType::INTEGER, false);
    const auto row = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto new_id = make<c::Literal>(d::Value::INTEGER(42));
    const auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"id"});
    const auto provider = make<RowMetadataOperationProbe>(Op::References{}, false,
        std::optional<Op::Command>{Op::Command::UPDATE});
    const c::MergeAction::Assignments assignments{make<c::Assignment>(id, new_id), make<c::Assignment>(row, row)};
    const auto rewrite = make<c::RewriteUpdateTable>();
    for (const bool split : {false, true}) {
        const auto operation = make<DeltaOperationProbe>(provider, Op::References{reference}, split);
        const auto table = make<ReplaceTargetTableProbe>(false, make<RewriteUpdateBuilderProbe>(operation));
        const auto relation = make<c::DataSourceV2Relation>(table, Attrs{id, row});
        const auto update = make<c::UpdateTable>(relation, assignments, std::optional<Expr>{});
        const auto delta = cast<const c::WriteDelta>(rewrite->apply(update));
        check(delta && delta->resolved() && delta->delta_operation() == operation &&
              delta->projections().row_projection->col_ordinals == std::vector<int32_t>{1, 2},
              "aligned delta UPDATE preserves its operation and data projection");
        if (split) {
            const auto expand = cast<const c::Expand>(delta->query());
            check(expand && delta->projections().row_id_projection.col_ordinals == std::vector<int32_t>{1},
                "split UPDATE uses the input ID for deletes");
            const auto outputs = expand->projections();
            check(outputs.size() == 2 && outputs[0].size() == 3 && outputs[1].size() == 3,
                "split UPDATE emits exactly one delete and one reinsert row");
            check(cast<const c::Literal>(outputs[0][0])->value().GetValue<int32_t>() == 1 &&
                outputs[0][1] == id && cast<const c::Literal>(outputs[0][2])->value().IsNull() &&
                outputs[0][2]->data_type() == d::LogicalType::INTEGER &&
                cast<const c::Literal>(outputs[1][0])->value().GetValue<int32_t>() == 4 &&
                outputs[1][1] == new_id && outputs[1][2] == row && !delta->row_projection_schema()->fields[1].nullable,
                "split UPDATE only nullifies the non-ID row column in the delete output");
        } else {
            const auto project = cast<const c::Project>(delta->query());
            check(project && project->project_list().size() == 4 &&
                delta->projections().row_id_projection.col_ordinals == std::vector<int32_t>{3},
                "direct UPDATE projects the original ID separately from the new value");
            const auto expressions = project->project_list();
            check(cast<const c::Literal>(cast<const c::Alias>(expressions[0])->child())->value().GetValue<int32_t>() == 2 &&
                cast<const c::Alias>(expressions[1])->child() == new_id &&
                cast<const c::Alias>(expressions[2])->child() == row &&
                cast<const c::Alias>(expressions[3])->child() == id,
                "direct UPDATE preserves the operation marker, new values and original row ID in order");
        }
    }
}
class DeltaWriteProbe final : public c::connector::DeltaWrite {
    struct GCArgs {};
    friend struct c::NodeFactory<DeltaWriteProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DeltaWriteProbe(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : DeltaWrite(access) {}
    std::string description() const override { throw std::logic_error("delta LP must not invoke write provider"); }
};
void write_delta_source_contracts() {
    auto access = c::CurrentAccess::get(); using Op = c::connector::RowLevelOperation;
    const auto row = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto id = make<c::AttributeReference>("id", d::LogicalType::BIGINT, false);
    const auto meta = make<c::AttributeReference>("meta", d::LogicalType::INTEGER, false,
        c::MetadataBuilder().put("__preserve_on_update", false).build());
    const auto op_attr = make<c::AttributeReference>(c::RowDeltaUtils::OPERATION_COLUMN, d::LogicalType::INTEGER, false);
    const auto query = make<c::LocalRelation>(Attrs{op_attr, row, id, meta});
    const auto condition = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto other_condition = make<c::Literal>(d::Value::BOOLEAN(false));
    const auto original = make<V2NamedRelationProbe>(Attrs{id, meta});
    const auto id_ref = make<c::connector::FieldReference>(std::vector<std::string>{"id"});
    const auto meta_ref = make<c::connector::FieldReference>(std::vector<std::string>{"meta"});
    const auto provider = make<RowMetadataOperationProbe>(Op::References{meta_ref}, false, std::optional<Op::Command>(Op::Command::UPDATE));
    const auto operation = make<DeltaOperationProbe>(provider, Op::References{id_ref});
    const auto base_table = make<ReplaceTargetTableProbe>();
    const auto table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, operation), Attrs{row});
    c::PlanSchema row_schema; row_schema.fields = {{"value", d::LogicalType::INTEGER, false, {}, {}}};
    c::PlanSchema id_schema; id_schema.fields = {{"id", d::LogicalType::BIGINT, false, {}, {}}};
    c::PlanSchema meta_schema; meta_schema.fields = {{"meta", d::LogicalType::INTEGER, true, {}, {}}};
    const c::WriteDeltaProjections projections{c::ProjectingInternalRow(row_schema, {1}), c::ProjectingInternalRow(id_schema, {2}), c::ProjectingInternalRow(meta_schema, {3})};
    const auto write = make<DeltaWriteProbe>();
    const auto full = make<c::WriteDelta>(table, condition, query, original, projections, write);
    check(!full->is_by_name() && full->children().to_vector() == c::LogicalPlan::Children{query} && full->expressions().size() == 1 &&
        full->expressions()[0] == condition && full->references() == query->output_set() && full->output().empty() && access.same_identity(full->store_analyzed_query(), full),
        "WriteDelta keeps six fields/sole condition/query child/query references and no-fallback identity");
    check(full->operation() == operation && full->delta_operation() == operation && full->output_resolved() && full->resolved(),
        "typed SupportsDelta operation and row/row-id/metadata schemas resolve without scan/write provider calls");
    const auto query2 = make<c::LocalRelation>(Attrs{op_attr});
    const auto moved = cast<const c::WriteDelta>(full->with_new_query(query2));
    const auto moved_child = cast<const c::WriteDelta>(full->with_new_children({query2}));
    const auto table2 = make<V2NamedRelationProbe>(Attrs{row});
    const auto retabled = cast<const c::WriteDelta>(full->with_new_table(table2));
    const auto write2 = make<DeltaWriteProbe>();
    const auto prepared = cast<const c::WriteDelta>(full->with_write_and_query(write2, query2));
    const auto mapped = cast<const c::WriteDelta>(full->map_expressions([&](const Expr &) -> Expr { return other_condition; }));
    check(moved->query() == query2 && moved_child->query() == query2 && moved->condition() == condition && moved->original_table() == original && moved->projections() == projections && moved->write() == write &&
        retabled->table() == table2 && retabled->query() == query && retabled->original_table() == original && retabled->write() == write &&
        prepared->write() == write2 && prepared->query() == query2 && prepared->condition() == condition && prepared->projections() == projections &&
        mapped->condition() == other_condition && mapped->query() == query && mapped->original_table() == original && mapped->write() == write,
        "query/table/write/expression replacement retains untouched six-field Product metadata");
    const auto cte = cast<const c::WriteDelta>(full->with_cte_defs({}));
    const auto cte_query = cast<const c::WithCTE>(cte->query());
    check(cte_query && cte_query->plan() == query && cte_query->cte_defs().empty() && cte->table() == table &&
        cte->original_table() == original && cte->write() == write, "delta CTE retains the exact query and empty definitions");
    const c::TreeNodeTag<std::string> tag{"delta-clone"}; full->set_tag_value(tag, std::string("kept"));
    check(!full->clone()->analyzed(), "unanalysed WriteDelta clone stays unanalysed"); full->set_analyzed();
    const auto clone = cast<const c::WriteDelta>(full->clone());
    check(clone->fast_equals(*full) && clone->hash_code() == full->hash_code() && clone->analyzed() && clone->query()->analyzed() &&
        !access.same_identity(clone->query(), query) && clone->table() == table && clone->original_table() == original && clone->condition() == condition &&
        clone->write() == write && clone->get_tag_value(tag) == full->get_tag_value(tag), "delta clone preserves fields/tags/analyzed and opaque identity, recreating caches");
    const auto alias = make<c::WriteDelta>(original, condition, original, original, projections);
    const auto alias_clone = cast<const c::WriteDelta>(alias->clone());
    check(alias->arg_string(25).empty() && !access.same_identity(alias_clone->table(), original) && !access.same_identity(alias_clone->original_table(), original) &&
        !access.same_identity(alias_clone->query(), alias_clone->table()) && !access.same_identity(alias_clone->table(), alias_clone->original_table()),
        "source containsChild clones all independent plan Product occurrences, while short stringArgs omits actual children");
    check(full->json_fields().size() == 6 && full->arg_string(25) == table->simple_string(25) + ", " + full->json_fields().back().second &&
        full->to_json().find("rowIdProjection") != std::string::npos && full->to_json().find("originalTable") != std::string::npos &&
        full->to_json().find("groupFilterCondition") == std::string::npos && full->code_arguments().find("WriteDeltaProjections") != std::string::npos,
        "complete diagnostics retain six fields/three projections; human stringArgs only exposes nonchild table and opaque write");
    auto changed_ordinals = projections; changed_ordinals.row_id_projection.col_ordinals = {-7};
    const auto other_projection = make<c::WriteDelta>(table, condition, query, original, changed_ordinals, write);
    const auto other_write = make<c::WriteDelta>(table, condition, query, original, projections, write2);
    check(!full->fast_equals(*other_projection) && full->code_arguments() != other_projection->code_arguments() && !full->fast_equals(*other_write),
        "projection ordinals and write identity are distinct Product fields without evaluating projected rows");
    const auto with_number = [&](double number) {
        auto p = projections; p.row_id_projection.schema.fields[0].metadata = c::MetadataBuilder().put("number", number).build();
        return make<c::WriteDelta>(table, condition, query, original, p);
    };
    const auto plus_zero = with_number(0.0), minus_zero = with_number(-0.0);
    check(plus_zero->fast_equals(*minus_zero) && plus_zero->hash_code() == minus_zero->hash_code(), "delta structural projection hash respects signed-zero equality");
    const auto infinity = with_number(std::numeric_limits<double>::infinity()); const auto infinity_clone = infinity->clone();
    check(infinity_clone->fast_equals(*infinity) && infinity_clone->hash_code() == infinity->hash_code(), "non-finite metadata clone/hash stay independent of restricted diagnostics");
    rejects([&] { infinity->to_json(); }, "non-finite ColumnDefinition metadata JSON formatter");
    const auto mode = [&](Op::Command command, bool split, const c::Metadata &flags, bool delete_rows) {
        const auto m = make<c::AttributeReference>("meta", d::LogicalType::INTEGER, false, flags);
        const auto delegate = make<RowMetadataOperationProbe>(Op::References{meta_ref}, false, std::optional<Op::Command>(command));
        const auto operation = make<DeltaOperationProbe>(delegate, Op::References{id_ref}, split);
        const auto relation = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, operation), Attrs{row});
        auto p = projections; if (delete_rows) p.row_projection.reset();
        const auto node = make<c::WriteDelta>(relation, condition, query, make<V2NamedRelationProbe>(Attrs{id, m}), p);
        return std::make_tuple(node, operation, delegate);
    };
    const auto deletion = mode(Op::Command::DELETE, true, c::Metadata{}, true);
    check(!std::get<0>(deletion)->output_resolved() && std::get<1>(deletion)->split_reads() == 0 && std::get<2>(deletion)->command_reads() == 2,
        "DELETE uses preserve-on-delete, reads command once per metadata attribute and never asks split-update policy");
    const auto update = mode(Op::Command::UPDATE, false, c::MetadataBuilder().put("__preserve_on_update", false).build(), false);
    check(std::get<0>(update)->output_resolved() && std::get<1>(update)->split_reads() == 1 && std::get<2>(update)->command_reads() == 2,
        "UPDATE without split uses preserve-on-update after one command observation per stage");
    const auto merge = mode(Op::Command::MERGE, false, c::Metadata{}, false);
    const auto split_update = mode(Op::Command::UPDATE, true, c::Metadata{}, false);
    const auto split_merge = mode(Op::Command::MERGE, true, c::Metadata{}, false);
    check(!std::get<0>(merge)->output_resolved() && std::get<0>(split_update)->output_resolved() && std::get<0>(split_merge)->output_resolved(),
        "MERGE preserves delete-and-update by default; split UPDATE/MERGE use delete-and-reinsert with default reinsert=false");
    const auto preserved_split = mode(Op::Command::UPDATE, true, c::MetadataBuilder().put("__preserve_on_reinsert", true).build(), false);
    const auto short_split = mode(Op::Command::MERGE, true, c::MetadataBuilder().put("__preserve_on_delete", false).put("__preserve_on_reinsert", std::string("unread")).build(), false);
    check(!std::get<0>(preserved_split)->output_resolved() && std::get<0>(short_split)->output_resolved(), "split preservation combines flags with source short-circuit order");
    const auto bad_operation = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, provider), Attrs{row});
    const auto unsupported = make<c::WriteDelta>(bad_operation, condition, query, original, projections);
    rejects([&] { unsupported->operation(); }, "does not support deltas");
    rejects([&] { unsupported->delta_operation(); }, "does not support deltas");
    const auto no_ids = make<DeltaOperationProbe>(provider, Op::References{id_ref}, false, true);
    const auto fail_ids_table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, no_ids), Attrs{row});
    auto bad_row = projections; bad_row.row_projection->schema.fields[0].name = "wrong";
    check(!make<c::WriteDelta>(fail_ids_table, condition, query, original, bad_row)->output_resolved() && no_ids->id_reads() == 0,
        "row mismatch short-circuits before row ID provider access");
    rejects([&] { make<c::WriteDelta>(fail_ids_table, condition, query, original, projections)->output_resolved(); }, "delta row IDs unavailable");
    const auto fail_metadata = make<RowMetadataOperationProbe>(Op::References{meta_ref}, true, std::optional<Op::Command>(Op::Command::UPDATE));
    const auto failing_delta = make<DeltaOperationProbe>(fail_metadata, Op::References{id_ref});
    const auto failing_table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, failing_delta), Attrs{row});
    auto bad_ids = projections; bad_ids.row_id_projection.schema.fields[0].name = "wrong";
    check(!make<c::WriteDelta>(failing_table, condition, query, original, bad_ids)->output_resolved() && fail_metadata->reads() == 0,
        "row ID mismatch short-circuits before metadata refs are fetched");
    const auto no_refs = make<RowMetadataOperationProbe>(Op::References{}, false, std::optional<Op::Command>(Op::Command::DELETE));
    const auto empty_operation = make<DeltaOperationProbe>(no_refs, Op::References{});
    const auto empty_table = make<c::DataSourceV2Relation>(make<c::connector::RowLevelOperationTable>(base_table, empty_operation), Attrs{row});
    const c::WriteDeltaProjections empty{std::nullopt, c::ProjectingInternalRow(c::PlanSchema{}, {}), std::nullopt};
    const c::WriteDeltaProjections some_empty{c::ProjectingInternalRow(c::PlanSchema{}, {}), c::ProjectingInternalRow(c::PlanSchema{}, {}), c::ProjectingInternalRow(c::PlanSchema{}, {})};
    const auto none_node = make<c::WriteDelta>(empty_table, condition, query, original, empty);
    const auto some_node = make<c::WriteDelta>(empty_table, condition, query, original, some_empty);
    check(none_node->output_resolved() && some_node->output_resolved() && !none_node->fast_equals(*some_node) && none_node->to_json() != some_node->to_json(),
        "DELETE expects no row attrs and empty IDs/metadata; None and Some(empty) optional projections stay distinct Product fields");
}

void delete_from_table_source_contracts() {
    auto access = c::CurrentAccess::get();
    const auto flag = make<c::AttributeReference>("flag", d::LogicalType::BOOLEAN, false);
    const auto table = make<c::LocalRelation>(Attrs{flag});
    const auto truth = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto node = make<c::DeleteFromTable>(table, flag);
    check(dynamic_cast<const c::SupportsSubquery *>(node.operator->()) && !dynamic_cast<const c::V2WriteCommand *>(node.operator->()) &&
        node->children().to_vector() == c::LogicalPlan::Children{table} && node->expressions().size() == 1 && node->expressions()[0] == flag &&
        node->output().empty() && node->produced_attributes().empty() && node->has_own_pattern(c::TreePattern::COMMAND),
        "DeleteFromTable is an actual UnaryCommand/SupportsSubquery with table child and sole condition expression");
    check(node->resolved() && node->references().contains(*flag) && node->input_set().contains(*flag) && node->missing_input().empty(),
        "delete condition references bind the ordinary table child output, using inherited LP resolution");
    const auto other_flag = make<c::AttributeReference>("flag", d::LogicalType::BOOLEAN, false);
    const auto wrong_scope = make<c::DeleteFromTable>(table, other_flag);
    check(wrong_scope->missing_input().contains(*other_flag), "same-named distinct ExprId is not silently rebound to target output");
    const auto unbound = make<c::UnresolvedAttribute>(std::vector<std::string>{"flag"});
    check(!make<c::DeleteFromTable>(table, unbound)->resolved() &&
        !make<c::DeleteFromTable>(make<c::UnresolvedRelation>(std::vector<std::string>{"target"}), truth)->resolved(),
        "unresolved condition or child keeps inherited delete plan unresolved");
    const c::TreeNodeTag<std::string> tag{"delete-copy"}; node->set_tag_value(tag, std::string("kept"));
    const auto table2 = make<c::LocalRelation>(Attrs{other_flag});
    const auto replaced = cast<const c::DeleteFromTable>(node->with_new_children({table2}));
    const auto mapped = cast<const c::DeleteFromTable>(node->map_expressions([&](const Expr &) -> Expr { return truth; }));
    check(replaced->table() == table2 && replaced->condition() == flag && replaced->missing_input().contains(*flag) &&
        mapped->table() == table && mapped->condition() == truth && replaced->get_tag_value(tag) == node->get_tag_value(tag) && mapped->get_tag_value(tag) == node->get_tag_value(tag),
        "child/expression copy paths replace one field and preserve tags without silently rebinding the other field");
    check(!node->fast_equals(*mapped) && !node->fast_equals(*wrong_scope), "Product equality retains condition identity/structure beyond child parameters");
    check(node->arg_string(1) == flag->simple_string(1) && node->code_arguments().find(table->as_code()) != std::string::npos &&
        node->code_arguments().find(flag->as_code()) != std::string::npos && node->json_fields().size() == 2 &&
        node->json_fields()[0].first == "table" && node->json_fields()[1].first == "condition" && node->json_fields()[1].second == flag->to_json(),
        "source short diagnostics omit table child; complete code/JSON retain both Product fields");
    check(!node->clone()->analyzed(), "unanalysed delete clone does not acquire analyzed marker");
    node->set_analyzed();
    const auto clone = cast<const c::DeleteFromTable>(node->clone());
    check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && !access.same_identity(clone->table(), table) &&
        clone->condition() == flag && clone->analyzed() && clone->table()->analyzed() && clone->get_tag_value(tag) == node->get_tag_value(tag),
        "inherited TreeNode/AnalysisHelper clone copies table, retains non-child condition and preserves tags/analyzed");
    const auto subquery_plan = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("sq_flag", d::LogicalType::BOOLEAN, false)});
    const auto scalar = make<c::ScalarSubquery>(subquery_plan);
    const auto subquery_delete = make<c::DeleteFromTable>(table, scalar);
    std::vector<c::LogicalPlan::Ptr> visited;
    const auto unchanged = subquery_delete->transform_down([&](const c::LogicalPlan::Ptr &plan) -> std::optional<c::LogicalPlan::Ptr> { visited.push_back(plan); return {}; });
    check(unchanged == subquery_delete && visited.size() == 2 &&
        std::none_of(visited.begin(), visited.end(), [&](const auto &plan) { return access.same_identity(plan, subquery_plan); }) &&
        cast<const c::DeleteFromTable>(subquery_delete->clone())->condition() == scalar,
        "SupportsSubquery retains actual scalar-subquery condition while ordinary LP rewrite/clone does not treat its plan as the table child");
    rejects([&] { make<c::DeleteFromTable>(c::LogicalPlan::Ptr{}, truth); }, "requires its table and condition");
    rejects([&] { make<c::DeleteFromTable>(table, Expr{}); }, "requires its table and condition");
}

class DeletePredicateProbe final : public c::connector::filter::Predicate {
    struct GCArgs { std::string name; bool fail; };
    friend struct c::NodeFactory<DeletePredicateProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &, std::string name, bool fail = false) { return {std::move(name), fail}; }
public:
    DeletePredicateProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate(access), fields_(std::make_tuple(std::move(args.name), args.fail, 0)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    Children children() const override { return {}; }
    std::string describe() const override { ++fields_.get<2>(); if (fields_.get<1>()) throw std::runtime_error("predicate diagnostic unavailable"); return name(); }
    int reads() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { Predicate::Trace(visitor); fields_.Trace(visitor); }
private:
    mutable c::PlanningFields<std::string, bool, int> fields_;
};
void delete_filters_source_contracts() {
    auto access = c::CurrentAccess::get(); using Predicates = c::DeleteFromTableWithFilters::Predicates;
    const auto table = make<c::UnresolvedRelation>(std::vector<std::string>{"hidden_target"});
    const auto yes = make<c::connector::filter::AlwaysTrue>();
    const auto no = make<c::connector::filter::AlwaysFalse>();
    const auto node = make<c::DeleteFromTableWithFilters>(table, Predicates{yes, no, yes});
    check(node->table() == table && node->condition() == Predicates{yes, no, yes} && node->children().empty() && node->expressions().empty() &&
        node->input_set().empty() && node->references().empty() && node->output().empty() && node->has_own_pattern(c::TreePattern::COMMAND) &&
        !dynamic_cast<const c::SupportsSubquery *>(node.operator->()), "metadata delete is a LeafCommand: table and ordered duplicate predicates are non-child Product fields, not Catalyst expression slots");
    check(node->resolved() && !table->resolved(), "source leaf resolution does not reinterpret the hidden table as a child or revalidate translated filters");
    int visited = 0, expressions = 0;
    const auto unchanged = node->transform_down([&](const c::LogicalPlan::Ptr &) -> std::optional<c::LogicalPlan::Ptr> { ++visited; return {}; });
    const auto no_expressions = node->map_expressions([&](const Expr &expr) -> Expr { ++expressions; return expr; });
    check(unchanged == node && no_expressions == node && visited == 1 && expressions == 0, "ordinary LP/expression rewrite never promotes hidden table or connector predicates into traversed child/expression domains");
    const auto key1 = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
    const auto key2 = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
    const auto p1 = make<c::connector::filter::PredicateValue>("IS_NULL", c::connector::Expression::Children{key1});
    const auto p2 = make<c::connector::filter::PredicateValue>("IS_NULL", c::connector::Expression::Children{key2});
    const auto a = make<c::DeleteFromTableWithFilters>(table, Predicates{p1});
    const auto b = make<c::DeleteFromTableWithFilters>(table->clone(), Predicates{p2});
    check(!access.same_identity(p1, p2) && a->fast_equals(*b) && a->hash_code() == b->hash_code() && a->references().empty() && a->expressions().empty(),
        "Product Seq equality/hash delegate actual Predicate value contract, not only object identity or SQL description");
    const auto reordered = make<c::DeleteFromTableWithFilters>(table, Predicates{no, yes, yes});
    const auto fewer = make<c::DeleteFromTableWithFilters>(table, Predicates{yes, no});
    const auto other_table = make<c::DeleteFromTableWithFilters>(make<c::UnresolvedRelation>(std::vector<std::string>{"other"}), node->condition());
    check(!node->fast_equals(*reordered) && !node->fast_equals(*fewer) && !node->fast_equals(*other_table), "sequence order/multiplicity and hidden table remain Product parameters");
    check(node->arg_string(1) == table->simple_string(1) + ", [TRUE, ... 2 more fields]" &&
        node->arg_string(0) == table->simple_string(0) + ", [... 3 more fields]" &&
        node->arg_string(-1) == table->simple_string(-1) + ", [... 3 more fields]", "short argString shows non-child table and source sequence truncation/count behavior");
    const auto empty = make<c::DeleteFromTableWithFilters>(table, Predicates{});
    check(empty->arg_string(25) == table->simple_string(25) && empty->code_arguments().find("[]") != std::string::npos &&
        empty->json_fields().size() == 2 && empty->json_fields()[1].first == "condition" && empty->json_fields()[1].second == "[]",
        "empty predicate Seq is omitted in human args, retained in complete code and encoded [] by source JSON");
    check(node->code_arguments().find("TRUE, FALSE, TRUE") != std::string::npos && node->json_fields().size() == 2 &&
        node->json_fields()[0].first == "table" && node->json_fields()[0].second == table->to_json() && node->json_fields()[1].second == "null",
        "complete code retains all predicates while JSON preserves source opaque nonempty Seq[Java Predicate] null behavior");
    const auto first = make<DeletePredicateProbe>("first");
    const auto failure = make<DeletePredicateProbe>("later", true);
    const auto diagnostic_failure = make<c::DeleteFromTableWithFilters>(table, Predicates{first, failure});
    rejects([&] { diagnostic_failure->arg_string(1); }, "predicate diagnostic unavailable");
    check(first->reads() == 1 && failure->reads() == 1, "strict Seq formatting observes every predicate before maxFields truncation");
    const auto opaque = make<DeletePredicateProbe>("opaque", true);
    const auto opaque_node = make<c::DeleteFromTableWithFilters>(table, Predicates{opaque});
    const auto opaque_clone = opaque_node->clone();
    check(opaque_clone->fast_equals(*opaque_node) && opaque_clone->hash_code() == opaque_node->hash_code() &&
        opaque_node->json_fields()[1].second == "null" && opaque->reads() == 0,
        "clone/equality/hash/source JSON do not invoke provider diagnostic callbacks");
    const c::TreeNodeTag<std::string> tag{"delete-filters-copy"}; node->set_tag_value(tag, std::string("kept"));
    check(!node->clone()->analyzed() && !table->analyzed(), "unanalysed leaf clone does not mark hidden table");
    node->set_analyzed();
    const auto clone = cast<const c::DeleteFromTableWithFilters>(node->clone());
    check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->table() == table && clone->condition() == node->condition() &&
        clone->analyzed() && !table->analyzed() && clone->get_tag_value(tag) == node->get_tag_value(tag),
        "inherited leaf clone keeps hidden table/predicate identities and restores root tags/analyzed only");
    Predicates wide; for (int i = 0; i < 30; ++i) wide.push_back(yes);
    const auto many = make<c::DeleteFromTableWithFilters>(table, wide);
    const auto complete_code = many->code_arguments();
    size_t true_count = 0;
    for (size_t start = 0; (start = complete_code.find("TRUE", start)) != std::string::npos; start += 4) ++true_count;
    check(many->arg_string(1).find("... 29 more fields") != std::string::npos && true_count == 30,
        "complete code retains all thirty predicates independently of short field limits");
    rejects([&] { make<c::DeleteFromTableWithFilters>(c::LogicalPlan::Ptr{}, Predicates{}); }, "requires its table");
    rejects([&] { make<c::DeleteFromTableWithFilters>(table, Predicates{c::connector::filter::Predicate::Ptr{}}); }, "requires actual predicates");
}

class UpdateOutputProbe final : public c::LeafNode {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; cppgc::Member<const c::LogicalPlan> delegate; bool fail; };
    friend struct c::NodeFactory<UpdateOutputProbe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Ptr delegate, bool fail = false) { return {capture_origin(), prepare_children(access, {}), access.member(delegate), fail}; }
public:
    UpdateOutputProbe(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::make_tuple(args.delegate, args.fail, 0)) {}
    Attrs output() const override { ++fields_.get<2>(); if (fields_.get<1>() && fields_.get<2>() == 1) throw std::runtime_error("update output unavailable"); return delegate()->output(); }
    int reads() const { return fields_.get<2>(); }
    std::string node_name() const override { return "UpdateOutputProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("update output probe leaf"); return make<UpdateOutputProbe>(delegate(), fields_.get<1>()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("update output probe expressions"); return copy_with_children({}); }
    bool same_parameters(const c::LogicalPlan &other) const override { const auto &p = static_cast<const UpdateOutputProbe &>(other); return delegate()->fast_equals(*p.delegate()) && fields_.get<1>() == p.fields_.get<1>(); }
    size_t parameter_hash() const override { return delegate()->hash_code() * 31U + size_t(fields_.get<1>()); }
private:
    Ptr delegate() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    mutable c::PlanningFields<cppgc::Member<const c::LogicalPlan>, bool, int> fields_;
};
void update_table_source_contracts() {
    auto access = c::CurrentAccess::get(); using Assignments = c::MergeAction::Assignments;
    const auto column = make<c::AttributeReference>("column", d::LogicalType::INTEGER, false);
    const auto table = make<c::LocalRelation>(Attrs{column});
    const auto value = make<c::Literal>(d::Value::INTEGER(7));
    const auto truth = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto assignment = make<c::Assignment>(column, value);
    const auto node = make<c::UpdateTable>(table, Assignments{assignment}, std::optional<Expr>(truth));
    check(node->children().to_vector() == c::LogicalPlan::Children{table} && node->assignments() == Assignments{assignment} &&
        node->expressions().size() == 2 && node->expressions()[0] == assignment && node->expressions()[1] == truth &&
        dynamic_cast<const c::SupportsSubquery *>(node.operator->()) && node->output().empty() && node->missing_input().empty() && node->resolved() && node->aligned(),
        "UpdateTable keeps three fields, ordered Assignment/condition expression domain, table input and inherited command/subquery roles");
    check(assignment->key() == column && assignment->value() == value && !assignment->nullable() && assignment->arg_string(25).empty() &&
        assignment->sql() == column->sql() + " = " + value->sql() && assignment->json_fields().size() == 2,
        "necessary Assignment retains binary/unevaluable/key-value SQL and two-field JSON while argString excludes children");
    rejects([&] { assignment->data_type(); }, "nullable");
    ConfScope{}.with_sql_conf({{"spark.sql.debug.maxToStringFields", "1"}}, [&] {
        check(assignment->simple_string(999) == "assignment(" + column->simple_string(1) + ", ... 1 more fields)", "Assignment Expression.simpleString uses current SQLConf limit rather than caller maxFields");
    });
    const auto copy = cast<const c::Assignment>(assignment->clone());
    check(copy->fast_equals(*assignment) && copy->hash_code() == assignment->hash_code(), "Assignment expression clone preserves binary Product semantics");
    const auto nullable = make<c::AttributeReference>("column", d::LogicalType::INTEGER, true);
    const auto wrong_key = make<c::Assignment>(make<c::AttributeReference>("other", d::LogicalType::INTEGER), value);
    check(!make<c::UpdateTable>(table, Assignments{wrong_key}, std::optional<Expr>{})->aligned() &&
        !make<c::UpdateTable>(table, Assignments{}, std::optional<Expr>{})->aligned() &&
        !make<c::UpdateTable>(table, Assignments{make<c::Assignment>(column, nullable)}, std::optional<Expr>{})->aligned(),
        "alignment requires width/name-compatible Attribute keys and directional top-level NULL without reordering or casting");
    const auto wide_value = make<c::Literal>(d::Value::BIGINT(7));
    check(!make<c::UpdateTable>(table, Assignments{make<c::Assignment>(column, wide_value)}, std::optional<Expr>{})->aligned(), "aligned does not silently coerce BIGINT value to INTEGER target");
    const auto untyped_value = make<c::Assignment>(column, value);
    const auto non_attr_key = make<c::Assignment>(truth, untyped_value);
    check(!make<c::UpdateTable>(table, Assignments{non_attr_key}, std::optional<Expr>{})->aligned(), "non-Attribute key short-circuits before requesting unsupported value dataType");
    const auto folded_key = make<c::AttributeReference>("COLUMN", d::LogicalType::INTEGER, false);
    const auto folded_assignment = make<c::Assignment>(folded_key, value);
    const auto folded = make<c::UpdateTable>(table, Assignments{folded_assignment}, std::optional<Expr>{});
    ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "false"}}, [&] { check(folded->aligned(), "assignment key uses source SQLConf case-insensitive resolver, not key ExprId equality"); });
    ConfScope{}.with_sql_conf({{"spark.sql.caseSensitive", "true"}}, [&] {
        check(folded->aligned() && !cast<const c::UpdateTable>(folded->make_copy({table}))->aligned(), "source lazy aligned caches its first result; fresh copy resolves names under current config");
    });
    const auto source_table = make<UpdateOutputProbe>(table);
    const auto cached = make<c::UpdateTable>(source_table, Assignments{assignment}, std::optional<Expr>{});
    check(cached->aligned() && cached->aligned() && source_table->reads() == 1, "aligned true cached without repeated table output access");
    check(cast<const c::UpdateTable>(cached->make_copy({source_table}))->aligned() && source_table->reads() == 2, "new copy resets lazy alignment cache");
    const auto false_table = make<UpdateOutputProbe>(table);
    const auto cached_false = make<c::UpdateTable>(false_table, Assignments{}, std::optional<Expr>{});
    check(!cached_false->aligned() && !cached_false->aligned() && false_table->reads() == 1, "aligned false also cached");
    const auto retry_table = make<UpdateOutputProbe>(table, true);
    const auto retry = make<c::UpdateTable>(retry_table, Assignments{assignment}, std::optional<Expr>{});
    rejects([&] { retry->aligned(); }, "update output unavailable");
    check(retry->aligned() && retry->aligned() && retry_table->reads() == 2, "failed lazy alignment initialization publishes no value and retries");
    const auto raw = make<c::AttributeReference>("column", d::LogicalType::VARCHAR, true,
        c::MetadataBuilder().put("__CHAR_VARCHAR_TYPE_STRING", std::string("varchar(8)")).build());
    const auto raw_node = make<c::UpdateTable>(make<c::LocalRelation>(Attrs{raw}), Assignments{non_attr_key}, std::optional<Expr>{});
    rejects([&] { raw_node->aligned(); }, "requires qualified original-type parsing");
    const auto nested_type = d::LogicalType::STRUCT({{"nested", d::LogicalType::INTEGER}});
    const auto nested_required = c::TypeAnnotations::struct_type(nested_type, {{"nested", d::LogicalType::INTEGER, false, {}, {}}});
    const auto nested_nullable = c::TypeAnnotations::struct_type(nested_type, {{"nested", d::LogicalType::INTEGER, true, {}, {}}});
    const auto nested_target = make<c::AttributeReference>("nested_column", nested_type, true)->with_type_annotations(nested_required);
    const auto nested_value = make<c::AttributeReference>("value", nested_type, false)->with_type_annotations(nested_nullable);
    check(!make<c::UpdateTable>(make<c::LocalRelation>(Attrs{nested_target}), Assignments{make<c::Assignment>(nested_target, nested_value)}, std::optional<Expr>{})->aligned(),
        "assignment metadata uses the shared directional nested NULL contract without a second type engine");
    const auto row_provider = make<ReplaceTargetTableProbe>(true);
    const auto source = make<c::DataSourceV2Relation>(row_provider, Attrs{column});
    const auto single_alias = make<c::SubqueryAlias>("one", source);
    const auto double_alias = make<c::SubqueryAlias>("two", single_alias);
    const auto source_update = make<c::UpdateTable>(source, Assignments{assignment}, std::optional<Expr>{});
    const auto alias_update = make<c::UpdateTable>(single_alias, Assignments{assignment}, std::optional<Expr>{});
    const auto double_update = make<c::UpdateTable>(double_alias, Assignments{assignment}, std::optional<Expr>{});
    check(source_update->rewritable() && alias_update->rewritable() && double_update->rewritable() &&
        source_update->skip_schema_resolution() && alias_update->skip_schema_resolution() && !double_update->skip_schema_resolution() &&
        !node->rewritable() && !node->skip_schema_resolution(),
        "rewritable eliminates all root aliases, while source skipSchemaResolution checks only direct NamedRelation or one alias");
    check(!make<c::UpdateTable>(source, Assignments{make<c::Assignment>(column, wide_value)}, std::optional<Expr>{})->aligned(), "accept-any-schema flag does not redefine the source aligned predicate");
    const auto new_table = make<c::LocalRelation>(Attrs{nullable});
    const auto replaced = cast<const c::UpdateTable>(node->with_new_children({new_table}));
    const auto mapped = cast<const c::UpdateTable>(node->map_expressions([&](const Expr &expr) -> Expr { if (expr == assignment) return make<c::Assignment>(column, column); return truth; }));
    check(replaced->table() == new_table && replaced->assignments() == node->assignments() && replaced->condition() == node->condition() &&
        mapped->table() == table && mapped->assignments()[0]->value() == column && mapped->condition() == node->condition(), "child/expression copies retain three-field shape and reset derived state");
    const auto empty = make<c::UpdateTable>(make<c::LocalRelation>(Attrs{}), Assignments{}, std::optional<Expr>{});
    check(empty->arg_string(25).empty() && empty->aligned(), "empty source assignments/None condition are omitted from human args and remain representable metadata");
    check(node->arg_string(1).find(assignment->simple_string(1)) != std::string::npos && node->json_fields().size() == 3 &&
        node->json_fields()[1].first == "assignments" && node->code_arguments().find(assignment->as_code()) != std::string::npos && node->code_arguments().find("Some(") != std::string::npos,
        "UpdateTable full diagnostics retain table, assignments and optional condition rather than only printing a predicate");
    const c::TreeNodeTag<std::string> tag{"update-copy"}; node->set_tag_value(tag, std::string("kept"));
    check(!node->clone()->analyzed(), "unanalysed update clone remains unanalysed"); node->set_analyzed();
    const auto cloned = cast<const c::UpdateTable>(node->clone());
    check(cloned->fast_equals(*node) && cloned->hash_code() == node->hash_code() && cloned->analyzed() && cloned->table()->analyzed() &&
        !access.same_identity(cloned->table(), table) && cloned->assignments() == node->assignments() && cloned->condition() == node->condition() && cloned->get_tag_value(tag) == node->get_tag_value(tag),
        "inherited Update clone copies table, preserves non-child Assignment/condition objects, restores tags/analyzed and resets lazy caches");
    rejects([&] { make<c::UpdateTable>(table, Assignments{c::PlanningBorrow<const c::Assignment>{}}, std::optional<Expr>{}); }, "missing update assignment");
    rejects([&] { make<c::UpdateTable>(table, Assignments{}, std::optional<Expr>(Expr{})); }, "missing update condition");
}

void merge_table_source_contracts() {
    auto access = c::CurrentAccess::get(); using Actions = c::MergeIntoTable::Actions; using Assignments = c::MergeAction::Assignments;
    const auto target_attr = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto source_attr = make<c::AttributeReference>("value", d::LogicalType::INTEGER, false);
    const auto target = make<c::LocalRelation>(Attrs{target_attr});
    const auto source = make<c::LocalRelation>(Attrs{source_attr});
    const auto truth = make<c::Literal>(d::Value::BOOLEAN(true));
    const auto no = make<c::Literal>(d::Value::BOOLEAN(false));
    const auto assignment = make<c::Assignment>(target_attr, source_attr);
    const auto update = make<c::UpdateAction>(std::optional<Expr>{}, Assignments{assignment});
    const auto deletion = make<c::DeleteAction>(std::optional<Expr>{});
    const auto insertion = make<c::InsertAction>(std::optional<Expr>(truth), Assignments{assignment});
    const auto update_star = make<c::UpdateStarAction>(std::optional<Expr>{});
    const auto insert_star = make<c::InsertStarAction>(std::optional<Expr>(truth));
    const auto node = make<c::MergeIntoTable>(target, source, truth, Actions{update, deletion}, Actions{insertion}, Actions{update}, true);
    check(node->children().to_vector() == c::LogicalPlan::Children{target, source} && node->matched_actions() == Actions{update, deletion} &&
        node->not_matched_actions() == Actions{insertion} && node->not_matched_by_source_actions() == Actions{update} && node->with_schema_evolution() &&
        node->expressions().to_vector() == Exprs{truth, update, deletion, insertion, update} && node->output().empty() &&
        dynamic_cast<const c::SupportsSubquery *>(node.operator->()) && node->resolved() && node->duplicate_resolved() && node->aligned(),
        "MergeIntoTable preserves seven fields, ordered target/source and action-group expression domains with inherited command/subquery roles");
    const auto duplicate = make<c::MergeIntoTable>(target, target, truth, Actions{deletion}, Actions{}, Actions{}, false);
    check(!duplicate->duplicate_resolved() && duplicate->resolved(), "duplicateResolved checks ExprId-set overlap separately from inherited resolved");
    const auto reassigned_groups = make<c::MergeIntoTable>(target, source, truth, Actions{update}, Actions{deletion, insertion}, Actions{update}, true);
    const auto no_evolution = make<c::MergeIntoTable>(target, source, truth, node->matched_actions(), node->not_matched_actions(), node->not_matched_by_source_actions(), false);
    check(!node->fast_equals(*reassigned_groups) && !node->fast_equals(*no_evolution) && node->code_arguments() != reassigned_groups->code_arguments(),
        "same flattened action order does not erase group boundaries or schema-evolution Product flag");
    check(!update_star->resolved() && !insert_star->resolved() && !update_star->nullable() && deletion->children().empty() &&
        update->children().size() == 1 && insertion->children().size() == 2 && insertion->children()[0] == truth && insertion->children()[1] == assignment,
        "sealed five action kinds retain optional condition/assignment child order and permanently unresolved star markers");
    rejects([&] { update->data_type(); }, "dataType");
    check(update->arg_string(25).empty() && deletion->arg_string(25).empty() && update->json_fields().size() == 2 &&
        deletion->json_fields().size() == 1 && update->code_arguments().find(assignment->as_code()) != std::string::npos,
        "MergeAction argString excludes children while complete diagnostics preserve each source constructor's fields");
    ConfScope{}.with_sql_conf({{"spark.sql.debug.maxToStringFields", "1"}}, [&] {
        check(update->simple_string(999) == "updateaction(None, ... 1 more fields)" && deletion->simple_string(0) == "deleteaction(None)",
            "action Expression.simpleString flattens assignments after Option condition and uses current SQLConf limit");
    });
    const auto changed_action = cast<const c::UpdateAction>(update->with_condition(std::optional<Expr>(no)));
    const auto expression_clone = cast<const c::InsertAction>(insertion->clone());
    check(changed_action->assignments() == update->assignments() && *changed_action->condition() == no &&
        expression_clone->fast_equals(*insertion) && expression_clone->hash_code() == insertion->hash_code(), "action condition replacement and Expression clone preserve assignment/kind Product contracts");
    const auto reads = make<UpdateOutputProbe>(target);
    const auto counted = make<c::MergeIntoTable>(reads, source, truth, Actions{update, deletion}, Actions{insertion}, Actions{update}, false);
    check(counted->aligned() && counted->aligned() && reads->reads() == 3, "source aligned reads target output once per reached Update/Insert action, then caches true for whole Merge");
    const auto unread = make<UpdateOutputProbe>(target, true);
    check(make<c::MergeIntoTable>(unread, source, truth, Actions{deletion}, Actions{}, Actions{deletion}, false)->aligned() && unread->reads() == 0 &&
        make<c::MergeIntoTable>(unread, source, truth, Actions{}, Actions{}, Actions{}, false)->aligned(), "DeleteAction and empty action set do not request target output during aligned");
    const auto star = make<c::MergeIntoTable>(unread, source, truth, Actions{update_star}, Actions{insertion}, Actions{}, false);
    check(!star->aligned() && !star->aligned() && unread->reads() == 0, "star action makes aligned false before later actions/target reads and caches false");
    const auto bad_assignment = make<c::Assignment>(make<c::AttributeReference>("wrong", d::LogicalType::INTEGER), source_attr);
    const auto bad_update = make<c::UpdateAction>(std::optional<Expr>{}, Assignments{bad_assignment});
    const auto false_reads = make<UpdateOutputProbe>(target);
    const auto invalid = make<c::MergeIntoTable>(false_reads, source, truth, Actions{bad_update}, Actions{insertion}, Actions{}, false);
    check(!invalid->aligned() && !invalid->aligned() && false_reads->reads() == 1, "failed earlier action short-circuits later groups and caches false");
    const auto retry_reads = make<UpdateOutputProbe>(target, true);
    const auto retry = make<c::MergeIntoTable>(retry_reads, source, truth, Actions{update}, Actions{}, Actions{}, false);
    rejects([&] { retry->aligned(); }, "update output unavailable");
    check(retry->aligned() && retry_reads->reads() == 2 && cast<const c::MergeIntoTable>(retry->make_copy({retry_reads, source}))->aligned() && retry_reads->reads() == 3,
        "failed Merge aligned initialization retries and fresh copies reset lazy state");
    const auto relation = make<c::DataSourceV2Relation>(make<ReplaceTargetTableProbe>(true), Attrs{target_attr});
    const auto alias = make<c::SubqueryAlias>("a", relation);
    const auto aliases = make<c::SubqueryAlias>("b", alias);
    const auto eligible = make<c::MergeIntoTable>(relation, source, truth, Actions{deletion}, Actions{}, Actions{}, false);
    const auto single = make<c::MergeIntoTable>(alias, source, truth, Actions{deletion}, Actions{}, Actions{}, false);
    const auto multiple = make<c::MergeIntoTable>(aliases, source, truth, Actions{deletion}, Actions{}, Actions{}, false);
    check(eligible->rewritable() && single->rewritable() && multiple->rewritable() && eligible->skip_schema_resolution() &&
        single->skip_schema_resolution() && !multiple->skip_schema_resolution() && !node->rewritable() && !node->skip_schema_resolution(),
        "Merge helper target eligibility and one-level schema skip match their independent source alias rules");
    const auto privileges = c::MergeIntoTable::get_write_privileges(Actions{deletion, update}, Actions{insertion, insert_star}, Actions{update_star, deletion});
    check(privileges.size() == 3 && std::set<c::TableWritePrivilege>(privileges.begin(), privileges.end()) ==
        std::set<c::TableWritePrivilege>{c::TableWritePrivilege::INSERT, c::TableWritePrivilege::UPDATE, c::TableWritePrivilege::DELETE} &&
        c::MergeIntoTable::get_write_privileges({}, {}, {}).empty(), "companion collects distinct required privileges across all groups including unresolved star actions, without granting permissions");
    const auto source2 = make<c::LocalRelation>(Attrs{make<c::AttributeReference>("other_source", d::LogicalType::INTEGER, false)});
    const auto replaced = cast<const c::MergeIntoTable>(node->with_new_children({target, source2}));
    const auto mapped = cast<const c::MergeIntoTable>(node->map_expressions([&](const Expr &expr) -> Expr { if (expr == truth) return no; if (expr == update) return changed_action; return expr; }));
    check(replaced->source_table() == source2 && replaced->matched_actions() == node->matched_actions() && replaced->with_schema_evolution() &&
        mapped->merge_condition() == no && mapped->matched_actions()[0] == changed_action && mapped->not_matched_actions() == node->not_matched_actions() &&
        mapped->not_matched_by_source_actions()[0] == changed_action && mapped->target_table() == target && mapped->source_table() == source,
        "binary-child and grouped-expression copies preserve all group boundaries/schema flag and replace only requested slots");
    check(node->json_fields().size() == 7 && node->json_fields()[3].first == "matchedActions" && node->json_fields()[5].first == "notMatchedBySourceActions" &&
        node->code_arguments().find("UpdateAction") != std::string::npos && node->arg_string(1).find("... 1 more fields") != std::string::npos &&
        node->arg_string(1).rfind(", true") == node->arg_string(1).size() - 6, "full diagnostics retain seven fields and three groups while short args independently truncate nonempty action lists");
    const c::TreeNodeTag<std::string> tag{"merge-clone"}; node->set_tag_value(tag, std::string("kept"));
    check(!node->clone()->analyzed(), "unanalysed Merge clone remains unanalysed"); node->set_analyzed();
    const auto cloned = cast<const c::MergeIntoTable>(node->clone());
    check(cloned->fast_equals(*node) && cloned->hash_code() == node->hash_code() && cloned->analyzed() && cloned->target_table()->analyzed() && cloned->source_table()->analyzed() &&
        !access.same_identity(cloned->target_table(), target) && !access.same_identity(cloned->source_table(), source) && cloned->matched_actions() == node->matched_actions() &&
        cloned->merge_condition() == truth && cloned->get_tag_value(tag) == node->get_tag_value(tag), "inherited LP clone copies both plans, preserves non-child actions/condition and restores root tags/analyzed with fresh caches");
    rejects([&] { c::MergeIntoTable::get_write_privileges(Actions{c::PlanningBorrow<const c::MergeAction>{}}, {}, {}); }, "missing merge action");
}

void v2_write_command_source_contracts() {
    const auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    const auto query = make<c::LocalRelation>(Attrs{a});
    const auto table = make<V2NamedRelationProbe>(Attrs{a});
    const auto command = make<V2WriteProbe>(table, query, true);
    check(command->children().to_vector() == c::LogicalPlan::Children{query} && command->table() == table && command->query() == query && command->is_by_name() &&
        command->output().empty() && command->produced_attributes().empty() && dynamic_cast<const c::KeepAnalyzedQuery *>(command.operator->()) &&
        dynamic_cast<const c::CTEInChildrenMarker *>(command.operator->()), "abstract V2 write keeps query as sole child and concrete storage/CTE roles distinct from table Product metadata");
    check(command->resolved() && command->resolved() && command->output_checks() == 1, "source lazy resolved caches successful true metadata result");
    check(command->output_resolved() && command->output_checks() == 2, "outputResolved itself remains an uncached source method");
    const auto mismatch_table = make<V2NamedRelationProbe>(Attrs{make<c::AttributeReference>("A", d::LogicalType::INTEGER, false)});
    const auto mismatch = make<V2WriteProbe>(mismatch_table, query);
    check(!mismatch->resolved() && !mismatch->resolved() && mismatch->output_checks() == 1, "source lazy resolved also caches false; names remain exact regardless of by-name alignment policy");
    const auto changed = cast<const V2WriteProbe>(command->with_new_table(mismatch_table));
    check(changed->query() == query && !changed->resolved() && changed->output_checks() == 1, "new table copy resets derived resolution state and preserves query");
    const auto failing = make<V2WriteProbe>(table, query, false, true);
    rejects([&] { (void)failing->resolved(); }, "V2 output fact unavailable");
    check(failing->resolved() && failing->output_checks() == 2, "failed lazy metadata initialization retries instead of caching an exception or false");
    const auto pending_table = make<V2NamedRelationProbe>(Attrs{}, false, false, true);
    const auto table_pending = make<V2WriteProbe>(pending_table, query);
    check(!table_pending->resolved() && !table_pending->resolved() && table_pending->output_checks() == 0 && pending_table->output_reads() == 0,
        "unresolved table short-circuits all schema checking and the false result stays cached");
    const auto pending_query = make<TestLeaf>(9951, Attrs{}, Attrs{}, c::Statistics(1), false, false);
    const auto skip = make<V2NamedRelationProbe>(Attrs{}, true, true, true);
    const auto pending = make<V2WriteProbe>(skip, pending_query);
    check(!pending->resolved() && pending->output_checks() == 0 && skip->output_reads() == 0, "skipSchemaResolution never bypasses unresolved query short-circuit");
    rejects([&] { (void)pending->output_resolved(); }, "both resolved");
    check(make<V2WriteProbe>(skip, query)->resolved() && skip->output_reads() == 0, "resolved skip-schema table avoids all schema-output reads");
    const auto definition = make<c::CTERelationDef>(query);
    const auto wrapped = cast<const V2WriteProbe>(command->with_cte_defs(c::WithCTE::Definitions{definition}));
    const auto wrapped_query = cast<const c::WithCTE>(wrapped->query());
    check(wrapped->table() == table && wrapped_query && wrapped_query->plan() == query &&
        wrapped_query->cte_defs().size() == 1 && wrapped_query->cte_defs()[0] == definition && wrapped->children().size() == 1,
        "CTEInChildren wraps only the query and does not transform the table Product field");
    const auto compare = [&](d::LogicalType type, c::TypeAnnotationsPtr from, c::TypeAnnotationsPtr to) {
        return V2WriteProbe::compatible(Attrs{make<c::AttributeReference>("x", type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, from)},
            Attrs{make<c::AttributeReference>("x", type, true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, to)});
    };
    const auto structure = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto strict = c::TypeAnnotations::struct_type(structure, {{"field", d::LogicalType::INTEGER, false, {}}});
    const auto loose = c::TypeAnnotations::struct_type(structure, {{"field", d::LogicalType::INTEGER, true, {}}});
    check(compare(structure, strict, loose) && !compare(structure, loose, strict), "source nested struct NULL compatibility is directional");
    const auto list = d::LogicalType::LIST(structure);
    const auto map = d::LogicalType::MAP(structure, list);
    const auto strict_list = c::TypeAnnotations::collection(list, false, strict), loose_list = c::TypeAnnotations::collection(list, true, loose);
    const auto strict_map = c::TypeAnnotations::map(map, false, strict, strict_list), loose_map = c::TypeAnnotations::map(map, true, loose, loose_list);
    check(compare(list, strict_list, loose_list) && !compare(list, loose_list, strict_list) && compare(map, strict_map, loose_map) && !compare(map, loose_map, strict_map),
        "nested LIST/MAP value and key field nullability follow source directional compatibility");
    const auto tuple = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::INTEGER});
    const auto tuple_a = c::TypeAnnotations::struct_type(tuple, {{"left", d::LogicalType::INTEGER, true, {}}});
    const auto tuple_b = c::TypeAnnotations::struct_type(tuple, {{"right", d::LogicalType::INTEGER, true, {}}});
    check(!compare(tuple, tuple_a, tuple_b), "native unnamed tuple annotations still retain source exact nested logical field names");
    const auto metadata = c::MetadataBuilder{}.put("unrelated", true).build();
    check(V2WriteProbe::compatible(Attrs{a}, Attrs{a->with_metadata(metadata)}) && !V2WriteProbe::compatible(Attrs{a}, Attrs{}) &&
        !V2WriteProbe::compatible(Attrs{a->with_nullability(true)}, Attrs{a}), "unrelated metadata ignored, width and top-level NULL narrowing preserved");
    const auto raw = c::MetadataBuilder{}.put("__CHAR_VARCHAR_TYPE_STRING", std::string("varchar(7)")).build();
    const auto raw_attr = make<c::AttributeReference>("x", d::LogicalType::VARCHAR, false, raw);
    rejects([&] { (void)V2WriteProbe::compatible(Attrs{raw_attr}, Attrs{raw_attr}); }, "qualified original-type parsing");
    rejects([&] { (void)V2WriteProbe::compatible(Attrs{a}, Attrs{a->with_metadata(raw)}); }, "qualified original-type parsing");
    rejects([&] { (void)make<V2WriteProbe>(query, query); }, "actual NamedRelation");
}

void cache_tail_description_contracts() {
    namespace e=lemo::execution;namespace col=e::columnar;
    const auto attr=make<c::AttributeReference>("cache_col",d::LogicalType::INTEGER,false);
    const auto stats=make<col::PartitionStatistics>(Attrs{attr,attr});
    const auto schema=stats->schema().to_vector(); const auto lookup=stats->for_attribute().get(*attr);
    check(schema.size()==10 && lookup && (*lookup)->lower_bound()==schema[5] && (*lookup)->upper_bound()==schema[6] &&
        schema[0]->expr_id().id==schema[1]->expr_id().id+1 && schema[0]->nullable() && schema[1]->nullable() && !schema[2]->nullable() &&
        schema[2]->data_type()==d::LogicalType::INTEGER && schema[4]->data_type()==d::LogicalType::BIGINT,
        "partition statistics keep source allocation/schema order, fresh bounds, count types and last duplicate mapping");
    auto access=c::CurrentAccess::get();
    const auto empty=lemo::test::cache_description::make_relation(access,Attrs{attr});
    const auto builder=empty->cache_builder(); const auto physical=builder->cached_plan(); const auto logical=builder->logical_plan();
    check(empty->partition_statistics()->schema().size()==5 && empty->inner_children().size()==1 && empty->inner_children()[0]==physical && empty->children().empty(),"cache relation remains a logical leaf with physical inner child and fresh derived schema");
    for(const Ptr &plan:{Ptr(empty),empty->canonicalized()}) {
        const auto relation=cast<const col::InMemoryRelation>(plan);
        rejects([&]{relation->stats_of_plan_to_cache();},"no source plan statistics");
        const auto clone=cast<const col::InMemoryRelation>(relation->clone());
        const auto instance=cast<const col::InMemoryRelation>(relation->new_instance());
        check(clone->fast_equals(*relation) && instance->output()[0]->expr_id()!=relation->output()[0]->expr_id() && clone->partition_statistics()!=relation->partition_statistics(),"uninitialized cache statistics survive clone/newInstance and regenerate only derived metadata");
        rejects([&]{clone->stats_of_plan_to_cache();},"no source plan statistics");
    }
    const auto full=make<col::InMemoryRelation>(Attrs{attr},builder,c::SortOrder::Ordering{},c::Statistics(100,3));
    check(cast<const col::InMemoryRelation>(full->clone())->stats_of_plan_to_cache()==c::Statistics(100,3) &&
        full->fast_equals(*empty) && full->hash_code()==empty->hash_code() && full->as_code()==empty->as_code(),"mutable statistics stay outside cache relation Product equality, hash and diagnostics");
    check(full->to_json().find("cache table")!=std::string::npos && full->to_json().find("storageLevel")!=std::string::npos && full->as_code().find(logical->as_code())!=std::string::npos,"cache diagnostics preserve builder metadata and actual plans without runtime/counters");
    const auto order = make<c::SortOrder>(attr, c::SortDirection::ascending());
    const auto ordered = make<col::InMemoryRelation>(Attrs{attr}, builder, c::SortOrder::Ordering{order}, c::Statistics(100, 3));
    const auto storage = builder->storage_level()->to_string();
    check(ordered->simple_string(0) == "InMemoryRelation [... 1 more fields], " + storage &&
        ordered->simple_string(-1) == ordered->simple_string(0) && ordered->arg_string(0) == "[... 1 more fields], " + storage + ", [... 1 more fields]" &&
        ordered->arg_string(1) == "[" + attr->simple_string(1) + "], " + storage + ", [" + order->simple_string(1) + ']',
        "cache simpleString has its own output/storage layout while stringArgs includes independently truncated ordering");
    const auto zero = make<col::InMemoryRelation>(Attrs{}, builder, c::SortOrder::Ordering{});
    check(zero->simple_string(0) == "InMemoryRelation [], " + storage && zero->arg_string(0) == storage && zero->partition_statistics()->schema().empty(),
        "explicit simpleString keeps empty output brackets but generic argString omits empty output and ordering sequences");
    c::ColumnStat before; before.distinct_count = 1;
    c::ColumnStat after; after.distinct_count = 2;
    const auto other_attr = make<c::AttributeReference>("cache_other", d::LogicalType::INTEGER, true);
    const c::Statistics initial(100, c::BigInt(3), c::AttributeMap<c::ColumnStat>({{attr, before}, {other_attr, before}}), true);
    const auto mutable_relation = make<col::InMemoryRelation>(Attrs{attr}, builder, c::SortOrder::Ordering{}, initial);
    const auto snapshot = cast<const col::InMemoryRelation>(mutable_relation->clone());
    check(mutable_relation->compute_stats({}) == initial, "unmaterialized cache uses source plan statistics without invoking cache execution");
    mutable_relation->update_stats(9, c::AttributeMap<c::ColumnStat>({{attr, after}}));
    const auto updated = mutable_relation->stats_of_plan_to_cache();
    check(updated.row_count == c::BigInt(9) && updated.size_in_bytes == 100 && updated.is_runtime && updated.attribute_stats.get(*attr)->distinct_count == c::BigInt(2) &&
        updated.attribute_stats.get(*other_attr)->distinct_count == c::BigInt(1) && snapshot->stats_of_plan_to_cache() == initial,
        "source updateStats replaces supplied column facts, retains other facts and does not mutate a clone's copied stats state");
    const auto new_output = make<c::AttributeReference>("renamed_cache", d::LogicalType::INTEGER, false);
    const auto changed_output = mutable_relation->with_output(Attrs{new_output});
    check(changed_output->cache_builder() == builder && changed_output->stats_of_plan_to_cache() == updated &&
        changed_output->partition_statistics() != mutable_relation->partition_statistics() &&
        changed_output->canonicalized()->fast_equals(*mutable_relation->canonicalized()),
        "withOutput shares builder and copied mutable stats, regenerates derived statistics and canonicalizes output identities");
    rejects([&] { (void)cast<const col::InMemoryRelation>(mutable_relation->canonicalized())->stats_of_plan_to_cache(); }, "no source plan statistics");
    rejects([&] { (void)empty->compute_stats({}); }, "no source plan statistics");
    using Transition = lemo::test::cache_description::DescriptionColumnarTransition;
    const auto adapter = make<e::InputAdapter>(physical);
    const auto transition = make<Transition>(adapter);
    const auto whole = make<e::WholeStageCodegenExec>(transition, 1);
    check(col::InMemoryRelation::convert_to_columnar_if_possible(whole) == physical &&
        col::InMemoryRelation::convert_to_columnar_if_possible(transition) == adapter &&
        col::InMemoryRelation::convert_to_columnar_if_possible(adapter) == adapter &&
        col::InMemoryRelation::convert_to_columnar_if_possible(physical) == physical,
        "source conversion strips only exact wrapper shapes, preserving ordinary InputAdapter and nonmatching plans");
    const auto bare_transition = make<Transition>(physical);
    const auto unmatched = make<e::WholeStageCodegenExec>(bare_transition, 2);
    const auto plain_whole = make<e::WholeStageCodegenExec>(physical, 3);
    check(col::InMemoryRelation::convert_to_columnar_if_possible(unmatched) == unmatched &&
        col::InMemoryRelation::convert_to_columnar_if_possible(plain_whole) == plain_whole &&
        col::InMemoryRelation::convert_to_columnar_if_possible(bare_transition) == physical,
        "a WholeStage without the nested InputAdapter keeps the entire original wrapper, unlike a direct transition");
    const auto failed = make<Transition>(physical, true, true);
    rejects([&] { (void)make<col::CachedRDDBuilder>(builder->serializer(), builder->storage_level(), failed, std::optional<std::string>{}, logical, builder->session()); }, "cache display unavailable");
    rejects([&] { (void)make<col::CachedRDDBuilder>(builder->serializer(), builder->storage_level(), failed, std::optional<std::string>{"named"}, logical, builder->session()); }, "cache mode unavailable");
    rejects([&] { (void)col::InMemoryRelation::convert_to_columnar_if_possible({}); }, "actual plan");

}

void range_expression_description_contracts() {
    auto access = c::CurrentAccess::get();
    const auto start = make<c::Literal>(d::Value::BIGINT(2));
    const auto end = make<c::Literal>(d::Value::BIGINT(9));
    const auto step = make<c::Literal>(d::Value::BIGINT(2));
    const auto slices = make<c::Literal>(d::Value::INTEGER(3));
    const auto one = c::Range::from_expressions(access, Exprs{end});
    const auto two = c::Range::from_expressions(access, Exprs{start, end});
    const auto three = c::Range::from_expressions(access, Exprs{start, end, step});
    const auto four = c::Range::from_expressions(access, Exprs{start, end, step, slices});
    check(one->start() == 0 && one->end() == 9 && one->step() == 1 && !one->num_slices() &&
        two->start() == 2 && two->step() == 1 && three->step() == 2 && four->num_slices() == 3,
        "Range expression forms preserve source defaults and optional slices");
    const auto require_error = [&](Expr expression, const char *condition, const char *state) {
        try { (void)c::Range::to_long(expression, 2, "end"); }
        catch (const c::AnalysisException &error) {
            check(error.condition == condition && error.sql_state == state, "Range source error identity");
            if (error.condition == "UNEXPECTED_INPUT_TYPE")
                check(error.parameters.at("paramIndex") == "second", "source Range parameter ordinal");
            return;
        }
        throw std::runtime_error("Range must reject invalid control expression");
    };
    require_error(make<c::AttributeReference>("input", d::LogicalType::BIGINT), "NON_FOLDABLE_ARGUMENT", "42K08");
    require_error(make<c::Literal>(d::Value(d::LogicalType::BIGINT)), "UNEXPECTED_INPUT_TYPE", "42K09");
    rejects([&] { c::Range::to_long(slices, 2, "end"); }, "constant-evaluation adapter");
    class OrderedAdapter final : public c::RangeExpressionAdapter {
    public:
        std::optional<d::Value> cast_and_evaluate(Expr expression, const d::LogicalType &target) const override {
            auto access = c::CurrentAccess::get();
            const auto literal = access.cast<const c::Literal>(expression);
            if (!literal) throw std::runtime_error("fixture expects a literal");
            const auto value = literal->value().GetValue<int64_t>();
            values.push_back(value);
            if (value == 99) throw std::runtime_error("Range fixture evaluation failure");
            if (value == 98) return d::Value("wrong bound type");
            if (value == 97) return std::nullopt;
            if (target == d::LogicalType::INTEGER) return d::Value::INTEGER(static_cast<int32_t>(value));
            return d::Value::BIGINT(value);
        }
        mutable std::vector<int64_t> values;
    } adapter;
    (void)c::Range::from_expressions(access, Exprs{start, end, step, slices}, &adapter);
    check(adapter.values == std::vector<int64_t>({2, 9, 2, 3}), "Range evaluates controls left to right");
    adapter.values.clear();
    rejects([&] { c::Range::from_expressions(access, Exprs{start, end, make<c::Literal>(d::Value::BIGINT(0)),
        make<c::Literal>(d::Value::INTEGER(99))}, &adapter); }, "fixture evaluation failure");
    check(adapter.values == std::vector<int64_t>({2, 9, 0, 99}), "slices evaluation precedes zero-step validation");
    rejects([&] { c::Range::to_long(make<c::Literal>(d::Value::BIGINT(98)), 1, "start", &adapter); }, "incompatible bound control type");
    bool missing_cast_rejected = false;
    try { c::Range::to_int(make<c::Literal>(d::Value::INTEGER(97)), 4, "numSlices", &adapter); }
    catch (const c::AnalysisException &error) {
        check(error.condition == "UNEXPECTED_INPUT_TYPE" && error.parameters.at("paramIndex") == "4th",
            "absent implicit cast keeps source fourth-argument ordinal");
        missing_cast_rejected = true;
    }
    check(missing_cast_rejected, "Range must reject an absent implicit cast");
    const auto code = four->as_code();
    check(code.find(four->output()[0]->as_code()) != std::string::npos && code.find("false") != std::string::npos &&
        four->to_json().find("\"output\"") != std::string::npos, "Range diagnostics retain all six source fields");
    const auto clone = cast<const c::Range>(four->clone());
    const auto fresh = cast<const c::Range>(four->new_instance());
    check(clone && clone->fast_equals(*four) && clone->hash_code() == four->hash_code() &&
        clone->output()[0]->expr_id() == four->output()[0]->expr_id() && fresh &&
        fresh->output()[0]->expr_id() != four->output()[0]->expr_id(), "Range copy and fresh instance retain distinct identity contracts");
}

void hive_relation_description_contracts() {
    auto table = description_metadata(c::TableIdentifier("hive\"table", "db", "cat"));
    table.table_type = c::CatalogTableType::EXTERNAL;
    table.storage = {std::string("hdfs://warehouse/table"), std::string("input"), std::string("output"), std::string("serde"), true, {{"storage_key", "value"}}};
    table.schema.fields.push_back({"partition", d::LogicalType::VARCHAR, true, {}, {}});
    table.partition_column_names = {"partition"};
    table.bucket_spec = c::BucketSpec(2, {"column"}, {"partition"}, 100);
    table.comment = "full catalog descriptor";
    table.collation = "UTF8_BINARY";
    table.unsupported_features = {"one", "two"};
    table.tracks_partitions_in_catalog = true;
    const auto data = make<c::AttributeReference>("column", d::LogicalType::INTEGER, true);
    const auto partition = make<c::AttributeReference>("partition", d::LogicalType::VARCHAR, false);
    const c::CatalogTablePartition pruned{{{"partition", "x"}}, table.storage, {{"parameter", "kept"}}, 17, -1,
        c::CatalogStatistics{19, c::BigInt(2), {}}};
    c::ColumnStat column_stat;
    column_stat.distinct_count = c::BigInt(3); column_stat.null_count = c::BigInt(0);
    column_stat.min = d::Value::INTEGER(1); column_stat.max = d::Value::INTEGER(3);
    column_stat.avg_len = 4; column_stat.max_len = 4;
    column_stat.histogram = c::Histogram{1.5, {{1.0, 3.0, 3}}};
    const c::Statistics fallback(42, c::BigInt(3), c::AttributeMap<c::ColumnStat>({{data, column_stat}}), true);
    const auto relation = make<c::HiveTableRelation>(table, Attrs{data}, Attrs{partition}, std::optional<c::Statistics>{fallback},
        std::optional<std::vector<c::CatalogTablePartition>>{{pruned}});
    check(relation->children().empty() && relation->resolved() && relation->is_partitioned() &&
        relation->output() == Attrs({data, partition}) && relation->expressions().to_vector() == Exprs({data, partition}) &&
        !relation->max_rows() && !relation->max_rows_per_partition(), "Hive leaf retains ordered data/partition slots and source row-bound defaults");
    check(relation->compute_stats({}) == fallback, "Hive fallback statistics returned without fabricating estimates");
    const auto code = relation->as_code(), json = relation->to_json();
    for (const auto *field : {"tableMeta", "dataCols", "partitionCols", "tableStats", "prunedPartitions"})
        check(json.find(c::AnyTreeNode::quote_json(field)) != std::string::npos, "Hive JSON contains all five Product fields");
    for (const auto *fact : {"hdfs://warehouse/table", "input", "output", "serde", "storage_key", "bucketSpec", "owner", "createVersion",
            "full catalog descriptor", "UTF8_BINARY", "unsupportedFeatures", "ignoredProperties", "viewOriginalText", "parameter", "histogram", "isRuntime"})
        check(code.find(fact) != std::string::npos && json.find(fact) != std::string::npos, "complete Hive catalog/statistics/partition diagnostics retain stored metadata");
    check(code.find(data->as_code()) != std::string::npos && code.find(partition->as_code()) != std::string::npos &&
        json.find(data->to_json()) != std::string::npos && json.find("\"table\":\"hive\\\"table\"") != std::string::npos,
        "Hive attributes and quoted identifier are actual JSON values");
    const auto clone = cast<const c::HiveTableRelation>(relation->clone());
    const auto fresh = cast<const c::HiveTableRelation>(relation->new_instance());
    check(clone && clone->fast_equals(*relation) && clone->hash_code() == relation->hash_code() &&
        clone->as_code() == code && clone->to_json() == json && fresh && fresh->table_meta() == table &&
        fresh->output()[0]->expr_id() != data->expr_id() && fresh->output()[1]->expr_id() != partition->expr_id() &&
        fresh->table_stats() == relation->table_stats() && fresh->pruned_partitions() == relation->pruned_partitions(),
        "Hive clone preserves identities while newInstance refreshes only output attributes");
    const auto canonical = cast<const c::HiveTableRelation>(relation->canonicalized());
    check(canonical && canonical->data_cols()[0]->expr_id() == c::ExprId(0) && canonical->partition_cols()[0]->expr_id() == c::ExprId(1) &&
        !canonical->table_stats() && canonical->pruned_partitions() == relation->pruned_partitions() &&
        canonical->table_meta().create_time == 0 && canonical->table_meta().ignored_properties.empty(),
        "Hive canonicalization numbers data then partition slots, normalizes table, clears tableStats and retains pruning");
    const auto absent = make<c::HiveTableRelation>(table, Attrs{data}, Attrs{partition});
    const auto empty = make<c::HiveTableRelation>(table, Attrs{data}, Attrs{partition}, std::optional<c::Statistics>{},
        std::optional<std::vector<c::CatalogTablePartition>>{std::vector<c::CatalogTablePartition>{}});
    check(!absent->fast_equals(*empty) && absent->to_json().find("\"prunedPartitions\":null") != std::string::npos &&
        empty->to_json().find("\"prunedPartitions\":[]") != std::string::npos, "absent pruning differs from present empty pruning");
    rejects([&] { absent->compute_stats({}); }, "Table stats must be specified");
    check(relation->simple_string(0) == "HiveTableRelation [... 4 more fields]" &&
        relation->simple_string(1).find("... 3 more fields") != std::string::npos,
        "Hive maxFields truncates outer metadata as well as individual column/partition sequences");
    rejects([&] { make<c::HiveTableRelation>(description_metadata(c::TableIdentifier("unqualified")), Attrs{data}, Attrs{}); }, "database-qualified");
    rejects([&] { make<c::HiveTableRelation>(table, Attrs{data->with_name("wrong")}, Attrs{partition}); }, "schema-typed");
    rejects([&] { make<c::HiveTableRelation>(table, Attrs{data}, Attrs{}); }, "arity mismatch");
    rejects([&] { make<c::HiveTableRelation>(table, Attrs{data->with_name("wrong")}, Attrs{}); }, "arity mismatch");
    auto wide_table = description_metadata(); wide_table.schema.fields.clear();
    Attrs wide;
    for (int i = 0; i < 27; ++i) {
        const auto name = "hive_column_" + std::to_string(i);
        wide_table.schema.fields.push_back({name, d::LogicalType::INTEGER, true, {}, {}});
        wide.push_back(make<c::AttributeReference>(name, d::LogicalType::INTEGER));
    }
    const auto wide_relation = make<c::HiveTableRelation>(wide_table, wide, Attrs{});
    check(wide_relation->as_code().find(wide.back()->as_code()) != std::string::npos &&
        wide_relation->to_json().find(wide.back()->to_json()) != std::string::npos,
        "Hive complete diagnostics retain columns beyond the human display limit");
    const auto original_conf = lemo::sql::internal::SQLConf::get();
    const auto conf = original_conf->clone();
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        conf->set_conf_string("spark.sql.caseSensitive", "false");
        check(make<c::HiveTableRelation>(table, Attrs{data->with_name("COLUMN")}, Attrs{partition->with_name("PARTITION")})->resolved(),
            "Hive schema validation follows current source case-insensitive names and ignores slot nullability");
        conf->set_conf_string("spark.sql.caseSensitive", "true");
        rejects([&] { make<c::HiveTableRelation>(table, Attrs{data->with_name("COLUMN")}, Attrs{partition}); }, "schema-typed");
        auto nested_table = description_metadata();
        const auto source_type = d::LogicalType::STRUCT({{"item", d::LogicalType::INTEGER}});
        const auto target_type = d::LogicalType::STRUCT({{"ITEM", d::LogicalType::INTEGER}});
        nested_table.schema.fields = {{"column", source_type, false, {}, {}}};
        const auto nested = make<c::AttributeReference>("column", target_type, true);
        rejects([&] { make<c::HiveTableRelation>(nested_table, Attrs{nested}, Attrs{}); }, "schema-typed");
        conf->set_conf_string("spark.sql.caseSensitive", "false");
        check(make<c::HiveTableRelation>(nested_table, Attrs{nested}, Attrs{})->resolved(), "Hive nested name comparison follows the same resolver");
        const auto wrong_nested = make<c::AttributeReference>("column", d::LogicalType::STRUCT({{"item", d::LogicalType::BIGINT}}));
        rejects([&] { make<c::HiveTableRelation>(nested_table, Attrs{wrong_nested}, Attrs{}); }, "schema-typed");
        table.stats = c::CatalogStatistics{512, {}, {}};
        check(make<c::HiveTableRelation>(table, Attrs{data}, Attrs{partition}, std::optional<c::Statistics>{fallback})->compute_stats({}).size_in_bytes == 512,
            "catalog statistics take precedence over fallback tableStats");
        conf->set_conf_string("spark.sql.maxMetadataStringLength", "8");
        const auto short_text = relation->simple_string(25);
        check(short_text.find("Data Cols: [colu...") != std::string::npos && short_text.find("Partition Cols: [part...") != std::string::npos,
            "Hive abbreviates individual metadata values under the current SQLConf");
        auto unicode_table = description_metadata();
        unicode_table.schema.fields = {{"汉字汉字汉字", d::LogicalType::INTEGER, true, {}, {}}};
        const auto unicode = make<c::HiveTableRelation>(unicode_table, Attrs{make<c::AttributeReference>("汉字汉字汉字", d::LogicalType::INTEGER)}, Attrs{});
        check(unicode->simple_string(25).find("Data Cols: [汉字汉字...") != std::string::npos,
            "Hive metadata abbreviation counts UTF-16 units rather than UTF-8 bytes");
        unicode_table.schema.fields[0].name = "aaa😀long";
        const auto split_surrogate = make<c::HiveTableRelation>(unicode_table, Attrs{make<c::AttributeReference>("aaa😀long", d::LogicalType::INTEGER)}, Attrs{});
        rejects([&] { split_surrogate->simple_string(25); }, "UTF-16 surrogate");
    });
    check(lemo::sql::internal::SQLConf::get() == original_conf,
        "Hive configuration scope restores the original SQLConf identity");
}

int main(){try{const auto conf=lemo::test::initialize_planner_conf();lemo::execution::PlanningHeapHost host;host.invoke([](c::PlanningOwnerAccess &){main_contracts();range_expression_description_contracts();hive_relation_description_contracts();resolution_and_metadata();statistics_and_constraints();unresolved_basic_nodes();remaining_small_descriptions();alter_table_property_descriptions();unresolved_catalog_descriptions();catalog_command_descriptions();control_command_descriptions();show_command_descriptions();time_travel_description();unresolved_identifier_description();function_command_descriptions();catalog_relation_descriptions();view_command_descriptions();describe_command_descriptions();expression_host_descriptions();existing_analysis_description_contracts();tvf_and_window_description_contracts();namespace_identifier_description_contracts();existing_catalog_command_description_contracts();cache_variable_description_contracts();basic_boundary_description_contracts();python_group_description_contracts();python_evaluation_description_contracts();scripting_leaf_description_contracts();serde_and_hint_description_contracts();resource_command_description_contracts();catalog_control_description_contracts();legacy_function_description_contracts();database_description_contracts();limit_domain_description_contracts();table_command_description_contracts();resolved_function_and_empty_contracts();boundary_placeholder_contracts();table_listing_description_contracts();partition_command_description_contracts();distribution_and_observation_contracts();configuration_and_json_description_contracts();cte_description_contracts();legacy_table_metadata_contracts();legacy_describe_contracts();directory_writer_description_contracts();filter_alias_description_contracts();create_sql_function_description_contracts();column_identity_description_contracts();legacy_column_schema_description_contracts();table_creation_description_contracts();ctas_description_contracts();data_source_create_table_contracts();insert_data_source_description_contracts();create_index_description_contracts();window_expand_description_contracts();column_definition_metadata_contracts();v2_table_specification_contracts();v2_create_table_description_contracts();v2_ctas_description_contracts();insert_into_statement_contracts();legacy_view_binding_contracts();legacy_analysis_view_contracts();create_temp_view_using_contracts();scripting_control_description_contracts();text_command_description_contracts();unresolved_data_source_description_contracts();v2_partition_description_contracts();merge_rows_description_contracts();lateral_asof_description_contracts();resolved_table_description_contracts();write_v2_description_contracts();python_group_diagnostic_contracts();inline_tvf_transpose_diagnostic_contracts();python_batch_map_contracts();object_mapping_description_contracts();object_group_description_contracts();r_object_description_contracts();procedure_description_contracts();existing_rdd_description_contracts(); v2_column_description_contracts(); cluster_by_description_contracts(); shape_description_contracts(); source_set_description_contracts();object_tail_description_contracts();typed_filter_source_contracts();append_columns_source_contracts();append_with_object_source_contracts();project_schema_description_contracts();project_nested_schema_contracts();cache_tail_description_contracts();v2_write_command_source_contracts();append_data_source_contracts();overwrite_expression_source_contracts();overwrite_dynamic_source_contracts();row_level_write_source_contracts();replace_data_source_contracts();rewrite_update_copy_on_write_contracts();rewrite_update_delta_contracts();rewrite_single_insert_merge_contracts();rewrite_group_merge_contracts();rewrite_delta_merge_contracts();write_delta_source_contracts();delete_from_table_source_contracts();delete_filters_source_contracts();update_table_source_contracts();merge_table_source_contracts(); metadata_resolution_origin_contracts();logical_relation_source_contracts();insert_hadoop_source_contracts();write_files_source_contracts();save_hive_description_contracts();});std::cout<<"Formal LogicalPlan contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
