#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/common/exception.hpp>
#include <iostream>

namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected error: "+s);}
class Source final:public c::LeafNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs))}};}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
    Attrs output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Attrs metadata_output()const override{return output();}
    std::optional<int64_t>max_rows()const override{return 30;}
    std::optional<int64_t>max_rows_per_partition()const override{return 6;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{
        c::ColumnStat stat;stat.distinct_count=c::BigInt(3);return c::Statistics(500,30,c::AttributeMap<c::ColumnStat>({{output()[0],stat}}),true);
    }
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{return o.propagate_distinct_keys_enabled?c::DistinctKeys{c::ExpressionSet({output()[0]})}:c::DistinctKeys{};}
    std::string node_name()const override{return "SortSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return planning_node<Source>(output());}
    bool same_parameters(const c::LogicalPlan&p)const override{return output()[0]->fast_equals(*static_cast<const Source&>(p).output()[0]);}
    size_t parameter_hash()const override{return output()[0]->hash_code();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return c::ExpressionSet({output()[0]});}
private:c::PlanningFields<Stored> fields_;
};
class Hint final:public c::SortHint {
    struct GCArgs{};friend struct c::NodeFactory<Hint>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {};}
public:Hint(c::PlanningOwnerAccess &access,GCArgs &&)noexcept:SortHint(access){}
};
void native_binding(){
    d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const std::vector<d::LogicalType> types{
        d::LogicalType::BOOLEAN,d::LogicalType::INTEGER,d::LogicalType::HUGEINT,d::LogicalType::DECIMAL(38,8),d::LogicalType::DOUBLE,d::LogicalType::INTERVAL,
        d::LogicalType::VARCHAR_COLLATION("nocase"),d::LogicalType::BLOB,d::LogicalType::LIST(d::LogicalType::INTEGER),
        d::LogicalType::ARRAY(d::LogicalType::VARCHAR,3),d::LogicalType::STRUCT({{"s",d::LogicalType::LIST(d::LogicalType::INTEGER)}}),
        d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)};
    for(const auto&type:types){
        auto attribute=planning_node<c::AttributeReference>("k",type);
        auto original=planning_node<c::SortOrder>(attribute,c::SortDirection::ascending());
        auto bound=compiler.bind_order(original);
        check(bound->resolved()&&bound->binding_matches_input()&&!original->resolved(),"native kernel capability facts resolve a fresh immutable SortOrder");
        check(bound->clone()->fast_equals(*bound)&&bound->clone()->hash_code()==bound->hash_code(),"binding facts survive clone and structural hashing");
    }
    auto literal=planning_node<c::Literal>(d::Value::INTEGER(7));
    auto bound=compiler.bind_order(planning_node<c::SortOrder>(literal,c::SortDirection::descending()));
    check(compiler.compile_order(*bound).type==d::OrderType::DESCENDING,"bound literal key can be prepared for native execution");
    rejects([&]{compiler.compile_order(*planning_node<c::SortOrder>(literal,c::SortDirection::ascending()));},"capability binding");
    auto rewritten=bound->with_new_children({planning_node<c::Literal>(d::Value("changed type"))});
    check(!rewritten->resolved(),"primary type rewrite invalidates old capability facts");
    check(compiler.bind_order(planning_cast<const c::SortOrder>(rewritten))->resolved(),"rewritten key can be rebound through native service");
    auto bad=planning_node<c::AttributeReference>("bad",d::LogicalType::VARCHAR_COLLATION("no_such_collation"));
    rejects([&]{compiler.bind_order(planning_node<c::SortOrder>(bad,c::SortDirection::ascending()));},"Collation");
    for(const auto&type:std::vector<d::LogicalType>{d::LogicalType::ANY,d::LogicalType::LIST(d::LogicalType::ANY)}){
        bool rejected=false;try{compiler.bind_order(planning_node<c::SortOrder>(planning_node<c::AttributeReference>("bad",type),c::SortDirection::ascending()));}catch(const d::Exception&){rejected=true;}
        check(rejected,"native backend rejects unsupported unresolved types including nested children");
    }
    auto invalid=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("not a number")),d::LogicalType::INTEGER));
    check(compiler.bind_order(planning_node<c::SortOrder>(invalid,c::SortDirection::ascending()))->resolved(),"type-only capability binding does not evaluate a throwing child constant");
}
void logical_sort(){
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN);auto source=planning_node<Source>(Attrs{a});
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({a}));
    auto order=compiler.bind_order(planning_node<c::SortOrder>(a,c::SortDirection::descending(),c::NullOrdering::nulls_first()));
    auto hint=planning_node<Hint>();auto global=planning_node<c::Sort>(c::SortOrder::Ordering{order},true,source,hint);
    auto local=planning_node<c::Sort>(c::SortOrder::Ordering{order},false,source);
    check(global->resolved()&&global->same_output(*source)&&global->metadata_output()==source->metadata_output(),"Sort resolves only with bound ordering and preserves output metadata");
    check(global->max_rows()==30&&global->max_rows_per_partition()==30&&local->max_rows_per_partition()==6,"global and local Sort preserve different source row bounds");
    check(global->output_ordering()==c::SortOrder::Ordering({order})&&global->has_own_pattern(c::TreePattern::SORT),"Sort exposes exact explicit ordering and intrinsic pattern");
    check(global->distinct_keys({})==source->distinct_keys({})&&global->constraints({}).contains(a),"Sort preserves unique-key and constraint guarantees");
    for(bool cbo:{false,true})check(planning_node<c::Sort>(c::SortOrder::Ordering{order},true,source)->stats({cbo})==source->stats({cbo}),"Sort statistics preserve bytes rows columns and runtime marker under both visitors");
    auto clone=planning_cast<const c::Sort>(global->clone());check(clone->fast_equals(*global)&&clone->hint()==hint,"Sort clone retains explicit ordering global flag and hint");
    check(planning_cast<const c::Sort>(global->canonicalized())->hint()==hint,"Sort canonicalization retains hint unlike Join");
    auto unbound=planning_node<c::SortOrder>(a,c::SortDirection::ascending());
    check(!planning_node<c::Sort>(c::SortOrder::Ordering{unbound},false,source)->resolved(),"unbound SortOrder cannot bypass logical resolution");
    check(planning_node<c::Sort>(c::SortOrder::Ordering{},false,source)->resolved(),"source empty ordering remains valid");
    auto projection=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(a,"renamed")},global);
    check(projection->output_ordering()[0]->resolved(),"alias-aware ordering projection retains matching native type proof");
    rejects([&]{global->transform_expressions([](const Expr&e)->std::optional<Expr>{if(dynamic_cast<const c::SortOrder*>(&*e))return c::Literal::true_literal();return {};});},"Sort requires SortOrder");
}
}

TEST(CatalystSort, NativeBinding) {
    lemo::test::physical::owner_run([] {
        native_binding();
    });
}

TEST(CatalystSort, LogicalSort) {
    lemo::test::physical::owner_run([] {
        logical_sort();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
