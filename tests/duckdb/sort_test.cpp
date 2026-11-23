#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/common/exception.hpp>
#include <iostream>

namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected error: "+s);}
class Source final:public c::LeafNode {
public:
    explicit Source(Attrs attrs):attrs_(std::move(attrs)){}
    Attrs output()const override{return attrs_;}
    Attrs metadata_output()const override{return attrs_;}
    std::optional<int64_t>max_rows()const override{return 30;}
    std::optional<int64_t>max_rows_per_partition()const override{return 6;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{
        c::ColumnStat stat;stat.distinct_count=c::BigInt(3);return c::Statistics(500,30,c::AttributeMap<c::ColumnStat>({{attrs_[0],stat}}),true);
    }
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{return o.propagate_distinct_keys_enabled?c::DistinctKeys{c::ExpressionSet({attrs_[0]})}:c::DistinctKeys{};}
    std::string node_name()const override{return "SortSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(attrs_);}
    bool same_parameters(const c::LogicalPlan&p)const override{return attrs_[0]->fast_equals(*static_cast<const Source&>(p).attrs_[0]);}
    size_t parameter_hash()const override{return attrs_[0]->hash_code();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return c::ExpressionSet({attrs_[0]});}
private:const Attrs attrs_;
};
struct Hint final:c::SortHint{};
void native_binding(){
    d::DuckDB database(nullptr);d::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const std::vector<d::LogicalType> types{
        d::LogicalType::BOOLEAN,d::LogicalType::INTEGER,d::LogicalType::HUGEINT,d::LogicalType::DECIMAL(38,8),d::LogicalType::DOUBLE,d::LogicalType::INTERVAL,
        d::LogicalType::VARCHAR_COLLATION("nocase"),d::LogicalType::BLOB,d::LogicalType::LIST(d::LogicalType::INTEGER),
        d::LogicalType::ARRAY(d::LogicalType::VARCHAR,3),d::LogicalType::STRUCT({{"s",d::LogicalType::LIST(d::LogicalType::INTEGER)}}),
        d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)};
    for(const auto&type:types){
        auto attribute=std::make_shared<c::AttributeReference>("k",type);
        auto original=std::make_shared<c::SortOrder>(attribute,c::SortDirection::ascending());
        auto bound=compiler.bind_order(original);
        check(bound->resolved()&&bound->binding_matches_input()&&!original->resolved(),"native kernel capability facts resolve a fresh immutable SortOrder");
        check(bound->clone()->fast_equals(*bound)&&bound->clone()->hash_code()==bound->hash_code(),"binding facts survive clone and structural hashing");
    }
    auto literal=std::make_shared<c::Literal>(d::Value::INTEGER(7));
    auto bound=compiler.bind_order(std::make_shared<c::SortOrder>(literal,c::SortDirection::descending()));
    check(compiler.compile_order(*bound).type==d::OrderType::DESCENDING,"bound literal key can be prepared for native execution");
    rejects([&]{compiler.compile_order(c::SortOrder(literal,c::SortDirection::ascending()));},"capability binding");
    auto rewritten=bound->with_new_children({std::make_shared<c::Literal>(d::Value("changed type"))});
    check(!rewritten->resolved(),"primary type rewrite invalidates old capability facts");
    check(compiler.bind_order(std::static_pointer_cast<const c::SortOrder>(rewritten))->resolved(),"rewritten key can be rebound through native service");
    auto bad=std::make_shared<c::AttributeReference>("bad",d::LogicalType::VARCHAR_COLLATION("no_such_collation"));
    rejects([&]{compiler.bind_order(std::make_shared<c::SortOrder>(bad,c::SortDirection::ascending()));},"Collation");
    for(const auto&type:std::vector<d::LogicalType>{d::LogicalType::ANY,d::LogicalType::LIST(d::LogicalType::ANY)}){
        bool rejected=false;try{compiler.bind_order(std::make_shared<c::SortOrder>(std::make_shared<c::AttributeReference>("bad",type),c::SortDirection::ascending()));}catch(const d::Exception&){rejected=true;}
        check(rejected,"native backend rejects unsupported unresolved types including nested children");
    }
    auto invalid=compiler.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::Literal>(d::Value("not a number")),d::LogicalType::INTEGER));
    check(compiler.bind_order(std::make_shared<c::SortOrder>(invalid,c::SortDirection::ascending()))->resolved(),"type-only capability binding does not evaluate a throwing child constant");
}
void logical_sort(){
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN);auto source=std::make_shared<Source>(Attrs{a});
    cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({a}));
    auto order=compiler.bind_order(std::make_shared<c::SortOrder>(a,c::SortDirection::descending(),c::NullOrdering::nulls_first()));
    auto hint=std::make_shared<Hint>();auto global=std::make_shared<c::Sort>(c::SortOrder::Ordering{order},true,source,hint);
    auto local=std::make_shared<c::Sort>(c::SortOrder::Ordering{order},false,source);
    check(global->resolved()&&global->same_output(*source)&&global->metadata_output()==source->metadata_output(),"Sort resolves only with bound ordering and preserves output metadata");
    check(global->max_rows()==30&&global->max_rows_per_partition()==30&&local->max_rows_per_partition()==6,"global and local Sort preserve different source row bounds");
    check(global->output_ordering()==c::SortOrder::Ordering({order})&&global->has_own_pattern(c::TreePattern::SORT),"Sort exposes exact explicit ordering and intrinsic pattern");
    check(global->distinct_keys({})==source->distinct_keys({})&&global->constraints({}).contains(a),"Sort preserves unique-key and constraint guarantees");
    for(bool cbo:{false,true})check(std::make_shared<c::Sort>(c::SortOrder::Ordering{order},true,source)->stats({cbo})==source->stats({cbo}),"Sort statistics preserve bytes rows columns and runtime marker under both visitors");
    auto clone=std::static_pointer_cast<const c::Sort>(global->clone());check(clone->fast_equals(*global)&&clone->hint()==hint,"Sort clone retains explicit ordering global flag and hint");
    check(std::static_pointer_cast<const c::Sort>(global->canonicalized())->hint()==hint,"Sort canonicalization retains hint unlike Join");
    auto unbound=std::make_shared<c::SortOrder>(a,c::SortDirection::ascending());
    check(!std::make_shared<c::Sort>(c::SortOrder::Ordering{unbound},false,source)->resolved(),"unbound SortOrder cannot bypass logical resolution");
    check(std::make_shared<c::Sort>(c::SortOrder::Ordering{},false,source)->resolved(),"source empty ordering remains valid");
    auto projection=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(a,"renamed")},global);
    check(projection->output_ordering()[0]->resolved(),"alias-aware ordering projection retains matching native type proof");
    rejects([&]{global->transform_expressions([](const Expr&e)->std::optional<Expr>{if(dynamic_cast<const c::SortOrder*>(e.get()))return c::Literal::true_literal();return {};});},"Sort requires SortOrder");
}
}
int main(){try{native_binding();logical_sort();std::cout<<"Sort native and logical contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
