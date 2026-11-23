#include "cspark/catalyst/plans/logical/script_transformation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Source final:public c::LeafNode{
public:
    Source(Attributes output,c::Statistics stats):output_(std::move(output)),stats_(std::move(stats)){}
    Attributes output()const override{return output_;}c::Statistics stats(const c::StatisticsOptions &)const override{return stats_;}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions &)const override{return {c::ExpressionSet(c::Expression::Children(output_.begin(),output_.end()))};}
    std::string node_name()const override{return "ScriptStatsFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(output_,stats_);}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{const auto &source=static_cast<const Source &>(other);return output_==source.output_&&stats_==source.stats_;}size_t parameter_hash()const override{return output_.size();}
private:const Attributes output_;const c::Statistics stats_;
};
void run(){
    auto a=std::make_shared<c::AttributeReference>("input",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("other",d::LogicalType::INTEGER),z=std::make_shared<c::AttributeReference>("output",d::LogicalType::VARCHAR);
    auto source=std::make_shared<Source>(c::LogicalPlan::Attributes{a,b},c::Statistics(123,c::BigInt(7),{},true));
    c::ScriptInputOutputSchema schema;schema.input_row_format={{"k","v"},{"k","duplicate"}};schema.output_row_format={{"escape","\"\n"}};
    schema.input_serde_class="input.Class";schema.output_serde_class="";schema.input_serde_props={{"p","1"},{"p","2"}};schema.output_serde_props={{"q","3"}};
    schema.record_reader_class="reader";schema.record_writer_class="writer";schema.schema_less=true;
    auto plan=std::make_shared<c::ScriptTransformation>("descriptor-only",c::LogicalPlan::Attributes{z},source,schema);
    check(plan->output()==c::LogicalPlan::Attributes{z}&&plan->expressions()==c::Expression::Children{z},"source output Attribute Product fields participate in expression traversal");
    check(plan->references()==source->output_set()&&!plan->references().contains(*z),"ReferenceAllColumns uses complete inputSet, not declared script output");
    check(dynamic_cast<const c::detail::ReferenceAllColumnsMarker *>(plan.get())&&plan->resolved(),"source trait composition and generic resolution");
    auto clone=plan->clone();check(clone->fast_equals(*plan)&&clone->hash_code()==plan->hash_code(),"script/schema/output/child clone structural identity");
    auto fresh=z->with_name("changed");auto changed=std::dynamic_pointer_cast<const c::ScriptTransformation>(plan->map_expressions([&](const c::Expression::Ptr &)->c::Expression::Ptr{return fresh;}));
    check(changed&&changed->output()[0]==fresh&&!changed->fast_equals(*plan)&&changed->references()==plan->references(),"script output rewrites are retained without altering input references");
    auto parent=std::make_shared<c::ScriptTransformation>("parent",c::LogicalPlan::Attributes{z},plan,schema);
    check(parent->map_children([&](const c::LogicalPlan::Ptr &){return changed;})->children()[0]==changed,"parent retains script output identity changes");
    std::vector<c::ScriptInputOutputSchema> variants(9,schema);
    variants[0].input_row_format.push_back({"new","value"});variants[1].output_row_format.clear();variants[2].input_serde_class.reset();variants[3].output_serde_class.reset();
    variants[4].input_serde_props[0].second="changed";variants[5].output_serde_props[0].second="changed";variants[6].record_reader_class.reset();variants[7].record_writer_class.reset();variants[8].schema_less=false;
    for(const auto &variant:variants)check(!(schema==variant)&&!plan->fast_equals(*std::make_shared<c::ScriptTransformation>(plan->script(),plan->output(),source,variant)),"every schema field participates in node structural identity");
    auto reordered=schema;std::reverse(reordered.input_row_format.begin(),reordered.input_row_format.end());check(!(reordered==schema),"schema properties preserve order and duplicate keys");
    auto json=schema.to_json();check(json.find("\\u000a")!=std::string::npos&&json.find("\\\"")!=std::string::npos&&json.find("schemaLess\":true")!=std::string::npos,"schema diagnostic JSON escapes metadata strings");
    check(plan->to_json().find("inputSerdeProps")!=std::string::npos,"script diagnostics contain complete schema metadata");
    for(const auto &stat:std::vector<c::Statistics>{c::Statistics(123,c::BigInt(7)),c::Statistics(0,c::BigInt(3)),c::Statistics(100,c::BigInt(0)),c::Statistics(111)}){
        for(bool cbo:{false,true}){
            auto child=std::make_shared<Source>(c::LogicalPlan::Attributes{a},stat);auto node=std::make_shared<c::ScriptTransformation>("not-executed",c::LogicalPlan::Attributes{z},child,schema);
            c::StatisticsOptions options;options.cbo_enabled=cbo;auto actual=node->stats(options);
            check(actual.size_in_bytes==(stat.size_in_bytes>0?stat.size_in_bytes:c::BigInt(1))&&actual.attribute_stats.size()==0&&!actual.is_runtime,"script default statistics size/metadata source branch");
            std::optional<c::BigInt> rows;if(cbo&&stat.row_count)rows=*stat.row_count>0?*stat.row_count:c::BigInt(1);
            check(actual.row_count==rows&&node->distinct_keys({}).empty(),"basic script known-zero product and empty distinct keys remain distinct from size-only fallback");
        }
    }
}
}
int main(){try{run();std::cout<<"ScriptTransformation/schema source description and visitor contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
