#include "cspark/catalyst/plans/logical/object.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool b,const char *s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f){try{f();}catch(const std::exception &){return;}throw std::runtime_error("expected object plan contract rejection");}
// Schema-only fixture for the source's consumer+producer trait composition.
class ConsumerProducerFixture final : public ObjectProducingNode<ObjectConsumer> {
public:
    ConsumerProducerFixture(AttributePtr attr,Ptr child):ObjectProducingNode<ObjectConsumer>(std::move(child)),attr_(std::move(attr)){}
    AttributePtr output_obj_attr()const override{return attr_;}
    std::string node_name()const override{return "ConsumerProducerFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {attr_};}
    Ptr copy_with_expressions(Expressions e)const override{auto attr=std::dynamic_pointer_cast<const Attribute>(e.at(0));if(!attr)throw std::logic_error("fixture attribute");return std::make_shared<ConsumerProducerFixture>(attr,child());}
    Ptr copy_with_children(Children c)const override{return std::make_shared<ConsumerProducerFixture>(attr_,c.at(0));}
    bool same_parameters(const LogicalPlan &p)const override{return attr_->fast_equals(*static_cast<const ConsumerProducerFixture&>(p).attr_);}
    size_t parameter_hash()const override{return attr_->hash_code();}
private:const AttributePtr attr_;
};
void run(){
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER,false);
    auto b=std::make_shared<AttributeReference>("b",d::LogicalType::INTEGER);
    auto object=std::make_shared<AttributeReference>("obj",d::LogicalType::INTEGER,true,MetadataBuilder().put("object",true).build());
    auto leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto produced=std::make_shared<DeserializeToObject>(a,object,leaf);
    check(produced->resolved()&&produced->output().size()==1&&produced->output()[0]==object,"producer output is the declared object attribute");
    check(produced->produced_attributes().contains(*object)&&produced->produced_attributes().size()==1,"only object output is produced");
    check(produced->references().contains(*a)&&!produced->references().contains(*object)&&!produced->references().contains(*b),"producer references exclude its own output and retain deserializer input");
    check(produced->expressions().size()==2&&produced->expressions()[0]==a&&produced->expressions()[1]==object,"source deserializer/output Product field order");
    check(produced->schema().fields[0].metadata.contains("object"),"output schema retains declared metadata");
    const ObjectProducer *marker=dynamic_cast<const ObjectProducer*>(produced.get());
    check(marker&&dynamic_cast<const LogicalPlan*>(marker)==produced.get(),"producer composition retains one LogicalPlan identity");
    auto x=std::make_shared<Alias>(object,"x");
    auto flag=std::make_shared<Alias>(std::make_shared<IsNotNull>(object),"flag");
    auto consumed=std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{x,flag},produced);
    check(consumed->input_obj_attr()==object&&consumed->output().size()==2&&consumed->output()[0]->expr_id()==x->expr_id()&&consumed->output()[1]->expr_id()==flag->expr_id(),"consumer takes one object and emits serializer attributes in order");
    check(consumed->produced_attributes().empty(),"serializer retains default producedAttributes rather than producer semantics");
    check(consumed->references()==produced->output_set()&&consumed->missing_input().empty(),"ReferenceAllColumns owns consumer input references");
    auto no_serializer=std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{},produced);
    check(no_serializer->output().empty()&&no_serializer->references().contains(*object),"empty serializer still references input object");
    auto constant=std::make_shared<Alias>(std::make_shared<Literal>(d::Value(1)),"constant");
    check(std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{constant},produced)->references().contains(*object),"constant-only serializer still has all-column references");
    rejects([&]{std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{},leaf);});
    auto empty=std::make_shared<LocalRelation>(LogicalPlan::Attributes{});
    rejects([&]{std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{},empty);});
    rejects([&]{consumed->with_new_children({leaf});});
    auto unresolved=std::make_shared<DeserializeToObject>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"missing"}),object,leaf);
    check(!unresolved->resolved()&&unresolved->output()[0]==object,"unresolved deserializer retains declared output shape");
    check(!std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{x},unresolved)->resolved(),"consumer resolution still depends on child");
    auto rewritten=std::dynamic_pointer_cast<const DeserializeToObject>(produced->map_expressions([&](const Expression::Ptr&e){return e==a?b:e;}));
    check(rewritten&&rewritten->deserializer()==b&&rewritten->output_obj_attr()==object&&rewritten->references().contains(*b),"deserializer rewrite preserves output and rebuilds reference cache");
    rejects([&]{produced->map_expressions([&](const Expression::Ptr&e)->Expression::Ptr{return e==object?std::make_shared<Literal>(d::Value(1)):e;});});
    auto renamed=std::dynamic_pointer_cast<const SerializeFromObject>(consumed->map_expressions([&](const Expression::Ptr&e)->Expression::Ptr{return e==x?x->with_name("renamed"):e;}));
    check(renamed&&renamed->serializer()[0]->name()=="renamed"&&renamed->serializer()[1]==flag,"serializer rewrite retains named-expression fields and order");
    rejects([&]{consumed->map_expressions([](const Expression::Ptr&)->Expression::Ptr{return std::make_shared<Literal>(d::Value(1));});});
    auto copied=produced->clone();
    check(copied!=produced&&copied->fast_equals(*produced)&&copied->hash_code()==produced->hash_code(),"producer clone/hash");
    auto consumed_clone=consumed->clone();
    check(consumed_clone!=consumed&&consumed_clone->fast_equals(*consumed)&&consumed_clone->hash_code()==consumed->hash_code(),"consumer clone/hash");
    check(produced->tree_pattern_bits().contains_pattern(TreePattern::DESERIALIZE_TO_OBJECT)&&consumed->tree_pattern_bits().contains_pattern(TreePattern::SERIALIZE_FROM_OBJECT),"concrete intrinsic patterns");
    auto fresh=object->new_instance()->to_attribute();
    auto composite=std::make_shared<ConsumerProducerFixture>(fresh,produced);
    check(dynamic_cast<const ObjectProducer*>(composite.get())&&dynamic_cast<const ObjectConsumer*>(composite.get())&&composite->output()[0]==fresh&&composite->input_obj_attr()==object,"source producer+consumer composition remains typed");
    check(composite->references().contains(*object)&&composite->produced_attributes().contains(*fresh),"composed reference and production responsibilities remain separate");
    rejects([&]{std::make_shared<ConsumerProducerFixture>(fresh,leaf);});
    check(produced->to_json().find("outputObjAttr")!=std::string::npos&&consumed->to_json().find("serializer")!=std::string::npos,"diagnostic JSON exposes constructor fields");
    auto changed=std::dynamic_pointer_cast<const DeserializeToObject>(produced->with_new_children({empty}));
    check(changed->child()==empty&&changed->deserializer()==a&&changed->output_obj_attr()==object,"producer child replacement preserves constructor fields without inferring or adding input columns");
}
}
int main(){try{run();std::cout<<"Object plan schema contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
