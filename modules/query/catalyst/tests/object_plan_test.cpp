#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool b,const char *s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f){try{f();}catch(const std::exception &){return;}throw std::runtime_error("expected object plan contract rejection");}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
// Schema-only fixture for the source's consumer+producer trait composition.
class ConsumerProducerFixture final:public ObjectProducingNode<ObjectConsumer> {
    struct GCArgs{PreparedOrigin origin;ObjectConsumer::PreparedChildren children;std::tuple<cppgc::Member<const Attribute>>fields;};friend struct NodeFactory<ConsumerProducerFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr attr,Ptr child){return {capture_origin(),prepare_children(access,{child}),{access.member(attr)}};}
public:
    ConsumerProducerFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ObjectProducingNode<ObjectConsumer>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ObjectProducingNode<ObjectConsumer>::Trace(v);fields_.Trace(v);}
    AttributePtr output_obj_attr()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    std::string node_name()const override{return "ConsumerProducerFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {output_obj_attr()};}
    Ptr copy_with_expressions(Expressions e)const override{auto attr=cast<const Attribute>(e.at(0));if(!attr)throw std::logic_error("fixture attribute");return make<ConsumerProducerFixture>(attr,child());}
    Ptr copy_with_children(Children c)const override{return make<ConsumerProducerFixture>(output_obj_attr(),c.at(0));}
    bool same_parameters(const LogicalPlan &p)const override{return output_obj_attr()->fast_equals(*static_cast<const ConsumerProducerFixture&>(p).output_obj_attr());}
    size_t parameter_hash()const override{return output_obj_attr()->hash_code();}
private:PlanningFields<cppgc::Member<const Attribute>>fields_;
};
// Metadata-only fixtures. Neither role exposes an object encoder or row evaluator.
class PrimitiveClassFixture final : public ObjectClassDescription {
    struct GCArgs { bool primitive; bool fail; };
    friend struct NodeFactory<PrimitiveClassFixture>;
    static GCArgs prepare(PlanningOwnerAccess &, bool primitive, bool fail = false) { return {primitive, fail}; }
public:
    PrimitiveClassFixture(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ObjectClassDescription(access), primitive_(args.primitive), fail_(args.fail) {}
    bool is_primitive() const override {
        if (fail_) throw std::logic_error("primitive class metadata unavailable");
        return primitive_;
    }
private:
    const bool primitive_, fail_;
};
class EncoderMetadataFixture final : public ObjectEncoderPlan {
    using Fields = PlanningFields<cppgc::Member<const Expression>, cppgc::Member<const ObjectClassDescription>, bool, int, int>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<EncoderMetadataFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr expression,
                          PlanningBorrow<const ObjectClassDescription> cls, bool fail_class_lookup = false) {
        return {Fields(std::make_tuple(access.member(expression), access.member(cls), fail_class_lookup, 0, 0))};
    }
public:
    EncoderMetadataFixture(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ObjectEncoderPlan(access), fields_(std::move(args.fields)) {}
    Expression::Ptr deserializer() const override { ++fields_.get<3>(); return CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const ObjectClassDescription> runtime_class() const override {
        ++fields_.get<4>();
        if (fields_.get<2>()) throw std::logic_error("encoder runtime class lookup failed");
        return CurrentAccess::get().local(fields_.get<1>());
    }
    std::vector<NamedExpressionPtr> named_expressions() const override { throw std::logic_error("deserialize must not request serializer AST"); }
    const PlanSchema &schema() const override { throw std::logic_error("deserialize must not request encoder schema"); }
    int deserializer_reads() const { return fields_.get<3>(); }
    int class_reads() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *v) const override { ObjectEncoderPlan::Trace(v); fields_.Trace(v); }
private:
    mutable Fields fields_;
};
void deserializer_factory_contracts() {
    auto access = CurrentAccess::get();
    const auto expect = [](auto action, const std::string &message) {
        try { action(); }
        catch (const std::exception &error) { check(std::string(error.what()).find(message) != std::string::npos, "factory failure preserves the source observation/error order"); return; }
        throw std::runtime_error("expected deserializer factory rejection: " + message);
    };
    const auto primitive = make<PrimitiveClassFixture>(true);
    const auto boxed = make<PrimitiveClassFixture>(false);
    const auto input = make<AttributeReference>("input", d::LogicalType::INTEGER, true,
        MetadataBuilder().put("not_inherited", true).build());
    const auto encoder = make<EncoderMetadataFixture>(input, primitive);
    const auto output = object_plan_description::generate_object_attribute(access, encoder);
    check(output->name() == "obj" && !output->nullable() && output->data_type() == input->data_type() && output->metadata().empty() && output->qualifier().empty() &&
        output->expr_id() != input->expr_id() && encoder->deserializer_reads() == 1 && encoder->class_reads() == 1,
        "CatalystSerde reads each source metadata role once, creates a fresh obj and derives NULL facts from class rather than deserializer");
    const auto boxed_encoder = make<EncoderMetadataFixture>(make<Literal>(d::Value::INTEGER(1)), boxed);
    check(object_plan_description::generate_object_attribute(access, boxed_encoder)->nullable(), "a nonprimitive class remains nullable even with a nonnullable deserializer");
    const auto structure = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto facts = TypeAnnotations::struct_type(structure, {{"field", d::LogicalType::INTEGER, false, MetadataBuilder().put("nested", true).build()}});
    const auto complex = make<AttributeReference>("nested_input", structure, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    const auto annotated_encoder = make<EncoderMetadataFixture>(complex, boxed);
    const auto annotated_output = object_plan_description::generate_object_attribute(access, annotated_encoder);
    check(same_type_annotations(annotated_output->type_annotations(), facts), "native object attribute retains actual nested annotations as a bounded type adaptation");
    const auto pending = make<UnresolvedDeserializer>(input);
    const auto pending_encoder = make<EncoderMetadataFixture>(pending, boxed, true);
    expect([&] { (void)object_plan_description::generate_object_attribute(access, pending_encoder); }, "unresolved deserializer: dataType");
    check(pending_encoder->deserializer_reads() == 1 && pending_encoder->class_reads() == 0, "unavailable source type fails before any runtimeClass observation");
    const auto failing_class = make<EncoderMetadataFixture>(input, boxed, true);
    expect([&] { (void)object_plan_description::generate_object_attribute(access, failing_class); }, "encoder runtime class lookup failed");
    const auto unknown_primitive = make<EncoderMetadataFixture>(input, make<PrimitiveClassFixture>(false, true));
    expect([&] { (void)object_plan_description::generate_object_attribute(access, unknown_primitive); }, "primitive class metadata unavailable");
    const auto missing_expression = make<EncoderMetadataFixture>(Expression::Ptr{}, boxed, true);
    expect([&] { (void)object_plan_description::generate_object_attribute(access, missing_expression); }, "missing object encoder deserializer");
    check(missing_expression->class_reads() == 0, "missing deserializer does not invoke a later class metadata observation");
    const auto missing_class = make<EncoderMetadataFixture>(input, PlanningBorrow<const ObjectClassDescription>{});
    expect([&] { (void)object_plan_description::generate_object_attribute(access, missing_class); }, "missing object encoder runtime class");
    expect([&] { (void)object_plan_description::generate_object_attribute(access, {}); }, "missing object encoder plan metadata");
    const auto child = make<LocalRelation>(LogicalPlan::Attributes{input, complex});
    const auto factory_encoder = make<EncoderMetadataFixture>(input, primitive);
    const auto deserialized = cast<const DeserializeToObject>(object_plan_description::deserialize(access, child, factory_encoder));
    const auto unresolved = cast<const UnresolvedDeserializer>(deserialized->deserializer());
    check(deserialized->child() == child && unresolved && unresolved->deserializer() == input && unresolved->input_attributes().empty() &&
        !deserialized->resolved() && deserialized->output_obj_attr()->name() == "obj" && !deserialized->output_obj_attr()->nullable() &&
        factory_encoder->deserializer_reads() == 2 && factory_encoder->class_reads() == 1,
        "source deserialize factory wraps the encoder AST with default bindings, then independently generates the declared output attribute");
}
// The serialize companion only needs namedExpressions; other Encoder roles are unavailable.
class SerializerEncoderFixture final : public ObjectEncoderPlan {
    using Stored = std::vector<cppgc::Member<const NamedExpression>>;
    using Fields = PlanningFields<Stored, bool, int>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<SerializerEncoderFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<NamedExpressionPtr> expressions, bool fail = false) {
        Stored stored;
        for (const auto &expression : expressions) stored.push_back(access.member(expression));
        return {Fields(std::make_tuple(std::move(stored), fail, 0))};
    }
public:
    SerializerEncoderFixture(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ObjectEncoderPlan(access), fields_(std::move(args.fields)) {}
    std::vector<NamedExpressionPtr> named_expressions() const override {
        ++fields_.get<2>();
        if (fields_.get<1>()) throw std::logic_error("serializer metadata unavailable");
        auto access = CurrentAccess::get();
        return FieldRead<Stored>::read(access, fields_.get<0>());
    }
    Expression::Ptr deserializer() const override { throw std::logic_error("serialize must not request a deserializer"); }
    PlanningBorrow<const ObjectClassDescription> runtime_class() const override { throw std::logic_error("serialize must not request a class"); }
    const PlanSchema &schema() const override { throw std::logic_error("serialize must not request a schema"); }
    int reads() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *v) const override { ObjectEncoderPlan::Trace(v); fields_.Trace(v); }
private:
    mutable Fields fields_;
};
void serializer_source_contracts() {
    auto access = CurrentAccess::get();
    const auto input = make<AttributeReference>("object_source", d::LogicalType::INTEGER, false);
    const auto child = make<LocalRelation>(LogicalPlan::Attributes{input});
    const auto metadata = MetadataBuilder{}.put("serializer_metadata", std::string("retained")).build();
    const auto first = make<Alias>(input, "first", ExprId::new_expr_id(), std::vector<std::string>{"qualified"}, std::optional<Metadata>(metadata));
    const auto second = make<Alias>(make<Literal>(d::Value::INTEGER(7)), "second");
    const SerializeFromObject::Serializer expressions{second, first, second};
    const auto encoder = make<SerializerEncoderFixture>(expressions);
    const auto plan = cast<const SerializeFromObject>(object_plan_description::serialize(access, child, encoder));
    const auto output = plan->output();
    check(encoder->reads() == 1 && plan->child() == child && plan->input_obj_attr() == input && plan->serializer() == expressions &&
        plan->expressions().to_vector() == Expression::Children({second, first, second}) && output.size() == 3 &&
        output[0]->expr_id() == second->expr_id() && output[1]->expr_id() == first->expr_id() && output[2]->expr_id() == second->expr_id() &&
        output[1]->metadata() == metadata && output[1]->qualifier() == first->qualifier() && !output[1]->nullable(),
        "CatalystSerde.serialize reads only namedExpressions once and preserves duplicate/order/identity/metadata/actual nullability");
    check(dynamic_cast<const ObjectConsumer *>(plan.operator->()) && !dynamic_cast<const ObjectProducer *>(plan.operator->()) &&
        plan->produced_attributes().empty() && plan->references() == child->output_set() && !plan->max_rows() && !plan->max_rows_per_partition(),
        "SerializeFromObject retains ObjectConsumer references/default bounds without acquiring ObjectProducer semantics");
    const auto foreign = make<AttributeReference>("not_in_child", d::LogicalType::INTEGER, false);
    const auto foreign_serializer = make<SerializeFromObject>(SerializeFromObject::Serializer{foreign}, child);
    check(foreign_serializer->references() == child->output_set() && !foreign_serializer->references().contains(*foreign),
        "source ReferenceAllColumns ignores serializer expression references; node construction is not backend qualification");
    const auto pending = make<UnresolvedAttribute>(std::vector<std::string>{"pending_serializer"});
    const auto unresolved = make<SerializeFromObject>(SerializeFromObject::Serializer{pending}, child);
    check(!unresolved->resolved() && unresolved->serializer()[0] == pending && unresolved->references() == child->output_set(),
        "unresolved named serializer is retained for later analysis without prematurely reading its type");
    const auto empty_encoder = make<SerializerEncoderFixture>(std::vector<NamedExpressionPtr>{});
    const auto empty = cast<const SerializeFromObject>(object_plan_description::serialize(access, child, empty_encoder));
    check(empty_encoder->reads() == 1 && empty->output().empty() && empty->references() == child->output_set() && empty->arg_string(0).empty(),
        "empty serializer retains the mandatory object input while source short diagnostics omit the empty sequence");
    const auto changed_input = make<AttributeReference>("changed_object", d::LogicalType::INTEGER, true);
    const auto replacement = make<LocalRelation>(LogicalPlan::Attributes{changed_input});
    const auto copied = cast<const SerializeFromObject>(plan->with_new_children({replacement}));
    check(copied->serializer() == expressions && copied->input_obj_attr() == changed_input && copied->references() == replacement->output_set() &&
        !copied->references().contains(*input), "child replacement preserves serializers and rebuilds the ReferenceAllColumns cache");
    const auto reordered = make<SerializeFromObject>(SerializeFromObject::Serializer{first, second, second}, child);
    const auto duplicate = make<SerializeFromObject>(expressions, child);
    check(plan->fast_equals(*duplicate) && plan->hash_code() == duplicate->hash_code() && !plan->fast_equals(*reordered),
        "serializer list order and multiplicity participate in Product equality and hashing");
    const TreeNodeTag<std::string> tag{"serialize-source-contract"};
    plan->set_tag_value(tag, std::string("kept"));
    const auto clone = plan->clone();
    check(clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->get_tag_value(tag) == "kept" &&
        plan->as_code() == "SerializeFromObject([" + second->as_code() + ',' + first->as_code() + ',' + second->as_code() + "]," + child->as_code() + ')' &&
        plan->to_json().find("\"serializer\":[" + second->to_json() + ',' + first->to_json() + ',' + second->to_json() + ']') != std::string::npos &&
        plan->to_json().find("\"child\":" + child->to_json()) != std::string::npos,
        "SerializeFromObject complete two-field Product diagnostics and tags survive clone independently of display limits");
    check(plan->arg_string(0) == "[... 3 more fields]" && plan->arg_string(-1) == plan->arg_string(0) &&
        plan->arg_string(1) == "[" + second->simple_string(1) + ", ... 2 more fields]" &&
        plan->arg_string(3) == "[" + second->simple_string(3) + ", " + first->simple_string(3) + ", " + second->simple_string(3) + ']',
        "source serializer diagnostics retain brackets and exact omitted counts for zero/negative/positive limits");
    const auto failing = make<SerializerEncoderFixture>(expressions, true);
    const auto wide = make<LocalRelation>(LogicalPlan::Attributes{input, changed_input});
    bool failed = false;
    try { (void)object_plan_description::serialize(access, wide, failing); }
    catch (const std::logic_error &error) { failed = std::string(error.what()) == "serializer metadata unavailable"; }
    check(failed && failing->reads() == 1, "serialize reads encoder metadata before node construction checks input width and preserves provider errors");
    rejects([&] { (void)object_plan_description::serialize(access, child, {}); });
    rejects([&] { (void)object_plan_description::serialize(access, wide, encoder); });
}
auto run(){
    deserializer_factory_contracts();
    serializer_source_contracts();
    auto a=make<AttributeReference>("a",d::LogicalType::INTEGER,false);
    auto b=make<AttributeReference>("b",d::LogicalType::INTEGER);
    auto object=make<AttributeReference>("obj",d::LogicalType::INTEGER,true,MetadataBuilder().put("object",true).build());
    auto leaf=make<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto produced=make<DeserializeToObject>(a,object,leaf);
    check(produced->resolved()&&produced->output().size()==1&&produced->output()[0]==object,"producer output is the declared object attribute");
    check(produced->produced_attributes().contains(*object)&&produced->produced_attributes().size()==1,"only object output is produced");
    check(produced->references().contains(*a)&&!produced->references().contains(*object)&&!produced->references().contains(*b),"producer references exclude its own output and retain deserializer input");
    check(produced->expressions().size()==2&&produced->expressions()[0]==a&&produced->expressions()[1]==object,"source deserializer/output Product field order");
    check(produced->schema().fields[0].metadata.contains("object"),"output schema retains declared metadata");
    const ObjectProducer *marker=dynamic_cast<const ObjectProducer*>(produced.operator->());
    check(marker&&dynamic_cast<const LogicalPlan*>(marker)==produced.operator->(),"producer composition retains one LogicalPlan identity");
    auto x=make<Alias>(object,"x");
    auto flag=make<Alias>(make<IsNotNull>(object),"flag");
    auto consumed=make<SerializeFromObject>(SerializeFromObject::Serializer{x,flag},produced);
    check(consumed->input_obj_attr()==object&&consumed->output().size()==2&&consumed->output()[0]->expr_id()==x->expr_id()&&consumed->output()[1]->expr_id()==flag->expr_id(),"consumer takes one object and emits serializer attributes in order");
    check(consumed->produced_attributes().empty(),"serializer retains default producedAttributes rather than producer semantics");
    check(consumed->references()==produced->output_set()&&consumed->missing_input().empty(),"ReferenceAllColumns owns consumer input references");
    auto no_serializer=make<SerializeFromObject>(SerializeFromObject::Serializer{},produced);
    check(no_serializer->output().empty()&&no_serializer->references().contains(*object),"empty serializer still references input object");
    auto constant=make<Alias>(make<Literal>(d::Value(1)),"constant");
    check(make<SerializeFromObject>(SerializeFromObject::Serializer{constant},produced)->references().contains(*object),"constant-only serializer still has all-column references");
    rejects([&]{make<SerializeFromObject>(SerializeFromObject::Serializer{},leaf);});
    auto empty=make<LocalRelation>(LogicalPlan::Attributes{});
    rejects([&]{make<SerializeFromObject>(SerializeFromObject::Serializer{},empty);});
    rejects([&]{consumed->with_new_children({leaf});});
    auto unresolved=make<DeserializeToObject>(make<UnresolvedAttribute>(std::vector<std::string>{"missing"}),object,leaf);
    check(!unresolved->resolved()&&unresolved->output()[0]==object,"unresolved deserializer retains declared output shape");
    check(!make<SerializeFromObject>(SerializeFromObject::Serializer{x},unresolved)->resolved(),"consumer resolution still depends on child");
    auto rewritten=cast<const DeserializeToObject>(produced->map_expressions([&](const Expression::Ptr&e){return e==a?b:e;}));
    check(rewritten&&rewritten->deserializer()==b&&rewritten->output_obj_attr()==object&&rewritten->references().contains(*b),"deserializer rewrite preserves output and rebuilds reference cache");
    rejects([&]{produced->map_expressions([&](const Expression::Ptr&e)->Expression::Ptr{return e==object?make<Literal>(d::Value(1)):e;});});
    auto renamed=cast<const SerializeFromObject>(consumed->map_expressions([&](const Expression::Ptr&e)->Expression::Ptr{return e==x?x->with_name("renamed"):e;}));
    check(renamed&&renamed->serializer()[0]->name()=="renamed"&&renamed->serializer()[1]==flag,"serializer rewrite retains named-expression fields and order");
    rejects([&]{consumed->map_expressions([](const Expression::Ptr&)->Expression::Ptr{return make<Literal>(d::Value(1));});});
    const auto duplicate = make<DeserializeToObject>(a, object, leaf);
    const auto changed_deserializer = make<DeserializeToObject>(b, object, leaf);
    const auto changed_output = make<DeserializeToObject>(a, object->new_instance()->to_attribute(), leaf);
    const auto different_type = make<AttributeReference>("object_other_type", d::LogicalType::VARCHAR, false);
    const auto structurally_resolved = make<DeserializeToObject>(a, different_type, leaf);
    check(produced->fast_equals(*duplicate) && produced->hash_code() == duplicate->hash_code() &&
        !produced->fast_equals(*changed_deserializer) && !produced->fast_equals(*changed_output) && structurally_resolved->resolved(),
        "source DeserializeToObject keeps both expression fields in identity without inventing a node-local type-alignment check");
    check(!produced->max_rows() && !produced->max_rows_per_partition() && produced->output_ordering().empty(),
        "source object node does not acquire Project-like row bound or ordering propagation");
    const auto mark = TreeNodeTag<std::string>{"deserialize-source-contract"};
    produced->set_tag_value(mark, std::string("retained"));
    const auto marked_copy = produced->clone();
    check(marked_copy->get_tag_value(mark) == "retained" &&
        produced->as_code() == "DeserializeToObject(" + a->as_code() + ',' + object->as_code() + ',' + leaf->as_code() + ')' &&
        produced->to_json().find("\"deserializer\":" + a->to_json()) != std::string::npos &&
        produced->to_json().find("\"outputObjAttr\":" + object->to_json()) != std::string::npos &&
        produced->to_json().find("\"child\":" + leaf->to_json()) != std::string::npos,
        "DeserializeToObject clone retains tags and complete three-field Product diagnostics");
    auto copied=produced->clone();
    check(copied!=produced&&copied->fast_equals(*produced)&&copied->hash_code()==produced->hash_code(),"producer clone/hash");
    auto consumed_clone=consumed->clone();
    check(consumed_clone!=consumed&&consumed_clone->fast_equals(*consumed)&&consumed_clone->hash_code()==consumed->hash_code(),"consumer clone/hash");
    check(produced->tree_pattern_bits().contains_pattern(TreePattern::DESERIALIZE_TO_OBJECT)&&consumed->tree_pattern_bits().contains_pattern(TreePattern::SERIALIZE_FROM_OBJECT),"concrete intrinsic patterns");
    auto fresh=object->new_instance()->to_attribute();
    auto composite=make<ConsumerProducerFixture>(fresh,produced);
    check(dynamic_cast<const ObjectProducer*>(composite.operator->())&&dynamic_cast<const ObjectConsumer*>(composite.operator->())&&composite->output()[0]==fresh&&composite->input_obj_attr()==object,"source producer+consumer composition remains typed");
    check(composite->references().contains(*object)&&composite->produced_attributes().contains(*fresh),"composed reference and production responsibilities remain separate");
    rejects([&]{make<ConsumerProducerFixture>(fresh,leaf);});
    check(produced->to_json().find("outputObjAttr")!=std::string::npos&&consumed->to_json().find("serializer")!=std::string::npos,"diagnostic JSON exposes constructor fields");
    auto changed=cast<const DeserializeToObject>(produced->with_new_children({empty}));
    check(changed->child()==empty&&changed->deserializer()==a&&changed->output_obj_attr()==object,"producer child replacement preserves constructor fields without inferring or adding input columns");
    return composite;
}
}

TEST(CatalystObjectPlan, ObjectInputOutputIdentityAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;
    auto root=heap.export_root([](PlanningOwnerAccess &){return run();});
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access){auto plan=access.borrow(root);check(plan->references().contains(*plan->input_obj_attr()) && plan->produced_attributes().contains(*plan->output_obj_attr()) && plan->clone()->fast_equals(*plan),"Root retains object consumer/producer scope and identities across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
