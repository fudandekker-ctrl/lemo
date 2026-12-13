#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Children=c::Expression::Children;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected generator rejection");}
Expr number(int n){return planning_node<c::Literal>(d::Value::INTEGER(n));}
auto attribute(const char *name,d::LogicalType type,c::TypeAnnotationsPtr annotations={}){return planning_node<c::AttributeReference>(name,std::move(type),true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},std::move(annotations));}
void shared_facts(lemo::execution::PlanningBorrow<const c::Generator> generator) {
    check(!generator->nullable()&&!generator->foldable()&&generator->tree_pattern_bits().contains_pattern(c::TreePattern::GENERATOR),"Generator own NULL/foldable/pattern source contracts");
    check(generator->data_type()==d::LogicalType::LIST(generator->element_schema())&&generator->type_annotations()->contains_null()==true,"Generator result outer array always default containsNull true");
    auto clone=generator->clone();check(clone!=generator&&clone->fast_equals(*generator)&&clone->hash_code()==generator->hash_code(),"generator structural clone");
}
void collection_schemas() {
    auto access=lemo::execution::CurrentAccess::get();
    const auto nested=d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});
    const auto nested_annotations=c::TypeAnnotations::struct_type(nested,{{"n",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("keep",true).build(),{}}});
    const auto array=d::LogicalType::LIST(nested);
    auto input=attribute("array",array,c::TypeAnnotations::collection(array,false,nested_annotations));
    auto explode=planning_node<c::Explode>(input);auto positional=planning_node<c::PosExplode>(input);
    auto field=explode->element_schema_annotations()->fields()[0];
    check(field.name=="col"&&!field.nullable&&field.data_type==nested&&c::same_type_annotations(field.type_annotations,nested_annotations),"Explode propagates exact array element nullable and nested fields");
    auto fields=positional->element_schema_annotations()->fields();
    check(positional->position()&&!explode->position()&&!explode->is_inline()&&fields.size()==2&&fields[0].name=="pos"&&fields[0].data_type==d::LogicalType::INTEGER&&!fields[0].nullable,"PosExplode source INTEGER/non-NULL pos schema");
    check(explode->collection_type()==array&&explode->resolved()&&positional->resolved(),"collection type is input, not Array(elementSchema)");
    shared_facts(explode);shared_facts(positional);
    check(!explode->fast_equals(*positional),"position variants are distinct expression identities");
    const auto map=d::LogicalType::MAP(d::LogicalType::VARCHAR,nested);
    auto map_input=attribute("map",map,c::TypeAnnotations::map(map,false,{},nested_annotations));
    auto map_explode=planning_node<c::Explode>(map_input);auto map_pos=planning_node<c::PosExplode>(map_input);
    auto map_fields=map_explode->element_schema_annotations()->fields();
    check(map_fields.size()==2&&map_fields[0].name=="key"&&!map_fields[0].nullable&&map_fields[1].name=="value"&&!map_fields[1].nullable&&c::same_type_annotations(map_fields[1].type_annotations,nested_annotations),"MAP key non-null and valueContainsNull source schema");
    check(map_pos->element_schema_annotations()->fields().size()==3&&map_pos->element_schema_annotations()->fields()[0].name=="pos","MAP PosExplode adds position before key/value");
    auto unknown=planning_node<c::Explode>(attribute("unknown",array));
    check(unknown->element_schema_annotations()->fields()[0].nullable,"missing native annotations do not create non-null proofs");
    const auto fixed=d::LogicalType::ARRAY(d::LogicalType::INTEGER,3);auto fixed_input=attribute("fixed",fixed,c::TypeAnnotations::collection(fixed,false));
    check(planning_node<c::Explode>(fixed_input)->element_schema_annotations()->fields()[0].data_type==d::LogicalType::INTEGER,"native fixed ARRAY uses same source collection abstraction");
    auto remapped=planning_cast<const c::Explode>(explode->with_new_children({map_input}));
    check(remapped->element_schema_annotations()->fields().size()==2&&remapped->collection_type()==map,"replace child recalculates map schema without stale metadata");
    auto bad=planning_node<c::Explode>(number(1));check(!bad->resolved()&&bad->check_input_data_types().message=="UNEXPECTED_INPUT_TYPE","invalid collection shape retains source diagnostic gate");
    auto outer=planning_node<c::GeneratorOuter>(explode);check(!outer->resolved()&&c::same_type_annotations(outer->element_schema_annotations(),explode->element_schema_annotations()),"unresolved GeneratorOuter preserves complete element schema");
    auto generated=c::LocalRelation::from_schema(access,c::PlanSchema{positional->element_schema_annotations()->fields()})->output();
    auto child=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{input});
    auto generate=planning_node<c::Generate>(positional,std::vector<int32_t>{0},false,std::optional<std::string>("q"),generated,child);
    check(generate->resolved()&&generate->required_child_output().empty()&&generate->output().size()==2&&!generate->output()[0]->nullable()&&generate->output()[0]->qualifier()==std::vector<std::string>{"q"},"real Generate consumes complete schema fields with native attributes");
    auto outer_generate=planning_node<c::Generate>(positional,std::vector<int32_t>{0},true,std::nullopt,generated,child);
    check(outer_generate->output()[0]->nullable()&&outer_generate->output()[1]->nullable(),"Generate outer nullability is separate from generator and field facts");
}
void inline_schemas() {
    auto access=lemo::execution::CurrentAccess::get();
    const auto leaf=d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});const auto list=d::LogicalType::LIST(leaf);const auto map=d::LogicalType::MAP(d::LogicalType::VARCHAR,leaf);
    auto leaf_ann=c::TypeAnnotations::struct_type(leaf,{{"n",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("kept",true).build(),{}}});
    const auto row=d::LogicalType::STRUCT({{"items",list},{"by_key",map}});
    auto row_ann=c::TypeAnnotations::struct_type(row,{{"items",list,false,{},c::TypeAnnotations::collection(list,false,leaf_ann)},{"by_key",map,false,{},c::TypeAnnotations::map(map,false,{},leaf_ann)}});
    const auto array=d::LogicalType::LIST(row);
    auto strict=planning_node<c::Inline>(attribute("strict",array,c::TypeAnnotations::collection(array,false,row_ann)));
    check(strict->resolved()&&strict->is_inline()&&!strict->position()&&strict->collection_type()==array&&c::same_type_annotations(strict->element_schema_annotations(),row_ann),"Inline nonnull struct elements retain exact field schema");
    auto nullable=planning_node<c::Inline>(attribute("nullable",array,c::TypeAnnotations::collection(array,true,row_ann)));
    auto fields=nullable->element_schema_annotations()->fields();
    check(fields[0].nullable&&fields[1].nullable&&*fields[0].type_annotations->contains_null()&&*fields[1].type_annotations->contains_null(),"Inline nullable struct elements recursively make list/map fields nullable");
    const auto inner=fields[0].type_annotations->children()[0]->fields()[0];
    check(inner.nullable&&inner.metadata.contains("kept")&&fields[1].type_annotations->children()[1]->fields()[0].nullable,"Inline recursive asNullable retains metadata throughout nested types");
    check(!row_ann->fields()[0].nullable&&!leaf_ann->fields()[0].nullable,"Inline does not mutate input annotations");
    check(planning_node<c::Inline>(attribute("unknown",array))->element_schema_annotations()->fields()[0].nullable,"unknown input schema is conservative");
    auto invalid=planning_node<c::Inline>(attribute("plain",d::LogicalType::LIST(d::LogicalType::INTEGER)));
    check(!invalid->resolved()&&invalid->check_input_data_types().message=="UNEXPECTED_INPUT_TYPE","Inline requires struct elements, not arbitrary arrays");
    auto tuple=d::LogicalType::TUPLE({d::LogicalType::INTEGER,d::LogicalType::VARCHAR});
    auto tuple_input=attribute("tuple",d::LogicalType::LIST(tuple));auto inline_tuple=planning_node<c::Inline>(tuple_input);
    auto tuple_output=c::LocalRelation::from_schema(access,c::PlanSchema{inline_tuple->element_schema_annotations()->fields()})->output();
    auto tuple_child=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{tuple_input});
    auto tuple_generate=planning_node<c::Generate>(inline_tuple,std::vector<int32_t>{0},false,std::nullopt,tuple_output,tuple_child);
    check(tuple_generate->resolved()&&tuple_generate->output().size()==2,"native TUPLE element schema is accepted by real Generate");
    shared_facts(strict);shared_facts(nullable);
}
void stack_binding() {
    d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto raw=planning_node<c::Stack>(Children{number(2),number(1),number(2),number(3)});
    check(raw->has_foldable_num_rows()&&!raw->resolved()&&raw->check_input_data_types().message=="NATIVE_STACK_NUM_ROWS_NOT_BOUND","Stack requires explicit native numRows facts before schema resolution");
    auto stack=compiler.bind_stack(raw);
    check(stack->resolved()&&stack->num_rows()==2&&stack->num_fields()==2,"native row binding and source ceil field count");
    const auto fields=stack->element_schema_annotations()->fields();
    check(fields.size()==2&&fields[0].name=="col0"&&fields[1].name=="col1"&&fields[0].nullable&&fields[1].nullable,"Stack field names/types/nullability include incomplete final row");
    shared_facts(stack);
    auto cast=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("3")),d::LogicalType::INTEGER));
    auto computed=compiler.bind_stack(planning_node<c::Stack>(Children{cast,number(1),number(2),number(3),number(4)}));
    check(computed->num_rows()==3&&computed->num_fields()==2,"foldable nonliteral row count is evaluated by real native engine");
    auto changed=planning_cast<const c::Stack>(stack->with_new_children({number(3),number(1),number(2),number(3)}));
    check(!changed->binding_matches_input()&&!changed->resolved()&&compiler.bind_stack(changed)->num_fields()==1,"changed control child invalidates cached binding and can rebind");
    auto unchanged=planning_cast<const c::Stack>(stack->with_new_children({number(2),number(8),number(9),number(10)}));
    check(unchanged->binding_matches_input()&&unchanged->resolved(),"unrelated value-child edits preserve numRows binding");
    auto mixed=compiler.bind_stack(planning_node<c::Stack>(Children{number(2),number(1),planning_node<c::Literal>(d::Value("x"))}));
    check(!mixed->resolved()&&mixed->check_input_data_types().message=="STACK_COLUMN_DIFF_TYPES"&&mixed->check_input_data_types().parameters.at("columnIndex")=="0","same Stack column requires equal types with source index diagnostic");
    auto huge=compiler.bind_stack(planning_node<c::Stack>(Children{number(std::numeric_limits<int32_t>::max()),number(1)}));
    check(huge->resolved()&&huge->num_fields()==1,"descriptor does not import JVM codegen row-count limits or allocate generated rows");
    auto distinct_columns=compiler.bind_stack(planning_node<c::Stack>(Children{number(1),number(1),planning_node<c::Literal>(d::Value("x"))}));
    check(distinct_columns->resolved()&&distinct_columns->num_fields()==2,"different Stack columns may have different native types");
    auto null_type=planning_node<c::Literal>(d::Value(d::LogicalType::SQLNULL));
    auto awaiting=compiler.bind_stack(planning_node<c::Stack>(Children{number(2),null_type,number(2)}));
    check(awaiting->element_schema_annotations()->fields()[0].data_type.id()==d::LogicalTypeId::SQLNULL&&awaiting->find_data_type(1).native_type==d::LogicalType::INTEGER&&!awaiting->resolved(),"findDataType searches same column but elementSchema still takes first slot before coercion");
    for(Expr n:std::vector<Expr>{number(0),number(-1),planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER))}) {
        auto bad=compiler.bind_stack(planning_node<c::Stack>(Children{n,number(1)}));check(bad->check_input_data_types().message=="VALUE_OUT_OF_RANGE","zero/negative and Scala null-unboxing control values use source range gate");
    }
    auto nonfoldable=planning_node<c::Stack>(Children{attribute("n",d::LogicalType::INTEGER),number(1)});
    check(nonfoldable->check_input_data_types().message=="NON_FOLDABLE_INPUT","nonfoldable n rejected without engine evaluation");
    auto wrongtype=planning_node<c::Stack>(Children{planning_node<c::Literal>(d::Value::BIGINT(2)),number(1)});
    check(wrongtype->check_input_data_types().message=="UNEXPECTED_INPUT_TYPE","Stack does not implicitly cast row parameter");
    rejects([&]{planning_node<c::Stack>(Children{number(1)})->check_input_data_types();},"more than one");
    auto bad_cast=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    rejects([&]{compiler.bind_stack(planning_node<c::Stack>(Children{bad_cast,number(1)}));},"Could not convert");
    // No scalar evaluator for row generators is installed by this descriptor batch.
    rejects([&]{compiler.compile(stack);},"Unsupported Catalyst expression");
}
}

TEST(CatalystGenerators, CollectionSchemas) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        collection_schemas();
    });
    host.close();
}

TEST(CatalystGenerators, InlineSchemas) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        inline_schemas();
    });
    host.close();
}

TEST(CatalystGenerators, StackBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        stack_binding();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
