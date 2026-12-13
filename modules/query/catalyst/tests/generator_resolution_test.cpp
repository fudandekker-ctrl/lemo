#include "gtest_runner.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/analysis/extract_generator.hpp"
#include "lemo/catalyst/analysis/resolve_generate.hpp"
#include "lemo/catalyst/analysis/global_aggregates.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> AnalysisException error(F action, const std::string &condition, const std::string &state) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == condition && e.sql_state == state, "source error condition and SQLSTATE"); return e;
    }
    throw std::runtime_error("expected analysis error");
}
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children) {return {capture_origin(),{FieldCodec<Children>::store(access,children)}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args) noexcept : AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return make<Function>(std::move(children));}
private:PlanningFields<StoredChildren> fields_;
};

// Metadata-only UDTF schema; this fixture never implements row production.
class SchemaGenerator final : public Generator {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    using Schema=QualifiedNative<TypeAnnotationsPtr>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren,Schema,bool> fields;};friend struct NodeFactory<SchemaGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children,TypeAnnotationsPtr schema,bool broken=false) {
        return {capture_origin(),{FieldCodec<Children>::store(access,children),qualify_native(std::move(schema)),broken}};
    }
    const TypeAnnotationsPtr &schema() const {return fields_.get<1>().get();}
    bool broken() const {return fields_.get<2>();}
public:
    SchemaGenerator(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Generator(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Generator::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    duckdb::LogicalType element_schema() const override { return element_schema_annotations()->data_type(); }
    TypeAnnotationsPtr element_schema_annotations() const override {
        if (broken()) throw std::runtime_error("native generator schema unavailable"); return schema();
    }
    std::string node_name() const override { return "SchemaGeneratorFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return broken() == static_cast<const SchemaGenerator &>(e).broken() && same_type_annotations(schema(), static_cast<const SchemaGenerator &>(e).schema()); }
    size_t parameter_hash() const override { return type_annotations_hash(schema()) ^ size_t(broken()); }
    Ptr copy_with_children(Children children) const override { return make<SchemaGenerator>(std::move(children), schema(), broken()); }
private:
    PlanningFields<StoredChildren,Schema,bool> fields_;
};
auto alias(Expression::Ptr child, const std::string &name = "value") { return make<Alias>(std::move(child), name); }
struct Fixture {
    duckdb::LogicalType type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    PlanningBorrow<const AttributeReference> a = make<AttributeReference>("items", type, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::collection(type, false));
    PlanningBorrow<const LocalRelation> data = make<LocalRelation>(LogicalPlan::Attributes{a});
    PlanningBorrow<const Explode> explode = make<Explode>(a);
    PlanningBorrow<const ExtractGenerator> extract=make<ExtractGenerator>(); PlanningBorrow<const ResolveGenerate> resolve=make<ResolveGenerate>();
};
void project_contract() {
    Fixture f;
    auto selected = alias(f.explode, "item");
    Origin origin; origin.line = 22;
    auto input = CurrentOrigin::with_origin(origin, [&] { return make<Project>(Project::ProjectList{f.a, selected}, f.data); });
    const TreeNodeTag<int> tag{"generator_resolution_fixture"}; input->set_tag_value(tag, 4);
    auto result = cast<const Project>(f.extract->apply(input));
    auto generate = cast<const Generate>(result->child());
    check(generate && generate->generator() == f.explode && generate->child() == f.data && !generate->outer() &&
        generate->unrequired_child_index().empty() && !generate->qualifier(), "Project inserts original generator and child");
    check(result->project_list()[0] == f.a && result->output().at(1)->name() == "item" && !result->output().at(1)->nullable() &&
        result->output().at(1)->expr_id() == generate->generator_output().at(0)->expr_id(), "generated projection uses fresh output identities and native nullability");
    check(result->origin().line == 22 && result->get_tag_value(tag) == 4 && !result->analyzed(), "Origin/tags retained without marking analyzed");
    check(f.extract->apply(result) == result && f.resolve->apply(result) == result, "already extracted resolved plan stable");
    auto multiple = make<Project>(Project::ProjectList{alias(f.explode, "first"), alias(make<Explode>(f.a), "second")}, f.data);
    auto first = cast<const Project>(f.extract->apply(multiple));
    check(cast<const Generate>(first->child()) && ExtractGenerator::has_generator(first->project_list()[1]), "one Project generator per iteration");
    auto second = cast<const Project>(f.extract->apply(first));
    auto upper = cast<const Generate>(second->child());
    check(upper && cast<const Generate>(upper->child()) && second->output().size() == 2 &&
        second->output().at(0)->name() == "first" && second->output().at(1)->name() == "second", "multiple generators become chained Generate nodes");
    auto outer = make<Project>(Project::ProjectList{alias(make<GeneratorOuter>(f.explode), "outer")}, f.data);
    auto outer_result = cast<const Project>(f.extract->apply(outer));
    check(cast<const Generate>(outer_result->child())->outer() && outer_result->output().at(0)->nullable(), "outer generator marks generated output nullable");
    auto star = make<Project>(Project::ProjectList{make<ResolvedStar>(Project::ProjectList{f.a}), selected}, f.data);
    check(f.extract->apply(star) == star, "star expansion precedes insertion of Generate");
    auto unresolved_alias = make<Project>(Project::ProjectList{make<UnresolvedAlias>(f.explode)}, f.data);
    check(f.extract->apply(unresolved_alias) == unresolved_alias, "alias resolution must precede extraction");
    auto marked = make<Project>(Project::ProjectList{selected}, f.data); marked->set_analyzed();
    check(f.extract->apply(marked) == marked, "analyzed plan protected");
}
void schema_and_generate() {
    Fixture f;
    Metadata metadata(Metadata::Entries{{"origin", MetadataValue{std::string("native-schema")}}});
    auto field_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    auto annotations = TypeAnnotations::collection(field_type, false);
    auto schema = TypeAnnotations::struct_type(duckdb::LogicalType::STRUCT({{"items", field_type}}),
        std::vector<StructField>{{"items", field_type, false, metadata, annotations}});
    auto native = make<SchemaGenerator>(Expression::Children{}, schema);
    auto attributes = ResolveGenerate::make_generator_output(native, {"renamed"});
    check(attributes.at(0)->metadata() == metadata && !attributes.at(0)->nullable() &&
        same_type_annotations(attributes.at(0)->type_annotations(), annotations), "native output schema metadata and nested annotations retained");
    bool failure = false;
    try { ResolveGenerate::make_generator_output(make<SchemaGenerator>(Expression::Children{}, schema, true), {}); }
    catch (const std::runtime_error &e) { failure = std::string(e.what()) == "native generator schema unavailable"; }
    check(failure, "native schema failure propagates without fallback");
    auto pos = make<PosExplode>(f.a);
    auto output = ResolveGenerate::make_generator_output(pos, {});
    check(output.size() == 2 && output.at(0)->name() == "pos" && !output.at(0)->nullable() && output.at(1)->name() == "col", "source default schema field names");
    auto renamed = ResolveGenerate::make_generator_output(pos, {"position", "item"});
    check(renamed.at(0)->name() == "position" && renamed.at(1)->name() == "item" && !renamed.at(1)->nullable(), "schema aliases preserve native facts");
    auto mismatch = error([&] { ResolveGenerate::make_generator_output(pos, {"one"}); }, "UDTF_ALIAS_NUMBER_MISMATCH", "42802");
    check(mismatch.parameters.at("aliasesSize") == "2" && mismatch.parameters.at("aliasesNames") == "one", "alias arity source parameters");
    auto empty_alias = error([&] { ResolveGenerate::make_generator_output(f.explode, {"", "two"}); }, "UDTF_ALIAS_NUMBER_MISMATCH", "42802");
    check(empty_alias.parameters.at("aliasesNames") == ",two", "empty alias preserved in comma-joined diagnostic");
    auto empty = make<Generate>(f.explode, std::vector<int32_t>{0}, true, std::string("q"), LogicalPlan::Attributes{}, f.data);
    auto resolved = cast<const Generate>(f.resolve->apply(empty));
    check(resolved && resolved->resolved() && resolved->generator_output().at(0)->name() == "col" && resolved->outer() &&
        resolved->qualifier() == std::optional<std::string>("q") && resolved->unrequired_child_index() == std::vector<int32_t>{0} &&
        resolved->generator() == f.explode && resolved->child() == f.data, "ResolveGenerate fills schema and retains plan fields");
    auto explicit_name = make<UnresolvedAttribute>(std::vector<std::string>{"named"});
    auto pending = make<Generate>(f.explode, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{explicit_name}, f.data);
    auto named = cast<const Generate>(f.resolve->apply(pending));
    check(named->resolved() && named->generator_output().at(0)->name() == "named", "unresolved output names resolved from schema");
    auto wrapped = make<Generate>(make<GeneratorOuter>(f.explode), std::vector<int32_t>{0}, false, std::string("q"), output, f.data);
    auto unwrapped = cast<const Generate>(f.extract->apply(wrapped));
    check(unwrapped->outer() && unwrapped->generator() == f.explode && unwrapped->generator_output() == output &&
        unwrapped->unrequired_child_index() == wrapped->unrequired_child_index() && unwrapped->qualifier() == wrapped->qualifier(), "GeneratorOuter unwrapped in existing Generate");
    auto bad_input = make<UnresolvedAttribute>(std::vector<std::string>{"pending"});
    auto bad = make<SchemaGenerator>(Expression::Children{bad_input}, TypeAnnotations::native_empty(duckdb::LogicalType::STRUCT({{"x", duckdb::LogicalType::INTEGER}})), true);
    auto waiting = make<Generate>(bad, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, f.data);
    check(f.resolve->apply(waiting) == waiting, "unresolved generator does not request native schema");
}
void errors_and_aggregate() {
    Fixture f;
    auto nested = make<Explode>(f.explode);
    auto nested_project = make<Project>(Project::ProjectList{alias(nested)}, f.data);
    auto nested_error = error([&] { f.extract->apply(nested_project); }, "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", "42K0E");
    check(nested_error.parameters.at("expression") == "\"explode(explode(items))\"", "nested generator source SQL parameter");
    auto filter = make<Filter>(f.explode, f.data);
    error([&] { f.extract->apply(filter); }, "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT", "42K0E");
    auto multi = make<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{alias(f.explode), alias(f.explode)}, f.data);
    auto multi_error = error([&] { f.extract->apply(multi); }, "UNSUPPORTED_GENERATOR.MULTI_GENERATOR", "42K0E");
    check(multi_error.parameters.at("num") == "2", "aggregate multi-generator rejected before extraction");
    auto ae = make<AggregateExpression>(make<Function>(Expression::Children{f.a}), AggregateMode::Complete, false);
    auto schema = TypeAnnotations::native_empty(duckdb::LogicalType::STRUCT({{"produced", duckdb::LogicalType::BOOLEAN}}));
    auto generator = make<SchemaGenerator>(Expression::Children{ae, make<Literal>(duckdb::Value::BOOLEAN(true))}, schema);
    auto project = make<Project>(Project::ProjectList{alias(generator, "generated")}, f.data);
    check(f.extract->apply(project) == project, "aggregate argument waits for GlobalAggregates");
    auto global = cast<const Aggregate>(make<GlobalAggregates>()->apply(project));
    check(bool(global), "GlobalAggregates classifies generator aggregate argument");
    auto rewritten = cast<const Project>(f.extract->apply(global));
    auto aggregate = cast<const Aggregate>(rewritten->child());
    check(aggregate && aggregate->grouping_expressions().empty() && aggregate->aggregate_expressions().size() == 1 &&
        aggregate->aggregate_expressions().at(0)->name() == "_gen_input_0", "nonfoldable generator argument moves to Aggregate output");
    auto lifted = cast<const SchemaGenerator>(cast<const Alias>(rewritten->project_list()[0])->child());
    check(cast<const Attribute>(lifted->children()[0])->expr_id() == aggregate->output().at(0)->expr_id() &&
        lifted->children()[1] == generator->children()[1], "argument identity restored and foldable argument retained");
    auto extracted = cast<const Project>(f.extract->apply(rewritten));
    check(cast<const Generate>(extracted->child()) && extracted->output().at(0)->name() == "generated", "lifted generator then enters Generate");
    auto preexisting = make<Generate>(nested, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, f.data);
    error([&] { f.resolve->apply(preexisting); }, "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", "42K0E");
}
} // namespace

TEST(CatalystGeneratorResolution, ProjectContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { project_contract(); });
}

TEST(CatalystGeneratorResolution, SchemaAndGenerate) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { schema_and_generate(); });
}

TEST(CatalystGeneratorResolution, ErrorsAndAggregate) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { errors_and_aggregate(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
