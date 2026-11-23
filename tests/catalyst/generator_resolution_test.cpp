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
#include "cspark/catalyst/analysis/extract_generator.hpp"
#include "cspark/catalyst/analysis/resolve_generate.hpp"
#include "cspark/catalyst/analysis/global_aggregates.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/star.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> AnalysisException error(F action, const std::string &condition, const std::string &state) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == condition && e.sql_state == state, "source error condition and SQLSTATE"); return e;
    }
    throw std::runtime_error("expected analysis error");
}
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
public:
    explicit Function(Children args):children_(std::move(args)){}
    const Children &children()const override{return children_;}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Function>(std::move(children));}
private:const Children children_;
};

// Metadata-only UDTF schema; this fixture never implements row production.
class SchemaGenerator final : public Generator {
public:
    explicit SchemaGenerator(Children children, TypeAnnotationsPtr schema, bool broken = false)
        : children_(std::move(children)), schema_(std::move(schema)), broken_(broken) {}
    const Children &children() const override { return children_; }
    duckdb::LogicalType element_schema() const override { return element_schema_annotations()->data_type(); }
    TypeAnnotationsPtr element_schema_annotations() const override {
        if (broken_) throw std::runtime_error("native generator schema unavailable"); return schema_;
    }
    std::string node_name() const override { return "SchemaGeneratorFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return broken_ == static_cast<const SchemaGenerator &>(e).broken_ && same_type_annotations(schema_, static_cast<const SchemaGenerator &>(e).schema_); }
    size_t parameter_hash() const override { return type_annotations_hash(schema_) ^ size_t(broken_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<SchemaGenerator>(std::move(children), schema_, broken_); }
private:
    const Children children_; const TypeAnnotationsPtr schema_; const bool broken_;
};
auto alias(Expression::Ptr child, const std::string &name = "value") { return std::make_shared<Alias>(std::move(child), name); }
struct Fixture {
    duckdb::LogicalType type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    std::shared_ptr<AttributeReference> a = std::make_shared<AttributeReference>("items", type, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::collection(type, false));
    std::shared_ptr<LocalRelation> data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    std::shared_ptr<Explode> explode = std::make_shared<Explode>(a);
    ExtractGenerator extract; ResolveGenerate resolve;
};
void project_contract() {
    Fixture f;
    auto selected = alias(f.explode, "item");
    Origin origin; origin.line = 22;
    auto input = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<Project>(Project::ProjectList{f.a, selected}, f.data); });
    const TreeNodeTag<int> tag{"generator_resolution_fixture"}; input->set_tag_value(tag, 4);
    auto result = std::dynamic_pointer_cast<const Project>(f.extract.apply(input));
    auto generate = std::dynamic_pointer_cast<const Generate>(result->child());
    check(generate && generate->generator() == f.explode && generate->child() == f.data && !generate->outer() &&
        generate->unrequired_child_index().empty() && !generate->qualifier(), "Project inserts original generator and child");
    check(result->project_list()[0] == f.a && result->output()[1]->name() == "item" && !result->output()[1]->nullable() &&
        result->output()[1]->expr_id() == generate->generator_output()[0]->expr_id(), "generated projection uses fresh output identities and native nullability");
    check(result->origin().line == 22 && result->get_tag_value(tag) == 4 && !result->analyzed(), "Origin/tags retained without marking analyzed");
    check(f.extract.apply(result) == result && f.resolve.apply(result) == result, "already extracted resolved plan stable");
    auto multiple = std::make_shared<Project>(Project::ProjectList{alias(f.explode, "first"), alias(std::make_shared<Explode>(f.a), "second")}, f.data);
    auto first = std::dynamic_pointer_cast<const Project>(f.extract.apply(multiple));
    check(std::dynamic_pointer_cast<const Generate>(first->child()) && ExtractGenerator::has_generator(first->project_list()[1]), "one Project generator per iteration");
    auto second = std::dynamic_pointer_cast<const Project>(f.extract.apply(first));
    auto upper = std::dynamic_pointer_cast<const Generate>(second->child());
    check(upper && std::dynamic_pointer_cast<const Generate>(upper->child()) && second->output().size() == 2 &&
        second->output()[0]->name() == "first" && second->output()[1]->name() == "second", "multiple generators become chained Generate nodes");
    auto outer = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<GeneratorOuter>(f.explode), "outer")}, f.data);
    auto outer_result = std::dynamic_pointer_cast<const Project>(f.extract.apply(outer));
    check(std::dynamic_pointer_cast<const Generate>(outer_result->child())->outer() && outer_result->output()[0]->nullable(), "outer generator marks generated output nullable");
    auto star = std::make_shared<Project>(Project::ProjectList{std::make_shared<ResolvedStar>(Project::ProjectList{f.a}), selected}, f.data);
    check(f.extract.apply(star) == star, "star expansion precedes insertion of Generate");
    auto unresolved_alias = std::make_shared<Project>(Project::ProjectList{std::make_shared<UnresolvedAlias>(f.explode)}, f.data);
    check(f.extract.apply(unresolved_alias) == unresolved_alias, "alias resolution must precede extraction");
    auto marked = std::make_shared<Project>(Project::ProjectList{selected}, f.data); marked->set_analyzed();
    check(f.extract.apply(marked) == marked, "analyzed plan protected");
}
void schema_and_generate() {
    Fixture f;
    Metadata metadata(Metadata::Entries{{"origin", MetadataValue{std::string("native-schema")}}});
    auto field_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    auto annotations = TypeAnnotations::collection(field_type, false);
    auto schema = TypeAnnotations::struct_type(duckdb::LogicalType::STRUCT({{"items", field_type}}),
        std::vector<StructField>{{"items", field_type, false, metadata, annotations}});
    auto native = std::make_shared<SchemaGenerator>(Expression::Children{}, schema);
    auto attributes = ResolveGenerate::make_generator_output(native, {"renamed"});
    check(attributes[0]->metadata() == metadata && !attributes[0]->nullable() &&
        same_type_annotations(attributes[0]->type_annotations(), annotations), "native output schema metadata and nested annotations retained");
    bool failure = false;
    try { ResolveGenerate::make_generator_output(std::make_shared<SchemaGenerator>(Expression::Children{}, schema, true), {}); }
    catch (const std::runtime_error &e) { failure = std::string(e.what()) == "native generator schema unavailable"; }
    check(failure, "native schema failure propagates without fallback");
    auto pos = std::make_shared<PosExplode>(f.a);
    auto output = ResolveGenerate::make_generator_output(pos, {});
    check(output.size() == 2 && output[0]->name() == "pos" && !output[0]->nullable() && output[1]->name() == "col", "source default schema field names");
    auto renamed = ResolveGenerate::make_generator_output(pos, {"position", "item"});
    check(renamed[0]->name() == "position" && renamed[1]->name() == "item" && !renamed[1]->nullable(), "schema aliases preserve native facts");
    auto mismatch = error([&] { ResolveGenerate::make_generator_output(pos, {"one"}); }, "UDTF_ALIAS_NUMBER_MISMATCH", "42802");
    check(mismatch.parameters.at("aliasesSize") == "2" && mismatch.parameters.at("aliasesNames") == "one", "alias arity source parameters");
    auto empty_alias = error([&] { ResolveGenerate::make_generator_output(f.explode, {"", "two"}); }, "UDTF_ALIAS_NUMBER_MISMATCH", "42802");
    check(empty_alias.parameters.at("aliasesNames") == ",two", "empty alias preserved in comma-joined diagnostic");
    auto empty = std::make_shared<Generate>(f.explode, std::vector<int32_t>{0}, true, std::string("q"), LogicalPlan::Attributes{}, f.data);
    auto resolved = std::dynamic_pointer_cast<const Generate>(f.resolve.apply(empty));
    check(resolved && resolved->resolved() && resolved->generator_output()[0]->name() == "col" && resolved->outer() &&
        resolved->qualifier() == std::optional<std::string>("q") && resolved->unrequired_child_index() == std::vector<int32_t>{0} &&
        resolved->generator() == f.explode && resolved->child() == f.data, "ResolveGenerate fills schema and retains plan fields");
    auto explicit_name = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"named"});
    auto pending = std::make_shared<Generate>(f.explode, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{explicit_name}, f.data);
    auto named = std::dynamic_pointer_cast<const Generate>(f.resolve.apply(pending));
    check(named->resolved() && named->generator_output()[0]->name() == "named", "unresolved output names resolved from schema");
    auto wrapped = std::make_shared<Generate>(std::make_shared<GeneratorOuter>(f.explode), std::vector<int32_t>{0}, false, std::string("q"), output, f.data);
    auto unwrapped = std::dynamic_pointer_cast<const Generate>(f.extract.apply(wrapped));
    check(unwrapped->outer() && unwrapped->generator() == f.explode && unwrapped->generator_output() == output &&
        unwrapped->unrequired_child_index() == wrapped->unrequired_child_index() && unwrapped->qualifier() == wrapped->qualifier(), "GeneratorOuter unwrapped in existing Generate");
    auto bad_input = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"});
    auto bad = std::make_shared<SchemaGenerator>(Expression::Children{bad_input}, TypeAnnotations::native_empty(duckdb::LogicalType::STRUCT({{"x", duckdb::LogicalType::INTEGER}})), true);
    auto waiting = std::make_shared<Generate>(bad, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, f.data);
    check(f.resolve.apply(waiting) == waiting, "unresolved generator does not request native schema");
}
void errors_and_aggregate() {
    Fixture f;
    auto nested = std::make_shared<Explode>(f.explode);
    auto nested_project = std::make_shared<Project>(Project::ProjectList{alias(nested)}, f.data);
    auto nested_error = error([&] { f.extract.apply(nested_project); }, "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", "42K0E");
    check(nested_error.parameters.at("expression") == "\"explode(explode(items))\"", "nested generator source SQL parameter");
    auto filter = std::make_shared<Filter>(f.explode, f.data);
    error([&] { f.extract.apply(filter); }, "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT", "42K0E");
    auto multi = std::make_shared<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{alias(f.explode), alias(f.explode)}, f.data);
    auto multi_error = error([&] { f.extract.apply(multi); }, "UNSUPPORTED_GENERATOR.MULTI_GENERATOR", "42K0E");
    check(multi_error.parameters.at("num") == "2", "aggregate multi-generator rejected before extraction");
    auto ae = std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{f.a}), AggregateMode::Complete, false);
    auto schema = TypeAnnotations::native_empty(duckdb::LogicalType::STRUCT({{"produced", duckdb::LogicalType::BOOLEAN}}));
    auto generator = std::make_shared<SchemaGenerator>(Expression::Children{ae, std::make_shared<Literal>(duckdb::Value::BOOLEAN(true))}, schema);
    auto project = std::make_shared<Project>(Project::ProjectList{alias(generator, "generated")}, f.data);
    check(f.extract.apply(project) == project, "aggregate argument waits for GlobalAggregates");
    auto global = std::dynamic_pointer_cast<const Aggregate>(GlobalAggregates().apply(project));
    check(bool(global), "GlobalAggregates classifies generator aggregate argument");
    auto rewritten = std::dynamic_pointer_cast<const Project>(f.extract.apply(global));
    auto aggregate = std::dynamic_pointer_cast<const Aggregate>(rewritten->child());
    check(aggregate && aggregate->grouping_expressions().empty() && aggregate->aggregate_expressions().size() == 1 &&
        aggregate->aggregate_expressions()[0]->name() == "_gen_input_0", "nonfoldable generator argument moves to Aggregate output");
    auto lifted = std::dynamic_pointer_cast<const SchemaGenerator>(std::dynamic_pointer_cast<const Alias>(rewritten->project_list()[0])->child());
    check(std::dynamic_pointer_cast<const Attribute>(lifted->children()[0])->expr_id() == aggregate->output()[0]->expr_id() &&
        lifted->children()[1] == generator->children()[1], "argument identity restored and foldable argument retained");
    auto extracted = std::dynamic_pointer_cast<const Project>(f.extract.apply(rewritten));
    check(std::dynamic_pointer_cast<const Generate>(extracted->child()) && extracted->output()[0]->name() == "generated", "lifted generator then enters Generate");
    auto preexisting = std::make_shared<Generate>(nested, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, f.data);
    error([&] { f.resolve.apply(preexisting); }, "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", "42K0E");
}
} // namespace
int main() {
    try { project_contract(); schema_and_generate(); errors_and_aggregate(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
