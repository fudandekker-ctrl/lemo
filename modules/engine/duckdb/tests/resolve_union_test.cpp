#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/resolve_union.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/widen_set_operation_types.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class E,class F> void rejects(F f,const char *message) { try { f(); } catch (const E &error) { check(std::string(error.what()).find(message)!=std::string::npos,"unexpected union rejection diagnostic"); return; } throw std::runtime_error("expected union resolution rejection"); }
template<class F> AnalysisException failure(F f, const char *condition) {
    try { f(); } catch (const AnalysisException &error) { check(error.condition == condition, "unexpected union diagnostic identity"); return error; }
    throw std::runtime_error("expected union analysis failure");
}
auto attr(std::string name, d::LogicalType type = d::LogicalType::INTEGER, bool nullable = true) { return planning_node<AttributeReference>(std::move(name), std::move(type), nullable); }
auto relation(LogicalPlan::Attributes attrs) { return planning_node<LocalRelation>(std::move(attrs)); }
auto single(d::LogicalType type) { return relation({attr("s", std::move(type))}); }
PlanningBorrow<const Union> resolved_union(const ResolveUnion &rule, LogicalPlan::Children children, bool missing = true) {
    auto result = planning_cast<const Union>(rule.apply(planning_node<Union>(std::move(children), true, missing)));
    check(result && !result->by_name() && !result->allow_missing_col(), "source by-name union becomes positional binary tree"); return result;
}
std::vector<d::Value> project_values(d::Connection &connection, const PlanningBorrow<const Project> &project, const std::vector<d::Value> &values) {
    check(project && project->child()->output().size() == 1 && project->project_list().size() == 1, "one-column execution fixture");
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(project->child()->output()));
    auto native = compiler.compile(project->project_list()[0]);
    auto snapshot = lemo::snapshot_native_expression(connection, *native);
    d::DuckDB recovered_database(nullptr); d::Connection recovered(recovered_database);
    auto restored = lemo::restore_native_expression(recovered, snapshot);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {project->child()->output()[0]->data_type()}); input.SetChildCardinality(values.size());
    for (size_t i = 0; i < values.size(); ++i) input.data[0].SetValue(i, values[i]);
    d::Vector output(restored->GetReturnType());
    recovered.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*recovered.context, *restored); executor.ExecuteExpression(input, output); });
    std::vector<d::Value> result; for (size_t i = 0; i < values.size(); ++i) result.push_back(output.GetValue(i)); return result;
}
void equal(const d::Value &a, const d::Value &b, const char *message) { check(d::Value::NotDistinctFrom(a, b), message); }
class Resolution final : public RuleExecutor<LogicalPlan> {
    using Rules=std::vector<PlanningBorrow<const Rule<LogicalPlan>>>;
    struct GCArgs{std::tuple<std::vector<cppgc::Member<const Rule<LogicalPlan>>>> fields;};
    friend struct lemo::catalyst::NodeFactory<Resolution>;
    static GCArgs prepare(PlanningOwnerAccess &access,Rules rules){return {{FieldCodec<Rules>::store(access,rules)}};}
public:
    Resolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
    std::string name()const override{return "UnionResolutionNativeFixture";}
protected:
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"ResolutionFixture",fixed_point(10,true),FieldRead<std::vector<cppgc::Member<const Rule<LogicalPlan>>>>::read(access,fields_.get<0>())}};}
private:PlanningFields<std::vector<cppgc::Member<const Rule<LogicalPlan>>>> fields_;
};
void run() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto binder=ResolveUnion::BindNamedStruct::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,const PlanningBorrow<const CreateNamedStruct> &s)->PlanningBorrow<const CreateNamedStruct>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.bind_named_struct(s);});
    auto rule = planning_node<ResolveUnion>(binder);
    auto left = relation({attr("i"), attr("u", d::LogicalType::DECIMAL(38, 18)), attr("b", d::LogicalType::TINYINT), attr("d", d::LogicalType::DOUBLE)});
    auto right = relation({attr("u", d::LogicalType::DECIMAL(38, 18)), attr("b", d::LogicalType::TINYINT), attr("d", d::LogicalType::DOUBLE), attr("i")});
    auto ordered = resolved_union(*rule, {left, right}, false);
    auto right_project = planning_cast<const Project>(ordered->children()[1]);
    check(ordered->children()[0] == left && right_project->project_list()[0] == right->output()[3] && right_project->project_list()[3] == right->output()[2], "upstream ordinary by-name reorder");
    auto missing = relation({attr("u", d::LogicalType::DECIMAL(38, 18)), attr("d", d::LogicalType::DOUBLE), attr("i")});
    auto padded = resolved_union(*rule, {left, missing});
    auto padded_right = planning_cast<const Project>(padded->children()[1]);
    auto null_alias = planning_cast<const Alias>(padded_right->project_list()[2]);
    check(padded->children()[0] == left && null_alias && null_alias->name() == "b" && null_alias->data_type() == d::LogicalType::TINYINT && null_alias->nullable(), "upstream missing primitive gets typed NULL Alias");
    auto third = relation({attr("u", d::LogicalType::DECIMAL(38, 18)), attr("i")});
    auto reduced = resolved_union(*rule, {left, missing, third});
    check(planning_cast<const Union>(reduced->children()[0]) && reduced->output().size() == 4, "source n-ary reduceLeft uses already aligned left subtree");
    auto extra = relation({attr("i"), attr("tail")});
    auto one = relation({attr("i")});
    auto extra_result = resolved_union(*rule, {one, extra}, false);
    check(extra_result->children()[1]->output().size() == 2 && !extra_result->resolved(), "right-only columns remain for later CheckAnalysis");
    auto reverse = resolved_union(*rule, {one, extra});
    check(planning_cast<const Project>(reverse->children()[0]) && reverse->resolved() && reverse->output().size() == 2, "allowMissing also projects NULL into left");
    auto absent = failure([&] { resolved_union(*rule, {left, missing}, false); }, "_LEGACY_ERROR_TEMP_1201");
    check(absent.parameters.at("colName") == "b" && absent.sql_state.empty(), "legacy source missing-column parameters and absent SQLSTATE");
    auto duplicate = relation({attr("Z"), attr("z"), attr("A"), attr("a")});
    auto duplication = failure([&] { resolved_union(*rule, {duplicate, left}); }, "COLUMN_ALREADY_EXISTS");
    check(duplication.parameters.at("columnName") == "`a`" && duplication.sql_state == "42711", "duplicates are normalized and sorted before choosing error");
    auto sensitive=planning_node<ResolveUnion>(ResolveUnion::Options{true},binder);
    auto sensitive_left = relation({attr("A"), attr("a")});
    check(resolved_union(*sensitive, {sensitive_left, relation({attr("a"), attr("A")})}, false)->resolved(), "case-sensitive distinct top-level names");
    auto native_small = relation({attr("i", d::LogicalType::SMALLINT)}), native_big = relation({attr("i", d::LogicalType::BIGINT)});
    auto unchanged_types = resolved_union(*rule, {native_small, native_big}, false);
    check(!unchanged_types->resolved() && planning_cast<const Project>(unchanged_types->children()[1])->project_list()[0] == native_big->output()[0], "ResolveUnion does not coerce primitive types");
    auto finder=WidenSetOperationTypes::FindWiderType::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,const std::vector<AnnotatedType> &types)->std::optional<AnnotatedType>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.find_set_operation_type(types);});
    auto caster=CastSupport::CastFactory::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(value),std::move(type)));});
    auto widening=planning_node<WidenSetOperationTypes>(finder,caster);
    auto pipeline = planning_node<Resolution>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{rule,widening})->execute(planning_node<Union>(LogicalPlan::Children{native_small, native_big}, true, false));
    check(pipeline->resolved() && pipeline->output()[0]->data_type() == d::LogicalType::BIGINT, "actual RuleExecutor performs alignment then native coercion");

    const auto lb = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}, {"y", d::LogicalType::INTEGER}});
    const auto rb = d::LogicalType::STRUCT({{"y", d::LogicalType::INTEGER}, {"z", d::LogicalType::INTEGER}});
    const auto lt = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", lb}});
    const auto rt = d::LogicalType::STRUCT({{"b", rb}, {"c", d::LogicalType::INTEGER}});
    auto structs = resolved_union(*rule, {single(lt), single(rt)});
    check(structs->resolved(), "nested structs are aligned in both directions");
    auto lproj = planning_cast<const Project>(structs->children()[0]);
    auto rproj = planning_cast<const Project>(structs->children()[1]);
    auto lvalue = d::Value::STRUCT({{"a", d::Value(1)}, {"b", d::Value::STRUCT({{"x", d::Value(7)}, {"y", d::Value(8)}})}});
    auto rvalue = d::Value::STRUCT({{"b", d::Value::STRUCT({{"y", d::Value(2)}, {"z", d::Value(3)}})}, {"c", d::Value(4)}});
    const auto nil = d::Value(d::LogicalType::INTEGER);
    auto actual_left = project_values(connection, lproj, {lvalue, d::Value(lt)});
    auto actual_right = project_values(connection, rproj, {rvalue, d::Value(rt)});
    equal(actual_left[0], d::Value::STRUCT({{"a", d::Value(1)}, {"b", d::Value::STRUCT({{"x", d::Value(7)}, {"y", d::Value(8)}, {"z", nil}})}, {"c", nil}}), "left nested struct keeps existing fields and appends missing fields");
    equal(actual_right[0], d::Value::STRUCT({{"a", nil}, {"b", d::Value::STRUCT({{"x", nil}, {"y", d::Value(2)}, {"z", d::Value(3)}})}, {"c", d::Value(4)}}), "right nested struct follows target order and preserves right-only fields");
    check(actual_left[1].IsNull() && actual_right[1].IsNull(), "NULL struct remains whole NULL rather than struct of NULL fields");
    auto field_error = failure([&] { resolved_union(*rule, {single(lt), single(rt)}, false); }, "FIELD_NOT_FOUND");
    check(field_error.parameters.at("fieldName") == "`a`" && field_error.sql_state == "42704", "nested field missing error identity");
    rejects<std::logic_error>([&] { resolved_union(*planning_node<ResolveUnion>(), {single(lt), single(rt)}); }, "ResolveUnion native named struct binding is not configured");

    const auto sa = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}});
    const auto sb = d::LogicalType::STRUCT({{"b", d::LogicalType::INTEGER}});
    auto arrays = resolved_union(*rule, {single(d::LogicalType::LIST(sa)), single(d::LogicalType::LIST(sb))});
    auto ap = planning_cast<const Project>(arrays->children()[1]);
    const auto source_array = d::Value::LIST(sb, {d::Value::STRUCT({{"b", d::Value(9)}}), d::Value(sb)});
    auto array_values = project_values(connection, ap, {source_array, d::Value(d::LogicalType::LIST(sb)), d::Value::LIST(sb, {})});
    const auto merged_element = d::ListType::GetChildType(ap->output()[0]->data_type());
    equal(array_values[0], d::Value::LIST(merged_element, {d::Value::STRUCT({{"a", nil}, {"b", d::Value(9)}}), d::Value(merged_element)}), "array lambda recursively adds fields and preserves NULL elements");
    check(array_values[1].IsNull(), "NULL array stays NULL"); equal(array_values[2], d::Value::LIST(merged_element, {}), "empty array stays empty");
    auto deep_arrays = resolved_union(*rule, {single(d::LogicalType::LIST(d::LogicalType::LIST(sa))), single(d::LogicalType::LIST(d::LogicalType::LIST(sb)))});
    auto dp = planning_cast<const Project>(deep_arrays->children()[1]);
    auto deep_input = d::Value::LIST(d::LogicalType::LIST(sb), {source_array, d::Value(d::LogicalType::LIST(sb))});
    auto deep_result = project_values(connection, dp, {deep_input});
    equal(deep_result[0], d::Value::LIST(d::LogicalType::LIST(merged_element), {array_values[0], d::Value(d::LogicalType::LIST(merged_element))}), "arrays nested in arrays retain separate lexical scopes through restore");
    auto struct_array_left = d::LogicalType::STRUCT({{"b", d::LogicalType::LIST(sa)}});
    auto struct_array_right = d::LogicalType::STRUCT({{"b", d::LogicalType::LIST(sb)}});
    auto struct_arrays = resolved_union(*rule, {single(struct_array_left), single(struct_array_right)});
    auto sap = planning_cast<const Project>(struct_arrays->children()[1]);
    auto sa_values = project_values(connection, sap, {d::Value::STRUCT({{"b", source_array}}), d::Value(struct_array_right), d::Value::STRUCT({{"b", d::Value(d::LogicalType::LIST(sb))}})});
    equal(sa_values[0], d::Value::STRUCT({{"b", array_values[0]}}), "struct containing array of structs follows source nested-array scenario");
    check(sa_values[1].IsNull(), "outer NULL struct skips nested array body");
    equal(sa_values[2], d::Value::STRUCT({{"b", d::Value(d::LogicalType::LIST(merged_element))}}), "non-NULL outer struct with NULL array remains distinct");
    auto map_left = single(d::LogicalType::MAP(d::LogicalType::INTEGER, sa)), map_right = single(d::LogicalType::MAP(d::LogicalType::INTEGER, sb));
    auto maps = resolved_union(*rule, {map_left, map_right}, false);
    auto map_alias = planning_cast<const Alias>(planning_cast<const Project>(maps->children()[1])->project_list()[0]);
    check(map_alias && map_alias->child() == map_right->output()[0] && maps->resolved(), "nested maps remain unrewritten while source Union structural resolution ignores field names");

    // Fixed type helper ignores leaf types and nullability but compares complex field names recursively.
    auto exact = [](const auto &a, const auto &b) { return a == b; };
    check(same_type_structure_by_name(AnnotatedType(d::LogicalType::INTEGER), AnnotatedType(d::LogicalType::VARCHAR), exact), "primitive compatibility belongs to later rules");
    check(!same_type_structure_by_name(AnnotatedType(d::LogicalType::MAP(d::LogicalType::INTEGER, sa)), AnnotatedType(d::LogicalType::MAP(d::LogicalType::INTEGER, sb)), exact), "map structure is inspected even when rewrite is unsupported");
    auto facts = TypeAnnotations::struct_type(sa, {{"a", d::LogicalType::INTEGER, false, MetadataBuilder().put("owner", std::string("left")).build(), {}}});
    auto literal = planning_node<Literal>(d::Value(sa), facts);
    check(literal->clone()->fast_equals(*literal) && same_type_annotations(literal->type_annotations(), facts) && literal->semantic_hash() == literal->clone()->semantic_hash(), "typed NULL keeps nested annotations in identity and copy");
    check(!literal->fast_equals(*planning_node<Literal>(d::Value(sa))), "different NULL type annotations retain distinct identity");
    rejects<std::invalid_argument>([&] { planning_node<Literal>(d::Value(sb), facts); }, "annotations differ from native type");
    auto annotated_left = planning_node<AttributeReference>("s", sa, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto nullable_facts = TypeAnnotations::struct_type(sa, {{"a", d::LogicalType::INTEGER, true, {}, {}}});
    auto annotated_right = planning_node<AttributeReference>("s", sa, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, nullable_facts);
    auto merged = planning_node<Union>(relation({annotated_left}), relation({annotated_right}))->output()[0];
    check(merged->expr_id() == annotated_left->expr_id() && merged->type_annotations()->fields()[0].nullable && merged->type_annotations()->fields()[0].metadata == facts->fields()[0].metadata, "Union merges field NULL flags by position and preserves left metadata/identity");
    auto guarded = planning_node<If>(Literal::true_literal(), literal, literal);
    check(same_type_annotations(guarded->type_annotations(), facts), "typed struct NULL guard preserves exact branch schema");
    const auto list_sa = d::LogicalType::LIST(sa);
    auto list_facts = TypeAnnotations::collection(list_sa, false, facts);
    auto list_nullable = TypeAnnotations::collection(list_sa, true, nullable_facts);
    auto list_attr = planning_node<AttributeReference>("v", list_sa, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, list_facts);
    auto list_other = planning_node<AttributeReference>("v", list_sa, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, list_nullable);
    auto list_output = planning_node<Union>(relation({list_attr}), relation({list_other}))->output()[0]->type_annotations();
    check(*list_output->contains_null() && list_output->children()[0]->fields()[0].nullable, "Union recursively ORs array and struct flags");
    auto unknown = planning_node<AttributeReference>("s", sa, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotationsPtr{});
    check(!planning_node<Union>(relation({unknown}), relation({annotated_left}))->output()[0]->type_annotations(), "unknown left metadata remains unknown");
    check(planning_node<Union>(relation({annotated_left}), relation({unknown}))->output()[0]->type_annotations()->fields()[0].nullable, "unknown right flags conservatively nullable while left metadata remains known");
    auto triple_structs = resolved_union(*rule, {single(lt), single(rt), single(sa)});
    check(triple_structs->resolved() && triple_structs->output()[0]->type_annotations()->fields()[1].nullable, "third branch adds whole NULL nested struct with original target schema");
    const auto pair_ab = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", d::LogicalType::INTEGER}});
    const auto pair_ba = d::LogicalType::STRUCT({{"b", d::LogicalType::INTEGER}, {"a", d::LogicalType::INTEGER}});
    auto reordered_fields = resolved_union(*rule, {single(pair_ab), relation({attr("s", pair_ba, false)})}, false);
    auto reordered_project = planning_cast<const Project>(reordered_fields->children()[1]);
    auto reordered_alias = planning_cast<const Alias>(reordered_project->project_list()[0]);
    check(planning_cast<const CreateNamedStruct>(reordered_alias->child()) != nullptr, "nonnullable struct does not receive unnecessary If guard");
    equal(project_values(connection, reordered_project, {d::Value::STRUCT({{"b", d::Value(11)}, {"a", d::Value(12)}})})[0], d::Value::STRUCT({{"a", d::Value(12)}, {"b", d::Value(11)}}), "same fields in different order work without allowing missing columns");
    auto unresolved_child = planning_node<Project>(Project::ProjectList{planning_node<Alias>(UnresolvedAttribute::quoted("pending"), "i")}, one);
    auto unresolved_union = planning_node<Union>(LogicalPlan::Children{unresolved_child, one}, true, true);
    check(rule->apply(unresolved_union) == unresolved_union, "unresolved children guard precedes dangerous output getters");
    auto tagged = planning_node<Union>(LogicalPlan::Children{one, extra}, true, true, SetOperationOptions{false});
    const TreeNodeTag<std::string> tag{"resolve-union-test"}; tagged->set_tag_value(tag, std::string("preserve"));
    auto tagged_result = planning_cast<const Union>(rule->apply(tagged));
    check(!tagged_result->options().lazy_output && tagged_result->get_tag_value(tag) == "preserve", "query output option and analysis tags survive source replacement");
    check(rule->apply(tagged_result) == tagged_result, "positional replacement is stable under repeated application");
    Origin origin; origin.line = 44;
    auto located = CurrentOrigin::with_origin(origin, [&] { return planning_node<Union>(LogicalPlan::Children{left, missing}, true, false); });
    auto located_error = failure([&] { rule->apply(located); }, "_LEGACY_ERROR_TEMP_1201");
    check(located_error.origin.line == 44, "errors inherit current analysis rule origin rather than unrelated attribute origin");
    auto empty = relation({});
    check(resolved_union(*rule, {empty, empty})->output().empty(), "zero-column by-name Union");
    auto unary = planning_node<Union>(LogicalPlan::Children{one}, true, true);
    check(rule->apply(unary) == one, "single-child reduceLeft is unchanged source child");
    auto positional = planning_node<Union>(one, one);
    check(rule->apply(positional) == positional, "positional Union is not processed");
    auto analyzed = planning_node<Union>(LogicalPlan::Children{left, right}, true, false); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "analyzed subtree is not traversed");
}
}
int main() { try { lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();}); std::cout << "ResolveUnion source and native composition contracts passed\n"; return 0; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
