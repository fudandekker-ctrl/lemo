#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected annotation contract rejection");
}
TypeAnnotationsPtr require_annotations(TypeAnnotationsPtr annotations) {
    check(static_cast<bool>(annotations), "expected known type annotations");
    return annotations;
}
void contracts() {
    auto access = lemo::execution::CurrentAccess::get();
    const auto integer = d::LogicalType::INTEGER;
    const auto inner_type = d::LogicalType::STRUCT({{"value", integer}});
    const auto metadata = MetadataBuilder().put("keep", std::string("yes")).put("drop", true).build();
    const auto inner = TypeAnnotations::struct_type(inner_type, {{"value", integer, false, metadata, {}}});
    const auto type = d::LogicalType::STRUCT({{"nested", inner_type}});
    const auto annotations = TypeAnnotations::struct_type(type, {{"nested", inner_type, false, {}, inner}});
    auto attribute = planning_node<AttributeReference>("s", type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
    auto nested = planning_node<GetStructField>(attribute, 0);
    auto field = planning_node<GetStructField>(nested, 0);
    check(!field->nullable() && field->metadata() == metadata, "nested field annotations/NOT NULL survive extraction");
    auto nullable = planning_node<GetStructField>(attribute->with_nullability(true), 0);
    check(nullable->nullable(), "parent NULL proof dominates field proof");
    auto first = planning_node<Alias>(nested, "nested");
    auto relation = planning_node<LocalRelation>(LogicalPlan::Attributes{attribute});
    auto project = planning_node<Project>(Project::ProjectList{first}, relation);
    auto projected_field = planning_node<GetStructField>(project->output().at(0), 0);
    auto alias = planning_node<Alias>(projected_field, "v", ExprId::new_expr_id(), std::vector<std::string>{}, std::nullopt, std::vector<std::string>{"drop"});
    check(alias->metadata().contains("keep") && !alias->metadata().contains("drop"), "SPARK-34805 field metadata inherits with exclusions across Project");
    check(planning_node<Alias>(field, "v", ExprId::new_expr_id(), std::vector<std::string>{}, Metadata{})->metadata() == Metadata{}, "explicit empty metadata overrides inherited metadata");
    check(same_type_annotations(attribute->clone()->type_annotations(), annotations) &&
          same_type_annotations(attribute->new_instance()->type_annotations(), annotations) &&
          same_type_annotations(attribute->with_name("renamed")->type_annotations(), annotations) &&
          same_type_annotations(attribute->canonicalized()->type_annotations(), annotations), "attribute copy/canonicalization retain nested metadata");
    auto roundtrip = LocalRelation::from_schema(access, relation->schema());
    check(roundtrip->schema().fields == relation->schema().fields, "schema roundtrip preserves recursive facts");

    auto unknown = planning_node<AttributeReference>("u", type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotationsPtr{});
    auto unknown_field = planning_node<GetStructField>(unknown, 0);
    check(unknown_field->nullable() && !unknown_field->type_annotations(), "unknown annotations stay conservative");
    rejects([&] { unknown_field->metadata(); });
    check(!planning_node<Alias>(unknown, "u")->to_attribute()->type_annotations(), "Alias does not replace unknown with known-empty");
    auto raw = planning_node<AttributeReference>("raw", type, false);
    check(raw->type_annotations() && raw->type_annotations()->fields().at(0).nullable, "explicit raw native schema has known-empty metadata and conservative NULL");
    check(!attribute->with_data_type(inner_type)->type_annotations(), "type change invalidates field proof");
    rejects([&] { TypeAnnotations::struct_type(type, {}); });
    rejects([&] { TypeAnnotations::struct_type(type, {{"wrong", inner_type, false, {}, inner}}); });
    rejects([&] { validate_type_annotations(inner_type, annotations); });
    const auto wrong_case = d::LogicalType::STRUCT({{"NESTED", inner_type}});
    rejects([&] { validate_type_annotations(wrong_case, annotations); });
    for (const auto &collection : {d::LogicalType::LIST(inner_type), d::LogicalType::ARRAY(inner_type, 2)}) {
        const auto a = require_annotations(TypeAnnotations::collection(collection, false, inner));
        const auto nullable_collection = require_annotations(a->as_nullable());
        const auto nullable_element = require_annotations(nullable_collection->children().at(0));
        check(!a->contains_null().value() && nullable_collection->contains_null().value() && nullable_element->fields().at(0).nullable, "collection NULL normalization is recursive");
        check(nullable_element->fields().at(0).metadata == metadata, "normalization preserves metadata");
        rejects([&] { TypeAnnotations::collection(collection, false, annotations); });
    }
    auto map = require_annotations(TypeAnnotations::map(d::LogicalType::MAP(integer, inner_type), false, {}, inner));
    auto nullable_map = require_annotations(map->as_nullable());
    auto nullable_map_value = require_annotations(nullable_map->children().at(1));
    check(nullable_map_value->fields().at(0).nullable, "map NULL normalization");
    rejects([&] { TypeAnnotations::collection(integer, false); });
    rejects([&] { TypeAnnotations::map(integer, false); });

    auto scalar = planning_node<ScalarSubquery>(relation);
    check(same_type_annotations(scalar->type_annotations(), annotations), "scalar subquery preserves nested output annotations");
    auto lateral = planning_node<LateralSubquery>(relation);
    check(same_type_annotations(require_annotations(lateral->type_annotations())->fields().at(0).type_annotations, annotations), "lateral schema wraps output annotations");
    auto bound = BindReferences::bind_reference(attribute, AttributeSeq({attribute->with_nullability(true)}));
    check(bound->nullable() && same_type_annotations(bound->type_annotations(), annotations), "binding retains expression type annotations and takes input slot NULL flag");
    auto array_type = d::LogicalType::LIST(type);
    auto array_attribute = planning_node<AttributeReference>("a", array_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::collection(array_type, false, annotations));
    auto name = planning_node<Literal>(d::Value("nested"));
    const ExtractValue::Resolver resolver = [](const std::string &a, const std::string &b) { return a == b; };
    auto array_field = planning_cast<const GetArrayStructFields>(ExtractValue::apply(array_attribute, name, resolver));
    check(array_field && !array_field->contains_null() && same_type_annotations(require_annotations(array_field->type_annotations())->children().at(0), inner), "array field factory carries recursive annotations and derives element NULL flag");
    auto array_item = planning_node<GetArrayItem>(array_attribute, planning_node<Literal>(d::Value(0)));
    check(same_type_annotations(array_item->type_annotations(), annotations), "array item preserves element annotations");
    auto unknown_array = planning_node<AttributeReference>("a", array_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotationsPtr{});
    rejects([&] { ExtractValue::apply(unknown_array, name, resolver); });
    auto map_type = d::LogicalType::MAP(integer, type);
    auto map_attribute = planning_node<AttributeReference>("m", map_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotations::map(map_type, false, {}, annotations));
    check(same_type_annotations(planning_node<GetMapValue>(map_attribute, planning_node<Literal>(d::Value(1)))->type_annotations(), annotations), "map lookup preserves value annotations");

    auto nullable_annotations = require_annotations(annotations)->as_nullable();
    auto normalized = attribute->with_type_annotations(nullable_annotations);
    auto changed_metadata = TypeAnnotations::struct_type(type, {{"nested", inner_type, false, metadata, inner}});
    auto changed_attribute = attribute->with_type_annotations(changed_metadata);
    check(!changed_attribute->fast_equals(*attribute) && !changed_attribute->canonicalized()->fast_equals(*attribute->canonicalized()), "nested metadata affects full and canonical type identity");
    auto metadata_plan = planning_node<Project>(Project::ProjectList{changed_attribute}, relation);
    check(LogicalPlanIntegrity::has_unique_expr_ids_for_output(metadata_plan).has_value(), "ExprId integrity preserves nested metadata distinction");
    check(!LogicalPlanIntegrity::validate_schema_output(*metadata_plan, *relation), "schema compatibility ignores metadata as upstream");
    auto only_null_changed = planning_node<Project>(Project::ProjectList{normalized}, relation);
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(only_null_changed), "ExprId integrity ignores recursive NULL flags");
    auto different_inner = TypeAnnotations::struct_type(inner_type, {{"value", integer, false, {}, {}}});
    auto different = TypeAnnotations::struct_type(type, {{"nested", inner_type, false, {}, different_inner}});
    auto changed = attribute->with_type_annotations(different);
    check(!attribute->fast_equals(*changed) && !attribute->canonicalized()->fast_equals(*changed->canonicalized()), "nested metadata participates in structural/canonical type identity");
    auto invalid = planning_node<Project>(Project::ProjectList{changed}, relation);
    check(LogicalPlanIntegrity::has_unique_expr_ids_for_output(invalid).has_value(), "ExprId integrity detects nested metadata type conflict");
    check(!LogicalPlanIntegrity::validate_schema_output(*relation, *planning_node<LocalRelation>(LogicalPlan::Attributes{changed})), "schema compatibility ignores metadata as source equalsIgnoreNullability");
    const auto tuple = d::LogicalType::TUPLE(d::vector<d::LogicalType>{integer});
    auto logical_tuple = TypeAnnotations::struct_type(tuple, {{"", integer, false, metadata, {}}});
    auto native_tuple = TypeAnnotations::native_empty(tuple);
    check(!same_type_ignoring_nullability_and_metadata(tuple, logical_tuple, tuple, native_tuple), "native tuple display names cannot replace explicit logical names");
    auto nullable_tuple = TypeAnnotations::struct_type(tuple, {{"", integer, true, {}, {}}});
    check(same_type_ignoring_nullability_and_metadata(tuple, logical_tuple, tuple, nullable_tuple), "tuple schema identity ignores only NULL and metadata");
    for (const auto &collection_type : {d::LogicalType::LIST(tuple), d::LogicalType::ARRAY(tuple, 2)}) {
        auto logical_collection = TypeAnnotations::collection(collection_type, false, logical_tuple);
        check(!same_type_ignoring_nullability_and_metadata(collection_type, logical_collection, collection_type, TypeAnnotations::native_empty(collection_type)), "schema comparison finds renamed tuple fields nested in collections");
    }
    const auto map_tuple = d::LogicalType::MAP(integer, tuple);
    check(!same_type_ignoring_nullability_and_metadata(map_tuple, TypeAnnotations::map(map_tuple, false, {}, logical_tuple), map_tuple, TypeAnnotations::native_empty(map_tuple)), "schema comparison finds renamed tuple fields nested in maps");

}
}

TEST(CatalystTypeAnnotations, AnnotationPropagationAndRejection) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
