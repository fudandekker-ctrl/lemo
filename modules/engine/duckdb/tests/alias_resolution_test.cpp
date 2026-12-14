#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/alias_resolution.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/optimizer/replace_expressions.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &reason="PrettyAttribute is a printing placeholder") {
    try { function(); } catch (const std::exception &error) { if(std::string(error.what())==reason)return; throw; }
    throw std::runtime_error("expected placeholder operation rejection");
}
// Schema-only fixture. It cannot generate rows or execute a kernel.
class GeneratorFixture final : public Generator {
    struct GCArgs{PreparedOrigin origin;bool ready;};friend struct lemo::catalyst::NodeFactory<GeneratorFixture>;
    static GCArgs prepare(PlanningOwnerAccess &,bool ready=true){return {capture_origin(),ready};}
public:
    GeneratorFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Generator(access,std::move(args.origin)),ready_(args.ready){}
    PlanningChildrenView<const Expression> children()const override{return member_view(children_);}
    bool resolved() const override { return ready_; }
    d::LogicalType element_schema() const override { return d::LogicalType::STRUCT({{"g", d::LogicalType::INTEGER}}); }
    std::string node_name() const override { return "GeneratorFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return ready_ == static_cast<const GeneratorFixture &>(e).ready_; }
    size_t parameter_hash() const override { return ready_; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("fixture child arity");
        return planning_node<GeneratorFixture>(ready_);
    }
private:
    const bool ready_;
    const std::vector<cppgc::Member<const Expression>> children_;
};
class RuntimeFixture final : public InheritAnalysisRules {
    using StoredParameters=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<StoredParameters,bool> fields;};
    friend struct lemo::catalyst::NodeFactory<RuntimeFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children parameters,Ptr replacement,bool custom=false){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{std::move(replacement)}),{FieldCodec<Children>::store(access,parameters),custom}};}
public:
    RuntimeFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:InheritAnalysisRules(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{InheritAnalysisRules::Trace(visitor);fields_.Trace(visitor);}
    Children parameters()const override{auto access=CurrentAccess::get();return FieldRead<StoredParameters>::read(access,fields_.get<0>());}
    bool custom()const{return fields_.get<1>();}
    std::string node_name() const override { return "RuntimeFixture"; }
    std::string pretty_name() const override { return "original"; }
    std::string make_sql_string(const std::vector<std::string> &sql) const override {
        return custom() ? "custom[" + sql.at(0) + "]" : InheritAnalysisRules::make_sql_string(sql);
    }
    std::string code_arguments() const override { return replacement()->as_code(); }
    JsonFields json_fields() const override { return {{"replacement", replacement()->to_json()}}; }
protected:
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const RuntimeFixture &>(expression);
        if (custom() != other.custom() || parameters().size() != other.parameters().size()) return false;
        for (size_t i = 0; i < parameters().size(); ++i)
            if (!parameters()[i]->fast_equals(*other.parameters()[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t result = custom();
        for (const auto &parameter : parameters()) result ^= parameter->hash_code() + (result << 6) + (result >> 2);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("runtime fixture arity");
        return planning_node<RuntimeFixture>(parameters(), children[0], custom());
    }
private:
    PlanningFields<StoredParameters,bool> fields_;
};
class AliasCount final:public lemo::execution::PlanningHeapObject{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<AliasCount>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:AliasCount(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable int value=0;
};
Expression::Ptr resolve(Expression::Ptr child, UnresolvedAlias::AliasFunctionPtr function = {}) {
    return AliasResolution::resolve(planning_node<UnresolvedAlias>(std::move(child), std::move(function)));
}
PlanningBorrow<const Alias> alias(Expression::Ptr child, UnresolvedAlias::AliasFunctionPtr function = {}) {
    auto result = planning_cast<const Alias>(resolve(std::move(child), std::move(function)));
    check(bool(result), "expected Alias");
    return result;
}
void run() {
    auto attribute = planning_node<AttributeReference>("a b", d::LogicalType::INTEGER, false,
        MetadataBuilder().put("field", true).build(), ExprId::new_expr_id(), std::vector<std::string>{"q"});
    auto pretty = planning_node<PrettyAttribute>(*attribute);
    check(pretty->sql() == "a b" && pretty->simple_string() == "a b" && pretty->nullable() && !pretty->foldable(), "PrettyAttribute is unquoted, nullable, nonfoldable");
    check(pretty->data_type() == d::LogicalType::INTEGER && pretty->metadata().empty(), "printing placeholder preserves only source name/type");
    rejects([&] { pretty->expr_id(); });
    rejects([&] { pretty->qualifier(); });
    rejects([&] { pretty->new_instance(); });
    rejects([&] { pretty->with_nullability(false); });
    rejects([&] { pretty->with_name("x"); });
    rejects([&] { pretty->with_qualifier({"x"}); });
    rejects([&] { pretty->with_metadata({}); });
    rejects([&] { pretty->with_expr_id(ExprId::new_expr_id()); });
    rejects([&] { pretty->with_data_type(d::LogicalType::BIGINT); });
    check(pretty->clone()->fast_equals(*pretty) && pretty->clone()->hash_code() == pretty->hash_code(), "placeholder copy has structural identity without ExprId");
    auto unresolved = UnresolvedAttribute::quoted("unbound");
    check(planning_node<PrettyAttribute>(*unresolved)->data_type() == d::LogicalType::SQLNULL, "other Attribute type is not accessed during pretty printing");
    auto one = planning_node<Literal>(d::Value(1));
    auto text = planning_node<Literal>(d::Value("a'b"));
    check(to_pretty_sql(attribute) == "a b" && to_pretty_sql(text) == "a'b", "pretty SQL omits identifier and string quoting");
    check(to_pretty_sql(one) == "1" && to_pretty_sql(planning_node<Literal>(d::Value(d::LogicalType::INTEGER))) == "NULL", "numeric and typed NULL formatting");
    auto boolean = planning_node<Literal>(d::Value(true));
    check(to_pretty_sql(boolean) == boolean->sql(), "non numeric native literal retains native SQL representation");
    auto access=CurrentAccess::get();auto observations=planning_node<AliasCount>();auto &generated=observations->value;
    auto function=UnresolvedAlias::AliasFunction::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const AliasCount> &captured,const Expression::Ptr &)->std::string{++captured->value;return "custom";});
    check(resolve(attribute, function) == attribute && resolve(unresolved, function) == unresolved && generated == 0, "NamedExpression identity precedes resolved and callback checks");
    auto named_alias = planning_node<Alias>(one, "existing");
    check(resolve(named_alias, function) == named_alias, "existing Alias identity preserved");
    auto pending = planning_node<UnresolvedAlias>(planning_node<GeneratorFixture>(false), function);
    check(AliasResolution::resolve(pending) == pending && generated == 0, "unresolved non-named child deferred before callback");
    auto generator = planning_node<GeneratorFixture>();
    auto outer = planning_node<GeneratorOuter>(generator);
    check(!outer->resolved() && !outer->nullable() && !outer->foldable() && outer->generator() == generator, "GeneratorOuter stays unresolved despite a resolved child");
    check(outer->element_schema() == generator->element_schema() && outer->data_type() == generator->data_type(), "outer generator delegates native schema and LIST type");
    check(outer->tree_pattern_bits().contains_pattern(TreePattern::GENERATOR), "actual outer Generator identity and pattern");
    check(outer->clone()->fast_equals(*outer), "outer generator copy");
    rejects([&] { outer->with_new_children({one}); },"GeneratorOuter requires Generator");
    for (const Expression::Ptr &g : Expression::Children{generator, outer}) {
        auto multi = planning_cast<const MultiAlias>(resolve(g, function));
        check(multi && multi->child() == g && multi->names().empty(), "both resolved generators and unresolved outer wrapper receive empty MultiAlias before callback");
    }
    auto pending_outer = planning_node<UnresolvedAlias>(planning_node<GeneratorOuter>(planning_node<GeneratorFixture>(false)), function);
    check(AliasResolution::resolve(pending_outer) == pending_outer, "outer wrapper deferred until inner generator resolves");
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({attribute}));
    auto cast = compiler.bind_cast(planning_node<Cast>(attribute, d::LogicalType::BIGINT));
    check(alias(cast, function)->name() == attribute->name() && generated == 0, "Cast NamedExpression name wins over custom callback");
    check(to_pretty_sql(cast) == "a b", "implicit casts omitted in naming");
    cast->set_tag_value(Cast::user_specified_cast, std::monostate{});
    check(to_pretty_sql(cast).find("CAST(") != std::string::npos && to_pretty_sql(cast).find("BIGINT") != std::string::npos, "user-specified cast retained");
    check(cast->clone()->get_tag_value(Cast::user_specified_cast).has_value(), "user cast tag survives tree copy");
    auto struct_type = d::LogicalType::STRUCT({{"f x", d::LogicalType::INTEGER}});
    auto object = planning_node<AttributeReference>("s p", struct_type);
    auto field = planning_node<GetStructField>(object, 0);
    auto field_alias = alias(field, function);
    check(field_alias->name() == "s p.f x" && field_alias->metadata().empty() && generated == 0, "extract-only naming wins over custom callback");
    auto list_type = d::LogicalType::LIST(struct_type);
    auto list = planning_node<AttributeReference>("arr", list_type);
    auto array_field = planning_node<GetArrayStructFields>(list, StructField{"f x", d::LogicalType::INTEGER, true, {}, {}}, 0, 1, true);
    check(alias(array_field)->name() == "arr.f x", "array-of-struct field pretty form");
    auto coalesce = planning_node<Coalesce>(Expression::Children{attribute, one});
    auto automatic = alias(coalesce);
    check(automatic->metadata().get<std::string>(auto_generated_alias) == "true", "ordinary expressions receive string-valued autogenerated metadata");
    check(automatic->name() == "coalesce(a b, 1)" && automatic->expr_id() != alias(coalesce)->expr_id(), "ordinary names use recursively transformed inputs with fresh Alias identity");
    auto calculated = planning_node<Coalesce>(Expression::Children{object, object});
    auto calculated_field = planning_node<GetStructField>(calculated, 0);
    check(alias(calculated_field)->metadata().contains(auto_generated_alias), "non-extract subtree prevents extractOnly special branch");
    check(alias(calculated_field, function)->name() == "custom" && generated == 1, "callback precedes ordinary fallback");
    check(alias(text, function)->name() == "custom" && generated == 2, "callback also precedes Literal branch");
    check(alias(text)->name() == "a'b" && alias(text)->metadata().empty(), "Literal auto name has no autogenerated flag");
    auto runtime = planning_node<RuntimeFixture>(Expression::Children{attribute, text}, one);
    check(runtime->replacement() == one && runtime->children().size() == 1 && runtime->children()[0] == one,
        "analysis traverses replacement, not printed parameters");
    check(runtime->data_type() == one->data_type() && runtime->nullable() == one->nullable() &&
        same_type_annotations(runtime->type_annotations(), one->type_annotations()), "replacement supplies native type, annotations and nullability");
    check(runtime->tree_pattern_bits().contains_pattern(TreePattern::RUNTIME_REPLACEABLE) &&
        runtime->canonicalized()->fast_equals(*one->canonicalized()), "runtime classification and canonicalization delegate to replacement");
    check(runtime->sql() == "original(q.`a b`, 'a''b')" && to_pretty_sql(runtime) == "original(a b, a'b)",
        "pretty form prints original parameters rather than replacement");
    auto custom_runtime = planning_node<RuntimeFixture>(Expression::Children{text}, one, true);
    check(to_pretty_sql(custom_runtime) == "custom[a'b]", "runtime custom SQL rendering receives pretty original inputs");
    auto other_runtime = planning_node<RuntimeFixture>(Expression::Children{text}, one);
    check(!runtime->fast_equals(*other_runtime) && runtime->semantic_equals(*other_runtime),
        "different source parameters share replacement-based semantic identity");
    auto changed_runtime = planning_cast<const RuntimeFixture>(runtime->with_new_children({attribute}));
    check(changed_runtime->parameters()[1] == text && changed_runtime->replacement() == attribute &&
        changed_runtime->data_type() == attribute->data_type(), "analysis replacement rewrite preserves original parameter layout");
    check(alias(runtime)->name() == "original(a b, a'b)", "alias generation consumes runtime-specific pretty representation");
    const auto extract_field=planning_node<Literal>(d::Value("year"));
    const auto extract_source=UnresolvedAttribute::quoted("pending_date");
    const auto extract=planning_node<Extract>(extract_field,extract_source,one);
    check(extract->parameters().size()==2 && extract->parameters()[0]==extract_field &&
        extract->parameters()[1]==extract_source && extract->children().size()==1 && extract->child()==one,
        "Extract preserves field/source parameters outside its sole analysis replacement child");
    check(extract->resolved() && !extract_source->resolved() && extract->references().empty() &&
        extract->data_type()==one->data_type() && extract->nullable()==one->nullable() &&
        same_type_annotations(extract->type_annotations(),one->type_annotations()),
        "Extract resolution/references/type/NULL/annotations follow only the analyzed replacement");
    check(extract->tree_pattern_bits().contains_pattern(TreePattern::RUNTIME_REPLACEABLE) &&
        extract->canonicalized()->fast_equals(*one->canonicalized()),"Extract keeps runtime replacement classification and semantic canonicalization");
    check(extract->make_sql_string({"'year'","d"})=="extract('year' FROM d)","Extract SQL retains standard FROM syntax");
    const auto other_extract=planning_node<Extract>(text,extract_source,one);
    check(!extract->fast_equals(*other_extract) && extract->semantic_equals(*other_extract),
        "Extract raw parameter identity remains distinct from replacement semantic identity");
    extract->set_tag_value(function_alias_tag,std::string("date_part"));
    check(extract->make_sql_string({"'year'","d"})=="date_part('year', d)","date_part function alias changes Extract argument separator");
    const auto changed_extract=planning_cast<const Extract>(extract->with_new_children({attribute}));
    check(changed_extract && changed_extract->field()==extract_field && changed_extract->source()==extract_source &&
        changed_extract->replacement()==attribute && changed_extract->get_tag_value(function_alias_tag)==std::optional<std::string>{"date_part"},
        "Extract replacement rewrite preserves original parameter identities and alias tag");
    check(changed_extract->data_type()==attribute->data_type() && changed_extract->references().size()==1,
        "Extract rewritten replacement supplies the new type and references");
    const auto extract_plan=planning_node<Project>(Project::ProjectList{planning_node<Alias>(extract,"v")},planning_node<OneRowRelation>());
    const auto replaced_extract=planning_cast<const Project>(planning_node<ReplaceExpressions>()->apply(extract_plan));
    check(planning_cast<const Alias>(replaced_extract->project_list()[0])->child()==one,
        "existing ReplaceExpressions consumes the standard Extract wrapper");
    rejects([&]{(void)planning_node<Extract>(extract_field,extract_source,Expression::Ptr{});},"Extract requires field, source and analyzed replacement");
    rejects([&]{(void)extract->with_new_children({one,text});},"Incorrect number of children");
    auto inner = planning_node<UnresolvedAlias>(one);
    auto nested = planning_node<UnresolvedAlias>(inner);
    check(AliasResolution::has_unresolved_alias({nested}) && !AliasResolution::has_unresolved_alias({attribute}), "hasUnresolvedAlias inspects nested expression nodes");
    auto assigned = AliasResolution::assign_aliases({attribute, nested, pending});
    check(assigned[0] == attribute && assigned[2] == pending && planning_cast<const Alias>(assigned[1])->child() == one, "bottom-up assignment resolves nested wrappers and defers unbound child");
    check(!AliasResolution::has_unresolved_alias({assigned[1]}), "nested unresolved aliases eliminated without extra pass");
}
}
int main() {
    try { lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();}); std::cout << "Alias resolution contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
