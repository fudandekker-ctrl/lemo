#include "cspark/catalyst/analysis/alias_resolution.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/runtime_replaceable.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected placeholder operation rejection");
}
// Schema-only fixture. It cannot generate rows or execute a kernel.
class GeneratorFixture final : public Generator {
public:
    explicit GeneratorFixture(bool ready = true) : ready_(ready) {}
    const Children &children() const override { return children_; }
    bool resolved() const override { return ready_; }
    d::LogicalType element_schema() const override { return d::LogicalType::STRUCT({{"g", d::LogicalType::INTEGER}}); }
    std::string node_name() const override { return "GeneratorFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return ready_ == static_cast<const GeneratorFixture &>(e).ready_; }
    size_t parameter_hash() const override { return ready_; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("fixture child arity");
        return std::make_shared<GeneratorFixture>(ready_);
    }
private:
    const bool ready_;
    const Children children_;
};
class RuntimeFixture final : public InheritAnalysisRules {
public:
    RuntimeFixture(Children parameters, Ptr replacement, bool custom = false)
        : InheritAnalysisRules(std::move(replacement)), parameters_(std::move(parameters)), custom_(custom) {}
    Children parameters() const override { return parameters_; }
    std::string node_name() const override { return "RuntimeFixture"; }
    std::string pretty_name() const override { return "original"; }
    std::string make_sql_string(const std::vector<std::string> &sql) const override {
        return custom_ ? "custom[" + sql.at(0) + "]" : InheritAnalysisRules::make_sql_string(sql);
    }
    std::string code_arguments() const override { return replacement()->as_code(); }
    JsonFields json_fields() const override { return {{"replacement", replacement()->to_json()}}; }
protected:
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const RuntimeFixture &>(expression);
        if (custom_ != other.custom_ || parameters_.size() != other.parameters_.size()) return false;
        for (size_t i = 0; i < parameters_.size(); ++i)
            if (!parameters_[i]->fast_equals(*other.parameters_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t result = custom_;
        for (const auto &parameter : parameters_) result ^= parameter->hash_code() + (result << 6) + (result >> 2);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("runtime fixture arity");
        return std::make_shared<RuntimeFixture>(parameters_, children[0], custom_);
    }
private:
    const Children parameters_;
    const bool custom_;
};
Expression::Ptr resolve(Expression::Ptr child, UnresolvedAlias::AliasFunctionPtr function = {}) {
    return AliasResolution::resolve(std::make_shared<UnresolvedAlias>(std::move(child), std::move(function)));
}
std::shared_ptr<const Alias> alias(Expression::Ptr child, UnresolvedAlias::AliasFunctionPtr function = {}) {
    auto result = std::dynamic_pointer_cast<const Alias>(resolve(std::move(child), std::move(function)));
    check(bool(result), "expected Alias");
    return result;
}
void run() {
    auto attribute = std::make_shared<AttributeReference>("a b", d::LogicalType::INTEGER, false,
        MetadataBuilder().put("field", true).build(), ExprId::new_expr_id(), std::vector<std::string>{"q"});
    auto pretty = std::make_shared<PrettyAttribute>(*attribute);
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
    check(PrettyAttribute(*unresolved).data_type() == d::LogicalType::SQLNULL, "other Attribute type is not accessed during pretty printing");
    auto one = std::make_shared<Literal>(d::Value(1));
    auto text = std::make_shared<Literal>(d::Value("a'b"));
    check(to_pretty_sql(attribute) == "a b" && to_pretty_sql(text) == "a'b", "pretty SQL omits identifier and string quoting");
    check(to_pretty_sql(one) == "1" && to_pretty_sql(std::make_shared<Literal>(d::Value(d::LogicalType::INTEGER))) == "NULL", "numeric and typed NULL formatting");
    auto boolean = std::make_shared<Literal>(d::Value(true));
    check(to_pretty_sql(boolean) == boolean->sql(), "non numeric native literal retains native SQL representation");
    int generated = 0;
    auto function = std::make_shared<const UnresolvedAlias::AliasFunction>([&](const Expression::Ptr &) { ++generated; return "custom"; });
    check(resolve(attribute, function) == attribute && resolve(unresolved, function) == unresolved && generated == 0, "NamedExpression identity precedes resolved and callback checks");
    auto named_alias = std::make_shared<Alias>(one, "existing");
    check(resolve(named_alias, function) == named_alias, "existing Alias identity preserved");
    auto pending = std::make_shared<UnresolvedAlias>(std::make_shared<GeneratorFixture>(false), function);
    check(AliasResolution::resolve(pending) == pending && generated == 0, "unresolved non-named child deferred before callback");
    auto generator = std::make_shared<GeneratorFixture>();
    auto outer = std::make_shared<GeneratorOuter>(generator);
    check(!outer->resolved() && !outer->nullable() && !outer->foldable() && outer->generator() == generator, "GeneratorOuter stays unresolved despite a resolved child");
    check(outer->element_schema() == generator->element_schema() && outer->data_type() == generator->data_type(), "outer generator delegates native schema and LIST type");
    check(outer->tree_pattern_bits().contains_pattern(TreePattern::GENERATOR), "actual outer Generator identity and pattern");
    check(outer->clone()->fast_equals(*outer), "outer generator copy");
    rejects([&] { outer->with_new_children({one}); });
    for (const Expression::Ptr &g : Expression::Children{generator, outer}) {
        auto multi = std::dynamic_pointer_cast<const MultiAlias>(resolve(g, function));
        check(multi && multi->child() == g && multi->names().empty(), "both resolved generators and unresolved outer wrapper receive empty MultiAlias before callback");
    }
    auto pending_outer = std::make_shared<UnresolvedAlias>(std::make_shared<GeneratorOuter>(std::make_shared<GeneratorFixture>(false)), function);
    check(AliasResolution::resolve(pending_outer) == pending_outer, "outer wrapper deferred until inner generator resolves");
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({attribute}));
    auto cast = compiler.bind_cast(std::make_shared<Cast>(attribute, d::LogicalType::BIGINT));
    check(alias(cast, function)->name() == attribute->name() && generated == 0, "Cast NamedExpression name wins over custom callback");
    check(to_pretty_sql(cast) == "a b", "implicit casts omitted in naming");
    cast->set_tag_value(Cast::user_specified_cast, std::monostate{});
    check(to_pretty_sql(cast).find("CAST(") != std::string::npos && to_pretty_sql(cast).find("BIGINT") != std::string::npos, "user-specified cast retained");
    check(cast->clone()->get_tag_value(Cast::user_specified_cast).has_value(), "user cast tag survives tree copy");
    auto struct_type = d::LogicalType::STRUCT({{"f x", d::LogicalType::INTEGER}});
    auto object = std::make_shared<AttributeReference>("s p", struct_type);
    auto field = std::make_shared<GetStructField>(object, 0);
    auto field_alias = alias(field, function);
    check(field_alias->name() == "s p.f x" && field_alias->metadata().empty() && generated == 0, "extract-only naming wins over custom callback");
    auto list_type = d::LogicalType::LIST(struct_type);
    auto list = std::make_shared<AttributeReference>("arr", list_type);
    auto array_field = std::make_shared<GetArrayStructFields>(list, StructField{"f x", d::LogicalType::INTEGER, true, {}, {}}, 0, 1, true);
    check(alias(array_field)->name() == "arr.f x", "array-of-struct field pretty form");
    auto coalesce = std::make_shared<Coalesce>(Expression::Children{attribute, one});
    auto automatic = alias(coalesce);
    check(automatic->metadata().get<std::string>(auto_generated_alias) == "true", "ordinary expressions receive string-valued autogenerated metadata");
    check(automatic->name() == "coalesce(a b, 1)" && automatic->expr_id() != alias(coalesce)->expr_id(), "ordinary names use recursively transformed inputs with fresh Alias identity");
    auto calculated = std::make_shared<Coalesce>(Expression::Children{object, object});
    auto calculated_field = std::make_shared<GetStructField>(calculated, 0);
    check(alias(calculated_field)->metadata().contains(auto_generated_alias), "non-extract subtree prevents extractOnly special branch");
    check(alias(calculated_field, function)->name() == "custom" && generated == 1, "callback precedes ordinary fallback");
    check(alias(text, function)->name() == "custom" && generated == 2, "callback also precedes Literal branch");
    check(alias(text)->name() == "a'b" && alias(text)->metadata().empty(), "Literal auto name has no autogenerated flag");
    auto runtime = std::make_shared<RuntimeFixture>(Expression::Children{attribute, text}, one);
    check(runtime->replacement() == one && runtime->children().size() == 1 && runtime->children()[0] == one,
        "analysis traverses replacement, not printed parameters");
    check(runtime->data_type() == one->data_type() && runtime->nullable() == one->nullable() &&
        same_type_annotations(runtime->type_annotations(), one->type_annotations()), "replacement supplies native type, annotations and nullability");
    check(runtime->tree_pattern_bits().contains_pattern(TreePattern::RUNTIME_REPLACEABLE) &&
        runtime->canonicalized()->fast_equals(*one->canonicalized()), "runtime classification and canonicalization delegate to replacement");
    check(runtime->sql() == "original(q.`a b`, 'a''b')" && to_pretty_sql(runtime) == "original(a b, a'b)",
        "pretty form prints original parameters rather than replacement");
    auto custom_runtime = std::make_shared<RuntimeFixture>(Expression::Children{text}, one, true);
    check(to_pretty_sql(custom_runtime) == "custom[a'b]", "runtime custom SQL rendering receives pretty original inputs");
    auto other_runtime = std::make_shared<RuntimeFixture>(Expression::Children{text}, one);
    check(!runtime->fast_equals(*other_runtime) && runtime->semantic_equals(*other_runtime),
        "different source parameters share replacement-based semantic identity");
    auto changed_runtime = std::dynamic_pointer_cast<const RuntimeFixture>(runtime->with_new_children({attribute}));
    check(changed_runtime->parameters()[1] == text && changed_runtime->replacement() == attribute &&
        changed_runtime->data_type() == attribute->data_type(), "analysis replacement rewrite preserves original parameter layout");
    check(alias(runtime)->name() == "original(a b, a'b)", "alias generation consumes runtime-specific pretty representation");
    auto inner = std::make_shared<UnresolvedAlias>(one);
    auto nested = std::make_shared<UnresolvedAlias>(inner);
    check(AliasResolution::has_unresolved_alias({nested}) && !AliasResolution::has_unresolved_alias({attribute}), "hasUnresolvedAlias inspects nested expression nodes");
    auto assigned = AliasResolution::assign_aliases({attribute, nested, pending});
    check(assigned[0] == attribute && assigned[2] == pending && std::dynamic_pointer_cast<const Alias>(assigned[1])->child() == one, "bottom-up assignment resolves nested wrappers and defers unbound child");
    check(!AliasResolution::has_unresolved_alias({assigned[1]}), "nested unresolved aliases eliminated without extra pass");
}
}
int main() {
    try { run(); std::cout << "Alias resolution contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
