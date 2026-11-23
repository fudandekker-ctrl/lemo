#include "cspark/native_planning/aggregate_state_binding.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/common/native_engine_identity.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <type_traits>
namespace {
namespace d=duckdb;namespace c=cspark::catalyst;
using Binding=cspark::NativeAggregateStateBinding;
using Function=std::shared_ptr<const c::NativeAggregateFunction>;
static_assert(!std::is_copy_constructible<Binding>::value && !std::is_default_constructible<Binding>::value,
    "native state tickets are issued only by their owner factory");
void check(bool value,const char *text) {if(!value)throw std::runtime_error(text);}
template<class F> void rejects(F body,const char *text) {
    try {body();}catch(const std::exception &error) {if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}
    throw std::runtime_error("expected native state identity refusal");
}
void sql(d::Connection &connection,const std::string &text) {
    auto result=connection.Query(text);result->Complete();if(result->HasError())throw std::runtime_error(result->GetError());
}
auto attribute(const char *name,const d::LogicalType &type) {return std::make_shared<c::AttributeReference>(name,type);}
// Negative provider: forwards observed metadata but cannot be admitted by the
// production owner's RTTI/restore path. It supplies no successful native kernel.
class ForeignDefinition final : public c::NativeAggregateDefinition {
public:
    explicit ForeignDefinition(std::shared_ptr<const c::NativeAggregateDefinition> source):source_(std::move(source)) {}
    const std::vector<c::AnnotatedType> &argument_types() const override {return source_->argument_types();}
    const c::AnnotatedType &result_type() const override {return source_->result_type();}
    const d::LogicalType &state_type() const override {return source_->state_type();}
    const std::string &name() const override {return source_->name();}
    bool nullable() const override {return source_->nullable();}
    std::shared_ptr<const c::Literal> default_result() const override {return source_->default_result();}
    bool deterministic() const override {return source_->deterministic();}
    bool throwable() const override {return source_->throwable();}
    bool order_dependent() const override {return source_->order_dependent();}
    bool equals(const c::NativeAggregateDefinition &other) const override {return this==&other;}
    size_t hash_code() const override {return source_->hash_code();}
private:
    const std::shared_ptr<const c::NativeAggregateDefinition> source_;
};
void identity_contracts() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto input=attribute("value",d::LogicalType::INTEGER);
    auto count=cspark::bind_native_count(connection,input);
    auto same=cspark::bind_native_count(connection,attribute("different_occurrence",d::LogicalType::INTEGER));
    auto star=cspark::bind_native_count_star(connection);
    auto a=cspark::qualify_native_aggregate_state(connection,*count),b=cspark::qualify_native_aggregate_state(connection,*same);
    auto s=cspark::qualify_native_aggregate_state(connection,*star);
    check(a->equals(*b) && a->function_identity()==b->function_identity(),"equivalent actual definitions changed exact state identity");
    check(a->carrier_type().EqualsIncludingCollation(s->carrier_type()) && !a->equals(*s) &&
        a->function_identity()!=s->function_identity(),"same carrier collapsed Count argument and CountStar roles");
    check(a->arguments()==std::vector<d::LogicalType>{d::LogicalType::INTEGER} && s->arguments().empty(),"actual native argument signature lost");
    check(a->state_type().IsAggregateState() && a->state_type().EqualsIncludingCollation(count->definition()->state_type()) &&
        a->carrier_type().EqualsIncludingCollation(cspark::native_boundary_storage_type(a->state_type())) &&
        a->engine_version()==d::DuckDB::LibraryVersion() &&
        a->codec_identity()==std::string("CSPARK_NATIVE_IO_1:")+cspark::native_engine_build_id,"state/carrier/codec does not reuse actual native owner facts");
    const auto &identity=a->function_identity();
    check(identity.size()>128 && identity.find('\0')==std::string::npos &&
        identity.find("native-aggregate-state-identity:1:")==0,"binary metadata identity is incomplete or unsafe text");
    a->revalidate(connection,*same);
    rejects([&]{a->revalidate(connection,*star);},"differs from its actual definition");
    auto unknown=input->with_type_annotations({});
    auto annotated=cspark::bind_native_count(connection,unknown);
    auto annotation_binding=cspark::qualify_native_aggregate_state(connection,*annotated);
    // native_empty(INTEGER) is nullptr in the owning annotation model; these
    // scalar attachments are the same contract, not a distinct unknown record.
    check(a->equals(*annotation_binding) && a->function_identity()==annotation_binding->function_identity(),
        "equivalent empty scalar annotations changed state identity");
    a->revalidate(connection,*annotated);
    const auto record_type=d::LogicalType::STRUCT({{"field",d::LogicalType::INTEGER}});
    const auto record=[&](const char *tag) {
        auto metadata=c::MetadataBuilder().put("source_tag",std::string(tag)).build();
        auto annotations=c::TypeAnnotations::struct_type(record_type,{{"field",d::LogicalType::INTEGER,true,metadata,c::TypeAnnotations::native_empty(d::LogicalType::INTEGER)}});
        return std::make_shared<c::AttributeReference>("record",record_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    };
    auto record_a=cspark::bind_native_count(connection,record("a")),record_b=cspark::bind_native_count(connection,record("b"));
    auto record_unknown=cspark::bind_native_count(connection,record("a")->with_type_annotations({}));
    auto record_binding_a=cspark::qualify_native_aggregate_state(connection,*record_a),record_binding_b=cspark::qualify_native_aggregate_state(connection,*record_b);
    check(!record_binding_a->equals(*record_binding_b) && record_binding_a->function_identity()!=record_binding_b->function_identity(),
        "native argument field metadata was dropped from exact identity");
    auto record_unknown_binding=cspark::qualify_native_aggregate_state(connection,*record_unknown);
    check(!record_binding_a->equals(*record_unknown_binding) &&
        record_binding_a->function_identity()!=record_unknown_binding->function_identity(),
        "unknown record annotations replaced actual field facts");
    rejects([&]{record_binding_a->revalidate(connection,*record_unknown);},"differs from its actual definition");
    auto foreign=std::make_shared<c::NativeAggregateFunction>(count->children(),std::make_shared<ForeignDefinition>(count->definition()));
    rejects([&]{cspark::qualify_native_aggregate_state(connection,*foreign);},"Unported native aggregate definition provider");
    auto stale=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(count->with_new_children({attribute("wide",d::LogicalType::BIGINT)}));
    rejects([&]{cspark::qualify_native_aggregate_state(connection,*stale);},"arguments require rebinding");
    // The user argument would throw if evaluated. Binding/restoration operates
    // only on native argument slots, never executes this cast or a data query.
    cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto cast=compiler.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::Literal>(d::Value("invalid integer")),d::LogicalType::INTEGER));
    auto throwing=cspark::bind_native_count(connection,cast);
    auto not_evaluated=cspark::qualify_native_aggregate_state(connection,*throwing);
    check(not_evaluated->equals(*cspark::qualify_native_aggregate_state(connection,*throwing)),
        "qualification changed the actual definition or evaluated user arguments");
    not_evaluated->revalidate(connection,*throwing);
}
void environment_and_lifetime() {
    std::shared_ptr<const Binding> retained;Function function;
    {
        d::DuckDB database(nullptr);d::Connection connection(database);
        function=cspark::bind_native_max(connection,attribute("text",d::LogicalType::VARCHAR));
        retained=cspark::qualify_native_aggregate_state(connection,*function);
        sql(connection,"SET default_collation='nocase'");
        rejects([&]{retained->revalidate(connection,*function);},"binding environment changed");
    }
    d::DuckDB replacement(nullptr);d::Connection connection(replacement);
    retained->revalidate(connection,*function);
    auto rebound=cspark::qualify_native_aggregate_state(connection,*function);
    check(retained->equals(*rebound) && retained->function_identity()==rebound->function_identity(),
        "binding retained original Connection or lost exact cross-instance metadata");
    sql(connection,"SET dialect_compatibility_mode='spark'");
    rejects([&]{retained->revalidate(connection,*function);},"binding environment changed");
}
}
int main() {
    try {identity_contracts();environment_and_lifetime();std::cout<<"Native aggregate state binding contracts passed\n";return 0;}
    catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
