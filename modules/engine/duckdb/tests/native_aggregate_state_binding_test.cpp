#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/detail/aggregate_restoration.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <type_traits>
#include "lemo/rdd/dynamic_variable.hpp"
namespace {
namespace d=duckdb;namespace c=lemo::catalyst;namespace e=lemo::execution;
using Binding=lemo::NativeAggregateStateBinding;
template<class T,class... Args> e::PlanningBorrow<const T> make(Args &&...args) {
    auto access=e::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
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
auto attribute(const char *name,const d::LogicalType &type) {return make<c::AttributeReference>(name,type);}
// Negative provider: forwards observed metadata but cannot be admitted by the
// production owner's RTTI/restore path. It supplies no successful native kernel.
class ForeignDefinition final : public c::NativeAggregateDefinition {
    friend struct c::NodeFactory<ForeignDefinition>;
    using GCArgs=cppgc::Member<const c::NativeAggregateDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeAggregateDefinition> source) {
        return access.member(source);
    }
    e::PlanningBorrow<const c::NativeAggregateDefinition> source() const {
        auto access=e::CurrentAccess::get();return access.local(source_);
    }
public:
    ForeignDefinition(e::PlanningOwnerAccess &access,GCArgs &&source) noexcept:NativeAggregateDefinition(access),source_(std::move(source)){}
    const std::vector<c::AnnotatedType> &argument_types() const override {return source()->argument_types();}
    const c::AnnotatedType &result_type() const override {return source()->result_type();}
    const d::LogicalType &state_type() const override {return source()->state_type();}
    const std::string &name() const override {return source()->name();}
    bool nullable() const override {return source()->nullable();}
    e::PlanningBorrow<const c::Literal> default_result() const override {return source()->default_result();}
    bool deterministic() const override {return source()->deterministic();}
    bool throwable() const override {return source()->throwable();}
    bool order_dependent() const override {return source()->order_dependent();}
    bool equals(const c::NativeAggregateDefinition &other) const override {return this==&other;}
    size_t hash_code() const override {return source()->hash_code();}
    void Trace(cppgc::Visitor *visitor) const override {NativeAggregateDefinition::Trace(visitor);visitor->Trace(source_);}
private:
    const cppgc::Member<const c::NativeAggregateDefinition> source_;
};
void identity_contracts() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto input=attribute("value",d::LogicalType::INTEGER);
    auto count=lemo::bind_native_count(connection,input);
    auto same=lemo::bind_native_count(connection,attribute("different_occurrence",d::LogicalType::INTEGER));
    auto star=lemo::bind_native_count_star(connection);
    auto a=lemo::qualify_native_aggregate_state(connection,*count),b=lemo::qualify_native_aggregate_state(connection,*same);
    auto s=lemo::qualify_native_aggregate_state(connection,*star);
    check(a->equals(*b) && a->function_identity()==b->function_identity(),"equivalent actual definitions changed exact state identity");
    check(a->carrier_type().EqualsIncludingCollation(s->carrier_type()) && !a->equals(*s) &&
        a->function_identity()!=s->function_identity(),"same carrier collapsed Count argument and CountStar roles");
    check(a->arguments()==std::vector<d::LogicalType>{d::LogicalType::INTEGER} && s->arguments().empty(),"actual native argument signature lost");
    check(a->state_type().IsAggregateState() && a->state_type().EqualsIncludingCollation(count->definition()->state_type()) &&
        a->carrier_type().EqualsIncludingCollation(lemo::native_boundary_vector_type(a->state_type())) &&
        a->engine_version()==d::DuckDB::LibraryVersion() &&
        a->codec_identity()==std::string("LEMO_NATIVE_IO_1:")+lemo::native_engine_build_id,"state/carrier/codec does not reuse actual native owner facts");
    const auto &identity=a->function_identity();
    const auto inspected = lemo::aggregate_detail::inspect_definition(connection, *count);
    check(inspected.identity == identity && !inspected.intrinsic_filter,
        "plain Count inspection must preserve identity without an intrinsic filter");
    const auto pair = lemo::aggregate_detail::restore_for_qualification(connection, *count);
    const auto call = lemo::restore_native_aggregate_function(connection, *count, false);
    const auto state = lemo::restore_native_aggregate_function(connection, *count, true);
    check(pair.identity == identity && pair.call->Equals(*call) && pair.state->Equals(*state) &&
        !pair.call->GetReturnType().IsAggregateState() &&
        pair.state->GetReturnType().EqualsIncludingCollation(a->state_type()),
        "paired Count restoration changed the call or exported state");
    check(identity == lemo::native_aggregate_definition_identity(connection, *count) &&
        s->function_identity() == lemo::native_aggregate_definition_identity(connection, *star),
        "qualification and independent identity issuance disagree");
    check(identity.size()>128 && identity.find('\0')==std::string::npos &&
        identity.find("native-aggregate-state-identity:2:")==0,"binary metadata identity is incomplete or unsafe text");
    a->revalidate(connection,*same);
    rejects([&]{a->revalidate(connection,*star);},"differs from its actual definition");
    auto x = attribute("x", d::LogicalType::DOUBLE), y = attribute("y", d::LogicalType::DOUBLE);
    auto regression = lemo::bind_native_catalyst_aggregate(connection, "regr_count", {x, y});
    auto counted = lemo::bind_native_catalyst_aggregate(connection, "count", {x, y});
    auto paired = lemo::qualify_native_aggregate_state(connection, *regression);
    auto ordinary = lemo::qualify_native_aggregate_state(connection, *counted);
    check(paired->state_type().EqualsIncludingCollation(ordinary->state_type()) &&
        paired->function_identity() != ordinary->function_identity() && !paired->equals(*ordinary),
        "shared Count state layout must not erase the regression role");
    rejects([&] { paired->revalidate(connection, *counted); }, "differs from its actual definition");
    d::Connection pg(database);
    lemo::configure_binding_dialect(pg, lemo::SqlDialect::Postgres);
    auto pg_count = lemo::bind_native_count(pg, input);
    auto pg_binding = lemo::qualify_native_aggregate_state(pg, *pg_count);
    check(pg_binding->state_type().EqualsIncludingCollation(a->state_type()) &&
        pg_binding->function_identity() != identity && !pg_binding->equals(*a),
        "sharing a backend mode must not authorize cross-profile state reuse");
    pg_binding->revalidate(pg, *pg_count);
    rejects([&] { a->revalidate(pg, *count); }, "binding environment changed");
    auto unknown=input->with_type_annotations({});
    auto annotated=lemo::bind_native_count(connection,unknown);
    auto annotation_binding=lemo::qualify_native_aggregate_state(connection,*annotated);
    // native_empty(INTEGER) is nullptr in the owning annotation model; these
    // scalar attachments are the same contract, not a distinct unknown record.
    check(a->equals(*annotation_binding) && a->function_identity()==annotation_binding->function_identity(),
        "equivalent empty scalar annotations changed state identity");
    a->revalidate(connection,*annotated);
    const auto record_type=d::LogicalType::STRUCT({{"field",d::LogicalType::INTEGER}});
    const auto record=[&](const char *tag) {
        auto metadata=c::MetadataBuilder().put("source_tag",std::string(tag)).build();
        auto annotations=c::TypeAnnotations::struct_type(record_type,{{"field",d::LogicalType::INTEGER,true,metadata,c::TypeAnnotations::native_empty(d::LogicalType::INTEGER)}});
        return make<c::AttributeReference>("record",record_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    };
    auto record_a=lemo::bind_native_count(connection,record("a")),record_b=lemo::bind_native_count(connection,record("b"));
    auto record_unknown=lemo::bind_native_count(connection,record("a")->with_type_annotations({}));
    auto record_binding_a=lemo::qualify_native_aggregate_state(connection,*record_a),record_binding_b=lemo::qualify_native_aggregate_state(connection,*record_b);
    check(!record_binding_a->equals(*record_binding_b) && record_binding_a->function_identity()!=record_binding_b->function_identity(),
        "native argument field metadata was dropped from exact identity");
    auto record_unknown_binding=lemo::qualify_native_aggregate_state(connection,*record_unknown);
    check(!record_binding_a->equals(*record_unknown_binding) &&
        record_binding_a->function_identity()!=record_unknown_binding->function_identity(),
        "unknown record annotations replaced actual field facts");
    rejects([&]{record_binding_a->revalidate(connection,*record_unknown);},"differs from its actual definition");
    auto foreign=make<c::NativeAggregateFunction>(count->children().to_vector(),make<ForeignDefinition>(count->definition()));
    rejects([&]{lemo::qualify_native_aggregate_state(connection,*foreign);},"Unported native aggregate definition provider");
    auto access=e::CurrentAccess::get();
    auto stale=access.cast<const c::NativeAggregateFunction>(count->with_new_children({attribute("wide",d::LogicalType::BIGINT)}));
    rejects([&]{lemo::qualify_native_aggregate_state(connection,*stale);},"arguments require rebinding");
    rejects([&]{lemo::aggregate_detail::inspect_definition(connection,*stale);},"arguments require rebinding");
    // The user argument would throw if evaluated. Binding/restoration operates
    // only on native argument slots, never executes this cast or a data query.
    const c::AttributeSeq input_attributes({});
    lemo::CatalystExpressionCompiler compiler(connection,input_attributes);
    auto cast=compiler.bind_cast(make<c::Cast>(make<c::Literal>(d::Value("invalid integer")),d::LogicalType::INTEGER));
    auto throwing=lemo::bind_native_count(connection,cast);
    auto not_evaluated=lemo::qualify_native_aggregate_state(connection,*throwing);
    check(not_evaluated->equals(*lemo::qualify_native_aggregate_state(connection,*throwing)),
        "qualification changed the actual definition or evaluated user arguments");
    not_evaluated->revalidate(connection,*throwing);
}
void environment_and_lifetime() {
    e::PlanningHeapHost host;
    e::PlanningRoot<const Binding> retained;
    e::PlanningRoot<const c::NativeAggregateFunction> function;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_root=lemo::util::ThreadContext::bind_root();
        d::DuckDB database(nullptr);d::Connection connection(database);
        auto local_function=lemo::bind_native_max(connection,attribute("text",d::LogicalType::VARCHAR));
        auto local_binding=lemo::qualify_native_aggregate_state(connection,*local_function);
        function=access.export_root(local_function);
        retained=access.export_root(local_binding);
        sql(connection,"SET default_collation='nocase'");
        rejects([&]{local_binding->revalidate(connection,*local_function);},"binding environment changed");
        rejects([&]{lemo::native_aggregate_definition_identity(connection,*local_function);},"binding environment changed");
        rejects([&]{lemo::qualify_native_aggregate_state(connection,*local_function);},"binding environment changed");
    });
    // The original database and Connection are gone. These explicit external
    // tokens preserve the same managed records across a real collection point.
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_root=lemo::util::ThreadContext::bind_root();
        d::DuckDB replacement(nullptr);d::Connection connection(replacement);
        auto local_binding=access.borrow(retained);
        auto local_function=access.borrow(function);
        local_binding->revalidate(connection,*local_function);
        auto rebound=lemo::qualify_native_aggregate_state(connection,*local_function);
        check(local_binding->equals(*rebound) && local_binding->function_identity()==rebound->function_identity(),
            "binding retained original Connection or lost exact cross-instance metadata");
        sql(connection,"SET dialect_compatibility_mode='spark'");
        rejects([&]{local_binding->revalidate(connection,*local_function);},"binding environment changed");
    });
    retained={};function={};host.collect();host.close();
}
}
int main() {
    try {
        e::PlanningHeapHost host;
        host.invoke([](e::PlanningOwnerAccess &) {auto thread_root=lemo::util::ThreadContext::bind_root();identity_contracts();});
        host.collect();host.close();
        environment_and_lifetime();std::cout<<"Native aggregate state binding contracts passed\n";return 0;}
    catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
