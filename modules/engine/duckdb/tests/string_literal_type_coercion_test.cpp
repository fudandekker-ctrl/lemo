#include "lemo/catalyst/analysis/string_literal_type_coercion.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/datetime_operations.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_conversion_failure.hpp"
#include <duckdb/common/exception/conversion_exception.hpp>
#include <typeindex>
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
E literal(d::Value value) { return planning_node<Literal>(std::move(value)); }
E text(const char *value) { return literal(d::Value(value)); }
P project(E value) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(value, "answer")}, planning_node<OneRowRelation>()); }
E value(P plan) { return planning_cast<const Alias>(planning_cast<const Project>(plan)->project_list()[0])->child(); }
d::Value sql(d::Connection &connection, const std::string &query) {
    auto result = connection.Query(query); result->Complete(); if (result->HasError()) result->ThrowError();
    auto chunk = result->Fetch(); check(chunk && chunk->size() == 1, "independent SQL oracle cardinality"); return chunk->GetValue(0, 0);
}
class Batch final : public RuleExecutor<LogicalPlan> {
    using Fields=PlanningFields<StoredBatches>;
    using RuleBatch=RuleExecutor<LogicalPlan>::Batch;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const TypeCoercionRule> rule) {
        RuleBatch batch{"Resolution",fixed_point(3,true,"stringLiteralTestIterations"),{rule}};
        StoredBatches stored;stored.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(stored)))};
    }
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "StringLiteralCoercionBatch"; }
    std::vector<RuleBatch> batches() const override {
        auto access=lemo::execution::CurrentAccess::get();std::vector<RuleBatch> result;
        for(const auto &stored:fields_.get<0>())result.push_back(RuleBatch::load(access,stored));return result;
    }
private:const Fields fields_;
};
class Events final : public lemo::execution::PlanningHeapObject {
    using Fields=PlanningFields<std::vector<std::string>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Events>;
    static GCArgs prepare(PlanningOwnerAccess &){return {Fields(std::make_tuple(std::vector<std::string>{}))};}
public:
    Events(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
    void append(std::string event)const{fields_.get<0>().push_back(std::move(event));}
    void clear()const{fields_.get<0>().clear();}
    const std::vector<std::string> &values()const{return fields_.get<0>();}
private:mutable Fields fields_;
};
void mechanisms() {
    d::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = lemo::native_string_literal_type_coercion_bindings(access,lease);
    auto events=planning_node<Events>();
    auto traced = bindings;
    using CastCaptures=std::tuple<PlanningBorrow<const Events>,CastSupport::CastFactory>;
    traced.cast=CastSupport::CastFactory::make(access,CastCaptures{events,bindings.cast},
        [](PlanningOwnerAccess &,const CastCaptures &captures,E child,d::LogicalType type)->PlanningBorrow<const Cast>{
            std::get<0>(captures)->append("cast");return std::get<1>(captures)(std::move(child),std::move(type));
        });
    using EvalCaptures=std::tuple<PlanningBorrow<const Events>,StringLiteralTypeCoercion::Evaluator>;
    traced.evaluate=StringLiteralTypeCoercion::Evaluator::make(access,EvalCaptures{events,bindings.evaluate},
        [](PlanningOwnerAccess &,const EvalCaptures &captures,const E &child,const std::string &function)->d::Value{
            std::get<0>(captures)->append(function);return std::get<1>(captures)(child,function);
        });
    auto helper = planning_node<StringLiteralTypeCoercion>(traced);
    auto rule = planning_node<StringLiteralCoercion>(helper);
    auto combined = planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});
    auto batch=planning_node<Batch>(combined);
    auto start = literal(sql(connection, "SELECT DATE '2024-02-28'"));
    for (bool subtract : {false, true}) {
        for (const char *days : {"2", "-1", "0"}) {
            E raw = subtract ? E(planning_node<DateSub>(start, text(days))) : E(planning_node<DateAdd>(start, text(days)));
            raw->set_tag_value(TreeNodeTag<std::string>{"string-day"}, std::string("kept"));
            auto original = project(raw); const auto id = planning_cast<const Project>(original)->project_list()[0]->expr_id(); events->clear();
            auto result = batch->execute(original); auto coerced = value(result);
            check(events->values() == std::vector<std::string>{"cast", subtract ? "date_sub" : "date_add"}, "foldable day evaluated exactly once during analysis");
            const auto *day = dynamic_cast<const Literal *>(coerced->children()[1].operator->());
            check(day && day->data_type() == d::LogicalType::INTEGER && coerced->children()[0] == start, "source replacement has INTEGER literal and original date child");
            check(coerced->get_tag_value(TreeNodeTag<std::string>{"string-day"}) == std::optional<std::string>("kept") && result->output()[0]->expr_id() == id && value(original) == raw, "tags and alias identity preserved without mutating original");
            check(compiler.evaluate_constant(coerced) == sql(connection, std::string("SELECT DATE '2024-02-28'") + (subtract ? "-" : "+") + "CAST('" + days + "' AS INTEGER)"), "native date result matches independent SQL");
            check(helper->apply(coerced) == coerced, "typed day no-op after eager replacement");
        }
    }
    auto folded = compiler.bind_cast(planning_node<Cast>(literal(d::Value::INTEGER(3)), d::LogicalType::VARCHAR));
    auto folded_out = helper->apply(planning_node<DateAdd>(start, folded));
    const auto folded_day=planning_cast<const Literal>(folded_out->children()[1]);
    check(folded_day&&folded_day->value()==d::Value::INTEGER(3)&&
          compiler.evaluate_constant(folded_out)==sql(connection,"SELECT DATE '2024-02-28'+3::INTEGER"),
          "foldable nonliteral string becomes exact INTEGER day and matches independent complete date result");
    auto column = planning_node<AttributeReference>("days", d::LogicalType::VARCHAR);
    E nonfoldable = planning_node<DateAdd>(start, column); events->clear();
    check(helper->apply(nonfoldable) == nonfoldable && events->values().empty(), "nonfoldable string does not bind or evaluate");
    E numeric = planning_node<DateAdd>(start, literal(d::Value::BIGINT(2)));
    check(helper->apply(numeric) == numeric, "numeric unsupported days not silently narrowed");
    auto unresolved = project(planning_node<DateAdd>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"date"}), text("2")));
    check(combined->apply(unresolved) == unresolved, "wrapper waits for all children");
    auto analyzed = project(planning_node<DateAdd>(start, text("2"))); analyzed->set_analyzed();
    check(combined->apply(analyzed) == analyzed, "analyzed subtree skipped");
    rejects([&] { rule->apply(unresolved); }, "RuleId not registered");
    auto missing=planning_node<StringLiteralTypeCoercion>();
    check(missing->apply(nonfoldable) == nonfoldable, "missing services unused for no match");
    rejects([&] { missing->apply(planning_node<DateAdd>(start, text("2"))); }, "eager evaluator unavailable");
    auto bad = bindings; bad.evaluate=StringLiteralTypeCoercion::Evaluator::make(access,std::tuple<>{},
        [](PlanningOwnerAccess &,const std::tuple<> &,const E &,const std::string &)->d::Value{return d::Value::BIGINT(2);});
    rejects([&] { planning_node<StringLiteralTypeCoercion>(bad)->apply(planning_node<DateAdd>(start, text("2"))); }, "non-INTEGER");
    bad = bindings; bad.cast=CastSupport::CastFactory::make(access,std::tuple<>{},
        [](PlanningOwnerAccess &,const std::tuple<> &,E child,d::LogicalType type)->PlanningBorrow<const Cast>{return planning_node<Cast>(std::move(child),std::move(type));});
    rejects([&] { planning_node<StringLiteralTypeCoercion>(bad)->apply(planning_node<DateAdd>(start, text("2"))); }, "incompatible descriptor");
    bad = bindings; bad.evaluate=StringLiteralTypeCoercion::Evaluator::make(access,std::tuple<>{},
        [](PlanningOwnerAccess &,const std::tuple<> &,const E &,const std::string &)->d::Value{throw std::logic_error("provider failure");});
    rejects([&] { planning_node<StringLiteralTypeCoercion>(bad)->apply(planning_node<DateAdd>(start, text("2"))); }, "provider failure");
    rejects([&] { helper->apply(planning_node<DateAdd>(start, literal(d::Value(d::LogicalType::VARCHAR)))); }, "NULL unboxing");
}
struct CauseObservation {
    PlanningFailureHandle failure;
    uint64_t record_identity;
    const void *exception_identity;
    std::type_index exact_type;
    std::string message;
    d::unordered_map<d::string, d::string> extra_info;
};
CauseObservation observe_conversion_cause(PlanningFailureHandle failure) {
    const auto record_identity = failure.identity();
    try { failure.rethrow(); }
    catch (const d::Exception &error) {
        check(typeid(error) == typeid(d::Exception) || typeid(error) == typeid(d::ConversionException),
              "cause preserves an exact reviewed native error type");
        const d::ErrorData data(error);
        check(data.Type() == d::ExceptionType::CONVERSION, "native conversion category is retained");
        return {std::move(failure), record_identity, &error, std::type_index(typeid(error)), error.what(), data.ExtraInfo()};
    }
}
void verify_conversion_cause(const CauseObservation &saved) {
    const auto current = observe_conversion_cause(saved.failure);
    check(current.record_identity == saved.record_identity && current.exception_identity == saved.exception_identity &&
          current.exact_type == saved.exact_type && current.message == saved.message && current.extra_info == saved.extra_info,
          "cause keeps the same record and exact native exception object/message/extraInfo across owner frames and GC");
}
void native_errors_and_composition(std::vector<CauseObservation> &causes) {
    d::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = lemo::native_string_literal_type_coercion_bindings(access,lease);
    auto helper = planning_node<StringLiteralTypeCoercion>(bindings);
    for (bool subtract : {false, true}) {
        E raw = subtract ? E(planning_node<DateSub>(text("bad date"), text("bad days"))) : E(planning_node<DateAdd>(text("bad date"), text("bad days")));
        try { helper->apply(raw); throw std::logic_error("expected analysis conversion error"); }
        catch (const AnalysisException &error) {
            check(error.condition == "SECOND_FUNCTION_ARGUMENT_NOT_INTEGER" && error.sql_state == "22023" && error.parameters.at("functionName") == (subtract ? "date_sub" : "date_add") && bool(error.cause), "source structured diagnostic and native cause");
            causes.push_back(observe_conversion_cause(error.cause));
        }
    }
    rejects([&] { helper->apply(planning_node<DateAdd>(text("2024-01-01"), text("2147483648"))); }, "needs to be an integer");
    auto native_fraction = helper->apply(planning_node<DateAdd>(text("2024-01-01"), text("1.2")));
    check(planning_cast<const Literal>(native_fraction->children()[1])->value() == sql(connection, "SELECT CAST('1.2' AS INTEGER)"), "conversion policy comes from DuckDB, not Spark string parser");
    auto source = project(planning_node<DateAdd>(text("2024-02-28"), text("2")));
    auto combined = planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<DateTimeOperations>(bindings.cast), planning_node<StringLiteralCoercion>(helper)});
    auto result = planning_node<Batch>(combined)->execute(source);
    check(value(result)->resolved() && dynamic_cast<const Literal *>(value(result)->children()[1].operator->()), "real date-start and eager-day rules compose in source order");
    check(compiler.evaluate_constant(value(result)) == sql(connection, "SELECT DATE '2024-02-28'+2::INTEGER"), "composition uses actual native complete expression");
    auto invalid_start = helper->apply(planning_node<DateAdd>(text("bad date"), text("2")));
    check(invalid_start->children()[0]->fast_equals(*text("bad date")), "eager day coercion never evaluates date child");
}
// Fixed DuckDB default casts throw ConversionException directly; ErrorData::Throw
// deliberately rethrows an exact Exception with the same CONVERSION category.
void original_native_exception_objects(lemo::execution::PlanningHeapHost &host,
        std::vector<CauseObservation> &causes) {
    host.invoke([&](PlanningOwnerAccess &access) {
        for (bool error_data_rethrow : {false, true}) {
            try {
                const d::ConversionException native(d::QueryLocation(7, 3), "original conversion cause");
                if (error_data_rethrow) d::ErrorData(native).Throw();
                throw native;
            } catch (const d::Exception &error) {
                const auto original = std::current_exception();
                const void *original_identity = &error;
                const auto expected_type = std::type_index(error_data_rethrow ? typeid(d::Exception) : typeid(d::ConversionException));
                check(std::type_index(typeid(error)) == expected_type, "fixed direct and ErrorData throw paths have distinct exact native types");
                auto failure = lemo::capture_native_conversion_cause(access, original);
                auto saved = observe_conversion_cause(std::move(failure));
                check(saved.exception_identity == original_identity && saved.exact_type == expected_type,
                      "qualification stores the original exception_ptr without slicing or reconstructing its native object");
                try { saved.failure.rethrow(); }
                catch (const d::Exception &) {
                    check(std::current_exception() == original, "rethrow retains the original native exception_ptr identity");
                }
                causes.push_back(std::move(saved));
            }
        }
    });
}
class ForeignConversion final : public d::ConversionException {
public:
    explicit ForeignConversion(lemo::execution::PlanningRoot<const Literal> root)
        : d::ConversionException("plugin conversion"), graph_(std::move(root)) {}
private:
    lemo::execution::PlanningRoot<const Literal> graph_;
};
template<class Exact> void rejected_cause_is_original(PlanningOwnerAccess &access, const std::exception_ptr &original) {
    try {
        (void)lemo::capture_native_conversion_cause(access, original);
    } catch (const Exact &error) {
        check(typeid(error) == typeid(Exact) && std::current_exception() == original,
              "an unreviewed native cause is not certified, copied or replaced");
        return;
    }
    throw std::runtime_error("expected unreviewed native cause to propagate");
}
void unreviewed_native_errors_are_rejected(lemo::execution::PlanningHeapHost &host) {
    host.invoke([&](PlanningOwnerAccess &access) {
        std::exception_ptr foreign;
        try { throw ForeignConversion(access.export_root(planning_node<Literal>(d::Value::INTEGER(1)))); }
        catch (...) { foreign = std::current_exception(); }
        rejected_cause_is_original<ForeignConversion>(access, foreign);
        foreign = {};
        std::exception_ptr nested;
        try {
            try { throw std::logic_error("nested plugin cause"); }
            catch (...) { std::throw_with_nested(d::ConversionException("nested conversion")); }
        } catch (...) { nested = std::current_exception(); }
        try { (void)lemo::capture_native_conversion_cause(access, nested); }
        catch (const d::ConversionException &error) {
            check(typeid(error) != typeid(d::ConversionException) && std::current_exception() == nested,
                  "throw_with_nested's unreviewed derived exception propagates without certification or slicing");
            nested = {};
        }
        check(!nested, "nested native exception was rejected rather than recorded");
        std::exception_ptr other_category;
        try { throw d::Exception(d::ExceptionType::INVALID_INPUT, "non-conversion native error"); }
        catch (...) { other_category = std::current_exception(); }
        rejected_cause_is_original<d::Exception>(access, other_category);
    });
    host.collect();
}
void retained_producer_lifetime(lemo::execution::PlanningHeapHost &host) {
    lemo::execution::PlanningRoot<const Expression> retained;
    std::weak_ptr<d::Connection> producer_lifetime;
    host.invoke([&](PlanningOwnerAccess &access) {
        d::DuckDB producer_db(nullptr);
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(producer_db));
        producer_lifetime=lease.get();
        auto local=planning_node<StringLiteralTypeCoercion>(lemo::native_string_literal_type_coercion_bindings(access,lease));
        auto start=literal(sql(*lease.get(),"SELECT DATE '2024-02-28'"));
        auto result=local->apply(planning_node<DateAdd>(start,text("2")));
        retained=access.export_root(result);
    });
    // End the producer frame and collect service/closure pins before checking
    // the retained plan; same-frame pins must not stand in for this lifetime.
    host.collect();
    check(producer_lifetime.expired(),"eager Literal plan retains no producer service or connection");
    host.invoke([&](PlanningOwnerAccess &access) {
        d::DuckDB db(nullptr);d::Connection connection(db);
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
        check(compiler.evaluate_constant(access.borrow(retained))==sql(connection,"SELECT DATE '2024-03-01'"),
            "eager Literal plan retains no producer service or connection");
    });
    retained.reset();host.collect();
}

} // namespace
int main() { try { lemo::execution::PlanningHeapHost host;
    std::vector<CauseObservation> causes;
    host.invoke([&](PlanningOwnerAccess &){mechanisms();native_errors_and_composition(causes);});
    original_native_exception_objects(host, causes);
    unreviewed_native_errors_are_rejected(host);
    host.collect();
    for (const auto &cause : causes) verify_conversion_cause(cause);
    causes.clear();host.collect();
    retained_producer_lifetime(host);host.close();std::cout << "StringLiteralCoercion source/native contracts passed\n"; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
