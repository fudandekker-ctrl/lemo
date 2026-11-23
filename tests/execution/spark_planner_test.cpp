#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;
using LP=c::LogicalPlan::Ptr;using PP=e::SparkPlan::Ptr;using Candidates=std::vector<PP>;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected planning rejection");}
template<class F> void rejects_provider(F action, const char *message) {
    try { action(); } catch (const std::invalid_argument &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("matched planning domain failed to reject its missing provider");
}
class Physical final:public e::SparkPlan {
public:
    Physical(std::string name,Children children={},Attributes output={}):name_(std::move(name)),children_(std::move(children)),output_(std::move(output)){}
    const Children&children()const override{return children_;}
    Attributes output()const override{return output_;}
    std::string node_name()const override{return name_;}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Physical>(name_,children,output_);}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixture has no expression fields");return copy_with_children(children_);}
    bool same_parameters(const e::SparkPlan&p)const override{return name_==static_cast<const Physical&>(p).name_;}
    size_t parameter_hash()const override{return std::hash<std::string>{}(name_);}
    BatchRDDPtr do_execute()const override{throw std::logic_error("no native execution provider in planner fixture");}
private:std::string name_;Children children_;Attributes output_;
};
class Strategy final:public e::SparkStrategy {
public:
    using Apply=std::function<Candidates(const Strategy&,const LP&)>;
    explicit Strategy(Apply f):f_(std::move(f)){}
    Candidates apply(const LP&p)const override{return f_(*this,p);}
    PP defer(const LP&p)const{return plan_later(p);}
private:Apply f_;
};
class Planner final:public e::SparkPlanner {
public:
    std::vector<StrategyPtr> configured;
    std::vector<StrategyPtr>strategies()const override{return configured;}
    Placeholders placeholders(const PP&p)const{return collect_placeholders(p);}
};
class HintHandler final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
e::SparkPlannerBackend backend() {
    e::SparkPlannerBackend result;
    result.hint_error_handler = std::make_shared<HintHandler>();
    return result;
}
class AssembledPlanner final : public e::SparkPlanner {
public:
    AssembledPlanner(e::SparkPlannerSettings settings, std::shared_ptr<cspark::sql::ExperimentalMethods> experimental)
        : SparkPlanner(std::move(settings), backend(), std::move(experimental)) {}
    std::vector<StrategyPtr> extra;
    std::vector<StrategyPtr> extra_planning_strategies() const override { return extra; }
};
// Metadata-only source: reaching to_batch would be an erroneous read during
// planning. No fake reader or data-producing backend is supplied by this test.
class PlanningScan final : public c::Scan {
public:
    explicit PlanningScan(c::PlanSchema schema) : schema_(std::move(schema)) {}
    c::PlanSchema read_schema() const override { return schema_; }
    c::Batch::Ptr to_batch() const override {
        ++batch_calls;
        throw std::logic_error("planning must not create a source reader");
    }
    mutable int batch_calls = 0;
private:
    const c::PlanSchema schema_;
};
class PlanningTable final : public c::Table {
public:
    std::string name() const override { return "planning_scan"; }
    c::PlanSchema schema() const override { return {{{"key", duckdb::LogicalType::BOOLEAN, true, {}, {}}}}; }
    std::vector<c::Column::Ptr> columns() const override {
        return {c::Column::create("key", c::AnnotatedType(duckdb::LogicalType::BOOLEAN), true)};
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
};
void default_scan_planning() {
    auto table = std::make_shared<PlanningTable>();
    auto source = c::DataSourceV2Relation::create(table);
    auto scan = std::make_shared<PlanningScan>(table->schema());
    auto relation = std::make_shared<c::DataSourceV2ScanRelation>(source, scan, source->output());
    auto filtered = std::make_shared<c::Filter>(source->output()[0], relation);
    auto alias = std::make_shared<c::Alias>(source->output()[0], "result");
    auto logical = std::make_shared<c::Project>(c::Project::ProjectList{alias}, filtered);
    auto planner = std::make_shared<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(),
        std::make_shared<cspark::sql::ExperimentalMethods>());
    auto result = planner->plan(std::make_shared<c::ReturnAnswer>(logical)).next();
    auto project = std::dynamic_pointer_cast<const e::ProjectExec>(result);
    check(bool(project), "default planner selects V2 scan and retains projection");
    auto filter = std::dynamic_pointer_cast<const e::FilterExec>(project->child());
    check(bool(filter), "default source planning retains residual Filter");
    auto physical_scan = std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(filter->child());
    check(physical_scan && physical_scan->scan() == scan && physical_scan->table() == table &&
        physical_scan->output() == source->output() && project->project_list()[0] == alias &&
        filter->condition() == source->output()[0] && result->logical_link() == logical,
        "real default ScanRelation consumer preserves source, residuals and output identities");
    check(scan->batch_calls == 0, "default planning does not materialize or read input partitions");
    rejects([&] { planner->plan(source); });
}
void assembled_strategy_order() {
    auto experimental = std::make_shared<cspark::sql::ExperimentalMethods>();
    e::SparkPlannerSettings settings;
    settings.join_selection.join_selection.num_shuffle_partitions = 17;
    auto planner = std::make_shared<AssembledPlanner>(settings, experimental);
    settings.join_selection.join_selection.num_shuffle_partitions = 1;
    check(planner->num_partitions() == 17, "planner owns immutable session settings snapshot");
    auto sequence = planner->strategies();
    check(sequence.size() == 7 && dynamic_cast<const e::datasources::v2::DataSourceV2Strategy *>(sequence[0].get()) &&
        dynamic_cast<const e::SpecialLimits *>(sequence[1].get()) && dynamic_cast<const e::Aggregation *>(sequence[2].get()) &&
        dynamic_cast<const e::Window *>(sequence[3].get()) && dynamic_cast<const e::WindowGroupLimit *>(sequence[4].get()) &&
        dynamic_cast<const e::JoinSelection *>(sequence[5].get()) && dynamic_cast<const e::BasicOperators *>(sequence[6].get()),
        "source scan strategy precedes SpecialLimits and preserves original relative order");
    auto first = std::make_shared<Physical>("experimental"), second = std::make_shared<Physical>("extension");
    auto user = std::make_shared<Strategy>([first](const Strategy &, const LP &) -> Candidates { return {first}; });
    auto extra = std::make_shared<Strategy>([second](const Strategy &, const LP &) -> Candidates { return {second}; });
    experimental->set_extra_strategies({user, user}); planner->extra = {extra};
    sequence = planner->strategies();
    check(sequence.size() == 10 && sequence[0] == user && sequence[1] == user && sequence[2] == extra,
        "experimental then extension then defaults preserves duplicates and order");
    auto local = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto old_cursor = planner->plan(local);
    experimental->set_extra_strategies({});
    check(old_cursor.next() == first && planner->plan(local).next() == second,
        "new planning reads replaced experimental list while existing cursor retains its sequence");
    planner->extra.clear();
    auto filter = std::make_shared<c::Filter>(c::Literal::true_literal(), local);
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{}, filter);
    auto planned = planner->plan(std::make_shared<c::ReturnAnswer>(project)).next();
    check(dynamic_cast<const e::ProjectExec *>(planned.get()) && dynamic_cast<const e::FilterExec *>(planned->children()[0].get()) &&
        planned->logical_link() == project, "real default strategies recursively plan relational input and preserve links");
    rejects([&] { planner->plan(std::make_shared<c::OneRowRelation>()); });
    rejects([&] { std::make_shared<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(), nullptr); });
    // Only the actual diagnostic handler is supplied. No fake key/hash/default
    // or aggregate providers are needed for the unrelated permanent read path.
    auto read_only = std::make_shared<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(), experimental);
    check(bool(read_only->plan(project).next()), "read Planner accepts absent Aggregate/Join providers");
    auto aggregate = std::make_shared<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{}, local);
    auto join = std::make_shared<c::Join>(local, local, std::make_shared<c::Inner>(), std::nullopt, c::JoinHint::NONE);
    rejects_provider([&] { read_only->plan(aggregate).next(); }, "AggUtils requires an explicit native");
    rejects_provider([&] { read_only->plan(join).next(); }, "JoinSelection requires native type providers");
    e::SparkPlannerSettings invalid;
    invalid.join_selection.join_selection.num_shuffle_partitions = 0;
    rejects([&] { std::make_shared<e::SparkPlanner>(invalid, backend(), experimental); });
    invalid = e::SparkPlannerSettings{};
    invalid.leaf_node_default_parallelism = 0;
    rejects([&] { std::make_shared<e::SparkPlanner>(invalid, backend(), experimental); });
    auto unconfigured = std::make_shared<Planner>();
    rejects([&] { unconfigured->settings(); });
}
void scan_projection_contracts() {
    auto planner = std::make_shared<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(), std::make_shared<cspark::sql::ExperimentalMethods>());
    auto a = std::make_shared<c::AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = std::make_shared<c::AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    e::SparkPlan::Attributes requested;
    auto scan = [&](const e::SparkPlan::Attributes &columns) -> PP { requested = columns; return std::make_shared<Physical>("scan", Candidates{}, columns); };
    auto keep = [](const c::Expression::Children &predicates) { return predicates; };
    auto result = planner->prune_filter_project({b, a, b}, {a}, keep, scan);
    check(requested == e::SparkPlan::Attributes({b, a, b}) && dynamic_cast<const e::FilterExec *>(result.get()) &&
        !dynamic_cast<const e::ProjectExec *>(result.get()), "attribute-only scan preserves projection occurrence order and duplicates");
    result = planner->prune_filter_project({a}, {b}, [](const c::Expression::Children &) { return c::Expression::Children{}; }, scan);
    check(requested == e::SparkPlan::Attributes({a, b}) && dynamic_cast<const e::ProjectExec *>(result.get()) &&
        result->children()[0]->node_name() == "scan", "original filter references stay in scan even after pushed filter removal");
    auto alias = std::make_shared<c::Alias>(a, "renamed");
    result = planner->prune_filter_project({alias}, {a, b}, keep, scan);
    auto project = std::dynamic_pointer_cast<const e::ProjectExec>(result);
    auto filter = std::dynamic_pointer_cast<const e::FilterExec>(result->children()[0]);
    auto conjunction = std::dynamic_pointer_cast<const c::And>(filter->condition());
    check(project && project->project_list()[0] == alias && requested == e::SparkPlan::Attributes({a, b}) &&
        conjunction && conjunction->children()[0] == a && conjunction->children()[1] == b,
        "alias identity requires Project and filter order follows source reduceLeft");
    result = planner->prune_filter_project({}, {}, keep, scan);
    check(requested.empty() && result->node_name() == "scan", "zero-column scan remains valid");
    rejects([&] { planner->prune_filter_project({a}, {}, {}, scan); });
    rejects([&] { planner->prune_filter_project({a}, {}, keep, {}); });
    rejects([&] { planner->prune_filter_project({a}, {}, keep, [](const auto &) -> PP { return {}; }); });
    rejects([&] { planner->prune_filter_project({a}, {}, [](const auto &) { throw std::runtime_error("pruning failed"); return c::Expression::Children{}; }, scan); });
}
void source_nodes() {
    static_assert(!std::is_abstract_v<e::SparkPlanner>);
    auto one=std::make_shared<c::OneRowRelation>();auto output=std::make_shared<c::Alias>(c::Literal::true_literal(),"a");auto a=output->to_attribute();auto logical=std::make_shared<c::Project>(c::Project::ProjectList{output},one);
    auto answer=std::make_shared<c::ReturnAnswer>(logical);
    check(answer->children()[0]==logical && answer->output()[0]->fast_equals(*a) && answer->max_rows()==logical->max_rows(),"ReturnAnswer delegates source output and maxRows");
    check(answer->expressions().empty() && answer->clone()->fast_equals(*answer) && answer->output_ordering().empty(),"ReturnAnswer is a real unary LP without invented ordering");
    auto later=std::make_shared<e::PlanLater>(logical),same=std::make_shared<e::PlanLater>(logical);
    check(later->children().empty() && later->plan()==logical && later->output()[0]->fast_equals(*a) && later->produced_attributes().contains(*a),"PlanLater is physical leaf with logical Product field");
    check(later!=same && later->fast_equals(*same) && later->hash_code()==same->hash_code(),"placeholder identity distinct from case class equality");
    auto clone=std::dynamic_pointer_cast<const e::PlanLater>(later->clone());check(clone && clone->plan()==logical && clone->id()!=later->id(),"copy preserves logical field and refreshes physical lifecycle");
    rejects([&]{later->execute();});rejects([&]{later->execute_columnar();});rejects([&]{later->execute_broadcast<int>();});rejects([&]{std::make_shared<e::PlanLater>(LP{});});
    auto planner=std::make_shared<Planner>();auto pair=std::make_shared<Physical>("pair",Candidates{later,same,later});
    auto placeholders=planner->placeholders(pair);
    check(placeholders.size()==3 && placeholders[0].first==later && placeholders[1].first==same && placeholders[2].first==later && placeholders[0].second==logical,"source collect preserves occurrence order, identities and duplicate pairs");
    check(planner->placeholders(later).size()==1 && later->subqueries().empty(),"root placeholder collected, logical Product field not a PlanExpression");
}
void recursive_planning_and_links() {
    auto one=std::make_shared<c::OneRowRelation>();auto filter=std::make_shared<c::Filter>(c::Literal::true_literal(),one);
    auto project=std::make_shared<c::Project>(c::Project::ProjectList{},filter);auto answer=std::make_shared<c::ReturnAnswer>(project);
    auto planner=std::make_shared<Planner>();std::vector<LP> visits;PP produced_leaf;
    planner->configured={std::make_shared<Strategy>([&](const Strategy&s,const LP&p)->Candidates {
        visits.push_back(p);
        if(auto root=std::dynamic_pointer_cast<const c::ReturnAnswer>(p))return {s.defer(root->child())};
        if(auto projection=std::dynamic_pointer_cast<const c::Project>(p))return {std::make_shared<Physical>("projection",Candidates{s.defer(projection->child())})};
        if(auto predicate=std::dynamic_pointer_cast<const c::Filter>(p))return {std::make_shared<Physical>("filter",Candidates{s.defer(predicate->child())})};
        if(p==one){produced_leaf=std::make_shared<Physical>("one");return {produced_leaf};}return {};
    })};
    auto plans=planner->plan(answer);
    check(visits==std::vector<LP>({answer,project,filter,one}) && produced_leaf && !produced_leaf->logical_link(),"source availability checks recurse but logical link map waits for next");
    check(plans.has_next() && !produced_leaf->logical_link(),"hasNext does not tag lazy candidates");
    auto physical=plans.next();check(!plans.has_next() && planner->placeholders(physical).empty(),"real SparkPlanner expands every placeholder");
    check(physical->logical_link()==project && physical->children()[0]->logical_link()==filter && physical->children()[0]->children()[0]->logical_link()==one,"ReturnAnswer tags inner root; child direct logical boundaries survive ancestor tagging");
    check(physical->node_name()=="projection" && physical->children()[0]->node_name()=="filter", "same source physical structure retained");
    auto linked=physical->clone();check(linked->logical_link()==project,"ordinary copy retains assigned logical links");
    check(physical->output_partitioning()->num_partitions()==0,"planner does not invent single output partition");
}
void candidates_errors_and_lifetime() {
    auto one=std::make_shared<c::OneRowRelation>();auto logical=std::make_shared<c::Project>(c::Project::ProjectList{},one);
    auto planner=std::make_shared<Planner>();int late_calls=0;
    auto first=std::make_shared<Physical>("first"),second=std::make_shared<Physical>("second");
    planner->configured={std::make_shared<Strategy>([&](const Strategy&,const LP&)->Candidates{return {first};}),std::make_shared<Strategy>([&](const Strategy&,const LP&)->Candidates{++late_calls;return {second};})};
    auto plans=planner->plan(one);check(!first->logical_link() && late_calls==0,"prunePlans returns source iterator without eager strategy scan or link writes");
    check(plans.next()==first && first->logical_link()==one && late_calls==0,"first candidate preserves identity and tags on consumption");
    check(plans.next()==second && late_calls==1 && second->logical_link()==one && !plans.has_next(),"later strategy remains available in fixed order");
    auto unplannable=std::make_shared<Planner>();unplannable->configured={std::make_shared<Strategy>([&](const Strategy&s,const LP&p)->Candidates {return p==logical?Candidates{s.defer(one),std::make_shared<Physical>("fallback")}:Candidates{};})};
    rejects([&]{unplannable->plan(logical);});
    auto empty=std::make_shared<Planner>();rejects([&]{empty->plan(one);});
    auto error=std::make_shared<Planner>();error->configured={std::make_shared<Strategy>([](const Strategy&,const LP&)->Candidates{throw std::runtime_error("strategy failure");})};rejects([&]{error->plan(one);});
    auto owned=std::make_shared<Planner>();owned->configured={std::make_shared<Strategy>([](const Strategy&,const LP&)->Candidates{return {std::make_shared<Physical>("owned")};})};std::weak_ptr<Planner> weak=owned;
    {auto cursor=owned->plan(one);owned.reset();check(!weak.expired() && cursor.next()->logical_link()==one,"source cursor keeps concrete planner alive");check(!cursor.has_next(),"cursor exhausted");}
    check(weak.expired(),"no planner retention after candidate cursor is released");
}
}
int main(){try{source_nodes();recursive_planning_and_links();candidates_errors_and_lifetime();assembled_strategy_order();scan_projection_contracts();default_scan_planning();std::cout<<"SparkPlanner source placeholder and logical-link contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
