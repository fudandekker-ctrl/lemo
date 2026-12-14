#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/optimizer/push_extra_predicate_through_join.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "planner_conf_fixture.hpp"
#include <algorithm>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d=duckdb;
using Expr=Expression::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Extract final:public PredicateHelper {
public:
    static auto apply(const Expr &condition,const AttributeSet &output){return extract_predicates_within_output_set(condition,output);}
};
class Host final : public Optimizer {
public:
private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Host>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:
    Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
    using Optimizer::push_extra_predicate_through_join_batch;
    std::vector<Batch> default_batches() const override { return {push_extra_predicate_through_join_batch()}; }
};
std::vector<std::string> rows(d::QueryResult &result) {
    if (result.HasError()) result.ThrowError();
    result.Complete();
    std::vector<std::string> output;
    for (d::idx_t i = 0; i < result.RowCount(); ++i) {
        std::string row;
        for (size_t j = 0; j < result.GetTypes().size(); ++j) row += result.Collection().GetValue(j,i).ToString()+"|";
        output.push_back(row);
    }
    std::sort(output.begin(),output.end());
    return output;
}
void extraction_and_native_probe(){
    d::DuckDB db(nullptr);d::Connection connection(db);
    auto a=make<AttributeReference>("a",d::LogicalType::INTEGER);
    auto s=make<AttributeReference>("s",d::LogicalType::VARCHAR);
    auto r=make<AttributeReference>("r",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,s,r}));
    auto number=[](int value){return make<Literal>(d::Value::INTEGER(value));};
    auto left=compiler.bind_comparison(make<GreaterThan>(a,number(0)));
    auto right=compiler.bind_comparison(make<EqualTo>(r,number(1)));
    auto both=make<And>(left,right);
    const auto l = AttributeSet::from_expressions({a,s});
    const AttributeSet rs(r);
    check((*Extract::apply(both,l))->fast_equals(*left) && (*Extract::apply(both,rs))->fast_equals(*right),"AND extracts available side");
    check(!Extract::apply(make<Or>(left,right),l),"OR requires a necessary predicate from every branch");
    auto two=make<Or>(both,make<And>(right,left));
    check(bool(Extract::apply(two,l)) && bool(Extract::apply(two,rs)),"both OR branches yield a side-local predicate without full CNF expansion");
    auto same_name=make<AttributeReference>("a",d::LogicalType::INTEGER);
    check(!Extract::apply(left,AttributeSet({same_name})),"output scope uses complete identity rather than name");
    auto negation=make<Not>(both);check(!Extract::apply(negation,l),"un-normalized mixed NOT is not distributed");
    auto literal=Literal::true_literal();check(Extract::apply(literal,l).value()==literal,"reference-free leaves retain source helper semantics");
    auto cast=compiler.bind_cast(make<Cast>(s,d::LogicalType::INTEGER));
    auto cast_test=compiler.bind_comparison(make<GreaterThan>(cast,number(0)));
    auto rzero=compiler.bind_comparison(make<EqualTo>(r,number(0)));
    auto condition=make<Or>(make<And>(rzero,cast_test),make<And>(right,left));
    auto projected=Extract::apply(condition,l);
    check(projected && (*projected)->deterministic() && (*projected)->throwable(),"fixed extraction can expose an actual native throwable predicate");
    const std::string sources="WITH l(a,s) AS (VALUES (0::INTEGER,'bad'::VARCHAR)), r(r) AS (VALUES (1::INTEGER)) ";
    auto before=connection.Query(sources+"SELECT l.* FROM l JOIN r ON (r.r=0 AND CAST(l.s AS INTEGER)>0) OR (r.r=1 AND l.a>0)");
    if(!before->HasError())before->Complete();
    std::cout<<"original_error="<<before->HasError();
    if(!before->HasError())std::cout<<" original_rows="<<before->RowCount();
    std::cout<<'\n';
    auto after=connection.Query(sources+"SELECT l.* FROM (SELECT * FROM l WHERE CAST(s AS INTEGER)>0 OR a>0) l JOIN (SELECT * FROM r WHERE r=0 OR r=1) r ON (r.r=0 AND CAST(l.s AS INTEGER)>0) OR (r.r=1 AND l.a>0)");
    if(!after->HasError())after->Complete();
    std::cout<<"source_candidate_error="<<after->HasError();
    if(!after->HasError())std::cout<<" source_candidate_rows="<<after->RowCount();
    std::cout<<'\n';
    check(before->HasError() && after->HasError(), "this native probe is not an exception-domain counterexample");

    auto lplan = make<LocalRelation>(LogicalPlan::Attributes{a,s});
    auto rplan = make<LocalRelation>(LogicalPlan::Attributes{r});
    // A disjunction whose two arms each contain both input sides. Keep the
    // complete ON; derive only a necessary predicate for each eligible side.
    auto a_two = compiler.bind_comparison(make<GreaterThan>(a,number(2)));
    auto r_two = compiler.bind_comparison(make<GreaterThan>(r,number(2)));
    auto safe_on = make<Or>(make<And>(left,right),make<And>(a_two,r_two));
    auto rule=make<PushExtraPredicateThroughJoin>();
    const TreeNodeTag<Expr> processed{"processedJoinCondition"};
    const std::vector<JoinType::Ptr> types{make<Inner>(),make<Cross>(),
        make<LeftSemi>(),make<RightOuter>(),make<LeftOuter>(),
        make<LeftAnti>(),make<ExistenceJoin>(make<AttributeReference>("exists",d::LogicalType::BOOLEAN)),
        make<FullOuter>(),make<LeftSingle>()};
    for (size_t index = 0; index < types.size(); ++index) {
        auto input = make<Join>(lplan,rplan,types[index],safe_on);
        auto output = planning_cast<const Join>(rule->apply(input));
        check(bool(output),"join shape retained");
        if (index >= 7) { check(output == input,"full outer/left single source exclusions"); continue; }
        const bool left_filter = index <= 3, right_filter = index <= 2 || index >= 4;
        check(bool(planning_cast<const Filter>(output->left())) == left_filter &&
            bool(planning_cast<const Filter>(output->right())) == right_filter,"source join-side eligibility");
        check(output->condition().value() == safe_on && output->hint() == input->hint() &&
            output->join_type() == input->join_type(),"original ON/type/hint retained");
        check(output->get_tag_value(processed).value() == safe_on && rule->apply(output) == output,"semantic condition tag stops repeated filters");
        auto equivalent = make<Or>(safe_on->left(),safe_on->right());
        auto tagged = make<Join>(lplan,rplan,types[index],equivalent);
        tagged->set_tag_value(processed,Expr(safe_on));
        check(rule->apply(tagged) == tagged,"tag equality is semantic rather than pointer identity");
        auto changed = make<Join>(lplan,rplan,types[index],safe_on);
        changed->set_tag_value(processed,Expr(left));
        check(rule->apply(changed) != changed,"changed condition invalidates processed marker");
    }
    auto no_on = make<Join>(lplan,rplan,make<Inner>());
    check(rule->apply(no_on) == no_on,"absent ON is untouched");
    auto local_only = make<Join>(lplan,rplan,make<Inner>(),make<And>(left,right));
    check(rule->apply(local_only) == local_only,"single-side conjuncts belong to PushDownPredicates");
    auto mixed_or = make<Join>(lplan,rplan,make<Inner>(),make<Or>(left,right));
    check(rule->apply(mixed_or) == mixed_or,"no partial OR with an unrepresented branch");
    auto outer_project = make<Project>(Project::ProjectList{a},make<Join>(lplan,rplan,make<Inner>(),safe_on));
    auto transformed = planning_cast<const Project>(rule->apply(outer_project));
    check(planning_cast<const Filter>(planning_cast<const Join>(transformed->child())->left()) != nullptr,"JOIN pruning traverses a non-join host");

    OptimizerServices::Arguments service_args;service_args.predicate_comparisons.multi_commutative_op_threshold=7;
    auto services=make<OptimizerServices>(std::move(service_args));
    OptimizerSettings settings; settings.services = services; settings.rule_executor.testing = true;
    auto host=make<Host>(settings);
    const auto batch = host->push_extra_predicate_through_join_batch();
    check(batch.rules.size() == 2 && batch.rules[0]->rule_name().find("PushExtraPredicateThroughJoin") != std::string::npos &&
        batch.rules[1]->rule_name().find("PushDownPredicates") != std::string::npos,"original default two-rule order");
    auto fresh_join = [&] { return make<Join>(lplan,rplan,make<Inner>(),safe_on); };
    auto executed = planning_cast<const Join>(host->execute(fresh_join()));
    check(executed && planning_cast<const Filter>(executed->left()) && planning_cast<const Filter>(executed->right()),"real original fixed-point batch composes both rules");

    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PushExtraPredicateThroughJoin");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto excluded = planning_cast<const Join>(make<Host>(settings)->execute(fresh_join()));
            check(excluded->left() == lplan && excluded->right() == rplan,"optional extra rule can be disabled without changing ON semantics");
        });
    }

    const std::string data = "WITH l(a,s) AS (VALUES (NULL::INTEGER,'n'),(0,'z'),(1,'x'),(1,'x'),(3,'q')), r(r) AS (VALUES (NULL::INTEGER),(0),(1),(3),(3)) ";
    // SQL is used only as an independent native relational harness. Both
    // derived filters and ON below come from the actual migrated rule output.
    const auto left_predicate = planning_cast<const Filter>(executed->left())->condition()->sql();
    const auto right_predicate = planning_cast<const Filter>(executed->right())->condition()->sql();
    auto original_rows = connection.Query(data+"SELECT a,s,r FROM l JOIN r ON "+safe_on->sql());
    auto migrated_rows = connection.Query(data+"SELECT a,s,r FROM (SELECT * FROM l WHERE "+left_predicate+") l JOIN (SELECT * FROM r WHERE "+right_predicate+") r ON "+executed->condition().value()->sql());
    const std::vector<std::string> expected{"1|x|1|", "1|x|1|", "3|q|1|", "3|q|3|", "3|q|3|"};
    check(rows(*original_rows) == expected && rows(*migrated_rows) == expected,
        "both native join paths match the independent complete duplicate-preserving multiset");
    for (const auto &entry : std::vector<std::pair<JoinType::Ptr,std::string>>{
             {make<LeftOuter>(),"LEFT"},{make<RightOuter>(),"RIGHT"},
             {make<LeftSemi>(),"SEMI"},{make<LeftAnti>(),"ANTI"}}) {
        auto actual = planning_cast<const Join>(rule->apply(make<Join>(lplan,rplan,entry.first,safe_on)));
        const auto lf = planning_cast<const Filter>(actual->left());
        const auto rf = planning_cast<const Filter>(actual->right());
        const auto left_sql = lf ? "(SELECT * FROM l WHERE "+lf->condition()->sql()+") l" : "l";
        const auto right_sql = rf ? "(SELECT * FROM r WHERE "+rf->condition()->sql()+") r" : "r";
        const auto projection = entry.second == "SEMI" || entry.second == "ANTI" ? "a,s" : "a,s,r";
        auto baseline = connection.Query(data+"SELECT "+projection+" FROM l "+entry.second+" JOIN r ON "+safe_on->sql());
        auto rewritten = connection.Query(data+"SELECT "+projection+" FROM "+left_sql+" "+entry.second+" JOIN "+right_sql+" ON "+actual->condition().value()->sql());
        std::vector<std::string> expected_rows;
        if (entry.second == "LEFT") expected_rows = {"NULL|n|NULL|", "0|z|NULL|", "1|x|1|", "1|x|1|", "3|q|1|", "3|q|3|", "3|q|3|"};
        else if (entry.second == "RIGHT") expected_rows = {"NULL|NULL|NULL|", "NULL|NULL|0|", "1|x|1|", "1|x|1|", "3|q|1|", "3|q|3|", "3|q|3|"};
        else if (entry.second == "SEMI") expected_rows = {"1|x|", "1|x|", "3|q|"};
        else expected_rows = {"NULL|n|", "0|z|"};
        std::sort(expected_rows.begin(), expected_rows.end());
        check(rows(*baseline) == expected_rows && rows(*rewritten) == expected_rows,
            "both join paths match independent complete NULL/duplicate/unmatched expectations");
    }

}
}
int main(){try{auto conf = lemo::test::initialize_planner_conf();conf->set_conf_string("spark.sql.optimizer.maxIterations", "10");lemo::execution::PlanningHeapHost heap;heap.invoke([&](PlanningOwnerAccess &){extraction_and_native_probe();});return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
