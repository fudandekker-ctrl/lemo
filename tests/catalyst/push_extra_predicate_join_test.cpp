#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/optimizer/push_extra_predicate_through_join.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "planner_conf_fixture.hpp"
#include <algorithm>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
using Expr=Expression::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Extract final:public PredicateHelper {
public:
    static auto apply(const Expr &condition,const AttributeSet &output){return extract_predicates_within_output_set(condition,output);}
};
class Host final : public Optimizer {
public:
    explicit Host(OptimizerSettings settings) : Optimizer(nullptr, std::move(settings)) {}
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
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER);
    auto s=std::make_shared<AttributeReference>("s",d::LogicalType::VARCHAR);
    auto r=std::make_shared<AttributeReference>("r",d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,s,r}));
    auto number=[](int value){return std::make_shared<Literal>(d::Value::INTEGER(value));};
    auto left=compiler.bind_comparison(std::make_shared<GreaterThan>(a,number(0)));
    auto right=compiler.bind_comparison(std::make_shared<EqualTo>(r,number(1)));
    auto both=std::make_shared<And>(left,right);
    const auto l = AttributeSet::from_expressions({a,s});
    const AttributeSet rs(r);
    check((*Extract::apply(both,l))->fast_equals(*left) && (*Extract::apply(both,rs))->fast_equals(*right),"AND extracts available side");
    check(!Extract::apply(std::make_shared<Or>(left,right),l),"OR requires a necessary predicate from every branch");
    auto two=std::make_shared<Or>(both,std::make_shared<And>(right,left));
    check(bool(Extract::apply(two,l)) && bool(Extract::apply(two,rs)),"both OR branches yield a side-local predicate without full CNF expansion");
    auto same_name=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER);
    check(!Extract::apply(left,AttributeSet({same_name})),"output scope uses complete identity rather than name");
    auto negation=std::make_shared<Not>(both);check(!Extract::apply(negation,l),"un-normalized mixed NOT is not distributed");
    auto literal=Literal::true_literal();check(Extract::apply(literal,l).value()==literal,"reference-free leaves retain source helper semantics");
    auto cast=compiler.bind_cast(std::make_shared<Cast>(s,d::LogicalType::INTEGER));
    auto cast_test=compiler.bind_comparison(std::make_shared<GreaterThan>(cast,number(0)));
    auto rzero=compiler.bind_comparison(std::make_shared<EqualTo>(r,number(0)));
    auto condition=std::make_shared<Or>(std::make_shared<And>(rzero,cast_test),std::make_shared<And>(right,left));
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

    auto lplan = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,s});
    auto rplan = std::make_shared<LocalRelation>(LogicalPlan::Attributes{r});
    // A disjunction whose two arms each contain both input sides. Keep the
    // complete ON; derive only a necessary predicate for each eligible side.
    auto a_two = compiler.bind_comparison(std::make_shared<GreaterThan>(a,number(2)));
    auto r_two = compiler.bind_comparison(std::make_shared<GreaterThan>(r,number(2)));
    auto safe_on = std::make_shared<Or>(std::make_shared<And>(left,right),std::make_shared<And>(a_two,r_two));
    PushExtraPredicateThroughJoin rule;
    const TreeNodeTag<Expr> processed{"processedJoinCondition"};
    const std::vector<JoinType::Ptr> types{std::make_shared<Inner>(),std::make_shared<Cross>(),
        std::make_shared<LeftSemi>(),std::make_shared<RightOuter>(),std::make_shared<LeftOuter>(),
        std::make_shared<LeftAnti>(),std::make_shared<ExistenceJoin>(std::make_shared<AttributeReference>("exists",d::LogicalType::BOOLEAN)),
        std::make_shared<FullOuter>(),std::make_shared<LeftSingle>()};
    for (size_t index = 0; index < types.size(); ++index) {
        auto input = std::make_shared<Join>(lplan,rplan,types[index],safe_on);
        auto output = std::dynamic_pointer_cast<const Join>(rule.apply(input));
        check(bool(output),"join shape retained");
        if (index >= 7) { check(output == input,"full outer/left single source exclusions"); continue; }
        const bool left_filter = index <= 3, right_filter = index <= 2 || index >= 4;
        check(bool(std::dynamic_pointer_cast<const Filter>(output->left())) == left_filter &&
            bool(std::dynamic_pointer_cast<const Filter>(output->right())) == right_filter,"source join-side eligibility");
        check(output->condition().value() == safe_on && output->hint() == input->hint() &&
            output->join_type() == input->join_type(),"original ON/type/hint retained");
        check(output->get_tag_value(processed).value() == safe_on && rule.apply(output) == output,"semantic condition tag stops repeated filters");
        auto equivalent = std::make_shared<Or>(safe_on->left(),safe_on->right());
        auto tagged = std::make_shared<Join>(lplan,rplan,types[index],equivalent);
        tagged->set_tag_value(processed,Expr(safe_on));
        check(rule.apply(tagged) == tagged,"tag equality is semantic rather than pointer identity");
        auto changed = std::make_shared<Join>(lplan,rplan,types[index],safe_on);
        changed->set_tag_value(processed,Expr(left));
        check(rule.apply(changed) != changed,"changed condition invalidates processed marker");
    }
    auto no_on = std::make_shared<Join>(lplan,rplan,std::make_shared<Inner>());
    check(rule.apply(no_on) == no_on,"absent ON is untouched");
    auto local_only = std::make_shared<Join>(lplan,rplan,std::make_shared<Inner>(),std::make_shared<And>(left,right));
    check(rule.apply(local_only) == local_only,"single-side conjuncts belong to PushDownPredicates");
    auto mixed_or = std::make_shared<Join>(lplan,rplan,std::make_shared<Inner>(),std::make_shared<Or>(left,right));
    check(rule.apply(mixed_or) == mixed_or,"no partial OR with an unrepresented branch");
    auto outer_project = std::make_shared<Project>(Project::ProjectList{a},std::make_shared<Join>(lplan,rplan,std::make_shared<Inner>(),safe_on));
    auto transformed = std::dynamic_pointer_cast<const Project>(rule.apply(outer_project));
    check(std::dynamic_pointer_cast<const Filter>(std::dynamic_pointer_cast<const Join>(transformed->child())->left()) != nullptr,"JOIN pruning traverses a non-join host");

    auto services = std::make_shared<OptimizerServices>();
    services->predicate_comparisons.multi_commutative_op_threshold = 7;
    OptimizerSettings settings; settings.services = services; settings.rule_executor.testing = true;
    Host host(settings);
    const auto batch = host.push_extra_predicate_through_join_batch();
    check(batch.rules.size() == 2 && batch.rules[0]->rule_name().find("PushExtraPredicateThroughJoin") != std::string::npos &&
        batch.rules[1]->rule_name().find("PushDownPredicates") != std::string::npos,"original default two-rule order");
    auto fresh_join = [&] { return std::make_shared<Join>(lplan,rplan,std::make_shared<Inner>(),safe_on); };
    auto executed = std::dynamic_pointer_cast<const Join>(host.execute(fresh_join()));
    check(executed && std::dynamic_pointer_cast<const Filter>(executed->left()) && std::dynamic_pointer_cast<const Filter>(executed->right()),"real original fixed-point batch composes both rules");

    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PushExtraPredicateThroughJoin");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto excluded = std::dynamic_pointer_cast<const Join>(Host(settings).execute(fresh_join()));
            check(excluded->left() == lplan && excluded->right() == rplan,"optional extra rule can be disabled without changing ON semantics");
        });
    }

    const std::string data = "WITH l(a,s) AS (VALUES (NULL::INTEGER,'n'),(0,'z'),(1,'x'),(1,'x'),(3,'q')), r(r) AS (VALUES (NULL::INTEGER),(0),(1),(3),(3)) ";
    // SQL is used only as an independent native relational harness. Both
    // derived filters and ON below come from the actual migrated rule output.
    const auto left_predicate = std::dynamic_pointer_cast<const Filter>(executed->left())->condition()->sql();
    const auto right_predicate = std::dynamic_pointer_cast<const Filter>(executed->right())->condition()->sql();
    auto original_rows = connection.Query(data+"SELECT a,s,r FROM l JOIN r ON "+safe_on->sql());
    auto migrated_rows = connection.Query(data+"SELECT a,s,r FROM (SELECT * FROM l WHERE "+left_predicate+") l JOIN (SELECT * FROM r WHERE "+right_predicate+") r ON "+executed->condition().value()->sql());
    const auto expected = rows(*original_rows);
    check(expected.size() == 5 && rows(*migrated_rows) == expected,"native full join keeps NULL/duplicate row multiset for actual rule conditions");
    for (const auto &entry : std::vector<std::pair<JoinType::Ptr,std::string>>{
             {std::make_shared<LeftOuter>(),"LEFT"},{std::make_shared<RightOuter>(),"RIGHT"},
             {std::make_shared<LeftSemi>(),"SEMI"},{std::make_shared<LeftAnti>(),"ANTI"}}) {
        auto actual = std::dynamic_pointer_cast<const Join>(rule.apply(std::make_shared<Join>(lplan,rplan,entry.first,safe_on)));
        const auto lf = std::dynamic_pointer_cast<const Filter>(actual->left());
        const auto rf = std::dynamic_pointer_cast<const Filter>(actual->right());
        const auto left_sql = lf ? "(SELECT * FROM l WHERE "+lf->condition()->sql()+") l" : "l";
        const auto right_sql = rf ? "(SELECT * FROM r WHERE "+rf->condition()->sql()+") r" : "r";
        const auto projection = entry.second == "SEMI" || entry.second == "ANTI" ? "a,s" : "a,s,r";
        auto baseline = connection.Query(data+"SELECT "+projection+" FROM l "+entry.second+" JOIN r ON "+safe_on->sql());
        auto rewritten = connection.Query(data+"SELECT "+projection+" FROM "+left_sql+" "+entry.second+" JOIN "+right_sql+" ON "+actual->condition().value()->sql());
        check(rows(*baseline) == rows(*rewritten),"native outer/semi/anti NULL, duplicate and unmatched-row preservation");
    }

}
}
int main(){try{auto conf = cspark::test::initialize_planner_conf();conf->set_conf_string("spark.sql.optimizer.maxIterations", "10");extraction_and_native_probe();return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
