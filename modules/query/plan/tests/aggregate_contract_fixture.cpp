#include "../../../../tests/expression_builders.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
#include "lemo/client/cluster.hpp"
#include <fstream>
#include <iostream>
#include <iomanip>
#include <stdexcept>

namespace {
lemo::NativeQuery native_service(const lemo::SourceBinding &seed,const std::string &shape) {
    using namespace lemo;
    if(shape!="service-group" && shape!="service-global" && shape!="service-join")throw std::invalid_argument("native fixture supports service shapes only");
    TableDefinition source;source.schema=seed.source_schema;source.snapshot=seed.snapshot;
    NativeQuery plan;plan.native_root=1;plan.relational=LogicalPlan{};
    plan.relational->relations={{1,seed.source_name,"l",source}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.aggregation=true;
    const auto key=bind_column(1,"s1",source.schema,"user_id"),amount=bind_column(1,"s1",source.schema,"amount");
    if(shape=="service-join") {
        plan.relational->relations.push_back({2,seed.source_name,"r",source});block.inputs.push_back({2,0,"s2",source.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",key,bind_column(2,"s2",source.schema,"user_id"))});block.join_root=3;
    }
    const auto emit=[&](const std::string &name,const Expression &expression,bool nullable) {
        block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),name,expression->type,nullable});
        block.projections.push_back({name,expression});
    };
    const auto aggregate=[&](const std::string &function,LogicalType type,std::vector<Expression> arguments,bool nullable) {
        block.aggregates.push_back({function,type,std::move(arguments),false,{}});
        BoundExpression reference{ExpressionKind::Scalar,type,nullable};reference.name="__lemo_native_aggregate";reference.integer=block.aggregates.size();
        return std::make_shared<const BoundExpression>(std::move(reference));
    };
    if(shape!="service-global"){block.groups={key};emit("user_id",key,key->nullable);}
    const auto count=aggregate("count_star",{}, {},false);emit("n",count,false);
    if(shape=="service-global") {
        emit("nn",aggregate("count",{}, {amount},false),false);
        block.filter=comparison_expression(">",key,integer_expression(2));
    }
    if(shape!="service-join") {
        const LogicalType decimal{LogicalTypeId::Decimal,38,0};
        // The descriptor type is nominal; Binder's integer SUM is HUGEINT.
        // Keep a real public boundary even when that nominal hint is DECIMAL.
        const auto sum=aggregate("sum",decimal,{amount},true);
        const auto boundary=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast,decimal,true,0,0,{},{},0,{sum}});
        emit("total",boundary,true);
        if(shape=="service-group") {
            emit("lo",aggregate("min",amount->type,{amount},true),true);
            emit("hi",aggregate("max",amount->type,{amount},true),true);
            block.having=comparison_expression(">",count,integer_expression(1));
        }
    }
    plan.native_blocks={block};return plan;
}
}

// Named native service data; source metadata uses the production SourceBinding codec.
int main(int argc,char **argv) {
    using namespace lemo;
    try {
        if(argc==4 && std::string(argv[1])=="source") {
            ClusterClient client(Endpoint::parse(argv[2]));
            const auto bindings=client.read_context("fixture",{"orders"});
            if(bindings.size()!=1 || bindings.front().source_name!="orders")
                throw std::runtime_error("unexpected source binding");
            std::ofstream out(argv[3]);out<<encode_source_binding(bindings.front());
            if(!out)throw std::runtime_error("cannot write source fixture");return 0;
        }
        if(argc!=5 || std::string(argv[4])!="--native")throw std::invalid_argument("CASE SOURCE OUTPUT --native");
        std::ifstream input(argv[2]);if(!input)throw std::runtime_error("cannot read source fixture");
        const std::string wire((std::istreambuf_iterator<char>(input)),{});
        const auto query=native_service(decode_source_binding(wire),argv[1]);
        std::ofstream out(argv[3]);out<<encode_native_query(query);
        if(!out)throw std::runtime_error("cannot write query fixture");return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
