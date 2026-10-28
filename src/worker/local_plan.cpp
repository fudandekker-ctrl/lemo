#include <limits>
#include <cmath>
#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/output_writer.hpp"
#include <set>
#include <functional>
#include <duckdb/main/relation.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/common/types/interval.hpp>
#include <duckdb/storage/arena_allocator.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/planner/bound_statement.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <algorithm>
#include <map>
#include <stdexcept>

namespace cspark {
namespace {
namespace d = duckdb;
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("worker local plan: ") + message);
}
// LocalPlan builds frame and argument expressions incrementally. Non-aggregate
// windows are bound to the pinned catalog after that construction is complete.
d::unique_ptr<d::BoundWindowExpression> make_window(d::ExpressionType kind,d::LogicalType type,
    d::unique_ptr<d::BoundAggregateFunction> aggregate,d::unique_ptr<d::FunctionData> bind_info) {
    if(aggregate)return d::make_uniq<d::BoundWindowExpression>(std::move(type),std::move(aggregate),nullptr,std::move(bind_info));
    d::WindowFunction staged({},type,kind);
    return d::make_uniq<d::BoundWindowExpression>(std::move(type),nullptr,d::make_uniq<d::BoundWindowFunction>(staged),nullptr);
}
class BindNativeWindows : public d::LogicalOperatorVisitor {
public:
    explicit BindNativeWindows(d::ClientContext &context):context_(context) {}
protected:
    d::unique_ptr<d::Expression> VisitReplace(d::BoundWindowExpression &window,d::unique_ptr<d::Expression> *) override {
        if(window.AggregateFunction())return nullptr;
        const std::map<d::ExpressionType,const char *> names={
            {d::ExpressionType::WINDOW_ROW_NUMBER,"row_number"},{d::ExpressionType::WINDOW_RANK,"rank"},
            {d::ExpressionType::WINDOW_RANK_DENSE,"dense_rank"},{d::ExpressionType::WINDOW_PERCENT_RANK,"percent_rank"},
            {d::ExpressionType::WINDOW_CUME_DIST,"cume_dist"},{d::ExpressionType::WINDOW_NTILE,"ntile"},
            {d::ExpressionType::WINDOW_LEAD,"lead"},{d::ExpressionType::WINDOW_LAG,"lag"},
            {d::ExpressionType::WINDOW_FIRST_VALUE,"first_value"},{d::ExpressionType::WINDOW_LAST_VALUE,"last_value"},
            {d::ExpressionType::WINDOW_NTH_VALUE,"nth_value"}};
        auto &entry=d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(context_,"system","main",names.at(window.GetExpressionType()));
        d::vector<d::LogicalType> arguments,orders,arg_orders;
        for(const auto &child:window.GetChildren())arguments.push_back(child->GetReturnType());
        for(const auto &order:window.OrderBy())orders.push_back(order.expression->GetReturnType());
        for(const auto &order:window.ArgOrders())arg_orders.push_back(order.expression->GetReturnType());
        auto function=entry.functions.GetFunctionByArguments(context_,arguments);
        auto bound=d::FunctionBinder(context_).BindWindowFunction(function,std::move(window.GetChildrenMutable()),orders,arg_orders);
        require(bound->GetReturnType()==window.GetReturnType(),"native window result type changed during binding");
        window.WindowFunctionMutable()=std::move(bound->WindowFunctionMutable());
        window.BindInfoMutable()=std::move(bound->BindInfoMutable());
        window.GetChildrenMutable()=std::move(bound->GetChildrenMutable());
        return nullptr;
    }
private:
    d::ClientContext &context_;
};
// Exact RANGE arithmetic uses bounded decimal strings, never DOUBLE or a
// potentially overflowing DECIMAL sum. +/-10^38 are task-private sentinels
// strictly outside every public integer/DECIMAL order value after unscaling.
std::string magnitude(std::string value) {
    const auto first=value.find_first_not_of('0');return first==value.npos?"0":value.substr(first);
}
int compare_magnitude(const std::string &a,const std::string &b) {
    if(a.size()!=b.size())return a.size()<b.size()?-1:1;return a==b?0:a<b?-1:1;
}
std::string add_magnitude(const std::string &a,const std::string &b) {
    std::string result;int carry=0;size_t i=a.size(),j=b.size();
    while(i || j || carry){int digit=carry+(i?a[--i]-'0':0)+(j?b[--j]-'0':0);result.push_back(char('0'+digit%10));carry=digit/10;}
    std::reverse(result.begin(),result.end());return result;
}
std::string subtract_magnitude(const std::string &a,const std::string &b) {
    std::string result;int borrow=0;size_t i=a.size(),j=b.size();
    while(i){int digit=a[--i]-'0'-borrow-(j?b[--j]-'0':0);borrow=digit<0;if(borrow)digit+=10;result.push_back(char('0'+digit));}
    std::reverse(result.begin(),result.end());return magnitude(result);
}
d::hugeint_t exact_integral(const d::Value &value) {
    // DuckDB 1.4.3 IntegralValue::Get narrows UINT64 through int64_t.
    // Preserve the full public UBIGINT domain explicitly.
    if(value.type().InternalType()==d::PhysicalType::UINT64)return d::hugeint_t(0,value.GetValueUnsafe<uint64_t>());
    return d::IntegralValue::Get(value);
}
void exact_range_key(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){const auto value=args.GetValue(0,row);
        result.SetValue(row,value.IsNull()?d::Value(d::LogicalType::HUGEINT):d::Value::HUGEINT(exact_integral(value)));}
}
void exact_range_bound(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){
        const auto value=args.GetValue(0,row),offset=args.GetValue(1,row);
        if(value.IsNull()){result.SetValue(row,d::Value(d::LogicalType::HUGEINT));continue;}
        if(exact_integral(offset)<d::hugeint_t(0))throw d::OutOfRangeException("invalid preceding or following size in window function");
        const auto scale=args.GetValue(2,row).GetValue<int32_t>();
        const bool plus=args.GetValue(3,row).GetValue<bool>(),ceil=args.GetValue(4,row).GetValue<bool>();
        auto digits=offset.ToString();const auto point=digits.find('.');
        const int offset_scale=point==digits.npos?0:int(digits.size()-point-1);
        if(point!=digits.npos)digits.erase(point,1);digits=magnitude(digits);
        if(scale>=offset_scale)digits.append(size_t(scale-offset_scale),'0');
        else {
            const auto count=size_t(offset_scale-scale);bool fraction=false;
            const auto first=count>=digits.size()?0:digits.size()-count;
            for(size_t i=first;i<digits.size();++i)fraction|=digits[i]!='0';
            digits=first?digits.substr(0,first):"0";
            if(ceil && fraction)digits=add_magnitude(digits,"1");
        }
        digits=magnitude(digits);
        auto base=d::Value::HUGEINT(exact_integral(value)).ToString();bool negative=base[0]=='-';if(negative)base.erase(0,1);
        if(negative==!plus)base=add_magnitude(base,digits);
        else {const auto compared=compare_magnitude(base,digits);if(compared>=0)base=subtract_magnitude(base,digits);else {base=subtract_magnitude(digits,base);negative=!negative;}}
        if(base.size()>38)base="1"+std::string(38,'0');
        if(negative && base!="0")base.insert(base.begin(),'-');
        auto boundary=d::Value(base).DefaultCastAs(d::LogicalType::HUGEINT);
        // DuckDB's FOLLOWING/PRECEDING search can otherwise truncate peers at
        // the current row when an offset rounds to the same order value.
        result.SetValue(row,boundary.GetValue<d::hugeint_t>()==exact_integral(value)?d::Value(d::LogicalType::HUGEINT):boundary);
    }
}
void floating_range_bound(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){
        const auto key=args.GetValue(0,row);if(key.IsNull()){result.SetValue(row,d::Value(d::LogicalType::DOUBLE));continue;}
        const auto base=key.GetValue<double>(),offset=args.GetValue(1,row).GetValue<double>();
        if(std::isnan(offset) || offset<0)throw d::OutOfRangeException("invalid preceding or following size in window function");
        const bool plus=args.GetValue(2,row).GetValue<bool>(),lower=args.GetValue(3,row).GetValue<bool>();
        double boundary;
        if(std::isnan(base))boundary=base;
        else if(std::isinf(base) && std::isinf(offset) && (plus?base<0:base>0))boundary=lower?-std::numeric_limits<double>::infinity():std::numeric_limits<double>::infinity();
        else boundary=plus?base+offset:base-offset;
        const bool peer=boundary==base || (std::isnan(boundary) && std::isnan(base));
        result.SetValue(row,peer?d::Value(d::LogicalType::DOUBLE):d::Value::DOUBLE(boundary));
    }
}
// A task-private common key keeps compound inequality MARK on native Hash
// Join. v1.4.3 nested-loop MARK ORs separate condition matches. The function
// is an optimizer fence, not a nondeterministic business expression.
void exists_common_key(d::DataChunk &,d::ExpressionState &,d::Vector &result) {
    result.SetVectorType(d::VectorType::CONSTANT_VECTOR);result.SetValue(0,d::Value::INTEGER(1));
}
// The extra arguments carry PG's retained RANGE cursor checks even when the
// public function reads its partition rather than the frame.
void checked_window_result(d::DataChunk &arguments,d::ExpressionState &,d::Vector &result) {
    result.Reference(arguments.data[0]);
}
// PG17.4 timestamp.c interval arithmetic, evaluated only while binding a
// reachable window task. INTERVAL remains frame metadata, never a row type.
LocalCalendarOffset checked_calendar(__int128 months,__int128 days,__int128 micros) {
    if(months<INT32_MIN || months>INT32_MAX || days<INT32_MIN || days>INT32_MAX || micros<INT64_MIN || micros>INT64_MAX ||
       (months==INT32_MIN && days==INT32_MIN && micros==INT64_MIN) ||
       (months==INT32_MAX && days==INT32_MAX && micros==INT64_MAX))throw d::OutOfRangeException("interval out of range");
    return {int32_t(months),int32_t(days),int64_t(micros),0};
}
std::optional<LocalCalendarOffset> evaluate_calendar(const LocalCalendarOffset &tree,const std::function<d::Value(const Expression &)> &factor_value) {
    if(!tree.operation)return tree;
    if(tree.operation==1)return {};
    std::vector<std::optional<LocalCalendarOffset>> children;
    for(const auto &child:tree.arguments)children.push_back(evaluate_calendar(child,factor_value));
    std::optional<double> factor;
    if(tree.factor){auto value=factor_value(*tree.factor);if(!value.IsNull())factor=value.GetValue<double>();}
    for(const auto &child:children)if(!child)return {};
    if(tree.factor && !factor)return {};
    auto a=*children[0];
    if(tree.operation==4){
        if(a.infinity)return LocalCalendarOffset{0,0,0,-a.infinity};
        return checked_calendar(-__int128(a.months),-__int128(a.days),-__int128(a.micros));
    }
    if(tree.operation==2 || tree.operation==3){
        auto b=*children[1];const int sign=tree.operation==2?1:-1;
        if(a.infinity || b.infinity){
            if(a.infinity && b.infinity && a.infinity!=sign*b.infinity)throw d::OutOfRangeException("interval out of range");
            return LocalCalendarOffset{0,0,0,a.infinity?a.infinity:sign*b.infinity};
        }
        return checked_calendar(__int128(a.months)+sign*__int128(b.months),__int128(a.days)+sign*__int128(b.days),__int128(a.micros)+sign*__int128(b.micros));
    }
    const double f=*factor;const bool divide=tree.operation==6;
    if(divide && f==0)throw d::OutOfRangeException("division by zero");
    if(std::isnan(f))throw d::OutOfRangeException("interval out of range");
    if(a.infinity){
        if((divide && std::isinf(f)) || (!divide && f==0))throw d::OutOfRangeException("interval out of range");
        return LocalCalendarOffset{0,0,0,f<0?-a.infinity:a.infinity};
    }
    if(!divide && std::isinf(f)){
        const auto sign=(__int128(a.months)*30+a.days)*86400000000LL+a.micros;
        if(!sign)throw d::OutOfRangeException("interval out of range");
        return LocalCalendarOffset{0,0,0,(sign<0)!=(f<0)?-1:1};
    }
    const auto scale=[&](double value){return divide?value/f:value*f;};
    const double months=scale(a.months),days=scale(a.days);
    if(!std::isfinite(months) || months<INT32_MIN || months>=2147483648.0 || !std::isfinite(days) || days<INT32_MIN || days>=2147483648.0)throw d::OutOfRangeException("interval out of range");
    const auto round_seconds=[](double value){return std::rint(value*1000000.0)/1000000.0;};
    double month_days=round_seconds((months-int32_t(months))*30);
    double seconds=round_seconds((days-int32_t(days)+month_days-std::trunc(month_days))*86400);
    const auto carry=std::trunc(seconds/86400);seconds-=carry*86400;
    const double micros=std::rint(scale(double(a.micros))+seconds*1000000.0);
    if(!std::isfinite(micros) || micros< -9223372036854775808.0 || micros>=9223372036854775808.0)throw d::OutOfRangeException("interval out of range");
    return checked_calendar(int32_t(months),__int128(int32_t(days))+int64_t(carry)+int64_t(std::trunc(month_days)),int64_t(micros));
}
// Calendar components retain PG's month/day/microsecond order and its
// 30-day-month sign comparison. A mixed-sign interval can reverse direction.
void calendar_range_bound(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){
        const auto key=args.GetValue(0,row);if(key.IsNull()){result.SetValue(row,d::Value(d::LogicalType::TIMESTAMP));continue;}
        auto base=key.GetValue<d::timestamp_t>();
        auto months=args.GetValue(1,row).GetValue<int32_t>(),days=args.GetValue(2,row).GetValue<int32_t>();
        auto micros=args.GetValue(3,row).GetValue<int64_t>();auto infinity=args.GetValue(4,row).GetValue<int32_t>();
        const auto span=d::hugeint_t(int64_t(months)*30+days)*d::hugeint_t(86400000000LL)+d::hugeint_t(micros);
        if(infinity<0 || (!infinity && span<d::hugeint_t(0)))throw d::OutOfRangeException("invalid preceding or following size in window function");
        const bool plus=args.GetValue(5,row).GetValue<bool>(),lower=args.GetValue(6,row).GetValue<bool>();d::timestamp_t boundary;
        if(infinity && (plus?base==d::timestamp_t::ninfinity():base==d::timestamp_t::infinity()))boundary=lower?d::timestamp_t::ninfinity():d::timestamp_t::infinity();
        else if(!base.IsFinite())boundary=base;
        else if(infinity)boundary=plus?d::timestamp_t::infinity():d::timestamp_t::ninfinity();
        else {
            if(!plus){if(months==INT32_MIN || days==INT32_MIN || micros==INT64_MIN)throw d::OutOfRangeException("interval out of range");months=-months;days=-days;micros=-micros;}
            // PG's finite lower bound is Julian day zero, with the Unix epoch
            // conversion applied. DuckDB's own upper timestamp overflow checks
            // remain authoritative for its representable resident value range.
            constexpr int64_t pg_min=-210866803200000000LL;
            if(base.value<pg_min)throw d::OutOfRangeException("timestamp out of range");
            boundary=base;
            for(const auto &piece:{d::interval_t{months,0,0},d::interval_t{0,days,0},d::interval_t{0,0,micros}}){
                boundary=d::Interval::Add(boundary,piece);
                if(!boundary.IsFinite() || boundary.value<pg_min)throw d::OutOfRangeException("timestamp out of range");
            }
        }
        result.SetValue(row,d::Value::TIMESTAMP(boundary));
    }
}
// A TIMESTAMPTZ key is an instant. Never CAST it to TIMESTAMP here:
// that cast applies the Worker's timezone and can collapse DST-fold peers.
void instant_range_key(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){const auto key=args.GetValue(0,row);
        result.SetValue(row,key.IsNull()?d::Value(d::LogicalType::TIMESTAMP):
            d::Value::TIMESTAMP(d::timestamp_t(key.GetValue<d::timestamp_tz_t>().value)));
    }
}
// PG17.4 in_range_time_interval ignores months/days, tests only the time
// component for negativity, and never wraps a boundary around midnight.
void time_range_key(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){const auto key=args.GetValue(0,row);
        if(key.IsNull()){result.SetValue(row,d::Value(d::LogicalType::HUGEINT));continue;}
        const auto value=key.GetValue<d::dtime_t>().value;
        if(value<0 || value>86400000000LL)throw d::OutOfRangeException("time out of range");
        result.SetValue(row,d::Value::HUGEINT(d::hugeint_t(value)));
    }
}
void time_range_bound(d::DataChunk &args,d::ExpressionState &,d::Vector &result) {
    for(d::idx_t row=0;row<args.size();++row){const auto key=args.GetValue(0,row);
        if(key.IsNull()){result.SetValue(row,d::Value(d::LogicalType::HUGEINT));continue;}
        const auto infinity=args.GetValue(4,row).GetValue<int32_t>();
        const auto micros=infinity>0?INT64_MAX:args.GetValue(3,row).GetValue<int64_t>();
        if(infinity<0 || micros<0)throw d::OutOfRangeException("invalid preceding or following size in window function");
        const auto base=key.GetValue<d::hugeint_t>(),offset=d::hugeint_t(micros);
        result.SetValue(row,d::Value::HUGEINT(args.GetValue(5,row).GetValue<bool>()?base+offset:base-offset));
    }
}
// Task-private evaluator: the wire carries only the owned bucket expression.
// Raw partition rows are collected without evaluating it. Inspect at most the
// current row, and stop at the first non-NULL argument, as PG window_ntile does.
struct NtileData : d::FunctionData {
    d::unique_ptr<d::Expression> bucket;
    d::vector<d::LogicalType> columns;
    NtileData(d::unique_ptr<d::Expression> value,d::vector<d::LogicalType> types)
        :bucket(std::move(value)),columns(std::move(types)) {}
    d::unique_ptr<d::FunctionData> Copy() const override {return d::make_uniq<NtileData>(bucket->Copy(),columns);}
    bool Equals(const d::FunctionData &other) const override {
        const auto &value=other.Cast<NtileData>();return columns==value.columns && bucket->Equals(*value.bucket);
    }
};
void ntile_partition(d::DataChunk &args,d::ExpressionState &state,d::Vector &result) {
    const auto &data=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<NtileData>();
    d::UnifiedVectorFormat lists;args.data[0].ToUnifiedFormat(args.size(),lists);
    const auto entries=d::UnifiedVectorFormat::GetData<d::list_entry_t>(lists);
    const auto &fields=d::StructVector::GetEntries(d::ListVector::GetEntry(args.data[0]));
    d::DataChunk row,computed;row.Initialize(d::Allocator::DefaultAllocator(),data.columns);
    computed.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});
    d::ExpressionExecutor evaluator(state.GetContext(),*data.bucket);
    for(d::idx_t output=0;output<args.size();++output){
        const auto entry=entries[lists.sel->get_index(output)];
        const auto position=args.data[1].GetValue(output).GetValue<int64_t>();
        require(position>0 && uint64_t(position)<=entry.length,"NTILE partition position");
        result.SetValue(output,d::Value(d::LogicalType::INTEGER));
        for(int64_t first=0;first<position;++first){
            if((first&1023)==0 && state.GetContext().IsInterrupted())throw d::InterruptException();
            row.Reset();row.SetCardinality(1);
            for(d::idx_t column=0;column<fields.size();++column)row.SetValue(column,0,fields[column].GetValue(entry.offset+first));
            computed.Reset();evaluator.Execute(row,computed);const auto value=computed.GetValue(0,0);
            if(value.IsNull())continue;
            const int64_t buckets=value.GetValue<int32_t>();
            if(buckets<=0)throw d::InvalidInputException("argument of ntile must be greater than zero");
            const auto total=int64_t(entry.length),ordinal=position-first;
            const auto base=total/buckets,remainder=total%buckets;
            int64_t bucket;
            if(!base)bucket=ordinal;
            else if(ordinal<=remainder*(base+1))bucket=(ordinal-1)/(base+1)+1;
            else bucket=remainder+(ordinal-1-remainder*(base+1))/base+1;
            result.SetValue(output,d::Value::INTEGER(int32_t(bucket)));break;
        }
    }
}
struct FrameValueData : d::FunctionData {
    d::unique_ptr<d::Expression> value;d::vector<d::LogicalType> columns;
    FrameValueData(d::unique_ptr<d::Expression> expression,d::vector<d::LogicalType> types):value(std::move(expression)),columns(std::move(types)) {}
    d::unique_ptr<d::FunctionData> Copy() const override {return d::make_uniq<FrameValueData>(value->Copy(),columns);}
    bool Equals(const d::FunctionData &other) const override {const auto &data=other.Cast<FrameValueData>();return columns==data.columns && value->Equals(*data.value);}
};
void nth_frame_value(d::DataChunk &args,d::ExpressionState &state,d::Vector &result) {
    const auto &data=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<FrameValueData>();
    d::UnifiedVectorFormat lists;args.data[0].ToUnifiedFormat(args.size(),lists);
    const auto entries=d::UnifiedVectorFormat::GetData<d::list_entry_t>(lists);
    const auto &fields=d::StructVector::GetEntries(d::ListVector::GetEntry(args.data[0]));
    d::DataChunk row,computed;row.Initialize(d::Allocator::DefaultAllocator(),data.columns);computed.Initialize(d::Allocator::DefaultAllocator(),{data.value->GetReturnType()});
    d::ExpressionExecutor evaluator(state.GetContext(),*data.value);
    for(d::idx_t output=0;output<args.size();++output){
        if(state.GetContext().IsInterrupted())throw d::InterruptException();
        result.SetValue(output,d::Value(result.GetType()));const auto index=args.GetValue(1,output);
        if(index.IsNull())continue;const auto position=index.GetValue<int64_t>();
        if(position<=0)throw d::InvalidInputException("argument of nth_value must be greater than zero");
        const auto selected=lists.sel->get_index(output);if(!lists.validity.RowIsValid(selected))continue;
        const auto entry=entries[selected];if(uint64_t(position)>entry.length)continue;
        row.Reset();row.SetCardinality(1);for(d::idx_t column=0;column<fields.size();++column)row.SetValue(column,0,fields[column].GetValue(entry.offset+position-1));
        computed.Reset();evaluator.Execute(row,computed);result.SetValue(output,computed.GetValue(0,0));
    }
}
// Keep current-row offset/default evaluation outside the complete partition.
struct OffsetValueData : d::FunctionData {
    d::unique_ptr<d::Expression> value,offset,fallback;d::vector<d::LogicalType> columns;bool lead;
    OffsetValueData(d::unique_ptr<d::Expression> v,d::unique_ptr<d::Expression> o,d::unique_ptr<d::Expression> f,d::vector<d::LogicalType> t,bool l)
        :value(std::move(v)),offset(std::move(o)),fallback(std::move(f)),columns(std::move(t)),lead(l) {}
    d::unique_ptr<d::FunctionData> Copy() const override {return d::make_uniq<OffsetValueData>(value->Copy(),offset->Copy(),fallback->Copy(),columns,lead);}
    bool Equals(const d::FunctionData &other) const override {const auto &v=other.Cast<OffsetValueData>();return lead==v.lead && columns==v.columns && value->Equals(*v.value) && offset->Equals(*v.offset) && fallback->Equals(*v.fallback);}
};
void offset_partition_value(d::DataChunk &args,d::ExpressionState &state,d::Vector &result) {
    const auto &data=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<OffsetValueData>();
    d::UnifiedVectorFormat lists;args.data[0].ToUnifiedFormat(args.size(),lists);const auto entries=d::UnifiedVectorFormat::GetData<d::list_entry_t>(lists);
    const auto &fields=d::StructVector::GetEntries(d::ListVector::GetEntry(args.data[0]));
    d::DataChunk row;row.Initialize(d::Allocator::DefaultAllocator(),data.columns);
    auto load=[&](d::idx_t index){row.Reset();row.SetCardinality(1);for(d::idx_t c=0;c<fields.size();++c)row.SetValue(c,0,fields[c].GetValue(index));};
    auto evaluate=[&](const d::Expression &expression){d::DataChunk computed;computed.Initialize(d::Allocator::DefaultAllocator(),{expression.GetReturnType()});d::ExpressionExecutor executor(state.GetContext(),expression);executor.Execute(row,computed);return computed.GetValue(0,0);};
    for(d::idx_t output=0;output<args.size();++output){
        if(state.GetContext().IsInterrupted())throw d::InterruptException();result.SetValue(output,d::Value(result.GetType()));
        const auto selected=lists.sel->get_index(output);if(!lists.validity.RowIsValid(selected))continue;const auto entry=entries[selected];
        const auto ordinal=args.GetValue(1,output).GetValue<int64_t>();load(entry.offset+ordinal-1);
        const auto offset=evaluate(*data.offset);if(offset.IsNull())continue;
        const auto distance=offset.GetValue<int64_t>();
        const __int128 target=__int128(ordinal)-1+(data.lead?__int128(distance):-__int128(distance));
        if(target<0 || target>=__int128(entry.length))result.SetValue(output,evaluate(*data.fallback));
        else {load(entry.offset+d::idx_t(target));result.SetValue(output,evaluate(*data.value));}
    }
}
// Frame membership is selected on raw fields. Native aggregate arguments
// must run only for those rows, after EXCLUDE and empty-frame handling.
struct FrameAggregateData : d::FunctionData {
    d::unique_ptr<d::BoundAggregateExpression> aggregate;
    d::vector<d::LogicalType> columns;
    FrameAggregateData(d::unique_ptr<d::BoundAggregateExpression> value,d::vector<d::LogicalType> types)
        :aggregate(std::move(value)),columns(std::move(types)) {}
    d::unique_ptr<d::FunctionData> Copy() const override {
        return d::make_uniq<FrameAggregateData>(d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(aggregate->Copy()),columns);
    }
    bool Equals(const d::FunctionData &other) const override {
        const auto &value=other.Cast<FrameAggregateData>();return columns==value.columns && aggregate->Equals(*value.aggregate);
    }
};
void frame_aggregate(d::DataChunk &args,d::ExpressionState &state,d::Vector &result) {
    const auto &data=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<FrameAggregateData>();
    const auto &aggregate=*data.aggregate;const auto &function=aggregate.Function();
    d::UnifiedVectorFormat lists;args.data[0].ToUnifiedFormat(args.size(),lists);
    const auto entries=d::UnifiedVectorFormat::GetData<d::list_entry_t>(lists);
    const auto &fields=d::StructVector::GetEntries(d::ListVector::GetEntry(args.data[0]));
    d::vector<d::LogicalType> argument_types;
    d::ExpressionExecutor evaluator(state.GetContext());
    for(const auto &argument:aggregate.GetChildren()){argument_types.push_back(argument->GetReturnType());evaluator.AddExpression(*argument);}
    d::DataChunk rows,computed;rows.Initialize(d::Allocator::DefaultAllocator(),data.columns);
    computed.Initialize(d::Allocator::DefaultAllocator(),argument_types);
    for(d::idx_t output=0;output<args.size();++output){
        d::ArenaAllocator arena(d::Allocator::DefaultAllocator());
        d::AggregateInputData input(aggregate,arena);
        d::AggregateStateInput state_input(function,aggregate.BindInfo().get());
        auto memory=d::Allocator::DefaultAllocator().Allocate(function.GetStateSizeCallback()(state_input));
        auto state_pointer=memory.get();
        function.GetStateInitCallback()(state_input,&state_pointer,1);
        d::Vector pointers(d::Value::POINTER(reinterpret_cast<uintptr_t>(memory.get())),d::count_t(1));
        struct Cleanup {
            const d::BoundAggregateFunction &function;d::Vector &pointers;d::AggregateInputData &input;
            ~Cleanup(){if(function.HasStateDestructorCallback())function.GetStateDestructorCallback()(pointers,input,1);}
        } cleanup{function,pointers,input};
        if(lists.validity.RowIsValid(lists.sel->get_index(output))){
            const auto entry=entries[lists.sel->get_index(output)];
            for(d::idx_t first=0;first<entry.length;){
                if(state.GetContext().IsInterrupted())throw d::InterruptException();
                const auto count=std::min<d::idx_t>(STANDARD_VECTOR_SIZE,entry.length-first);
                rows.Reset();rows.SetCardinality(count);
                for(d::idx_t column=0;column<fields.size();++column)
                    for(d::idx_t row=0;row<count;++row)rows.SetValue(column,row,fields[column].GetValue(entry.offset+first+row));
                computed.Reset();evaluator.Execute(rows,computed);
                d::ConstantVector::Reference(pointers,d::Value::POINTER(reinterpret_cast<uintptr_t>(memory.get())),d::count_t(count));
                function.GetStateUpdateCallback()(computed.data.data(),input,computed.ColumnCount(),pointers,count);
                first+=count;
            }
        }
        d::Vector finalized(aggregate.GetReturnType());d::AggregateFinalizeInputData finalize_input(aggregate,arena);
        function.GetStateFinalizeCallback()(pointers,finalize_input,finalized,1,0);
        // Copy variable-width results before releasing the aggregate arena.
        result.SetValue(output,finalized.GetValue(0));
    }
}
bool has_demand_window(const d::Expression &expression) {
    if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION && (expression.Cast<d::BoundFunctionExpression>().Function().GetName()=="cspark_ntile" || expression.Cast<d::BoundFunctionExpression>().Function().GetName()=="cspark_frame_aggregate" || expression.Cast<d::BoundFunctionExpression>().Function().GetName()=="cspark_offset_value" || expression.Cast<d::BoundFunctionExpression>().Function().GetName()=="cspark_frame_value" || expression.Cast<d::BoundFunctionExpression>().Function().GetName()=="cspark_nth_value"))return true;
    bool found=false;d::ExpressionIterator::EnumerateChildren(expression,std::function<void(const d::Expression &)>([&](const d::Expression &child){found|=has_demand_window(child);}));return found;
}
// Native task-local Filter + StreamingLimit adaptation. Raw complete window
// partitions are already available, but deferred arguments must be evaluated
// one requested row at a time when the predicate depends on window outputs.
// Like DuckDB 1.4.3 PhysicalStreamingLimit this operator preserves order and
// stops consumption; unlike a vector-wide projection it cannot evaluate a
// failing argument beyond the requested matching prefix.
class WindowConsumerState : public d::OperatorState {
public:
    WindowConsumerState(d::ExecutionContext &context,const d::vector<d::unique_ptr<d::Expression>> &expressions,
        const d::vector<d::LogicalType> &types):predicate(context.client,*expressions[0]),dependencies(context.client) {
        for(size_t i=1;i<expressions.size();++i)dependencies.AddExpression(*expressions[i]);
        row.Initialize(d::Allocator::DefaultAllocator(),types);
        computed.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
        d::vector<d::LogicalType> results;for(size_t i=1;i<expressions.size();++i)results.push_back(expressions[i]->GetReturnType());
        if(!results.empty())evaluated.Initialize(d::Allocator::DefaultAllocator(),results);
    }
    d::ExpressionExecutor predicate,dependencies;
    d::DataChunk row,computed,evaluated;
    d::idx_t matched=0;
};
class PhysicalWindowConsumer : public d::PhysicalOperator {
public:
    PhysicalWindowConsumer(d::PhysicalPlan &plan,d::vector<d::LogicalType> types,
        d::vector<d::unique_ptr<d::Expression>> expressions,d::idx_t count,d::idx_t estimate)
        :d::PhysicalOperator(plan,d::PhysicalOperatorType::EXTENSION,std::move(types),estimate),expressions_(std::move(expressions)),count_(count) {}
    d::unique_ptr<d::OperatorState> GetOperatorState(d::ExecutionContext &context) const override {
        return d::make_uniq<WindowConsumerState>(context,expressions_,types);
    }
    d::OrderPreservationType OperatorOrder() const override {return d::OrderPreservationType::FIXED_ORDER;}
    d::OperatorResultType Execute(d::ExecutionContext &context,d::DataChunk &input,d::DataChunk &output,
        d::GlobalOperatorState &,d::OperatorState &state) const override {
        auto &local=state.Cast<WindowConsumerState>();
        if(local.matched>=count_)return d::OperatorResultType::FINISHED;
        d::SelectionVector selected(input.size()),one(1);d::idx_t emitted=0;
        for(d::idx_t i=0;i<input.size() && local.matched<count_;++i){
            if(context.client.IsInterrupted())throw d::InterruptException();
            one.set_index(0,i);local.row.Reference(input);local.row.Slice(one,1);
            // Window outputs are consumed before their result filter, including
            // rows discarded by that filter. Existing argument CASE/FILTER
            // protection remains inside each deferred expression.
            if(expressions_.size()>1){local.evaluated.Reset();local.dependencies.Execute(local.row,local.evaluated);}
            local.computed.Reset();local.predicate.Execute(local.row,local.computed);const auto value=local.computed.GetValue(0,0);
            if(!value.IsNull() && value.GetValue<bool>()){selected.set_index(emitted++,i);++local.matched;}
        }
        output.Slice(input,selected,emitted);return d::OperatorResultType::NEED_MORE_INPUT;
    }
private:
    d::vector<d::unique_ptr<d::Expression>> expressions_;
    d::idx_t count_;
};
class LogicalWindowConsumer : public d::LogicalExtensionOperator {
public:
    LogicalWindowConsumer(d::vector<d::unique_ptr<d::Expression>> expressions,d::idx_t count)
        :d::LogicalExtensionOperator(std::move(expressions)),count_(count) {}
    d::vector<d::ColumnBinding> GetColumnBindings() override {return children[0]->GetColumnBindings();}
    d::string GetExtensionName() const override {return "cspark_task_window_consumer";}
    d::PhysicalOperator &CreatePlan(d::ClientContext &,d::PhysicalPlanGenerator &planner) override {
        auto &child=planner.CreatePlan(*children[0]);auto &result=planner.Make<PhysicalWindowConsumer>(types,std::move(expressions),count_,estimated_cardinality);
        result.children.push_back(child);return result;
    }
protected:
    void ResolveTypes() override {types=children[0]->types;}
private:
    d::idx_t count_;
};

// Keep the complete partition below its window. For a finite consumer demand,
// evaluate deferred window arguments only on the selected prefix in a
// matching order, including an explicit ASC NULLS LAST partition-key prefix.
// An unrelated sort requires all results.
// This is task-private expression lowering; the owned relational DAG is intact.
void limit_window_evaluation(d::unique_ptr<d::LogicalOperator> &root,uint64_t count,uint32_t version,d::ClientContext &context,d::Binder &binder) {
    auto *cursor=&root;d::vector<d::BoundOrderByNode> orders;d::vector<d::unique_ptr<d::Expression>> predicates;bool ordered=false;
    while((*cursor)->children.size()==1){
        if((*cursor)->type==d::LogicalOperatorType::LOGICAL_ORDER_BY){
            auto &order=(*cursor)->Cast<d::LogicalOrder>();if(!order.projection_map.empty())return;
            if(!ordered){for(const auto &key:order.orders)orders.push_back(key.Copy());ordered=true;}
        }else if((*cursor)->type==d::LogicalOperatorType::LOGICAL_FILTER){
            const auto &filter=(*cursor)->Cast<d::LogicalFilter>();if(!filter.projection_map.empty())return;
            for(const auto &predicate:filter.expressions)predicates.push_back(predicate->Copy());
        }else if((*cursor)->type==d::LogicalOperatorType::LOGICAL_PROJECTION){
            auto &projection=(*cursor)->Cast<d::LogicalProjection>();
            std::function<void(d::unique_ptr<d::Expression> &)> inline_fields=[&](d::unique_ptr<d::Expression> &e){
                if(e->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF){
                    const auto binding=e->Cast<d::BoundColumnRefExpression>().BindingMutable();
                    if(binding.table_index==projection.table_index){e=projection.expressions.at(binding.column_index)->Copy();return;}
                }
                d::ExpressionIterator::EnumerateChildren(*e,inline_fields);
            };
            for(auto &key:orders)inline_fields(key.expression);for(auto &predicate:predicates)inline_fields(predicate);
            bool deferred=false;for(const auto &e:projection.expressions)deferred|=has_demand_window(*e);
            if(deferred){
                auto proven=[&](bool condition){require(condition || predicates.empty(),"filtered window consumer lowering differs from its owned proof");return condition;};
                for(const auto &key:orders)if(!proven(!has_demand_window(*key.expression)))return;
                const auto &input=*projection.children[0];
                if(!proven(input.type==d::LogicalOperatorType::LOGICAL_WINDOW))return;
                if(!ordered){
                    const auto &window=input.Cast<d::LogicalWindow>().expressions[0]->Cast<d::BoundWindowExpression>();
                    if(!window.Partitions().empty()){
                        for(const auto &key:window.Partitions())orders.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_LAST,key->Copy());
                        for(const auto &key:window.OrderBy())orders.push_back(key.Copy());ordered=true;
                    }
                }
                for(const auto &e:input.Cast<d::LogicalWindow>().expressions){
                    const auto &window=e->Cast<d::BoundWindowExpression>();
                    if(!proven(window.Partitions().empty() || ordered))return;
                    if(ordered){
                        const auto partitions=window.Partitions().size();
                        if(!proven(orders.size()==partitions+window.OrderBy().size()))return;
                        for(size_t i=0;i<partitions;++i)if(!proven(orders[i].type==d::OrderType::ASCENDING && orders[i].null_order==d::OrderByNullType::NULLS_LAST && orders[i].expression->Equals(*window.Partitions()[i])))return;
                        for(size_t i=0;i<window.OrderBy().size();++i)if(!proven(orders[partitions+i].type==window.OrderBy()[i].type && orders[partitions+i].null_order==window.OrderBy()[i].null_order && orders[partitions+i].expression->Equals(*window.OrderBy()[i].expression)))return;
                    }
                }
                if(!predicates.empty()){
                    const bool output_filter=std::any_of(predicates.begin(),predicates.end(),[](const auto &predicate){return has_demand_window(*predicate);});
                    if(output_filter){
                        require(version>=69,"window output-dependent finite consumer requires LocalPlan v69");
                        d::vector<d::unique_ptr<d::Expression>> expressions;
                        auto predicate=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND);predicate->GetChildrenMutable()=std::move(predicates);expressions.push_back(std::move(predicate));
                        for(const auto &value:projection.expressions)if(has_demand_window(*value))expressions.push_back(value->Copy());
                        if(!ordered)for(const auto &key:input.Cast<d::LogicalWindow>().expressions[0]->Cast<d::BoundWindowExpression>().OrderByMutable())orders.push_back(key.Copy());
                        auto child=std::move(projection.children[0]);
                        if(!orders.empty()){auto sorted=d::make_uniq<d::LogicalOrder>(std::move(orders));sorted->children.push_back(std::move(child));child=std::move(sorted);}
                        auto consumer=d::make_uniq<LogicalWindowConsumer>(std::move(expressions),count);consumer->children.push_back(std::move(child));projection.children[0]=std::move(consumer);return;
                    }
                    for(const auto &predicate:predicates)require(!predicate->CanThrow() && !predicate->IsVolatile(),"filtered window predicate differs from its owned purity proof");
                    if(!ordered)for(const auto &key:input.Cast<d::LogicalWindow>().expressions[0]->Cast<d::BoundWindowExpression>().OrderByMutable())orders.push_back(key.Copy());
                    auto predicate=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND);predicate->GetChildrenMutable()=std::move(predicates);
                    d::unique_ptr<d::BoundAggregateExpression> aggregate;
                    context.RunFunctionInTransaction([&]{auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context,"system","main","count_star");
                        auto function=entry.functions.GetFunctionByArguments(context,{});d::vector<d::unique_ptr<d::Expression>> arguments;
                        aggregate=d::FunctionBinder(context).BindAggregateFunction(function,std::move(arguments),nullptr,d::AggregateType::NON_DISTINCT);});
                    auto prefix=make_window(d::ExpressionType::WINDOW_AGGREGATE, aggregate->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(aggregate->FunctionMutable()), std::move(aggregate->BindInfoMutable()));
                    prefix->GetChildrenMutable()=std::move(aggregate->GetChildrenMutable());prefix->FilterMutable()=std::move(predicate);
                    prefix->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;prefix->WindowEndMutable()=d::WindowBoundary::EXPR_PRECEDING_ROWS;
                    prefix->EndExprMutable()=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));for(const auto &key:orders)prefix->OrderByMutable().push_back(key.Copy());
                    const auto table=binder.GenerateTableIndex();auto numbered=d::make_uniq<d::LogicalWindow>(table);numbered->expressions.push_back(std::move(prefix));numbered->children.push_back(std::move(projection.children[0]));
                    auto demanded=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
                        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(table, d::ProjectionIndex(0))),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(int64_t(count))));
                    auto mask=d::make_uniq<d::LogicalFilter>(std::move(demanded));mask->children.push_back(std::move(numbered));projection.children[0]=std::move(mask);
                    // Every public field carries the deferred row's evaluation
                    // dependency. Filter pushdown must not skip a scanned row's
                    // window errors merely because its predicate uses raw id.
                    d::vector<d::unique_ptr<d::Expression>> dependencies;
                    for(const auto &value:projection.expressions)if(has_demand_window(*value))dependencies.push_back(value->Copy());
                    for(auto &value:projection.expressions){const auto result_type=value->GetReturnType();d::vector<d::LogicalType> types{result_type};d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(value));
                        for(const auto &dependency:dependencies){types.push_back(dependency->GetReturnType());arguments.push_back(dependency->Copy());}
                        d::ScalarFunction fence("cspark_window_row",types,result_type,checked_window_result);fence.GetProperties().SetStability(d::FunctionStability::VOLATILE);fence.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);fence.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                        value=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(fence), std::move(arguments), nullptr);
                    }
                    return;
                }
                auto child=std::move(projection.children[0]);
                if(ordered){auto sorted=d::make_uniq<d::LogicalOrder>(std::move(orders));sorted->children.push_back(std::move(child));child=std::move(sorted);}
                auto demand=d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(count),d::BoundLimitNode::ConstantValue(0));
                demand->children.push_back(std::move(child));projection.children[0]=std::move(demand);return;
            }
        }else return;
        cursor=&(*cursor)->children[0];
    }
}
d::LogicalType type(DataType t) {
    switch (t.kind) {
    case TypeKind::BigInt: return d::LogicalType::BIGINT;
    case TypeKind::Float: return d::LogicalType::FLOAT;
    case TypeKind::Double: return d::LogicalType::DOUBLE;
    case TypeKind::SmallInt: return d::LogicalType::SMALLINT;
    case TypeKind::Integer: return d::LogicalType::INTEGER;
    case TypeKind::Boolean: return d::LogicalType::BOOLEAN;
    case TypeKind::Varchar: return d::LogicalType::VARCHAR;
    case TypeKind::Date: return d::LogicalType::DATE;
    case TypeKind::Uuid: return d::LogicalType::UUID;
    case TypeKind::Blob: return d::LogicalType::BLOB;
    case TypeKind::Timestamp: return d::LogicalType::TIMESTAMP;
    case TypeKind::Time: return d::LogicalType::TIME;
    case TypeKind::TinyInt: return d::LogicalType::TINYINT;
    case TypeKind::UTinyInt: return d::LogicalType::UTINYINT;
    case TypeKind::USmallInt: return d::LogicalType::USMALLINT;
    case TypeKind::UInteger: return d::LogicalType::UINTEGER;
    case TypeKind::UBigInt: return d::LogicalType::UBIGINT;
    case TypeKind::TimestampTz: return d::LogicalType::TIMESTAMP_TZ;
    case TypeKind::Decimal: return d::LogicalType::DECIMAL(t.precision, t.scale);
    }
    throw std::invalid_argument("unknown local type");
}
struct Tree {
    d::unique_ptr<d::LogicalOperator> root;
    Schema schema;
};
class Adapter {
public:
    Adapter(d::Connection &connection, const LocalPlan &plan, const std::vector<LocalInputBinding> &inputs)
        : connection_(connection), plan_(plan), inputs_(inputs), binder_(d::Binder::CreateBinder(*connection.context)) {}
    d::unique_ptr<d::LogicalOperator> output(uint32_t node) {
        auto tree = build(node);
        // DuckDB may remove constant/duplicate grouping columns. Keep explicit
        // output references so its optimizer remaps them without changing the
        // task's public output shape, including intermediate aggregate sinks.
        d::vector<d::unique_ptr<d::Expression>> columns;
        const auto bindings = tree.root->GetColumnBindings();
        for (size_t i = 0; i < tree.schema.size(); ++i)
            columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(type(tree.schema[i].type), bindings.at(i)));
        auto output = d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(), std::move(columns));
        output->children.push_back(std::move(tree.root));
        connection_.context->RunFunctionInTransaction([&] { BindNativeWindows visitor(*connection_.context); visitor.VisitOperator(*output); });
        return output;
    }
private:
    d::Connection &connection_;
    const LocalPlan &plan_;
    const std::vector<LocalInputBinding> &inputs_;
    d::shared_ptr<d::Binder> binder_;
    const std::map<uint32_t,d::unique_ptr<d::Expression>> *column_overrides_=nullptr;
    d::unique_ptr<d::Expression> shifted_expression(const Expression &e,const std::vector<Tree> &children,const std::map<uint32_t,d::unique_ptr<d::Expression>> &bindings) {
        const auto prior=column_overrides_;column_overrides_=&bindings;
        try{auto result=expression(e,children);column_overrides_=prior;return result;}
        catch(...){column_overrides_=prior;throw;}
    }

    d::unique_ptr<d::Expression> expression(const Expression &e, const std::vector<Tree> &children) {
        d::unique_ptr<d::Expression> result;
        connection_.context->RunFunctionInTransaction([&] { result = expression_internal(e, children); });
        return result;
    }
    d::unique_ptr<d::Expression> expression_internal(const Expression &e, const std::vector<Tree> &children) {
        using K = ExpressionKind;
        if (e->kind == K::Column) {
            if(column_overrides_ && e->relation_id==0){auto found=column_overrides_->find(e->column_id);
                require(found!=column_overrides_->end(),"missing shifted value binding");
                return found->second->Copy();
            }

            const auto &child = children.at(e->relation_id);
            auto f = std::find_if(child.schema.begin(), child.schema.end(), [&](const auto &field) { return field.id == e->column_id; });
            auto index = static_cast<size_t>(f - child.schema.begin());
            return d::make_uniq<d::BoundColumnRefExpression>(type(e->type), child.root->GetColumnBindings().at(index));
        }
        if (e->kind == K::Integer) return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(e->integer).DefaultCastAs(type(e->type)));
        if (e->kind == K::BooleanLiteral) return d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(e->integer!=0));
        if (e->kind == K::TextLiteral) return d::make_uniq<d::BoundConstantExpression>(d::Value(e->name));
        if (e->kind == K::Null) return d::make_uniq<d::BoundConstantExpression>(d::Value(type(e->type)));
        if (e->kind == K::DoubleLiteral || e->kind == K::DateLiteral || e->kind == K::DecimalLiteral)
            return d::make_uniq<d::BoundConstantExpression>(d::Value(e->name).DefaultCastAs(type(e->type), true));
        d::vector<d::unique_ptr<d::Expression>> args;
        for (const auto &child : e->children) args.push_back(expression_internal(child, children));
        if (e->kind == K::Compare) {
            static const std::map<std::string, d::ExpressionType> comparisons{
                {"=", d::ExpressionType::COMPARE_EQUAL}, {"<>", d::ExpressionType::COMPARE_NOTEQUAL},
                {"<", d::ExpressionType::COMPARE_LESSTHAN}, {">", d::ExpressionType::COMPARE_GREATERTHAN},
                {"<=", d::ExpressionType::COMPARE_LESSTHANOREQUALTO}, {">=", d::ExpressionType::COMPARE_GREATERTHANOREQUALTO}};
            return d::BoundComparisonExpression::Create(comparisons.at(e->name), std::move(args[0]), std::move(args[1]));
        }
        if (e->kind == K::And || e->kind == K::Or) {
            auto result = d::make_uniq<d::BoundConjunctionExpression>(e->kind == K::And ? d::ExpressionType::CONJUNCTION_AND : d::ExpressionType::CONJUNCTION_OR);
            result->GetChildrenMutable() = std::move(args); return std::move(result);
        }
        if (e->kind == K::IsNull || e->kind == K::IsNotNull) {
            auto result = d::make_uniq<d::BoundOperatorExpression>(e->kind == K::IsNull ? d::ExpressionType::OPERATOR_IS_NULL : d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
            result->GetChildrenMutable() = std::move(args); return std::move(result);
        }
        if (e->kind == K::Coalesce) {
            auto result = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, type(e->type));
            result->GetChildrenMutable() = std::move(args); return std::move(result);
        }
        if(e->kind==K::Case){auto result=d::make_uniq<d::BoundCaseExpression>(type(e->type));
            for(size_t i=0;i+1<args.size();i+=2)result->CaseChecksMutable().push_back({std::move(args[i]),std::move(args[i+1])});
            result->ElseMutable()=std::move(args.back());return std::move(result);}
        if(e->kind==K::Scalar){
            auto contract=scalar_contract(e->name);
            require(contract.family!=ScalarFamily::BoundSubquery && contract.family!=ScalarFamily::BoundParameter,"unlowered bound semantics cannot execute on Worker");
            if(contract.family==ScalarFamily::RegressionPair){
                d::ScalarFunction function("__cspark_regr_pair",{d::LogicalType::DOUBLE,d::LogicalType::DOUBLE},d::LogicalType::BIGINT,
                    [](d::DataChunk &input,d::ExpressionState &,d::Vector &result){for(d::idx_t row=0;row<input.size();++row)
                        result.SetValue(row,input.GetValue(0,row).IsNull() || input.GetValue(1,row).IsNull()?d::Value(d::LogicalType::BIGINT):d::Value::BIGINT(1));});
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::DeferredError){
                d::ScalarFunction function("__cspark_deferred_error",{args[0]->GetReturnType(),d::LogicalType::BIGINT},type(e->type),
                    [](d::DataChunk &input,d::ExpressionState &,d::Vector &result){for(d::idx_t row=0;row<input.size();++row){
                        const auto state=input.GetValue(1,row);
                        if(state.IsNull())throw d::InvalidInputException("invalid deferred error state");
                        switch(static_cast<DeferredErrorCode>(state.GetValue<int64_t>())){
                        case DeferredErrorCode::None:break;
                        case DeferredErrorCode::ScalarCardinality:throw d::InvalidInputException("scalar subquery returned more than one row");
                        case DeferredErrorCode::NegativeOffset:throw d::InvalidInputException("OFFSET must not be negative");
                        case DeferredErrorCode::NegativeLimit:throw d::InvalidInputException("LIMIT must not be negative");
                        default:throw d::InvalidInputException("invalid deferred error state");
                        }
                        result.SetValue(row,input.GetValue(0,row));
                    }});
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::SliceBounds){
                d::ScalarFunction function("__cspark_slice_bounds",{args[0]->GetReturnType(),d::LogicalType::BIGINT,d::LogicalType::BIGINT},type(e->type),
                    [](d::DataChunk &input,d::ExpressionState &,d::Vector &result){for(d::idx_t row=0;row<input.size();++row){
                        const auto offset=input.GetValue(2,row),limit=input.GetValue(1,row);
                        if(!offset.IsNull() && offset.GetValue<int64_t>()<0)throw d::InvalidInputException("OFFSET must not be negative");
                        if(!limit.IsNull() && limit.GetValue<int64_t>()<0)throw d::InvalidInputException("LIMIT must not be negative");
                        result.SetValue(row,input.GetValue(0,row));
                    }});
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::ScalarSubqueryValue){
                d::ScalarFunction function("__cspark_scalar_value",{args[0]->GetReturnType(),d::LogicalType::BIGINT},type(e->type),
                    [](d::DataChunk &input,d::ExpressionState &,d::Vector &result){for(d::idx_t row=0;row<input.size();++row){
                        const auto count=input.GetValue(1,row).GetValue<int64_t>();
                        if(count<0)throw d::InvalidInputException("invalid scalar subquery row count");
                        if(count>1)throw d::InvalidInputException("scalar subquery returned more than one row");
                        result.SetValue(row,count?input.GetValue(0,row):d::Value(result.GetType()));
                    }});
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::RangeBucket){
                const auto buckets=e->children[3]->integer;
                const bool descending=e->children[4]->integer,nulls_first=e->children[5]->integer;
                d::vector<d::LogicalType> types;for(const auto &arg:args)types.push_back(arg->GetReturnType());
                d::ScalarFunction function("cspark_range_bucket",types,d::LogicalType::BIGINT,
                    [buckets,descending,nulls_first](d::DataChunk &input,d::ExpressionState &,d::Vector &result){
                        result.SetVectorType(d::VectorType::FLAT_VECTOR);auto output=d::FlatVector::GetDataMutable<int64_t>(result);
                        auto &validity=d::FlatVector::ValidityMutable(result);validity.SetAllValid(input.size());
                        for(d::idx_t row=0;row<input.size();++row){
                            const auto value=input.GetValue(0,row),low=input.GetValue(1,row),high=input.GetValue(2,row);
                            if(buckets==1){output[row]=0;continue;}
                            if(value.IsNull()){output[row]=nulls_first?0:buckets-1;continue;}
                            long double fraction=0;
                            if(!low.IsNull() && !high.IsNull()){
                                if(value.type()==d::LogicalType::VARCHAR || value.type()==d::LogicalType::UUID || value.type()==d::LogicalType::BLOB){
                                    // Pinned UUID canonical text has the same order as native UUID comparison.
                                    auto text=[](const d::Value &v){return v.type()==d::LogicalType::UUID?v.ToString():d::StringValue::Get(v);};
                                    const auto a=text(low),b=text(high),v=text(value);
                                    size_t prefix=0;while(prefix<a.size() && prefix<b.size() && a[prefix]==b[prefix])++prefix;
                                    auto ordinal=[&](const std::string &text){long double n=0;for(size_t i=0;i<8;++i)n=n*257+(prefix+i<text.size()?static_cast<unsigned char>(text[prefix+i])+1:0);return n;};
                                    auto l=ordinal(a),h=ordinal(b);if(h>l)fraction=(ordinal(v)-l)/(h-l);
                                }else{
                                    auto number=[](const d::Value &v)->long double{
                                        if(v.type()==d::LogicalType::TIME)return v.GetValue<d::dtime_t>().value;
                                        if(v.type()==d::LogicalType::TIMESTAMP_TZ)return d::TimestampTZValue::Get(v).value;
                                        if(v.type()==d::LogicalType::TIMESTAMP)return v.GetValue<d::timestamp_t>().value;
                                        if(v.type()==d::LogicalType::DATE)return v.GetValue<d::date_t>().days;
                                        return v.DefaultCastAs(d::LogicalType::DOUBLE).GetValue<double>();
                                    };
                                    const auto l=number(low),h=number(high),v=number(value);
                                    if(std::isfinite(l) && std::isfinite(h) && h>l)fraction=(v-l)/(h-l);
                                    else if(h!=l){
                                        if(std::isnan(v))fraction=1;
                                        else fraction=(std::atan(v)+std::acos(-1.0L)/2)/std::acos(-1.0L);
                                    }
                                }
                            }
                            if(std::isnan(fraction))fraction=1;
                            fraction=std::max(0.0L,std::min(1.0L,fraction));if(descending)fraction=1-fraction;
                            const auto slot=std::min<int64_t>(buckets-1,static_cast<int64_t>(fraction*buckets));
                            output[row]=slot;
                        }
                    });
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(std::move(function)), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::TextConcatWs && args.size()==1)args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR)));
            if(contract.family==ScalarFamily::NullIf){
                auto compared=comparison_expression("=",e->children[0],e->children[1]);
                const auto common=type(compared->children[0]->type);
                d::ScalarFunction function("cspark_null_if",{args[0]->GetReturnType(),args[1]->GetReturnType()},type(e->type),
                    [common](d::DataChunk &input,d::ExpressionState &,d::Vector &result){
                        const auto count=input.size();d::Vector left(common),right(common),equal(d::LogicalType::BOOLEAN);
                        d::VectorOperations::DefaultCast(input.data[0],left,count);
                        d::VectorOperations::DefaultCast(input.data[1],right,count);
                        d::VectorOperations::Equals(left,right,equal,count);
                        // Copy the first value before changing validity: result NULLs
                        // must never mutate a referenced child or sibling output.
                        result.SetVectorType(d::VectorType::FLAT_VECTOR);
                        d::VectorOperations::Copy(input.data[0],result,count,0,0);
                        d::UnifiedVectorFormat compared;equal.ToUnifiedFormat(count,compared);
                        const auto values=d::UnifiedVectorFormat::GetData<bool>(compared);
                        auto &validity=d::FlatVector::ValidityMutable(result);validity.EnsureWritable();
                        for(d::idx_t i=0;i<count;++i){auto index=compared.sel->get_index(i);
                            if(compared.validity.RowIsValid(index) && values[index])validity.SetInvalid(i);}
                    });
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(std::move(function)), std::move(args), nullptr);
            }
            if(contract.family==ScalarFamily::NullSafeEquality)return d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_DISTINCT_FROM,std::move(args[0]),std::move(args[1]));
            if(e->name=="not" && e->children[0]->kind==ExpressionKind::Scalar && e->children[0]->name=="distinct_from"){
                auto &comparison=args[0]->Cast<d::BoundFunctionExpression>();
                return d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_NOT_DISTINCT_FROM,std::move(d::BoundComparisonExpression::LeftMutable(comparison)),std::move(d::BoundComparisonExpression::RightMutable(comparison)));
            }
            if(e->name=="not" || e->name=="in" || e->name=="not_in"){
                auto operation=e->name=="not"?d::ExpressionType::OPERATOR_NOT:e->name=="in"?d::ExpressionType::COMPARE_IN:d::ExpressionType::COMPARE_NOT_IN;
                auto result=d::make_uniq<d::BoundOperatorExpression>(operation,d::LogicalType::BOOLEAN);
                result->GetChildrenMutable()=std::move(args);return std::move(result);
            }
            auto bind=[&](const std::string &name,d::vector<d::unique_ptr<d::Expression>> arguments){
                d::ErrorData error;auto value=d::FunctionBinder(*connection_.context).BindScalarFunction("main",d::Identifier(name),std::move(arguments),error,true);
                require(bool(value),"registered scalar function binding failed");return value;
            };
            // 2.0 binds DECIMAL precision as a non-NULL constant. Preserve
            // the adopted strict NULL result while still evaluating arguments.
            if(e->name=="trunc" && args.size()==2 && args[1]->IsFoldable() &&
                d::ExpressionExecutor::EvaluateScalar(*connection_.context,*args[1]).IsNull()) {
                d::vector<d::LogicalType> types;for(const auto &arg:args)types.push_back(arg->GetReturnType());
                d::ScalarFunction function("cspark_null_trunc",types,type(e->type),
                    [](d::DataChunk &input,d::ExpressionState &,d::Vector &result){
                        for(d::idx_t row=0;row<input.size();++row)result.SetValue(row,d::Value(result.GetType()));
                    });
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function),std::move(args),nullptr);
            }
            if((contract.family==ScalarFamily::NumericIntegral || e->name=="trunc") && args.size()==1 &&
                (e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt))return std::move(args[0]);
            if(contract.family==ScalarFamily::TextRepeat){
                auto result=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::VARCHAR);
                std::vector<Expression> nulls;for(const auto &child:e->children)nulls.push_back(null_test_expression(child,false));
                result->CaseChecksMutable().push_back({expression_internal(boolean_expression(ExpressionKind::Or,nulls),children),d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR))});
                // Preserve PG's MaxAllocSize minus the varlena header. Both
                // factors are bounded by INT32, so the BIGINT product is safe.
                auto bytes=cast_expression(scalar_expression("octet_length",{e->children[0]}),{TypeKind::BigInt});
                auto size=arithmetic_expression(ExpressionKind::Multiply,bytes,cast_expression(e->children[1],{TypeKind::BigInt}));
                d::vector<d::unique_ptr<d::Expression>> failure;failure.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("requested repeat result too large")));
                result->CaseChecksMutable().push_back({expression_internal(comparison_expression(">",size,integer_expression(1073741819)),children),d::BoundCastExpression::AddCastToType(*connection_.context,bind("error",std::move(failure)),d::LogicalType::VARCHAR)});
                result->ElseMutable()=bind(contract.native_name,std::move(args));return std::move(result);
            }
            if(contract.family==ScalarFamily::TextPad){
                if(args.size()==2)args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(" ")));
                auto result=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::VARCHAR);
                std::vector<Expression> nulls;for(const auto &child:e->children)nulls.push_back(null_test_expression(child,false));
                result->CaseChecksMutable().push_back({expression_internal(boolean_expression(ExpressionKind::Or,nulls),children),d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR))});
                auto empty=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,args[2]->Copy(),d::make_uniq<d::BoundConstantExpression>(d::Value("")));
                auto length=case_expression({comparison_expression(">=",e->children[1],integer_expression(0)),e->children[1],integer_expression(0)});
                d::vector<d::unique_ptr<d::Expression>> truncated;truncated.push_back(args[0]->Copy());
                truncated.push_back(d::BoundCastExpression::AddCastToType(*connection_.context,expression_internal(length,children),d::LogicalType::BIGINT));
                result->CaseChecksMutable().push_back({std::move(empty),bind("left",std::move(truncated))});
                // PG UTF8 padding reserves 4*length+VARHDRSZ under MaxAllocSize.
                // Empty fill uses the actual truncated source length instead.
                d::vector<d::unique_ptr<d::Expression>> failure;failure.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("requested padding length too large")));
                result->CaseChecksMutable().push_back({expression_internal(comparison_expression(">",e->children[1],integer_expression(268435454)),children),d::BoundCastExpression::AddCastToType(*connection_.context,bind("error",std::move(failure)),d::LogicalType::VARCHAR)});
                result->ElseMutable()=bind(contract.native_name,std::move(args));return std::move(result);
            }
            if(contract.family==ScalarFamily::DateExtract){
                auto result=d::make_uniq<d::BoundCaseExpression>(type(e->type));
                std::vector<Expression> nulls;for(const auto &child:e->children)nulls.push_back(null_test_expression(child,false));
                result->CaseChecksMutable().push_back({expression_internal(boolean_expression(K::Or,nulls),children),d::make_uniq<d::BoundConstantExpression>(d::Value(type(e->type)))});
                d::vector<d::unique_ptr<d::Expression>> finite_args;finite_args.push_back(args[1]->Copy());
                auto nonfinite=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_NOT,d::LogicalType::BOOLEAN);
                nonfinite->GetChildrenMutable().push_back(bind("isfinite",std::move(finite_args)));
                d::vector<d::unique_ptr<d::Expression>> message;message.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("date extraction requires finite DATE")));
                result->CaseChecksMutable().push_back({std::move(nonfinite),d::BoundCastExpression::AddCastToType(*connection_.context,bind("error",std::move(message)),type(e->type))});
                auto value=d::BoundCastExpression::AddCastToType(*connection_.context,bind(contract.native_name,std::move(args)),d::LogicalType::BIGINT);
                auto field=e->children[0];while(field->kind==K::Cast)field=field->children[0];
                auto key=field->name;for(auto &c:key)if(c>='A' && c<='Z')c=char(c-'A'+'a');
                if(key=="year" || key=="isoyear"){
                    auto adjusted=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BIGINT);
                    d::vector<d::unique_ptr<d::Expression>> subtract;subtract.push_back(value->Copy());subtract.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
                    adjusted->CaseChecksMutable().push_back({d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,value->Copy(),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0))),bind("-",std::move(subtract))});
                    adjusted->ElseMutable()=std::move(value);value=std::move(adjusted);
                }
                result->ElseMutable()=d::BoundCastExpression::AddCastToType(*connection_.context,std::move(value),type(e->type));return std::move(result);
            }
            if(e->name=="mod"){
                auto result=d::make_uniq<d::BoundCaseExpression>(type(e->type));
                std::vector<Expression> nulls;for(const auto &child:e->children)nulls.push_back(null_test_expression(child,false));
                result->CaseChecksMutable().push_back({expression_internal(boolean_expression(K::Or,nulls),children),d::make_uniq<d::BoundConstantExpression>(d::Value(type(e->type)))});
                d::vector<d::unique_ptr<d::Expression>> message;message.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("division by zero")));
                auto failure=bind("error",std::move(message));
                result->CaseChecksMutable().push_back({expression_internal(comparison_expression("=",e->children[1],integer_expression(0)),children),d::BoundCastExpression::AddCastToType(*connection_.context,std::move(failure),type(e->type))});
                if(e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt)
                    result->CaseChecksMutable().push_back({expression_internal(comparison_expression("=",e->children[1],integer_expression(-1)),children),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0).DefaultCastAs(type(e->type)))});
                result->ElseMutable()=d::BoundCastExpression::AddCastToType(*connection_.context,bind(contract.native_name,std::move(args)),type(e->type));return std::move(result);
            }
            if((e->name=="like" || e->name=="not_like") && args.size()==2)
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("\\")));
            if(e->name=="lower" || e->name=="upper"){
                // The admitted PG C locale folds only ASCII. Keep constants
                // folded by PG and row-dependent native expressions identical.
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(e->name=="lower"?"ABCDEFGHIJKLMNOPQRSTUVWXYZ":"abcdefghijklmnopqrstuvwxyz")));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(e->name=="lower"?"abcdefghijklmnopqrstuvwxyz":"ABCDEFGHIJKLMNOPQRSTUVWXYZ")));
            }
            if((e->name=="btrim" || e->name=="ltrim" || e->name=="rtrim") && args.size()==1)
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(" ")));
            if(e->name=="substring"){
                // SQL/PG start<=0 truncates the requested interval; DuckDB's
                // negative start counts from the end. Normalize before binding.
                auto strict=[&](d::unique_ptr<d::Expression> value)->d::unique_ptr<d::Expression>{
                    std::vector<Expression> nulls;for(const auto &child:e->children)nulls.push_back(null_test_expression(child,false));
                    auto result=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::VARCHAR);
                    result->CaseChecksMutable().push_back({expression_internal(boolean_expression(K::Or,nulls),children),
                        d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR))});
                    result->ElseMutable()=std::move(value);return std::move(result);
                };
                auto start=e->children[1],one=integer_expression(1),zero=integer_expression(0);
                auto positive=comparison_expression(">=",start,one);
                auto normalized=case_expression({positive,start,one});
                args[1]=expression_internal(normalized,children);
                if(args.size()==3){
                    auto length=e->children[2];
                    auto adjusted=arithmetic_expression(K::Add,length,arithmetic_expression(K::Subtract,start,one));
                    auto interval=case_expression({positive,length,adjusted});
                    auto clamped=case_expression({comparison_expression("<",interval,zero),zero,interval});
                    args[2]=expression_internal(clamped,children);
                    auto result=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::VARCHAR);
                    d::vector<d::unique_ptr<d::Expression>> message;
                    message.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("negative substring length not allowed")));
                    auto failure=bind("error",std::move(message));
                    result->CaseChecksMutable().push_back({expression_internal(comparison_expression("<",length,zero),children),
                        d::BoundCastExpression::AddCastToType(*connection_.context,std::move(failure),d::LogicalType::VARCHAR)});
                    result->ElseMutable()=bind(contract.native_name,std::move(args));return strict(std::move(result));
                }
                return strict(bind(contract.native_name,std::move(args)));
            }
            auto value=bind(contract.native_name,std::move(args));
            if(e->name=="round" || value->GetReturnType()!=type(e->type))return d::BoundCastExpression::AddCastToType(*connection_.context,std::move(value),type(e->type));
            return value;
        }
        if (e->kind == K::Cast) return d::BoundCastExpression::AddCastToType(*connection_.context, std::move(args[0]), type(e->type));
        d::ErrorData error;
        require(e->kind==K::Add || e->kind==K::Subtract || e->kind==K::Multiply || e->kind==K::Divide,"unknown scalar expression");
        auto name = e->kind == K::Add ? "+" : e->kind == K::Subtract ? "-" : e->kind==K::Divide ? "/" : "*";
        auto result = d::FunctionBinder(*connection_.context).BindScalarFunction("main", name, std::move(args), error, true);
        require(bool(result), "scalar function binding failed");
        return d::BoundCastExpression::AddCastToType(*connection_.context, std::move(result), type(e->type));
    }
    d::unique_ptr<d::BoundAggregateExpression> bound_aggregate(const LocalAggregate &aggregate,const std::vector<Tree> &children) {
        d::unique_ptr<d::BoundAggregateExpression> result;
        const char *name = aggregate.kind==LocalAggregateKind::RegressionAvgX?"regr_avgx":aggregate.kind==LocalAggregateKind::RegressionAvgY?"regr_avgy":aggregate.kind==LocalAggregateKind::Correlation?"corr":aggregate.kind==LocalAggregateKind::CovarianceSamp?"covar_samp":aggregate.kind==LocalAggregateKind::CovariancePop?"covar_pop":aggregate.kind == LocalAggregateKind::VarianceSamp ? "var_samp" : aggregate.kind == LocalAggregateKind::VariancePop ? "var_pop" : aggregate.kind == LocalAggregateKind::StddevPop ? "stddev_pop" : aggregate.kind == LocalAggregateKind::Average ? "avg" : aggregate.kind == LocalAggregateKind::StddevSamp ? "stddev_samp" : aggregate.kind == LocalAggregateKind::Sum ? "sum" :
            aggregate.kind == LocalAggregateKind::Min ? "min" : aggregate.kind == LocalAggregateKind::Max ? "max" :
            aggregate.kind == LocalAggregateKind::CountStar ? "count_star" : "count";
        d::vector<d::unique_ptr<d::Expression>> args;
        if (aggregate.argument) {
            auto argument = expression(*aggregate.argument, children);
            if(is_statistical_aggregate(aggregate.kind))
                argument=d::BoundCastExpression::AddCastToType(*connection_.context,std::move(argument),d::LogicalType::DOUBLE);
            if (aggregate.kind == LocalAggregateKind::Sum)
                argument = d::BoundCastExpression::AddCastToType(*connection_.context, std::move(argument),
                    type(sum_type((*aggregate.argument)->type)));
            args.push_back(std::move(argument));
        }
        if(is_pair_statistical_aggregate(aggregate.kind)){
            for(const auto &argument:aggregate.arguments)args.push_back(expression(argument,children));
        }else if(!aggregate.arguments.empty()){
            d::vector<d::unique_ptr<d::Expression>> values;
            auto any_null=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR);
            for(const auto &arg:aggregate.arguments){
                auto value=expression(arg,children);
                auto test=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
                test->GetChildrenMutable().push_back(value->Copy());any_null->GetChildrenMutable().push_back(std::move(test));values.push_back(std::move(value));
            }
            d::ErrorData error;
            d::unique_ptr<d::Expression> tuple;
            connection_.context->RunFunctionInTransaction([&]{tuple=d::FunctionBinder(*connection_.context).BindScalarFunction("main","row",std::move(values),error,true);});
            require(bool(tuple),"multi-argument COUNT tuple binding failed");
            auto checked=d::make_uniq<d::BoundCaseExpression>(tuple->GetReturnType());
            checked->CaseChecksMutable().push_back({std::move(any_null),d::make_uniq<d::BoundConstantExpression>(d::Value(tuple->GetReturnType()))});
            checked->ElseMutable()=std::move(tuple);args.push_back(std::move(checked));
        }
        d::vector<d::LogicalType> types;
        for (const auto &arg : args) types.push_back(arg->GetReturnType());
        connection_.context->RunFunctionInTransaction([&] {
            auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context, "system", "main", name);
            auto function = entry.functions.GetFunctionByArguments(*connection_.context, types);
            result=d::FunctionBinder(*connection_.context).BindAggregateFunction(function, std::move(args),nullptr,aggregate.distinct?d::AggregateType::DISTINCT:d::AggregateType::NON_DISTINCT);
        });
        return result;
    }
    Tree build(uint32_t id) {
        const auto found = std::find_if(plan_.nodes.begin(), plan_.nodes.end(), [&](const auto &n) { return n.id == id; });
        auto node = *found;
        if(node.range_frame)for(auto *offset:{&node.range_frame->start_calendar,&node.range_frame->end_calendar})if(*offset && (*offset)->operation){
            auto value=evaluate_calendar(**offset,[&](const Expression &factor){auto bound=expression(factor,{});return d::ExpressionExecutor::EvaluateScalar(*connection_.context,*bound);});
            if(!value)throw d::InvalidInputException("window frame offset must not be null");
            *offset=std::move(value);
        }
        if(node.rows_frame){auto &frame=*node.rows_frame;
            for(const auto &side:{std::make_pair(&frame.start_expression,&frame.start_offset),std::make_pair(&frame.end_expression,&frame.end_offset)})if(*side.first){
                auto bound=expression(**side.first,{});auto value=d::ExpressionExecutor::EvaluateScalar(*connection_.context,*bound);
                if(value.IsNull())throw d::InvalidInputException("window ROWS offset must not be null");
                const auto offset=value.DefaultCastAs(d::LogicalType::BIGINT).GetValue<int64_t>();
                if(offset<0)throw d::OutOfRangeException("window ROWS offset must not be negative");
                *side.second=uint64_t(offset);side.first->reset();
            }
        }
        if(node.frame_initialization_only){
            if(node.range_frame)for(const auto &offset:{node.range_frame->start_offset,node.range_frame->end_offset})if(offset){
                auto bound=expression(*offset,{});auto value=d::ExpressionExecutor::EvaluateScalar(*connection_.context,*bound);
                if(value.IsNull())throw d::InvalidInputException("window RANGE offset must not be null");
            }
            node.rows_frame.reset(); // RANGE cursor checks remain part of execution.
        }
        std::vector<Tree> children;
        for (auto child : node.children) children.push_back(build(child));
        d::unique_ptr<d::LogicalOperator> root;
        if(node.kind==LocalNodeKind::IntegerSeries) {
            d::vector<d::LogicalType> arguments(3,d::LogicalType::BIGINT);
            d::vector<d::unique_ptr<d::Expression>> row;
            for(const auto &value:node.expressions)row.push_back(d::BoundCastExpression::AddCastToType(*connection_.context,expression(value,{}),d::LogicalType::BIGINT));
            d::vector<d::vector<d::unique_ptr<d::Expression>>> rows;rows.push_back(std::move(row));
            auto seed=d::make_uniq<d::LogicalExpressionGet>(binder_->GenerateTableIndex(),arguments,std::move(rows));
            seed->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder_->GenerateTableIndex()));
            const auto index=binder_->GenerateTableIndex();
            connection_.context->RunFunctionInTransaction([&]{
                auto &entry=d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection_.context,"system","main","generate_series");
                auto function=entry.functions.GetFunctionByArguments(*connection_.context,arguments);
                require(function->in_out_function && function->init_local,"pinned integer series native contract");
                // Arguments are an ordinary one-row native child. Do not bind
                // constant parameters through RangeFunctionBindData: its
                // cardinality estimate divides by zero even under LIMIT 0.
                auto get=d::make_uniq<d::LogicalGet>(index,d::BoundTableFunction(function),nullptr,d::vector<d::LogicalType>{d::LogicalType::BIGINT},d::vector<d::Identifier>{"value"});
                get->input_table_types=arguments;get->AddColumnId(0);get->children.push_back(std::move(seed));root=std::move(get);
            });
            d::vector<d::unique_ptr<d::Expression>> output;
            output.push_back(d::BoundCastExpression::AddCastToType(*connection_.context,d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(index, d::ProjectionIndex(0))),type(node.schema[0].type)));
            if(node.schema.size()==2){
                auto window=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());
                auto ordinal=make_window(d::ExpressionType::WINDOW_ROW_NUMBER, d::LogicalType::BIGINT, nullptr, nullptr);
                ordinal->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;ordinal->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
                window->expressions.push_back(std::move(ordinal));
                output.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(window->window_index, d::ProjectionIndex(0))));
                window->children.push_back(std::move(root));root=std::move(window);
            }
            auto projection=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(output));projection->children.push_back(std::move(root));root=std::move(projection);
        } else if(node.kind==LocalNodeKind::Values) {
            d::vector<d::LogicalType> types;for(const auto &field:node.schema)types.push_back(type(field.type));
            d::vector<d::vector<d::unique_ptr<d::Expression>>> rows;
            for(size_t at=0;at<node.expressions.size();at+=node.schema.size()){
                d::vector<d::unique_ptr<d::Expression>> row;
                for(size_t column=0;column<node.schema.size();++column)row.push_back(expression(node.expressions[at+column],children));
                rows.push_back(std::move(row));
            }
            if(children.empty()){
                auto values=d::make_uniq<d::LogicalExpressionGet>(binder_->GenerateTableIndex(),std::move(types),std::move(rows));
                values->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder_->GenerateTableIndex()));root=std::move(values);
            }else {
                // A foldable ExpressionGet ignores its child cardinality in
                // DuckDB 1.4.3. Keep the input dependency as a real product;
                // CASE is task-private and does not inflate the saved wire.
                const auto index=binder_->GenerateTableIndex();d::vector<d::vector<d::unique_ptr<d::Expression>>> indices;
                for(size_t row=0;row<rows.size();++row){d::vector<d::unique_ptr<d::Expression>> value;value.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(row)));indices.push_back(std::move(value));}
                auto templates=d::make_uniq<d::LogicalExpressionGet>(index,d::vector<d::LogicalType>{d::LogicalType::BIGINT},std::move(indices));
                templates->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder_->GenerateTableIndex()));
                auto product=d::LogicalCrossProduct::Create(std::move(children[0].root),std::move(templates));
                d::vector<d::unique_ptr<d::Expression>> output;
                for(size_t column=0;column<types.size();++column){
                    std::function<d::unique_ptr<d::Expression>(size_t,size_t)> select=[&](size_t begin,size_t end)->d::unique_ptr<d::Expression>{
                        if(end-begin==1)return std::move(rows[begin][column]);const auto middle=begin+(end-begin)/2;
                        auto condition=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
                            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(index, d::ProjectionIndex(0))),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(middle)));
                        auto value=d::make_uniq<d::BoundCaseExpression>(types[column]);value->CaseChecksMutable().push_back({std::move(condition),select(begin,middle)});value->ElseMutable()=select(middle,end);return std::move(value);
                    };output.push_back(select(0,rows.size()));
                }
                root=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(output));root->children.push_back(std::move(product));
            }
        } else if(node.kind==LocalNodeKind::Empty) {
            d::vector<d::LogicalType> types;d::vector<d::ColumnBinding> bindings;
            const auto table=binder_->GenerateTableIndex();
            for(const auto &field:node.schema){types.push_back(type(field.type));bindings.emplace_back(table,d::ProjectionIndex(bindings.size()));}
            root=d::make_uniq<d::LogicalEmptyResult>(std::move(types),std::move(bindings));
        } else if (node.kind == LocalNodeKind::Input) {
            auto binding = std::find_if(inputs_.begin(), inputs_.end(), [&](const auto &i) { return i.port == node.input_port; });
            if (binding->empty) {
                auto filter = d::make_uniq<d::LogicalFilter>(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
                filter->children.push_back(d::make_uniq<d::LogicalDummyScan>(binder_->GenerateTableIndex()));
                d::vector<d::unique_ptr<d::Expression>> values;
                for (const auto &field : node.schema) values.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(type(field.type))));
                root = d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(), std::move(values));
                root->children.push_back(std::move(filter));
            } else {
                d::vector<d::Value> paths;
                for (const auto &location : binding->locations) paths.emplace_back(location);
                auto relation = connection_.TableFunction("read_parquet", {d::Value::LIST(d::LogicalType::VARCHAR, std::move(paths))});
                const bool ranged = std::any_of(binding->ranges.begin(), binding->ranges.end(), [](const auto &r) { return r.has_value(); });
                // Validate every file before Union: read_parquet(list) can
                // silently cast later files to the first file's physical type.
                if (ranged || binding->locations.size()>1) {
                    d::shared_ptr<d::Relation> combined;
                    for (size_t i = 0; i < binding->locations.size(); ++i) {
                        const auto range = binding->ranges.empty() ? std::optional<ParquetReadRange>{} : binding->ranges[i];
                        d::named_parameter_map_t options;
                        if (range) options["file_row_number"] = d::Value::BOOLEAN(true);
                        auto part = connection_.TableFunction("read_parquet", {d::Value(binding->locations[i])}, options);
                        // Check the physical schema before dropping the generated
                        // ordinal; a source column must never be hidden by name.
                        const auto &physical = part->Columns();
                        require(physical.size() == node.schema.size() + (range ? 1 : 0), "range scan schema width differs from contract");
                        for (size_t j = 0; j < node.schema.size(); ++j)
                            require(physical[j].Name() == node.schema[j].name && physical[j].Type() == type(node.schema[j].type), "range scan schema differs from contract");
                        if (range) {
                            part = part->Filter("file_row_number >= " + std::to_string(range->begin) +
                                " AND file_row_number < " + std::to_string(range->end));
                            std::string projection;
                            for (const auto &field : node.schema) {
                                if (!projection.empty()) projection += ", ";
                                projection += sql_identifier(field.name);
                            }
                            part = part->Project(projection);
                        }
                        combined = combined ? combined->Union(part) : part;
                    }
                    relation = std::move(combined); // Relation::Union preserves bag semantics.
                }
                const auto &columns = relation->Columns();
                require(columns.size() == node.schema.size(), "scan schema width differs from contract");
                for (size_t i = 0; i < columns.size(); ++i)
                    require(columns[i].Name() == node.schema[i].name && columns[i].Type() == type(node.schema[i].type), "scan schema differs from contract");
                connection_.context->RunFunctionInTransaction([&] {
                    auto scan_binder = d::Binder::CreateBinder(*connection_.context, binder_.get());
                    auto query = relation->GetQueryNode(); auto bound = scan_binder->Bind(*query); root = std::move(bound.plan);
                });
            }
        } else if(node.kind==LocalNodeKind::LeftMarkJoin){
            auto predicate=expression(*node.predicate,children);
            const auto &comparison=**node.predicate;
            auto single_side=[](const Expression &arg,uint32_t side){
                std::function<bool(const Expression &)> check=[&](const Expression &e){
                    if(e->kind==ExpressionKind::Column && e->relation_id!=side)return false;
                    return std::all_of(e->children.begin(),e->children.end(),check);
                };return check(arg);
            };
            if(node.mark_true_only){
                auto join=d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::MARK);
                std::function<void(const Expression &)> condition=[&](const Expression &e){
                    if(e->kind==ExpressionKind::And){for(const auto &child:e->children)condition(child);return;}
                    auto bound=expression(e,children);auto &comparison=bound->Cast<d::BoundFunctionExpression>();d::JoinCondition item(std::move(d::BoundComparisonExpression::LeftMutable(comparison)),std::move(d::BoundComparisonExpression::RightMutable(comparison)),comparison.GetExpressionType());join->conditions.push_back(std::move(item));
                };condition(*node.predicate);
                if(std::none_of(join->conditions.begin(),join->conditions.end(),[](const auto &item){return item.GetComparisonType()==d::ExpressionType::COMPARE_EQUAL;})){
                    auto common_key=[&](uint32_t side){
                        const auto &field=children[side].schema.front();auto argument=d::make_uniq<d::BoundColumnRefExpression>(type(field.type),children[side].root->GetColumnBindings().front());
                        d::ScalarFunction function("cspark_exists_common_key",{argument->GetReturnType()},d::LogicalType::INTEGER,exists_common_key);
                        function.GetProperties().SetStability(d::FunctionStability::VOLATILE);function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                        d::vector<d::unique_ptr<d::Expression>> values;values.push_back(std::move(argument));
                        return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(values), nullptr);
                    };
                    d::JoinCondition key(common_key(0),common_key(1),d::ExpressionType::COMPARE_EQUAL);join->conditions.push_back(std::move(key));
                }
                join->children.push_back(std::move(children[0].root));join->children.push_back(std::move(children[1].root));root=std::move(join);
            }else if(single_side(comparison.children[0],0) && single_side(comparison.children[1],1)){
                // Keep a constant UNKNOWN comparison as a Mark condition. The generic
                // Join builder pushes single-sided conditions into an arbitrary join.
                auto &bound=predicate->Cast<d::BoundFunctionExpression>();
                auto join=d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::MARK);
                d::JoinCondition condition(std::move(d::BoundComparisonExpression::LeftMutable(bound)),std::move(d::BoundComparisonExpression::RightMutable(bound)),bound.GetExpressionType());
                join->conditions.push_back(std::move(condition));
                join->children.push_back(std::move(children[0].root));join->children.push_back(std::move(children[1].root));root=std::move(join);
            }else root=d::LogicalComparisonJoin::CreateJoin(*connection_.context,d::JoinType::MARK,d::JoinRefType::REGULAR,
                std::move(children[0].root),std::move(children[1].root),std::move(predicate));
            require(root->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN,"mark Join must have comparison keys");
            root->Cast<d::LogicalComparisonJoin>().mark_index=binder_->GenerateTableIndex();
            if(node.mark_true_only){
                root->ResolveOperatorTypes();const auto bindings=root->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> values;
                for(size_t i=0;i<node.schema.size();++i){
                    d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(type(node.schema[i].type),bindings.at(i));
                    if(i+1==node.schema.size()){
                        auto absent=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);absent->GetChildrenMutable().push_back(value->Copy());
                        auto checked=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BOOLEAN);checked->CaseChecksMutable().push_back({std::move(absent),d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false))});checked->ElseMutable()=std::move(value);value=std::move(checked);
                    }values.push_back(std::move(value));
                }
                auto projected=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(values));projected->children.push_back(std::move(root));root=std::move(projected);
            }
        } else if (node.kind == LocalNodeKind::Filter) {
            root = d::make_uniq<d::LogicalFilter>(expression(*node.predicate, children));
            root->children.push_back(std::move(children[0].root));
        } else if(node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll) {
            const bool intersect=node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll;
            const bool all=node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::ExceptAll;
            root=d::make_uniq<d::LogicalSetOperation>(binder_->GenerateTableIndex(),node.schema.size(),
                std::move(children[0].root),std::move(children[1].root),
                intersect?d::LogicalOperatorType::LOGICAL_INTERSECT:d::LogicalOperatorType::LOGICAL_EXCEPT,all);
        } else if (node.kind == LocalNodeKind::UnionAll) {
            root = std::move(children[0].root);
            for (size_t i = 1; i < children.size(); ++i)
                root = d::make_uniq<d::LogicalSetOperation>(binder_->GenerateTableIndex(), node.schema.size(),
                    std::move(root), std::move(children[i].root), d::LogicalOperatorType::LOGICAL_UNION, true);
        } else if (node.kind == LocalNodeKind::Project || node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin) {
            const bool anti=node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin;
            std::function<bool(const Expression &)> equality_only=[&](const Expression &e){
                if(e->kind==ExpressionKind::And)return std::all_of(e->children.begin(),e->children.end(),equality_only);
                return bool(equi_join_keys(e));
            };
            const bool residual_anti=anti && node.predicate && equi_join_keys(*node.predicate) && !equality_only(*node.predicate);
            std::optional<d::ColumnBinding> presence;
            if(residual_anti){
                // Pinned v1.4.3 ANTI with an equality plus residual can drop an
                // unmatched duplicate. A private outer-join marker retains the
                // original bag and evaluates the same complete predicate.
                auto &build=children[node.kind==LocalNodeKind::RightAntiJoin?0:1];
                const auto bindings=build.root->GetColumnBindings();
                d::vector<d::unique_ptr<d::Expression>> values;
                for(size_t i=0;i<build.schema.size();++i)values.push_back(d::make_uniq<d::BoundColumnRefExpression>(type(build.schema[i].type),bindings[i]));
                values.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)));
                const auto index=binder_->GenerateTableIndex();presence=d::ColumnBinding(index, d::ProjectionIndex(build.schema.size()));
                auto marked=d::make_uniq<d::LogicalProjection>(index,std::move(values));marked->children.push_back(std::move(build.root));build.root=std::move(marked);
            }
            const bool residual_semi=node.kind==LocalNodeKind::LeftSemiJoin && node.predicate &&
                equi_join_keys(*node.predicate) && !equality_only(*node.predicate);
            if(residual_semi){
                // The same pinned SEMI residual path can mark a nonmatching
                // duplicate as matched. Give each probe row a task-local identity,
                // then retain one actual INNER match per identity, never DISTINCT
                // on the public values (which would collapse input duplicates).
                auto &probe=children[0];
                auto numbered=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());
                auto row=make_window(d::ExpressionType::WINDOW_ROW_NUMBER, d::LogicalType::BIGINT, nullptr, nullptr);
                row->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;row->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
                numbered->expressions.push_back(std::move(row));numbered->children.push_back(std::move(probe.root));probe.root=std::move(numbered);
                const auto bindings=probe.root->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> groups;
                for(size_t i=0;i<probe.schema.size();++i)groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(type(probe.schema[i].type),bindings[i]));
                groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[probe.schema.size()]));
                auto predicate=expression(*node.predicate,children);
                auto joined=d::LogicalComparisonJoin::CreateJoin(*connection_.context,d::JoinType::INNER,d::JoinRefType::REGULAR,
                    std::move(children[0].root),std::move(children[1].root),std::move(predicate));
                auto unique=d::make_uniq<d::LogicalAggregate>(binder_->GenerateTableIndex(),binder_->GenerateTableIndex(),d::vector<d::unique_ptr<d::Expression>>{});
                unique->groups=std::move(groups);unique->children.push_back(std::move(joined));probe.root=std::move(unique);
            }
            d::vector<d::unique_ptr<d::Expression>> projections;
            for (const auto &e : node.expressions) projections.push_back(expression(e, children));
            if(residual_semi){root=std::move(children[0].root);}
            else if(node.kind==LocalNodeKind::NestedLoopJoin && !node.predicate){
                root=d::LogicalCrossProduct::Create(std::move(children[0].root),std::move(children[1].root));
            } else if (node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin) {
                d::unique_ptr<d::Expression> predicate=node.predicate?expression(*node.predicate, children):d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
                const auto join_type=residual_anti?d::JoinType::LEFT:node.kind==LocalNodeKind::LeftSemiJoin?d::JoinType::SEMI:node.kind==LocalNodeKind::LeftAntiJoin?d::JoinType::ANTI:node.kind==LocalNodeKind::RightAntiJoin?d::JoinType::ANTI:node.kind==LocalNodeKind::LeftJoin?d::JoinType::LEFT:node.kind==LocalNodeKind::RightJoin?d::JoinType::RIGHT:node.kind==LocalNodeKind::FullJoin?d::JoinType::OUTER:d::JoinType::INNER;
                // v1.4.3 cannot execute RIGHT_ANTI in its piecewise merge
                // path. Normalize only the native tree; bound table identities
                // and public output coordinates remain unchanged.
                if(node.kind==LocalNodeKind::RightAntiJoin)std::swap(children[0].root,children[1].root);
                root = d::LogicalComparisonJoin::CreateJoin(*connection_.context, join_type, d::JoinRefType::REGULAR,
                    std::move(children[0].root), std::move(children[1].root), std::move(predicate));
                if(presence){
                    auto missing=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
                    missing->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN,*presence));
                    auto filter=d::make_uniq<d::LogicalFilter>(std::move(missing));filter->children.push_back(std::move(root));root=std::move(filter);
                }
            } else root = std::move(children[0].root);
            auto project = d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(), std::move(projections));
            project->children.push_back(std::move(root)); root = std::move(project);
        } else if(node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::PartitionSort || node.kind==LocalNodeKind::LocalTopK) {
            d::vector<d::BoundOrderByNode> orders;
            for(const auto &key:node.sort_keys)
                orders.emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                    key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,
                    expression(key.expression,children));
            root=d::make_uniq<d::LogicalOrder>(std::move(orders));
            root->children.push_back(std::move(children[0].root));
            if(node.kind==LocalNodeKind::LocalTopK){
                auto limited=d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(*node.limit),d::BoundLimitNode::ConstantValue(0));
                limited->children.push_back(std::move(root));root=std::move(limited);
            }
        } else if(node.kind==LocalNodeKind::Limit) {
            if(node.limit && node.offset<=uint64_t(INT64_MAX)-*node.limit)limit_window_evaluation(children[0].root,node.offset+*node.limit,plan_.version,*connection_.context,*binder_);
            root=d::make_uniq<d::LogicalLimit>(node.limit?d::BoundLimitNode::ConstantValue(*node.limit):d::BoundLimitNode(),
                                             d::BoundLimitNode::ConstantValue(node.offset));
            root->children.push_back(std::move(children[0].root));
        } else if(is_ranking_node(node.kind)) {
            auto window=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());
            auto rank=make_window(node.kind==LocalNodeKind::WindowDenseRank?d::ExpressionType::WINDOW_RANK_DENSE:
                node.kind==LocalNodeKind::WindowRowNumber?d::ExpressionType::WINDOW_ROW_NUMBER:
                node.kind==LocalNodeKind::WindowPercentRank?d::ExpressionType::WINDOW_PERCENT_RANK:
                node.kind==LocalNodeKind::WindowCumeDist?d::ExpressionType::WINDOW_CUME_DIST:d::ExpressionType::WINDOW_RANK, type(ranking_type(node.kind)), nullptr, nullptr);
            rank->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;rank->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
            for(const auto &key:node.expressions)rank->PartitionsMutable().push_back(expression(key,children));
            for(const auto &key:node.sort_keys)rank->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,expression(key.expression,children));
            window->expressions.push_back(std::move(rank));window->children.push_back(std::move(children[0].root));root=std::move(window);
        } else if(is_window_node(node.kind)) {
            std::optional<d::ColumnBinding> frame_count;
            if(node.rows_frame && node.rows_frame->start==LocalWindowBoundary::Following && node.rows_frame->start_offset){
                // v1.4.3 clamps an overflowing FOLLOWING start to the partition
                // beginning. Cap the offset to the actual complete input count;
                // this still lies past every partition, without signed overflow.
                auto count=bound_aggregate({LocalAggregateKind::CountStar,{}},children);
                auto value=make_window(d::ExpressionType::WINDOW_AGGREGATE, count->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(count->FunctionMutable()), std::move(count->BindInfoMutable()));
                value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
                auto counted=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());frame_count=d::ColumnBinding(counted->window_index, d::ProjectionIndex(0));
                counted->expressions.push_back(std::move(value));counted->children.push_back(std::move(children[0].root));counted->ResolveOperatorTypes();children[0].root=std::move(counted);
            }
            auto frame_offset=[&](uint64_t offset)->d::unique_ptr<d::Expression>{
                auto literal=[&](int64_t n){return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(n));};
                if(!frame_count)return literal(offset);
                auto count=[&](){return d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,*frame_count);};
                auto bounded=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BIGINT);
                bounded->CaseChecksMutable().push_back({d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,count(),literal(offset)),count()});
                bounded->ElseMutable()=literal(offset);
                d::unique_ptr<d::Expression> error;
                connection_.context->RunFunctionInTransaction([&]{d::vector<d::unique_ptr<d::Expression>> args;args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("ROWS input exceeds checked native index range")));d::ErrorData details;
                    error=d::FunctionBinder(*connection_.context).BindScalarFunction("main","error",std::move(args),details,true);require(bool(error),"ROWS range error binding");});
                auto checked=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BIGINT);
                checked->CaseChecksMutable().push_back({d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,count(),literal(INT64_MAX/2)),d::BoundCastExpression::AddCastToType(*connection_.context,std::move(error),d::LogicalType::BIGINT)});
                checked->ElseMutable()=std::move(bounded);return std::move(checked);
            };
            const bool calendar=node.range_frame && (node.range_frame->start_calendar || node.range_frame->end_calendar);
            const bool clock=calendar && node.sort_keys[0].expression->type.kind==TypeKind::Time;
            const auto calendar_type=clock?d::LogicalType::HUGEINT:d::LogicalType::TIMESTAMP;
            auto calendar_key=[&](const Expression &key)->d::unique_ptr<d::Expression>{
                auto value=expression(key,children);
                if(key->type.kind==TypeKind::TimestampTz){
                    d::ScalarFunction function("cspark_instant_range_key",{d::LogicalType::TIMESTAMP_TZ},calendar_type,instant_range_key);
                    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                    d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(value));
                    return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
                }
                if(!clock)return d::BoundCastExpression::AddCastToType(*connection_.context,std::move(value),calendar_type);
                d::ScalarFunction function("cspark_time_range_key",{d::LogicalType::TIME},calendar_type,time_range_key);
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(value));return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            };
            auto raw_calendar_bound=[&](const LocalCalendarOffset &offset,bool start,bool following)->d::unique_ptr<d::Expression>{
                d::vector<d::unique_ptr<d::Expression>> args;
                args.push_back(calendar_key(node.sort_keys[0].expression));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(offset.months)));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(offset.days)));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(offset.micros)));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(offset.infinity)));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(following!=node.sort_keys[0].descending)));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(start!=node.sort_keys[0].descending)));
                d::ScalarFunction function(clock?"cspark_time_range_bound":"cspark_calendar_range_bound",{calendar_type,d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::LogicalType::INTEGER,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN},calendar_type,clock?time_range_bound:calendar_range_bound);
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            };
            std::optional<d::ColumnBinding> calendar_start,calendar_end;
            if(calendar){
                // PG17.4 advances frame head/tail pointers only forwards. For
                // mixed components, calendar bounds can retreat at month ends;
                // preserve that observed prefix clamp with native MIN/MAX.
                auto prefix=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());
                for(bool start:{true,false}){const auto &offset=start?node.range_frame->start_calendar:node.range_frame->end_calendar;if(!offset)continue;
                    auto argument=raw_calendar_bound(*offset,start,(start?node.range_frame->start:node.range_frame->end)==LocalWindowBoundary::Following);
                    d::unique_ptr<d::BoundAggregateExpression> bound;
                    connection_.context->RunFunctionInTransaction([&]{
                        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main",node.sort_keys[0].descending?"min":"max");
                        auto function=entry.functions.GetFunctionByArguments(*connection_.context,{calendar_type});
                        d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(argument));
                        auto aggregate=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(arguments),nullptr,d::AggregateType::NON_DISTINCT);
                        bound=d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(std::move(aggregate));
                    });
                    auto value=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));
                    value->GetChildrenMutable()=std::move(bound->GetChildrenMutable());value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_RANGE;
                    for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                    const auto &key=node.sort_keys[0];value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,calendar_key(key.expression));
                    (start?calendar_start:calendar_end)=d::ColumnBinding(prefix->window_index, d::ProjectionIndex(prefix->expressions.size()));prefix->expressions.push_back(std::move(value));
                }
                prefix->children.push_back(std::move(children[0].root));prefix->ResolveOperatorTypes();children[0].root=std::move(prefix);
            }
            auto calendar_bound=[&](const LocalCalendarOffset &,bool start,bool)->d::unique_ptr<d::Expression>{
                auto key=calendar_key(node.sort_keys[0].expression);
                auto bound=d::make_uniq<d::BoundColumnRefExpression>(calendar_type,*(start?calendar_start:calendar_end));
                auto absent=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);absent->GetChildrenMutable().push_back(key->Copy());
                auto peer=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR);peer->GetChildrenMutable().push_back(std::move(absent));
                peer->GetChildrenMutable().push_back(d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,bound->Copy(),std::move(key)));
                auto result=d::make_uniq<d::BoundCaseExpression>(calendar_type);result->CaseChecksMutable().push_back({std::move(peer),d::make_uniq<d::BoundConstantExpression>(d::Value(calendar_type))});result->ElseMutable()=std::move(bound);return std::move(result);
            };
            auto window=d::make_uniq<d::LogicalWindow>(binder_->GenerateTableIndex());
            bool lazy_arguments=calendar;
            d::vector<d::unique_ptr<d::Expression>> public_results;
            auto append_native=[&](d::unique_ptr<d::BoundWindowExpression> value)->d::unique_ptr<d::Expression>{
                const auto binding=d::ColumnBinding(window->window_index, d::ProjectionIndex(window->expressions.size()));const auto result_type=value->GetReturnType();
                window->expressions.push_back(std::move(value));return d::make_uniq<d::BoundColumnRefExpression>(result_type,binding);
            };
            auto append_window=[&](d::unique_ptr<d::BoundWindowExpression> value)->d::unique_ptr<d::Expression>{
                const bool start=calendar && value->StartExprMutable() && value->StartExprMutable()->GetReturnType()==calendar_type;
                const bool end=calendar && value->EndExprMutable() && value->EndExprMutable()->GetReturnType()==calendar_type;
                if(!start && !end)return append_native(std::move(value));
                auto result=d::make_uniq<d::BoundCaseExpression>(value->GetReturnType());
                for(unsigned mask=0;mask<(1U<<(unsigned(start)+unsigned(end)));++mask){
                    auto variant=d::unique_ptr_cast<d::Expression,d::BoundWindowExpression>(value->Copy());
                    auto selected=d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND);unsigned bit=0;
                    for(bool first:{true,false}){if(first?!start:!end)continue;
                        auto &bound=first?variant->StartExprMutable():variant->EndExprMutable();const bool following=(mask&(1U<<bit++))!=0;
                        auto key=calendar_key(node.sort_keys[0].expression);
                        auto actual=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BOOLEAN);
                        actual->CaseChecksMutable().push_back({d::BoundComparisonExpression::Create(node.sort_keys[0].descending?d::ExpressionType::COMPARE_LESSTHAN:d::ExpressionType::COMPARE_GREATERTHAN,bound->Copy(),std::move(key)),d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true))});
                        actual->ElseMutable()=d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
                        auto matches=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,std::move(actual),d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(following)));
                        selected->GetChildrenMutable().push_back(matches->Copy());
                        auto guarded=d::make_uniq<d::BoundCaseExpression>(calendar_type);
                        guarded->CaseChecksMutable().push_back({std::move(matches),std::move(bound)});guarded->ElseMutable()=d::make_uniq<d::BoundConstantExpression>(d::Value(calendar_type));bound=std::move(guarded);
                        (first?variant->WindowStartMutable():variant->WindowEndMutable())=following?d::WindowBoundary::EXPR_FOLLOWING_RANGE:d::WindowBoundary::EXPR_PRECEDING_RANGE;
                    }
                    result->CaseChecksMutable().push_back({std::move(selected),append_native(std::move(variant))});
                }
                result->ElseMutable()=d::make_uniq<d::BoundConstantExpression>(d::Value(value->GetReturnType()));return std::move(result);
            };
            auto window_order=[&](const LocalSortKey &key)->d::unique_ptr<d::Expression>{
                auto value=expression(key.expression,children);if(calendar)return calendar_key(key.expression);if(!node.range_frame || (!node.range_frame->start_offset && !node.range_frame->end_offset))return value;
                if(key.expression->type.kind==TypeKind::Float || key.expression->type.kind==TypeKind::Double)return d::BoundCastExpression::AddCastToType(*connection_.context,std::move(value),d::LogicalType::DOUBLE);
                d::ScalarFunction function("cspark_exact_range_key",{value->GetReturnType()},d::LogicalType::HUGEINT,exact_range_key);
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
                d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(value));
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            };
            auto range_bound=[&](const Expression &offset,bool start,bool following)->d::unique_ptr<d::Expression>{
                auto key=expression(node.sort_keys[0].expression,children);
                auto constant=expression(offset,{});auto value=d::ExpressionExecutor::EvaluateScalar(*connection_.context,*constant);
                if(value.IsNull())throw d::InvalidInputException("window RANGE offset must not be null");
                const auto key_type=node.sort_keys[0].expression->type;
                if(key_type.kind==TypeKind::Float || key_type.kind==TypeKind::Double){
                    key=d::BoundCastExpression::AddCastToType(*connection_.context,std::move(key),d::LogicalType::DOUBLE);
                    value=value.DefaultCastAs(d::LogicalType::DOUBLE);
                    d::ScalarFunction function("cspark_floating_range_bound",{d::LogicalType::DOUBLE,d::LogicalType::DOUBLE,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN},d::LogicalType::DOUBLE,floating_range_bound);
                    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(key));args.push_back(d::make_uniq<d::BoundConstantExpression>(std::move(value)));
                    args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(following!=node.sort_keys[0].descending)));
                    args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(start!=node.sort_keys[0].descending)));
                    return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
                }
                const int scale=key_type.kind==TypeKind::Decimal?int(key_type.scale):0;
                d::ScalarFunction function("cspark_exact_range_bound",{key->GetReturnType(),value.type(),d::LogicalType::INTEGER,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN},d::LogicalType::HUGEINT,exact_range_bound);
                function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(key));args.push_back(d::make_uniq<d::BoundConstantExpression>(std::move(value)));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(scale)));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(following!=node.sort_keys[0].descending)));
                args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(following==start)));
                return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), nullptr);
            };
            auto configure_frame=[&](d::BoundWindowExpression &value){
                value.WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value.WindowEndMutable()=node.kind==LocalNodeKind::WindowRows?d::WindowBoundary::CURRENT_ROW_ROWS:
                    node.kind==LocalNodeKind::WindowRange?d::WindowBoundary::CURRENT_ROW_RANGE:d::WindowBoundary::UNBOUNDED_FOLLOWING;
                if(node.rows_frame){
                    auto boundary=[&](LocalWindowBoundary b){switch(b){
                    case LocalWindowBoundary::UnboundedPreceding:return d::WindowBoundary::UNBOUNDED_PRECEDING;
                    case LocalWindowBoundary::Preceding:return node.rows_frame->groups?d::WindowBoundary::EXPR_PRECEDING_GROUPS:d::WindowBoundary::EXPR_PRECEDING_ROWS;
                    case LocalWindowBoundary::CurrentRow:return node.rows_frame->groups?d::WindowBoundary::CURRENT_ROW_GROUPS:d::WindowBoundary::CURRENT_ROW_ROWS;
                    case LocalWindowBoundary::Following:return node.rows_frame->groups?d::WindowBoundary::EXPR_FOLLOWING_GROUPS:d::WindowBoundary::EXPR_FOLLOWING_ROWS;
                    case LocalWindowBoundary::UnboundedFollowing:return d::WindowBoundary::UNBOUNDED_FOLLOWING;
                    }throw std::invalid_argument("unknown ROWS boundary");};
                    const auto &frame=*node.rows_frame;value.WindowStartMutable()=boundary(frame.start);value.WindowEndMutable()=boundary(frame.end);
                    if(frame.start==LocalWindowBoundary::Preceding || frame.start==LocalWindowBoundary::Following)value.StartExprMutable()=frame_offset(frame.start_offset);
                    if(frame.end==LocalWindowBoundary::Preceding || frame.end==LocalWindowBoundary::Following)value.EndExprMutable()=frame_offset(frame.end_offset);
                }
                if(node.range_frame){
                    const auto &f=*node.range_frame;
                    auto boundary=[](LocalWindowBoundary b){switch(b){
                        case LocalWindowBoundary::UnboundedPreceding:return d::WindowBoundary::UNBOUNDED_PRECEDING;
                        case LocalWindowBoundary::Preceding:return d::WindowBoundary::EXPR_PRECEDING_RANGE;
                        case LocalWindowBoundary::CurrentRow:return d::WindowBoundary::CURRENT_ROW_RANGE;
                        case LocalWindowBoundary::Following:return d::WindowBoundary::EXPR_FOLLOWING_RANGE;
                        case LocalWindowBoundary::UnboundedFollowing:return d::WindowBoundary::UNBOUNDED_FOLLOWING;
                    }throw std::invalid_argument("unknown RANGE boundary");};
                    value.WindowStartMutable()=boundary(f.start);value.WindowEndMutable()=boundary(f.end);
                    if(f.start_offset)value.StartExprMutable()=range_bound(*f.start_offset,true,f.start==LocalWindowBoundary::Following);
                    if(f.end_offset)value.EndExprMutable()=range_bound(*f.end_offset,false,f.end==LocalWindowBoundary::Following);
                    if(f.start_calendar)value.StartExprMutable()=calendar_bound(*f.start_calendar,true,f.start==LocalWindowBoundary::Following);
                    if(f.end_calendar)value.EndExprMutable()=calendar_bound(*f.end_calendar,false,f.end==LocalWindowBoundary::Following);
                }
                value.WindowExcludeMutable()=static_cast<d::WindowExcludeMode>(node.window_exclusion);
            };
            d::unique_ptr<d::Expression> empty_frame;
            if(node.kind==LocalNodeKind::WindowRows || node.kind==LocalNodeKind::WindowRange){
                // The pinned COUNT fast path exposes the signed endpoint
                // difference before EXCLUDE. Crossed/identical endpoints mean
                // an empty frame; EXCLUDE must never reintroduce any rows.
                auto bound=bound_aggregate({LocalAggregateKind::CountStar,{}},children);
                auto counted=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));
                counted->GetChildrenMutable()=std::move(bound->GetChildrenMutable());configure_frame(*counted);counted->WindowExcludeMutable()=static_cast<d::WindowExcludeMode>(0);
                for(const auto &key:node.expressions)counted->PartitionsMutable().push_back(expression(key,children));
                for(const auto &key:node.sort_keys)counted->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                empty_frame=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,append_window(std::move(counted)),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));lazy_arguments=true;
            }
            for(const auto &aggregate:node.aggregates){
                auto bound=bound_aggregate(aggregate,children);
                bool deferred=aggregate.argument && expression_requires_acceptance(*aggregate.argument);
                for(const auto &argument:aggregate.arguments)deferred|=expression_requires_acceptance(argument);
                d::unique_ptr<d::Expression> result;
                if(deferred){
                    lazy_arguments=true;
                    std::map<uint32_t,Expression> referenced;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){
                        if(e->kind==ExpressionKind::Column){referenced.emplace(e->column_id,e);return;}
                        for(const auto &argument:e->children)collect(argument);
                    };
                    if(aggregate.argument)collect(*aggregate.argument);
                    for(const auto &argument:aggregate.arguments)collect(argument);
                    d::vector<d::unique_ptr<d::Expression>> raw;d::vector<d::LogicalType> raw_types;
                    std::map<std::pair<d::idx_t,d::idx_t>,d::idx_t> positions;
                    for(const auto &[id,column]:referenced){
                        auto value=expression(column,children);const auto binding=value->Cast<d::BoundColumnRefExpression>().BindingMutable();
                        positions.emplace(std::make_pair(binding.table_index.index,binding.column_index.GetIndex()),raw.size());
                        raw_types.push_back(value->GetReturnType());raw.push_back(std::move(value));
                    }
                    if(raw.empty()){raw_types.push_back(d::LogicalType::INTEGER);raw.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));}
                    std::function<void(d::unique_ptr<d::Expression> &)> resolve=[&](d::unique_ptr<d::Expression> &e){
                        if(e->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF){const auto binding=e->Cast<d::BoundColumnRefExpression>().BindingMutable();
                            e=d::make_uniq<d::BoundReferenceExpression>(e->GetReturnType(),positions.at({binding.table_index.index,binding.column_index.GetIndex()}));return;}
                        d::ExpressionIterator::EnumerateChildren(*e,resolve);
                    };
                    for(auto &argument:bound->GetChildrenMutable())resolve(argument);
                    d::unique_ptr<d::BoundAggregateExpression> collected;
                    connection_.context->RunFunctionInTransaction([&]{
                        d::ErrorData error;auto tuple=d::FunctionBinder(*connection_.context).BindScalarFunction("main","row",std::move(raw),error,true);require(bool(tuple),"aggregate raw frame tuple binding");
                        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main","list");
                        auto function=entry.functions.GetFunctionByArguments(*connection_.context,{tuple->GetReturnType()});
                        d::vector<d::unique_ptr<d::Expression>> values;values.push_back(std::move(tuple));
                        collected=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(values),nullptr,d::AggregateType::NON_DISTINCT);
                    });
                    auto value=make_window(d::ExpressionType::WINDOW_AGGREGATE, collected->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(collected->FunctionMutable()), std::move(collected->BindInfoMutable()));
                    value->GetChildrenMutable()=std::move(collected->GetChildrenMutable());configure_frame(*value);
                    for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                    for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    auto rows=append_window(std::move(value));
                    d::ScalarFunction function("cspark_frame_aggregate",{rows->GetReturnType()},bound->GetReturnType(),frame_aggregate);
                    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(rows));const auto return_type=bound->GetReturnType();
                    result=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(arguments), d::make_uniq<FrameAggregateData>(std::move(bound),std::move(raw_types)));
                }else{
                    auto value=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));
                    value->GetChildrenMutable()=std::move(bound->GetChildrenMutable());configure_frame(*value);
                    for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                    for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                        key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    result=append_window(std::move(value));
                }
                if(empty_frame){
                    const bool count=aggregate.kind==LocalAggregateKind::CountStar || aggregate.kind==LocalAggregateKind::Count;
                    auto checked=d::make_uniq<d::BoundCaseExpression>(result->GetReturnType());
                    checked->CaseChecksMutable().push_back({empty_frame->Copy(),d::make_uniq<d::BoundConstantExpression>(count?d::Value::BIGINT(0):d::Value(result->GetReturnType()))});checked->ElseMutable()=std::move(result);result=std::move(checked);
                }
                public_results.push_back(std::move(result));
            }
            for(auto kind:node.window_rankings){
                auto value=make_window(kind==LocalNodeKind::WindowDenseRank?d::ExpressionType::WINDOW_RANK_DENSE:
                    kind==LocalNodeKind::WindowRowNumber?d::ExpressionType::WINDOW_ROW_NUMBER:
                    kind==LocalNodeKind::WindowPercentRank?d::ExpressionType::WINDOW_PERCENT_RANK:
                    kind==LocalNodeKind::WindowCumeDist?d::ExpressionType::WINDOW_CUME_DIST:d::ExpressionType::WINDOW_RANK, type(ranking_type(kind)), nullptr, nullptr);
                value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
                for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                    key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                public_results.push_back(append_window(std::move(value)));
            }
            for(const auto &w:node.window_offsets){
                if(expression_requires_acceptance(w.offset)){
                    lazy_arguments=true;std::map<uint32_t,Expression> referenced;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){if(e->kind==ExpressionKind::Column){referenced.emplace(e->column_id,e);return;}for(const auto &child:e->children)collect(child);};collect(w.value);collect(w.offset);collect(w.default_value);
                    d::vector<d::unique_ptr<d::Expression>> raw;d::vector<d::LogicalType> raw_types;std::map<std::pair<d::idx_t,d::idx_t>,d::idx_t> positions;
                    for(const auto &[id,column]:referenced){auto value=expression(column,children);const auto binding=value->Cast<d::BoundColumnRefExpression>().BindingMutable();
                        positions.emplace(std::make_pair(binding.table_index.index,binding.column_index.GetIndex()),raw.size());raw_types.push_back(value->GetReturnType());raw.push_back(std::move(value));}
                    if(raw.empty()){raw_types.push_back(d::LogicalType::INTEGER);raw.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));}
                    auto selected_value=expression(w.value,children);
                    std::function<void(d::unique_ptr<d::Expression> &)> resolve=[&](d::unique_ptr<d::Expression> &e){if(e->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF){const auto binding=e->Cast<d::BoundColumnRefExpression>().BindingMutable();
                            e=d::make_uniq<d::BoundReferenceExpression>(e->GetReturnType(),positions.at({binding.table_index.index,binding.column_index.GetIndex()}));return;}d::ExpressionIterator::EnumerateChildren(*e,resolve);};resolve(selected_value);auto selected_offset=d::BoundCastExpression::AddCastToType(*connection_.context,expression(w.offset,children),d::LogicalType::BIGINT);resolve(selected_offset);auto selected_default=expression(w.default_value,children);resolve(selected_default);
                    d::unique_ptr<d::BoundAggregateExpression> bound;
                    connection_.context->RunFunctionInTransaction([&]{d::ErrorData error;auto tuple=d::FunctionBinder(*connection_.context).BindScalarFunction("main","row",std::move(raw),error,true);require(bool(tuple),"offset raw tuple binding");
                        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main","list");auto function=entry.functions.GetFunctionByArguments(*connection_.context,{tuple->GetReturnType()});
                        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(tuple));bound=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(args),nullptr,d::AggregateType::NON_DISTINCT);});
                    auto partition=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));partition->GetChildrenMutable()=std::move(bound->GetChildrenMutable());
                    auto numbered=make_window(d::ExpressionType::WINDOW_ROW_NUMBER, d::LogicalType::BIGINT, nullptr, nullptr);
                    for(auto *value:{partition.get(),numbered.get()}){
                        value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
                        for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                        for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    }
                    auto rows=append_window(std::move(partition));auto ordinal=append_window(std::move(numbered));const auto list_type=rows->GetReturnType();
                    d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(rows));args.push_back(std::move(ordinal));
                    d::ScalarFunction function("cspark_offset_value",{list_type,d::LogicalType::BIGINT},type(w.value->type),offset_partition_value);function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    public_results.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), d::make_uniq<OffsetValueData>(std::move(selected_value),std::move(selected_offset),std::move(selected_default),std::move(raw_types),w.lead)));continue;
                }
                if(expression_requires_acceptance(w.value) || expression_requires_acceptance(w.default_value)){
                    lazy_arguments=true;
                    auto shift=[&](d::unique_ptr<d::Expression> argument){
                        const auto argument_type=argument->GetReturnType();
                        auto value=make_window(w.lead?d::ExpressionType::WINDOW_LEAD:d::ExpressionType::WINDOW_LAG, argument_type, nullptr, nullptr);
                        value->GetChildrenMutable().push_back(std::move(argument));value->IgnoreNullsMutable()=false;
                        value->GetChildrenMutable().push_back(d::BoundCastExpression::AddCastToType(*connection_.context,expression(w.offset,children),d::LogicalType::BIGINT));
                        value->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(argument_type)));
                        value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
                        for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                        for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                            key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                        return append_window(std::move(value));
                    };
                    std::map<uint32_t,Expression> columns;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){
                        if(e->kind==ExpressionKind::Column){columns.emplace(e->column_id,e);return;}
                        for(const auto &child:e->children)collect(child);
                    };collect(w.value);
                    std::map<uint32_t,d::unique_ptr<d::Expression>> shifted;
                    for(const auto &[id,column]:columns){
                        shifted.emplace(id,shift(expression(column,children)));
                    }
                    auto presence=shift(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
                    auto is_null=[](d::unique_ptr<d::Expression> argument){auto test=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);test->GetChildrenMutable().push_back(std::move(argument));return test;};
                    auto selected=d::make_uniq<d::BoundCaseExpression>(type(w.value->type));
                    selected->CaseChecksMutable().push_back({is_null(expression(w.offset,children)),d::make_uniq<d::BoundConstantExpression>(d::Value(type(w.value->type)))});
                    selected->CaseChecksMutable().push_back({is_null(std::move(presence)),expression(w.default_value,children)});
                    selected->ElseMutable()=shifted_expression(w.value,children,shifted);
                    // Retain the deferred projection's identity so a matching
                    // finite consumer caps result evaluation, not the partition.
                    const auto result_type=selected->GetReturnType();d::vector<d::unique_ptr<d::Expression>> result_args;result_args.push_back(std::move(selected));
                    d::ScalarFunction deferred("cspark_offset_value",{result_type},result_type,checked_window_result);
                    deferred.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);deferred.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    public_results.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(deferred), std::move(result_args), nullptr));continue;
                }
                auto value=make_window(w.lead?d::ExpressionType::WINDOW_LEAD:d::ExpressionType::WINDOW_LAG, type(w.value->type), nullptr, nullptr);
                value->GetChildrenMutable().push_back(expression(w.value,children));
                value->GetChildrenMutable().push_back(d::BoundCastExpression::AddCastToType(*connection_.context,expression(w.offset,children),d::LogicalType::BIGINT));
                value->GetChildrenMutable().push_back(expression(w.default_value,children));value->IgnoreNullsMutable()=false;
                value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
                for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                    key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                public_results.push_back(append_window(std::move(value)));
            }
            for(const auto &w:node.window_values){
                if(w.kind==LocalValueWindowKind::Ntile){
                    lazy_arguments=true;
                    std::map<uint32_t,Expression> referenced;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){
                        if(e->kind==ExpressionKind::Column){referenced.emplace(e->column_id,e);return;}
                        for(const auto &arg:e->children)collect(arg);
                    };collect(w.value);
                    d::vector<d::unique_ptr<d::Expression>> raw;
                    d::vector<d::LogicalType> raw_types;
                    std::map<std::pair<d::idx_t,d::idx_t>,d::idx_t> positions;
                    for(const auto &[id,column]:referenced){
                        auto value=expression(column,children);
                        const auto binding=value->Cast<d::BoundColumnRefExpression>().BindingMutable();
                        positions.emplace(std::make_pair(binding.table_index.index,binding.column_index.GetIndex()),raw.size());
                        raw_types.push_back(value->GetReturnType());raw.push_back(std::move(value));
                    }
                    if(raw.empty()){raw_types.push_back(d::LogicalType::INTEGER);raw.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));}
                    auto bucket=expression(w.value,children);
                    std::function<void(d::unique_ptr<d::Expression> &)> resolve=[&](d::unique_ptr<d::Expression> &e){
                        if(e->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF){
                            const auto binding=e->Cast<d::BoundColumnRefExpression>().BindingMutable();
                            e=d::make_uniq<d::BoundReferenceExpression>(e->GetReturnType(),positions.at({binding.table_index.index,binding.column_index.GetIndex()}));return;
                        }
                        d::ExpressionIterator::EnumerateChildren(*e,resolve);
                    };resolve(bucket);
                    d::unique_ptr<d::Expression> tuple;d::unique_ptr<d::BoundAggregateExpression> bound;
                    connection_.context->RunFunctionInTransaction([&]{
                        d::ErrorData error;tuple=d::FunctionBinder(*connection_.context).BindScalarFunction("main","row",std::move(raw),error,true);
                        require(bool(tuple),"NTILE raw tuple binding");
                        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main","list");
                        auto function=entry.functions.GetFunctionByArguments(*connection_.context,{tuple->GetReturnType()});
                        d::vector<d::unique_ptr<d::Expression>> values;values.push_back(std::move(tuple));
                        auto aggregate=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(values),nullptr,d::AggregateType::NON_DISTINCT);
                        bound=d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(std::move(aggregate));
                    });
                    auto partition=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));
                    partition->GetChildrenMutable()=std::move(bound->GetChildrenMutable());
                    auto numbered=make_window(d::ExpressionType::WINDOW_ROW_NUMBER, d::LogicalType::BIGINT, nullptr, nullptr);
                    for(auto *value:{partition.get(),numbered.get()}){
                        value->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;value->WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
                        for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                        for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                            key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    }
                    auto rows=append_window(std::move(partition));auto ordinal=append_window(std::move(numbered));
                    d::ScalarFunction function("cspark_ntile",{rows->GetReturnType(),d::LogicalType::BIGINT},d::LogicalType::INTEGER,ntile_partition);
                    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(rows));arguments.push_back(std::move(ordinal));
                    public_results.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(arguments), d::make_uniq<NtileData>(std::move(bucket),std::move(raw_types))));
                    continue;
                }
                auto index=w.index?*w.index:Expression{};
                if(index && index->kind==ExpressionKind::Cast && index->children.size()==1 && index->children[0]->kind==ExpressionKind::Integer && index->children[0]->integer>0 && index->children[0]->integer<=INT32_MAX)index=index->children[0];
                const bool safe_index=!index || index->kind==ExpressionKind::Null || (index->kind==ExpressionKind::Integer && index->integer>0);
                if(w.kind==LocalValueWindowKind::Nth && !safe_index){
                    lazy_arguments=true;std::map<uint32_t,Expression> referenced;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){if(e->kind==ExpressionKind::Column){referenced.emplace(e->column_id,e);return;}for(const auto &child:e->children)collect(child);};collect(w.value);
                    d::vector<d::unique_ptr<d::Expression>> raw;d::vector<d::LogicalType> raw_types;std::map<std::pair<d::idx_t,d::idx_t>,d::idx_t> positions;
                    for(const auto &[id,column]:referenced){auto value=expression(column,children);const auto binding=value->Cast<d::BoundColumnRefExpression>().BindingMutable();
                        positions.emplace(std::make_pair(binding.table_index.index,binding.column_index.GetIndex()),raw.size());raw_types.push_back(value->GetReturnType());raw.push_back(std::move(value));}
                    if(raw.empty()){raw_types.push_back(d::LogicalType::INTEGER);raw.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));}
                    auto selected_value=expression(w.value,children);
                    std::function<void(d::unique_ptr<d::Expression> &)> resolve=[&](d::unique_ptr<d::Expression> &e){if(e->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF){const auto binding=e->Cast<d::BoundColumnRefExpression>().BindingMutable();
                            e=d::make_uniq<d::BoundReferenceExpression>(e->GetReturnType(),positions.at({binding.table_index.index,binding.column_index.GetIndex()}));return;}d::ExpressionIterator::EnumerateChildren(*e,resolve);};resolve(selected_value);
                    d::unique_ptr<d::BoundAggregateExpression> bound;
                    connection_.context->RunFunctionInTransaction([&]{d::ErrorData error;auto tuple=d::FunctionBinder(*connection_.context).BindScalarFunction("main","row",std::move(raw),error,true);require(bool(tuple),"NTH raw tuple binding");
                        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main","list");auto function=entry.functions.GetFunctionByArguments(*connection_.context,{tuple->GetReturnType()});
                        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(tuple));bound=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(args),nullptr,d::AggregateType::NON_DISTINCT);});
                    auto frame=make_window(d::ExpressionType::WINDOW_AGGREGATE, bound->GetReturnType(), d::make_uniq<d::BoundAggregateFunction>(bound->FunctionMutable()), std::move(bound->BindInfoMutable()));frame->GetChildrenMutable()=std::move(bound->GetChildrenMutable());configure_frame(*frame);
                    for(const auto &key:node.expressions)frame->PartitionsMutable().push_back(expression(key,children));for(const auto &key:node.sort_keys)frame->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    auto rows=append_window(std::move(frame));if(empty_frame){auto guarded=d::make_uniq<d::BoundCaseExpression>(rows->GetReturnType());guarded->CaseChecksMutable().push_back({empty_frame->Copy(),d::make_uniq<d::BoundConstantExpression>(d::Value(rows->GetReturnType()))});guarded->ElseMutable()=std::move(rows);rows=std::move(guarded);}
                    const auto list_type=rows->GetReturnType();d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(rows));args.push_back(d::BoundCastExpression::AddCastToType(*connection_.context,expression(*w.index,children),d::LogicalType::BIGINT));
                    d::ScalarFunction function("cspark_nth_value",{list_type,d::LogicalType::BIGINT},type(w.value->type),nth_frame_value);function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    public_results.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(args), d::make_uniq<FrameValueData>(std::move(selected_value),std::move(raw_types))));continue;
                }
                auto select_value=[&](d::unique_ptr<d::Expression> argument){
                    auto value=make_window(w.kind==LocalValueWindowKind::First?d::ExpressionType::WINDOW_FIRST_VALUE:
                        w.kind==LocalValueWindowKind::Last?d::ExpressionType::WINDOW_LAST_VALUE:d::ExpressionType::WINDOW_NTH_VALUE, argument->GetReturnType(), nullptr, nullptr);
                    value->GetChildrenMutable().push_back(std::move(argument));value->IgnoreNullsMutable()=false;configure_frame(*value);
                    if(w.index){
                        auto index=[&](){return d::BoundCastExpression::AddCastToType(*connection_.context,expression(*w.index,children),d::LogicalType::BIGINT);};
                        d::unique_ptr<d::Expression> failure;
                        connection_.context->RunFunctionInTransaction([&]{d::vector<d::unique_ptr<d::Expression>> args;args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("argument of nth_value must be greater than zero")));d::ErrorData details;
                            failure=d::FunctionBinder(*connection_.context).BindScalarFunction("main","error",std::move(args),details,true);require(bool(failure),"NTH_VALUE error binding");});
                        auto checked=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::BIGINT);
                        checked->CaseChecksMutable().push_back({d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,index(),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0))),d::BoundCastExpression::AddCastToType(*connection_.context,std::move(failure),d::LogicalType::BIGINT)});
                        checked->ElseMutable()=index();value->GetChildrenMutable().push_back(std::move(checked));
                    }
                    for(const auto &key:node.expressions)value->PartitionsMutable().push_back(expression(key,children));
                    for(const auto &key:node.sort_keys)value->OrderByMutable().emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                        key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,window_order(key));
                    auto result=append_window(std::move(value));
                    if(empty_frame){auto checked=d::make_uniq<d::BoundCaseExpression>(result->GetReturnType());checked->CaseChecksMutable().push_back({empty_frame->Copy(),d::make_uniq<d::BoundConstantExpression>(d::Value(result->GetReturnType()))});checked->ElseMutable()=std::move(result);result=std::move(checked);}
                    return result;
                };
                if(expression_requires_acceptance(w.value)){
                    lazy_arguments=true;
                    std::map<uint32_t,Expression> columns;
                    std::function<void(const Expression &)> collect=[&](const Expression &e){
                        if(e->kind==ExpressionKind::Column){columns.emplace(e->column_id,e);return;}
                        for(const auto &child:e->children)collect(child);
                    };collect(w.value);
                    std::map<uint32_t,d::unique_ptr<d::Expression>> selected_columns;
                    for(const auto &[id,column]:columns){
                        selected_columns.emplace(id,select_value(expression(column,children)));
                    }
                    auto presence=select_value(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
                    auto missing=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
                    missing->GetChildrenMutable().push_back(std::move(presence));
                    auto result=d::make_uniq<d::BoundCaseExpression>(type(w.value->type));
                    result->CaseChecksMutable().push_back({std::move(missing),d::make_uniq<d::BoundConstantExpression>(d::Value(type(w.value->type)))});
                    result->ElseMutable()=shifted_expression(w.value,children,selected_columns);
                    const auto result_type=result->GetReturnType();d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(result));
                    d::ScalarFunction deferred("cspark_frame_value",{result_type},result_type,checked_window_result);
                    deferred.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);deferred.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    public_results.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(deferred), std::move(arguments), nullptr));
                }else public_results.push_back(select_value(expression(w.value,children)));
            }
            if(node.frame_initialization_only && node.range_frame){
                // ExecWindowAgg updates frame cursors for RANGE even when all
                // functions ignore the frame. Keep their per-key errors alive.
                lazy_arguments=true;
                for(auto &value:public_results){
                    d::vector<d::unique_ptr<d::Expression>> arguments;d::vector<d::LogicalType> types;
                    const auto result_type=value->GetReturnType();types.push_back(result_type);arguments.push_back(std::move(value));
                    const auto &frame=*node.range_frame;
                    for(bool start:{true,false}){
                        const auto &numeric=start?frame.start_offset:frame.end_offset;
                        const auto &calendar_offset=start?frame.start_calendar:frame.end_calendar;
                        const auto boundary=start?frame.start:frame.end;
                        d::unique_ptr<d::Expression> checked;
                        if(numeric)checked=range_bound(*numeric,start,boundary==LocalWindowBoundary::Following);
                        else if(calendar_offset)checked=calendar_bound(*calendar_offset,start,boundary==LocalWindowBoundary::Following);
                        if(checked){types.push_back(checked->GetReturnType());arguments.push_back(std::move(checked));}
                    }
                    d::ScalarFunction function("cspark_checked_window_result",types,result_type,checked_window_result);
                    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);function.SetErrorMode(d::FunctionErrors::CAN_THROW_RUNTIME_ERROR);
                    value=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function), std::move(arguments), nullptr);
                }
            }
            if(frame_count || lazy_arguments){
                // Strip task-private count and shifted operands before exposing the declared schema.
                d::vector<d::unique_ptr<d::Expression>> output;
                auto bindings=children[0].root->GetColumnBindings();
                for(size_t i=0;i<children[0].schema.size();++i)output.push_back(d::make_uniq<d::BoundColumnRefExpression>(type(children[0].schema[i].type),bindings[i]));
                for(auto &value:public_results)output.push_back(std::move(value));
                window->children.push_back(std::move(children[0].root));auto projection=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(output));projection->children.push_back(std::move(window));root=std::move(projection);
            }else{window->children.push_back(std::move(children[0].root));root=std::move(window);}
        } else if(node.kind==LocalNodeKind::ScalarSubquery) {
            // COUNT includes NULL rows. FIRST preserves a single NULL, and an
            // empty global aggregate produces one typed NULL. Never LIMIT 1.
            d::vector<d::unique_ptr<d::Expression>> states;
            states.push_back(bound_aggregate({LocalAggregateKind::CountStar,{}},children));
            d::unique_ptr<d::Expression> first;
            connection_.context->RunFunctionInTransaction([&]{
                auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection_.context,"system","main","first");
                d::vector<d::LogicalType> types{type(children[0].schema[0].type)};
                auto function=entry.functions.GetFunctionByArguments(*connection_.context,types);
                d::vector<d::unique_ptr<d::Expression>> args;args.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[0],children[0].root->GetColumnBindings()[0]));
                first=d::FunctionBinder(*connection_.context).BindAggregateFunction(function,std::move(args),nullptr,d::AggregateType::NON_DISTINCT);
            });
            states.push_back(std::move(first));auto index=binder_->GenerateTableIndex();
            auto aggregate=d::make_uniq<d::LogicalAggregate>(binder_->GenerateTableIndex(),index,std::move(states));aggregate->children.push_back(std::move(children[0].root));
            auto result=d::make_uniq<d::BoundCaseExpression>(type(node.schema[0].type));
            auto count=d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(index, d::ProjectionIndex(0)));
            auto more=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,std::move(count),d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
            d::unique_ptr<d::Expression> failure;
            connection_.context->RunFunctionInTransaction([&]{d::vector<d::unique_ptr<d::Expression>> args;args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("scalar subquery returned more than one row")));d::ErrorData error;
                failure=d::FunctionBinder(*connection_.context).BindScalarFunction("main","error",std::move(args),error,true);
                require(bool(failure),"scalar cardinality error binding");failure=d::BoundCastExpression::AddCastToType(*connection_.context,std::move(failure),type(node.schema[0].type));});
            result->CaseChecksMutable().push_back({std::move(more),std::move(failure)});result->ElseMutable()=d::make_uniq<d::BoundColumnRefExpression>(type(node.schema[0].type),d::ColumnBinding(index, d::ProjectionIndex(1)));
            d::vector<d::unique_ptr<d::Expression>> output;output.push_back(std::move(result));
            auto projection=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(output));projection->children.push_back(std::move(aggregate));root=std::move(projection);
        } else if(node.kind==LocalNodeKind::Aggregate || node.kind==LocalNodeKind::GroupingSets) {
            d::vector<d::unique_ptr<d::Expression>> aggregates;
            d::vector<d::unique_ptr<d::Expression>> groups;
            for (const auto &e : node.expressions) groups.push_back(expression(e, children));
            for (const auto &aggregate : node.aggregates) {
                aggregates.push_back(bound_aggregate(aggregate,children));
            }
            auto aggregate = d::make_uniq<d::LogicalAggregate>(binder_->GenerateTableIndex(), binder_->GenerateTableIndex(), std::move(aggregates));
            if(node.kind==LocalNodeKind::GroupingSets){
                aggregate->groupings_index=binder_->GenerateTableIndex();
                for(const auto &keys:node.grouping_sets){d::GroupingSet set;for(auto key:keys)set.insert(d::ProjectionIndex(key));aggregate->grouping_sets.push_back(std::move(set));}
                for(const auto &keys:node.grouping_functions){d::unsafe_vector<d::ProjectionIndex> args;for(auto key:keys)args.push_back(d::ProjectionIndex(key));aggregate->grouping_functions.push_back(std::move(args));}
            }
            aggregate->groups = std::move(groups); aggregate->children.push_back(std::move(children[0].root)); root = std::move(aggregate);
        } else throw std::invalid_argument("unsupported native operator");
        root->ResolveOperatorTypes();
        if(std::any_of(node.aggregates.begin(),node.aggregates.end(),[](const auto &a){return a.kind==LocalAggregateKind::Correlation;})){
            // PG CORR returns NULL for a singleton or a zero-variance domain.
            // v1.4.3 native CORR returns NaN; normalize only its result column,
            // after all same-spec windows have observed the same row order.
            const auto first=is_window_node(node.kind)?children[0].schema.size():node.expressions.size();
            const auto bindings=root->GetColumnBindings();
            d::vector<d::unique_ptr<d::Expression>> values;
            for(size_t i=0;i<node.schema.size();++i){
                d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(type(node.schema[i].type),bindings.at(i));
                if(i>=first && i<first+node.aggregates.size() && node.aggregates[i-first].kind==LocalAggregateKind::Correlation){
                    auto result=d::make_uniq<d::BoundCaseExpression>(d::LogicalType::DOUBLE);
                    auto nan=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,value->Copy(),d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())));
                    result->CaseChecksMutable().push_back({std::move(nan),d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::DOUBLE))});
                    result->ElseMutable()=std::move(value);value=std::move(result);
                }
                values.push_back(std::move(value));
            }
            auto project=d::make_uniq<d::LogicalProjection>(binder_->GenerateTableIndex(),std::move(values));
            project->children.push_back(std::move(root));root=std::move(project);root->ResolveOperatorTypes();
        }
        require(root->types.size() == node.schema.size(), "native root width mismatch");
        for (size_t i = 0; i < node.schema.size(); ++i) require(root->types[i] == type(node.schema[i].type), "native root type mismatch");
        return {std::move(root), node.schema};
    }
};
}
DuckDBPlan bind_local_output(LocalPlan plan, std::vector<LocalInputBinding> inputs, uint32_t output_port) {
    validate_local_plan(plan);
    require(inputs.size() == plan.inputs.size(), "input binding count");
    std::map<uint32_t, const LocalInputBinding *> ports;
    for (const auto &binding : inputs) {
        require(ports.emplace(binding.port, &binding).second && (binding.empty ? binding.locations.empty() : !binding.locations.empty()), "duplicate/empty input binding");
        for (const auto &location : binding.locations) require(!location.empty() && location.find('\0') == std::string::npos, "invalid input location");
        require(binding.ranges.empty() || binding.ranges.size() == binding.locations.size(), "range binding count mismatch");
        for (const auto &range : binding.ranges) if (range)
            require(range->begin < range->end && range->end <= uint64_t(INT64_MAX), "invalid range binding");
    }
    for (const auto &port : plan.inputs) require(ports.count(port.id), "missing input binding");
    auto output = std::find_if(plan.outputs.begin(), plan.outputs.end(), [&](const auto &o) { return o.id == output_port; });
    require(output != plan.outputs.end(), "unknown output port"); auto root = output->node;
    return {[plan = std::move(plan), inputs = std::move(inputs), root](d::Connection &connection) {
        return Adapter(connection, plan, inputs).output(root);
    }};
}
namespace {
LocalPlan rooted(const LocalPlan &plan,uint32_t root) {
    std::set<uint32_t> needed,ports;
    std::function<void(uint32_t)> visit=[&](uint32_t id) {
        if(!needed.insert(id).second)return;
        auto node=std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &n){return n.id==id;});
        if(node->kind==LocalNodeKind::Input)ports.insert(node->input_port);
        for(auto child:node->children)visit(child);
    };
    visit(root);LocalPlan result;result.version=plan.version;result.outputs={{0,root,true}};
    for(const auto &node:plan.nodes)if(needed.count(node.id))result.nodes.push_back(node);
    for(const auto &port:plan.inputs)if(ports.count(port.id))result.inputs.push_back(port);
    return result;
}
std::vector<LocalInputBinding> bound_inputs(const LocalPlan &plan,const std::vector<LocalInputBinding> &inputs) {
    std::vector<LocalInputBinding> result;
    for(const auto &port:plan.inputs) {
        auto found=std::find_if(inputs.begin(),inputs.end(),[&](const auto &in){return in.port==port.id;});
        if(found==inputs.end())throw std::invalid_argument("missing intermediate input binding");
        result.push_back(*found);
    }
    return result;
}
}
void execute_local_output(LocalPlan plan,std::vector<LocalInputBinding> inputs,uint32_t output_port,
    DuckDBExecutor &executor,const std::filesystem::path &temporary,
    const std::function<bool(duckdb_data_chunk)> &consume) {
    const auto order=validate_local_plan(plan);
    const auto output=std::find_if(plan.outputs.begin(),plan.outputs.end(),[&](const auto &o){return o.id==output_port;});
    if(output==plan.outputs.end())throw std::invalid_argument("unknown execution output");
    const auto root=output->node;
    // Only traverse the requested root; other required roots are handled by the
    // same task publication transaction in execute_task.
    auto working=rooted(plan,root);
    struct Cleanup {
        std::vector<std::filesystem::path> files;
        ~Cleanup(){for(const auto &file:files){std::error_code ignored;std::filesystem::remove(file,ignored);}}
    } cleanup;
    uint32_t next_port=0;
    for(const auto &port:plan.inputs)next_port=std::max(next_port,port.id);
    for(auto id:order) {
        auto node=std::find_if(working.nodes.begin(),working.nodes.end(),[&](const auto &n){return n.id==id;});
        if(node==working.nodes.end() || id==root)continue;
        bool checked=node->kind==LocalNodeKind::ScalarSubquery || node->kind==LocalNodeKind::Aggregate || node->kind==LocalNodeKind::GroupingSets;
        if(node->predicate)checked|=expression_requires_acceptance(*node->predicate);
        for(const auto &expression:node->expressions)checked|=expression_requires_acceptance(expression);
        if(!checked)continue;
        executor.check_stopped();
        auto prefix=rooted(working,id);const auto bindings=bound_inputs(prefix,inputs);
        const auto file=temporary/("checked-"+std::to_string(output_port)+"-"+std::to_string(id)+".parquet");
        cleanup.files.push_back(file);
        {
            ParquetOutputWriter writer(executor,node->schema,{file});
            executor.query(bind_local_output(prefix,bindings,0),[&](duckdb_data_chunk chunk){
                executor.check_stopped();writer.append(chunk);return true;
            });
            writer.finish();
        }
        if(next_port==UINT32_MAX)throw std::invalid_argument("intermediate port space exhausted");
        LocalPlanNode replacement;replacement.id=id;replacement.input_port=++next_port;replacement.schema=node->schema;
        *node=replacement;working.inputs.push_back({next_port,replacement.schema});
        inputs.push_back({next_port,{file.string()},false,{}});
        working=rooted(working,root);
    }
    executor.check_stopped();
    executor.query(bind_local_output(working,bound_inputs(working,inputs),0),consume);
    for(const auto &file:cleanup.files)
        if(!std::filesystem::remove(file))throw std::runtime_error("checked intermediate cleanup failed");
    cleanup.files.clear();
}
} // namespace cspark
