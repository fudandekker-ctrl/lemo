#include "cspark/protocol/local_plan.hpp"
#include "cspark/common/wire_text.hpp"
#include <iomanip>
#include <sstream>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("local plan wire: ") + message);
}
void type(std::ostream &out, DataType t) { out << unsigned(t.kind) << ' ' << t.precision << ' ' << t.scale; }
void schema(std::ostream &out, const Schema &fields) {
    out << "schema " << fields.size() << '\n';
    for (const auto &f : fields) {
        out << "field " << f.id << ' ' << std::quoted(f.name) << ' '; type(out, f.type); out << ' ' << f.nullable << '\n';
    }
}
void expression(std::ostream &out, const Expression &e, unsigned depth=0) {
    require(e && depth<64 && e->children.size()<=10000 && e->name.size()<=16384 && e->qualifier.empty(),"expression dimensions");
    require(unsigned(e->kind)<=unsigned(ExpressionKind::Last),"expression kind");
    type_sql(e->type);
    out << "expression " << unsigned(e->kind) << ' '; type(out, e->type);
    out << ' ' << e->nullable << ' ' << e->relation_id << ' ' << e->column_id << ' ' << std::quoted(e->name)
        << ' ' << e->integer << ' ' << e->children.size() << '\n';
    for (const auto &child : e->children) expression(out, child, depth+1);
}
void calendar_tree(std::ostream &out,const LocalCalendarOffset &value,unsigned depth=0) {
    require(depth<64 && value.arguments.size()<=2,"calendar expression dimensions");
    out<<"calendar_tree "<<value.operation<<' '<<value.months<<' '<<value.days<<' '<<value.micros<<' '<<value.infinity<<' '<<value.arguments.size()<<' '<<bool(value.factor)<<'\n';
    if(value.factor)expression(out,*value.factor);
    for(const auto &child:value.arguments)calendar_tree(out,child,depth+1);
}
struct Reader {
    std::istringstream in;
    uint64_t entries = 0;
    explicit Reader(const std::string &text) : in(text) {}
    std::string token() { std::string s; require(bool(in >> s), "truncated payload"); return s; }
    void tag(const char *expected) { require(token() == expected, "unexpected field"); }
    uint32_t number(uint32_t max = UINT32_MAX) { return wire_text::integer(token(), max); }
    int64_t signed_number() {
        auto value=token();int64_t number=0;auto parsed=std::from_chars(value.data(),value.data()+value.size(),number);
        require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"invalid signed integer");return number;
    }
    uint32_t count() { auto n = number(10000); entries += n; require(entries <= 100000, "entry limit"); return n; }
    std::string text() { auto s = wire_text::quoted(in); require(s.size() <= 16384, "string limit"); return s; }
    DataType type() {
        DataType t{static_cast<TypeKind>(number(unsigned(TypeKind::Last))), number(38), number(38)};
        type_sql(t); return t;
    }
    Schema schema() {
        tag("schema"); auto n = count(); Schema result;
        for (uint32_t i = 0; i < n; ++i) {
            tag("field"); auto id = number(); auto name = text(); auto t = type(); auto nullable = number(1);
            result.push_back({id, name, t, bool(nullable)});
        }
        validate_schema(result); return result;
    }
    LocalCalendarOffset calendar_tree(unsigned depth=0) {
        require(depth<64 && ++entries<=100000,"calendar expression limit");
        tag("calendar_tree");LocalCalendarOffset value;value.operation=number(6);
        auto months=signed_number(),days=signed_number();require(months>=INT32_MIN && months<=INT32_MAX && days>=INT32_MIN && days<=INT32_MAX,"calendar component range");
        value.months=int32_t(months);value.days=int32_t(days);value.micros=signed_number();auto infinity=signed_number();require(infinity>=-1 && infinity<=1,"calendar infinity");value.infinity=int32_t(infinity);
        auto children=count();require(children<=2,"calendar expression arity");if(number(1))value.factor=expression();
        for(uint32_t i=0;i<children;++i)value.arguments.push_back(calendar_tree(depth+1));return value;
    }
    Expression expression(unsigned depth = 0) {
        require(depth < 64 && ++entries <= 100000, "expression limit");
        tag("expression"); auto kind = static_cast<ExpressionKind>(number(unsigned(ExpressionKind::Last)));
        auto t = type(); bool nullable = number(1); auto relation = number(); auto column = number(); auto name = text();
        auto integer_text = token(); int64_t integer = 0;
        auto parsed = std::from_chars(integer_text.data(), integer_text.data() + integer_text.size(), integer);
        require(parsed.ec == std::errc{} && parsed.ptr == integer_text.data() + integer_text.size(), "invalid signed integer");
        auto n = count(); std::vector<Expression> children;
        for (uint32_t i = 0; i < n; ++i) children.push_back(expression(depth + 1));
        return std::make_shared<const BoundExpression>(BoundExpression{kind, t, nullable, relation, column, {}, name, integer, std::move(children)});
    }
};
}
std::string encode_plan_expression(const Expression &value) {
    std::ostringstream out; expression(out,value);
    auto wire=out.str(); (void)decode_plan_expression(wire); return wire;
}
Expression decode_plan_expression(const std::string &text) {
    require(!text.empty() && text.size()<=8*1024*1024 && text.find('\0')==std::string::npos,"expression payload limit/NUL");
    Reader reader(text); auto value=reader.expression(); wire_text::finish(reader.in); return value;
}
static std::string encode_local_plan_impl(const LocalPlan &plan, bool compile_only) {
    if(!compile_only)validate_local_plan(plan);
    std::ostringstream out;
    out << "CSPARK_LOCAL_PLAN " << plan.version << "\ninputs " << plan.inputs.size() << '\n';
    for (const auto &input : plan.inputs) { out << "input " << input.id << '\n'; schema(out, input.schema); }
    out << "nodes " << plan.nodes.size() << '\n';
    for (const auto &node : plan.nodes) {
        out << "node " << node.id << ' ' << unsigned(node.kind) << ' ' << node.input_port << ' ' << node.children.size();
        for (auto child : node.children) out << ' ' << child;
        out << '\n'; schema(out, node.schema);
        out << "predicate " << bool(node.predicate) << '\n'; if (node.predicate) expression(out, *node.predicate);
        out << "expressions " << node.expressions.size() << '\n';
        for (const auto &e : node.expressions) expression(out, e);
        out << "aggregates " << node.aggregates.size() << '\n';
        for (const auto &a : node.aggregates) {
            out << "aggregate " << unsigned(a.kind) << ' ' << bool(a.argument);
            if(plan.version>=3)out << ' ' << a.distinct;
            out << '\n';
            if (a.argument) expression(out, *a.argument);
            if(plan.version>=31){out<<"arguments "<<a.arguments.size()<<'\n';for(const auto &arg:a.arguments)expression(out,arg);}
        }
        if(plan.version>=12){
            for(const auto *lists:{&node.grouping_sets,&node.grouping_functions}){out<<"grouping "<<lists->size()<<'\n';for(const auto &keys:*lists){out<<keys.size();for(auto key:keys)out<<' '<<key;out<<'\n';}}
        }
        if(plan.version>=18){out<<"rankings "<<node.window_rankings.size();for(auto kind:node.window_rankings)out<<' '<<unsigned(kind);out<<'\n';}
        if(plan.version>=19){out<<"rows_frame "<<bool(node.rows_frame);if(node.rows_frame){const auto &f=*node.rows_frame;out<<' '<<unsigned(f.start)<<' '<<unsigned(f.end)<<' '<<f.start_offset<<' '<<f.end_offset;if(plan.version>=48)out<<' '<<f.groups;}out<<'\n';}
        if(plan.version>=55){out<<"range_frame "<<bool(node.range_frame);if(node.range_frame){const auto &f=*node.range_frame;out<<' '<<unsigned(f.start)<<' '<<unsigned(f.end)<<' '<<bool(f.start_offset)<<' '<<bool(f.end_offset)<<'\n';if(f.start_offset)expression(out,*f.start_offset);if(f.end_offset)expression(out,*f.end_offset);}else out<<'\n';}
        if(plan.version>=59){for(const auto &offset:{node.range_frame?node.range_frame->start_calendar:std::optional<LocalCalendarOffset>{},node.range_frame?node.range_frame->end_calendar:std::optional<LocalCalendarOffset>{}}){
            out<<"calendar_offset "<<bool(offset);if(offset)out<<' '<<offset->months<<' '<<offset->days<<' '<<offset->micros<<' '<<offset->infinity;out<<'\n';
        }}
        if(plan.version>=64){for(const auto &offset:{node.range_frame?node.range_frame->start_calendar:std::optional<LocalCalendarOffset>{},node.range_frame?node.range_frame->end_calendar:std::optional<LocalCalendarOffset>{}}){
            out<<"calendar_expression "<<bool(offset)<<'\n';if(offset)calendar_tree(out,*offset);
        }}
        if(plan.version>=65){out<<"frame_initialization_only "<<node.frame_initialization_only<<'\n';
            for(const auto &value:{node.rows_frame?node.rows_frame->start_expression:std::optional<Expression>{},node.rows_frame?node.rows_frame->end_expression:std::optional<Expression>{}}){
                out<<"row_offset_expression "<<bool(value)<<'\n';if(value)expression(out,*value);
            }
        }
        if(plan.version>=66)out<<"mark_true_only "<<node.mark_true_only<<'\n';
        if(plan.version>=48)out<<"window_exclusion "<<unsigned(node.window_exclusion)<<'\n';
        if(plan.version>=45){out<<"offset_windows "<<node.window_offsets.size()<<'\n';for(const auto &w:node.window_offsets){out<<w.lead<<'\n';expression(out,w.value);expression(out,w.offset);expression(out,w.default_value);}}
        if(plan.version>=49){out<<"window_values "<<node.window_values.size()<<'\n';for(const auto &w:node.window_values){out<<unsigned(w.kind)<<' '<<bool(w.index)<<'\n';expression(out,w.value);if(w.index)expression(out,*w.index);}}
        if(plan.version>=2) {
            out<<"sort "<<node.sort_keys.size()<<'\n';
            for(const auto &key:node.sort_keys){out<<key.descending<<' '<<key.nulls_first<<'\n';expression(out,key.expression);}
            out<<"limit "<<bool(node.limit)<<' '<<node.limit.value_or(0)<<' '<<node.offset<<'\n';
        }
    }
    out << "outputs " << plan.outputs.size() << '\n';
    for (const auto &output : plan.outputs) out << "output " << output.id << ' ' << output.node << ' ' << output.required << '\n';
    auto result = out.str(); if(compile_only)decode_compile_local_plan(result);else decode_local_plan(result); return result;
}
static LocalPlan decode_local_plan_impl(const std::string &text, bool compile_only) {
    require(!text.empty() && text.size() <= 8 * 1024 * 1024 && text.find('\0') == std::string::npos, "payload limit/NUL");
    Reader r(text); r.tag("CSPARK_LOCAL_PLAN"); LocalPlan plan; plan.version = r.number(70);
    require(plan.version >= 1 && plan.version <= 70, "unsupported version");
    r.tag("inputs"); auto n = r.count();
    for (uint32_t i = 0; i < n; ++i) { r.tag("input"); auto id = r.number(); plan.inputs.push_back({id, r.schema()}); }
    r.tag("nodes"); n = r.count();
    for (uint32_t i = 0; i < n; ++i) {
        r.tag("node"); LocalPlanNode node;
        node.id = r.number(); node.kind = static_cast<LocalNodeKind>(r.number(unsigned(plan.version>=63?LocalNodeKind::IntegerSeries:plan.version>=52?LocalNodeKind::Values:plan.version>=46?LocalNodeKind::WindowCumeDist:plan.version>=39?LocalNodeKind::PartitionSort:plan.version>=35?LocalNodeKind::Empty:plan.version>=24?LocalNodeKind::LocalTopK:plan.version>=15?LocalNodeKind::LeftMarkJoin:plan.version>=14?LocalNodeKind::LeftSemiJoin:plan.version>=13?LocalNodeKind::ScalarSubquery:plan.version>=12?LocalNodeKind::GroupingSets:plan.version>=11?LocalNodeKind::WindowRowNumber:plan.version>=10?LocalNodeKind::WindowRange:plan.version>=9?LocalNodeKind::WindowRank:plan.version>=7?LocalNodeKind::WindowAggregate:plan.version>=6?LocalNodeKind::ExceptAll:plan.version>=5?LocalNodeKind::RightAntiJoin:plan.version>=4?LocalNodeKind::NestedLoopJoin:LocalNodeKind::Limit)));
        node.input_port = r.number(); auto children = r.count();
        for (uint32_t j = 0; j < children; ++j) node.children.push_back(r.number());
        node.schema = r.schema(); r.tag("predicate"); if (r.number(1)) node.predicate = r.expression();
        r.tag("expressions"); auto expressions = r.count();
        for (uint32_t j = 0; j < expressions; ++j) node.expressions.push_back(r.expression());
        r.tag("aggregates"); auto aggregates = r.count();
        for (uint32_t j = 0; j < aggregates; ++j) {
            r.tag("aggregate"); LocalAggregate a; a.kind = static_cast<LocalAggregateKind>(r.number(unsigned(plan.version>=37?LocalAggregateKind::RegressionAvgY:plan.version>=34?LocalAggregateKind::Correlation:plan.version>=33?LocalAggregateKind::CovariancePop:plan.version>=23?LocalAggregateKind::StddevPop:plan.version>=4?LocalAggregateKind::Average:plan.version>=3?LocalAggregateKind::StddevSamp:LocalAggregateKind::Max)));
            const bool argument=r.number(1);if(plan.version>=3)a.distinct=r.number(1);
            if (argument) a.argument = r.expression();
            if(plan.version>=31){r.tag("arguments");auto count=r.count();for(uint32_t k=0;k<count;++k)a.arguments.push_back(r.expression());}
            node.aggregates.push_back(std::move(a));
        }
        if(plan.version>=12){
            for(auto *lists:{&node.grouping_sets,&node.grouping_functions}){r.tag("grouping");auto count=r.count();for(uint32_t k=0;k<count;++k){std::vector<uint32_t> keys;auto n=r.count();for(uint32_t j=0;j<n;++j)keys.push_back(r.number());lists->push_back(std::move(keys));}}
        }
        if(plan.version>=18){r.tag("rankings");auto count=r.count();for(uint32_t k=0;k<count;++k)node.window_rankings.push_back(static_cast<LocalNodeKind>(r.number(unsigned(plan.version>=63?LocalNodeKind::IntegerSeries:plan.version>=52?LocalNodeKind::Values:plan.version>=46?LocalNodeKind::WindowCumeDist:LocalNodeKind::LeftMarkJoin))));}
        if(plan.version>=19){r.tag("rows_frame");if(r.number(1)){LocalRowsFrame f;f.start=static_cast<LocalWindowBoundary>(r.number(4));f.end=static_cast<LocalWindowBoundary>(r.number(4));f.start_offset=wire_text::integer(r.token(),INT64_MAX);f.end_offset=wire_text::integer(r.token(),INT64_MAX);if(plan.version>=48)f.groups=r.number(1);node.rows_frame=f;}}
        if(plan.version>=55){r.tag("range_frame");if(r.number(1)){LocalRangeFrame f;f.start=static_cast<LocalWindowBoundary>(r.number(4));f.end=static_cast<LocalWindowBoundary>(r.number(4));bool start=r.number(1),end=r.number(1);if(start)f.start_offset=r.expression();if(end)f.end_offset=r.expression();node.range_frame=std::move(f);}}
        if(plan.version>=59){for(unsigned side=0;side<2;++side){r.tag("calendar_offset");if(r.number(1)){
            require(bool(node.range_frame),"calendar offset without RANGE frame");LocalCalendarOffset offset;
            auto months=r.signed_number(),days=r.signed_number();require(months>=INT32_MIN && months<=INT32_MAX && days>=INT32_MIN && days<=INT32_MAX,"calendar component range");
            offset.months=int32_t(months);offset.days=int32_t(days);offset.micros=r.signed_number();auto infinity=r.signed_number();require(infinity>=-1 && infinity<=1,"calendar infinity");offset.infinity=int32_t(infinity);
            (side?node.range_frame->end_calendar:node.range_frame->start_calendar)=offset;
        }}}
        if(plan.version>=64){for(unsigned side=0;side<2;++side){r.tag("calendar_expression");if(r.number(1)){
            require(bool(node.range_frame),"calendar expression without RANGE frame");auto &offset=side?node.range_frame->end_calendar:node.range_frame->start_calendar;
            require(bool(offset),"calendar expression without offset");auto value=r.calendar_tree();
            require(value.months==offset->months && value.days==offset->days && value.micros==offset->micros && value.infinity==offset->infinity,"calendar expression header mismatch");offset=std::move(value);
        }else require(!node.range_frame || !(side?node.range_frame->end_calendar:node.range_frame->start_calendar),"missing calendar expression");}}
        if(plan.version>=65){r.tag("frame_initialization_only");node.frame_initialization_only=r.number(1);
            for(unsigned side=0;side<2;++side){r.tag("row_offset_expression");if(r.number(1)){
                require(bool(node.rows_frame),"row offset expression without ROWS frame");
                (side?node.rows_frame->end_expression:node.rows_frame->start_expression)=r.expression();
            }}
        }
        if(plan.version>=66){r.tag("mark_true_only");node.mark_true_only=r.number(1);}
        if(plan.version>=48){r.tag("window_exclusion");node.window_exclusion=static_cast<LocalWindowExclusion>(r.number(3));}
        if(plan.version>=45){r.tag("offset_windows");auto count=r.count();for(uint32_t k=0;k<count;++k){LocalOffsetWindow w;w.lead=r.number(1);w.value=r.expression();w.offset=r.expression();w.default_value=r.expression();node.window_offsets.push_back(std::move(w));}}
        if(plan.version>=49){r.tag("window_values");auto count=r.count();for(uint32_t k=0;k<count;++k){LocalValueWindow w;w.kind=static_cast<LocalValueWindowKind>(r.number(plan.version>=54?3:2));bool indexed=r.number(1);w.value=r.expression();if(indexed)w.index=r.expression();node.window_values.push_back(std::move(w));}}
        if(plan.version>=2) {
            r.tag("sort");auto keys=r.count();
            for(uint32_t k=0;k<keys;++k){bool desc=r.number(1),nulls=r.number(1);node.sort_keys.push_back({r.expression(),desc,nulls});}
            r.tag("limit");bool present=r.number(1);
            auto count=wire_text::integer(r.token(),INT64_MAX);if(present)node.limit=count;else require(!count,"unused limit value");
            node.offset=wire_text::integer(r.token(),INT64_MAX);
        }
        plan.nodes.push_back(std::move(node));
    }
    r.tag("outputs"); n = r.count();
    for (uint32_t i = 0; i < n; ++i) {
        r.tag("output"); auto id = r.number(); auto node = r.number(); bool required = r.number(1);
        plan.outputs.push_back({id, node, required});
    }
    wire_text::finish(r.in); if(!compile_only)validate_local_plan(plan); return plan;
}
std::string encode_compile_local_plan(const LocalPlan &plan) {return encode_local_plan_impl(plan,true);}
LocalPlan decode_compile_local_plan(const std::string &text) {return decode_local_plan_impl(text,true);}
std::string encode_local_plan(const LocalPlan &plan) {return encode_local_plan_impl(plan,false);}
LocalPlan decode_local_plan(const std::string &text) {return decode_local_plan_impl(text,false);}
} // namespace cspark
