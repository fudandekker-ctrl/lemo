"""Validate PG aggregate exports and translate slots to public aggregation v2."""
import json
import re
from adapt import quoted, TYPES


def validate_pg_aggregation(plan, mapping):
    fields = {i:f['type'] for i,f in enumerate(mapping['fields'],1)}
    seen = 0
    def require(ok, message):
        if not ok: raise ValueError('PG aggregation: '+message)
    def exact(obj, keys):
        require(isinstance(obj,dict) and set(obj)==set(keys),'unexpected fields')
    def typ(t):
        require(isinstance(t,dict),'invalid type')
        name=t.get('name')
        require(name in set(TYPES)|{'numeric'},'unknown type')
        exact(t,['name','precision','scale'] if name=='numeric' else ['name'])
        if name=='numeric': require(t['precision'] is None and t['scale'] is None,'bounded PG numeric unsupported')
        return name
    def expression(e, aggregates=False, group_only=False, depth=0):
        nonlocal seen
        seen+=1
        require(depth<64 and seen<=10000,'expression limit')
        require(isinstance(e,dict),'invalid expression')
        kind=e.get('kind'); t=typ(e.get('type'))
        if kind=='column':
            exact(e,['kind','type','field_id'])
            i=e['field_id']; require(type(i) is int and fields.get(i)==t,'source field binding')
            if group_only: require(group is not None and i==group['field_id'],'ungrouped source reference')
        elif kind=='literal':
            exact(e,['kind','type','value'])
            require(e['value'] is None or isinstance(e['value'],str),'literal value')
        elif kind=='aggregate':
            exact(e,['kind','type','name','args','ignores_nulls','empty_result'])
            require(aggregates and isinstance(e['args'],list),'aggregate context')
            name=e['name']; require(name in ('sum','count','count_star','min','max'),'unknown aggregate')
            require(len(e['args'])==(0 if name=='count_star' else 1),'aggregate arity')
            require(e['ignores_nulls'] is (name!='count_star'),'aggregate NULL policy')
            require((type(e['empty_result']) is int and e['empty_result']==0) if name.startswith('count') else e['empty_result'] is None,'aggregate empty result')
            ts=[expression(a,False,False,depth+1) for a in e['args']]
            require(not ts or e['args'][0]['kind']=='column','aggregate requires column')
            if name=='sum': require((ts[0],t) in (('int32','int64'),('int64','numeric')),'SUM type')
            elif name.startswith('count'): require(t=='int64','COUNT type')
            else: require(ts[0]==t and t in ('int32','int64','text','date'),'MIN/MAX type')
        elif kind=='numeric_widen':
            exact(e,['kind','type','args'])
            require(t=='numeric' and isinstance(e['args'],list) and len(e['args'])==1,'invalid numeric widening')
            require(expression(e['args'][0],aggregates,group_only,depth+1) in ('int32','int64'),'widening input')
        elif kind in ('operator','boolean','null_test'):
            exact(e,['kind','type','name','args']+(['null_behavior'] if kind=='operator' else []))
            require(isinstance(e['args'],list),'args')
            ts=[expression(a,aggregates,group_only,depth+1) for a in e['args']]
            require(t=='boolean','predicate type')
            if kind=='operator':
                require(e['name'] in ('=','<>','<','<=','>','>=') and len(ts)==2 and e['null_behavior']=='strict','operator')
                require(set(ts)<= {'int32','int64','numeric'} or ts==['boolean','boolean'] or ts==['date','date'],'comparison semantics')
            elif kind=='boolean': require(e['name'] in ('and','or') and len(ts)>=2 and set(ts)=={'boolean'},'boolean')
            else: require(e['name'] in ('is_null','is_not_null') and len(ts)==1,'null test')
        else: require(False,'unsupported expression')
        return t
    exact(plan,['format','version','catalog','semantics','relation'])
    require(plan['format']=='cspark-pg' and type(plan['version']) is int and plan['version']==2,'format/version')
    require(plan['catalog']=={'schema':mapping['pg_schema'],'table':mapping['pg_relation']},'Catalog identity')
    require(plan['semantics']=={'null_logic':'sql_three_valued','nullable_policy':'conservative','numeric':'postgres_exact_unbounded'},'semantics')
    r=plan['relation'];exact(r,['kind','group','having','outputs','input'])
    require(r['kind']=='aggregate','root kind')
    group=r['group']
    if group is not None:
        require(isinstance(group,dict) and group.get('kind')=='column','group requires source column')
        expression(group)
    require(isinstance(r['outputs'],list) and 0<len(r['outputs'])<=10000,'outputs')
    for i,o in enumerate(r['outputs'],1):
        exact(o,['output_id','nullable','name','expression'])
        require(type(o['output_id']) is int and o['output_id']==i and o['nullable'] is True and isinstance(o['name'],str),'output identity')
        require(o['expression'].get('kind') in ('aggregate','column'),'output expression')
        expression(o['expression'],True,True)
    exact(r['input'],['kind','filter']); require(r['input']['kind']=='scan' and isinstance(r['input']['filter'],list),'input')
    for e in r['input']['filter']: require(expression(e)=='boolean','WHERE type')
    require(isinstance(r['having'],list),'HAVING list')
    for e in r['having']: require(expression(e,True,True)=='boolean','HAVING type')
    return plan


def adapt_aggregation(plan, source, snapshot, mapping):
    validate_pg_aggregation(plan,mapping)
    r=plan['relation']; fields=mapping['fields']; group=r['group']
    lines=['CSPARK_BOUND_PLAN 2','semantics 1','source '+quoted(source)]
    if snapshot is None: lines.append('snapshot 0')
    else:
        if set(snapshot)!={'table_id','catalog_revision','metadata_uri','snapshot_id'} or not snapshot['table_id'] or not snapshot['metadata_uri']:
            raise ValueError('invalid snapshot binding')
        for key in ('catalog_revision','snapshot_id'):
            if type(snapshot[key]) is not int or not (0 if key=='snapshot_id' else 1)<=snapshot[key]<=2**63-1:
                raise ValueError('invalid snapshot identity')
        lines.append('snapshot 1 '+quoted(snapshot['table_id'])+' '+str(snapshot['catalog_revision'])+' '+quoted(snapshot['metadata_uri'])+' '+str(snapshot['snapshot_id']))
    def typ(name): return '1 38 0' if name=='numeric' else ' '.join(map(str,TYPES[name]))
    def field(slot,name,t,nullable): lines.append('field '+str(slot)+' '+quoted(name)+' '+typ(t)+' '+str(int(nullable)))
    def expr(e):
        kind,t,i,value,args=e
        lines.append('expr '+kind+' '+typ(t)+' '+str(i)+' '+quoted(value)+' '+str(len(args)))
        for a in args: expr(a)
    def column(slot,t): return ('column',t,slot,'',[])
    aggregate_list=[]; signatures={}
    group_type=group['type']['name'] if group else None
    group_nullable=fields[group['field_id']-1]['nullable'] if group else None
    def transform(e,result=False):
        kind=e['kind']; t=e['type']['name']
        if kind=='aggregate':
            key=json.dumps(e,sort_keys=True,separators=(',',':'))
            if key not in signatures:
                slot=len(aggregate_list)+(2 if group else 1)
                adopted='numeric' if e['name']=='sum' else 'int64' if e['name'].startswith('count') else t
                nullable=not e['name'].startswith('count')
                signatures[key]=(slot,adopted,nullable)
                argument=transform(e['args'][0]) if e['args'] else None
                aggregate_list.append((slot,'__agg'+str(len(aggregate_list)),adopted,nullable,e['name'],argument))
            slot,adopted,_=signatures[key]
            return column(slot,adopted)
        if kind=='column':
            f=fields[e['field_id']-1]
            return column(1,group_type) if result else column(f['field_id'],t)
        if kind=='numeric_widen': return transform(e['args'][0],result)
        if kind=='literal':
            value=e['value']
            if value is None: return ('null',t,0,'',[])
            if t in ('int32','int64'): return ('integer',t,0,value,[])
            if t=='date': return ('date',t,0,value,[])
            if t=='numeric':
                if not re.fullmatch(r'-?\d+(?:\.0+)?',value): raise ValueError('fractional/nonfinite HAVING numeric unsupported')
                value=str(int(value.split('.')[0]))
                if len(value.lstrip('-'))>38: raise ValueError('HAVING decimal exceeds 38 digits')
                return ('decimal',t,0,value,[])
            raise ValueError('unsupported literal semantics')
        name='compare' if kind=='operator' else e['name']
        return (name,t,0,e['name'] if kind=='operator' else '',[transform(a,result) for a in e['args']])
    filters=[transform(e) for e in r['input']['filter']]
    output_exprs=[transform(o['expression'],True) for o in r['outputs']]
    having=[transform(e,True) for e in r['having']]
    if not aggregate_list: raise ValueError('aggregation requires aggregate state')
    lines.append('schema '+str(len(fields)))
    for f in fields: field(f['field_id'],f['name'],f['type'],f['nullable'] if snapshot else True)
    lines += ['nodes '+str(3 if filters else 2),'node 1 scan 0','outputs 0']
    if filters:
        lines.append('node 2 filter 1');expr(filters[0] if len(filters)==1 else ('and','boolean',0,'',filters));lines.append('outputs 0')
    lines.append('node '+str(3 if filters else 2)+' aggregate '+str(2 if filters else 1))
    lines.append('group '+str(int(group is not None)))
    if group:
        # Local Parquet registrations deliberately keep conservative nullability.
        group_nullable=group_nullable if snapshot else True
        field(1,'__group_result',group_type,group_nullable);expr(transform(group))
    lines.append('aggregates '+str(len(aggregate_list)))
    for slot,name,t,nullable,function,argument in aggregate_list:
        lines.append('aggregate '+function);field(slot,name,t,nullable)
        lines.append('argument '+str(int(argument is not None)))
        if argument: expr(argument)
    lines.append('having '+str(int(bool(having))))
    if having: expr(having[0] if len(having)==1 else ('and','boolean',0,'',having))
    lines.append('outputs '+str(len(output_exprs)))
    for o,e in zip(r['outputs'],output_exprs):
        nullable=group_nullable if group and e[2]==1 else next(a[3] for a in aggregate_list if a[0]==e[2])
        field(o['output_id'],o['name'],e[1],nullable);expr(e)
    lines.append('end')
    return '\n'.join(lines)+'\n'
