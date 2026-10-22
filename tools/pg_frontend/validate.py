"""Validate the PG export against the exact installed relation mapping."""


def validate(plan, mapping):
    FIELDS = {i: f['type'] for i, f in enumerate(mapping['fields'], 1)}
    def require(condition, message):
        if not condition:
            raise ValueError(message)
    def exact(obj, keys):
        require(isinstance(obj, dict) and set(obj) == set(keys), 'unexpected or missing fields')
    def typ(t):
        require(isinstance(t, dict), 'invalid type')
        name = t.get('name')
        require(name in {'int32','int64','boolean','text','date','numeric'}, 'unknown type')
        exact(t, ['name', 'precision', 'scale'] if name == 'numeric' else ['name'])
        if name == 'numeric':
            require(t['precision'] is None and t['scale'] is None, 'only unbounded numeric supported')
        return name
    refs = set()
    def expr(e, aggregate=False):
        require(isinstance(e, dict), 'invalid expression')
        kind = e.get('kind')
        t = typ(e.get('type'))
        if kind == 'column':
            exact(e, ['type','kind','field_id'])
            i = e['field_id']
            require(type(i) is int and i in FIELDS and FIELDS[i] == t, 'invalid field binding')
            refs.add(i)
        elif kind == 'literal':
            exact(e, ['type','kind','value'])
            require(e['value'] is None or isinstance(e['value'], str), 'invalid literal')
        elif kind in ('operator','boolean','null_test','aggregate'):
            keys = ['type','kind','name','args']
            keys += ['null_behavior'] if kind == 'operator' else []
            keys += ['ignores_nulls','empty_result'] if kind == 'aggregate' else []
            exact(e, keys)
            require(isinstance(e['args'], list), 'invalid args')
            ts = [expr(a) for a in e['args']]
            name = e['name']
            if kind == 'operator':
                require(name in ('=','>','<','>=','<=','<>') and len(ts)==2 and t=='boolean' and e['null_behavior']=='strict', 'invalid operator')
                require(ts[0]==ts[1] or set(ts)<= {'int32','int64'}, 'operator type mismatch')
            elif kind == 'boolean':
                require(name in ('and','or','not') and t=='boolean' and all(x=='boolean' for x in ts) and (len(ts)==1 if name=='not' else len(ts)>=2), 'invalid boolean')
            elif kind == 'null_test':
                require(name in ('is_null','is_not_null') and len(ts)==1 and t=='boolean', 'invalid null test')
            else:
                require(aggregate and name=='sum' and len(ts)==1 and e['ignores_nulls'] is True and e['empty_result'] is None, 'invalid aggregate')
                require((ts[0],t) in (('int32','int64'),('int64','numeric')), 'invalid sum type')
        else:
            raise ValueError('unknown expression node')
        return t
    exact(plan, ['format','version','catalog','semantics','relation'])
    require(plan['format']=='cspark-pg' and type(plan['version']) is int and plan['version']==1, 'unknown format/version')
    require(plan['catalog']=={'schema':mapping['pg_schema'],'table':mapping['pg_relation']}, 'catalog mismatch')
    require(plan['semantics']=={'null_logic':'sql_three_valued','nullable_policy':'conservative','numeric':'postgres_exact_unbounded'}, 'unknown semantics')
    r=plan['relation']; exact(r, ['kind','outputs','input'])
    require(r['kind'] in ('project','aggregate'), 'unknown relation node')
    require(isinstance(r['outputs'],list) and r['outputs'], 'invalid outputs')
    for i,o in enumerate(r['outputs'],1):
        exact(o,['output_id','nullable','name','expression'])
        require(type(o['output_id']) is int and o['output_id']==i and o['nullable'] is True and isinstance(o['name'],str), 'invalid output')
        require(r['kind']!='aggregate' or o['expression'].get('kind')=='aggregate', 'aggregate output must be SUM')
        expr(o['expression'], r['kind']=='aggregate')
    s=r['input'];exact(s,['kind','filter'])
    require(s['kind']=='scan', 'invalid scan')
    require(isinstance(s['filter'],list), 'invalid filters')
    for e in s['filter']:
        require(expr(e)=='boolean', 'filter must be boolean')
    require(refs <= set(FIELDS), 'missing dependency')
    return plan
