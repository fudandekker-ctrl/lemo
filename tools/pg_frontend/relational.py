"""Checked PG relational Plan/Expr export -> owned public BoundPlan v3."""
from adapt import TYPES, quoted


def adapt_relational(plan, bindings):
    if plan.get('format') != 'cspark-pg' or plan.get('version') != 3:
        raise ValueError('expected relational PG export')
    sources = plan['sources']
    if len(sources) != 2 or [s['relation_id'] for s in sources] != [1, 2]:
        raise ValueError('invalid relational source identities')
    maps = {}
    lines = ['CSPARK_BOUND_PLAN 3', 'semantics 1', 'relations 2']
    for source in sources:
        binding = bindings[source['table']]
        mapping = binding['mapping']
        if source['schema'] != mapping['pg_schema'] or source['table'] != mapping['pg_relation']:
            raise ValueError('stale PG relation mapping')
        maps[source['relation_id']] = mapping['fields']
        lines.append('relation '+str(source['relation_id'])+' '+quoted(binding.get('source', source['table']))+' '+quoted(source['alias']))
        snapshot = binding['snapshot']
        if snapshot:
            lines.append('snapshot 1 '+quoted(snapshot['table_id'])+' '+str(snapshot['catalog_revision'])+' '+
                         quoted(snapshot['metadata_uri'])+' '+str(snapshot['snapshot_id']))
        else:
            lines.append('snapshot 0')
        lines.append('schema '+str(len(mapping['fields'])))
        for f in mapping['fields']:
            lines.append('field '+str(f['field_id'])+' '+quoted(f['name'])+' '+typ(TYPES[f['type']])+' '+str(int(f['nullable'])))

    def expression(e):
        kind, name = e['kind'], e['type']['name']
        t = TYPES.get(name)
        children, relation, column, qualifier, value, integer = [], 0, 0, '', '', 0
        if kind == 'column':
            relation = e['relation_id']
            slot = e['field_id']
            if relation not in maps or type(slot) is not int or not 1 <= slot <= len(maps[relation]):
                raise ValueError('invalid PG column slot')
            f = maps[relation][slot-1]
            if name != f['type']:
                raise ValueError('PG column type mismatch')
            k, column, qualifier, value, nullable = 0, f['field_id'], 'l' if relation == 1 else 'r', f['name'], f['nullable']
        elif kind == 'literal':
            value = e['value']
            nullable = value is None
            if nullable: k, value = 2, ''
            elif name in ('int32', 'int64'): k, integer, value = 1, int(value), ''
            elif name == 'date': k = 9
            else: raise ValueError('unsupported relational literal')
        else:
            children = [expression(c) for c in e.get('args', [])]
            nullable = any(c[2] for c in children)
            if kind == 'operator' and e['name'] in ('=', '<>', '<', '>', '<=', '>=') and len(children) == 2:
                k, value = 3, e['name']
                if name != 'boolean' or e.get('null_behavior') != 'strict':
                    raise ValueError('unsupported comparison semantics')
                if children[0][1] != children[1][1]:
                    numeric = {0:19, 5:10}
                    if any(c[1][0] not in numeric for c in children): raise ValueError('mixed comparison types')
                    common = (1, max(numeric[c[1][0]] for c in children), 0)
                    children = [(10,common,c[2],0,0,'','',0,[c]) for c in children]
            elif kind == 'boolean' and e['name'] in ('and','or') and len(children) >= 2:
                k = 4 if e['name'] == 'and' else 5
            elif kind == 'null_test' and len(children) == 1 and e['name'] in ('is_null','is_not_null'):
                k, nullable = (6 if e['name'] == 'is_null' else 7), False
            else: raise ValueError('unsupported relational expression')
        if t is None: raise ValueError('unsupported relational type')
        return k,t,nullable,relation,column,qualifier,value,integer,children

    def emit(e):
        k,t,n,r,c,q,v,i,children = e
        lines.append('expression '+str(k)+' '+typ(t)+' '+str(int(n))+' '+str(r)+' '+str(c)+' '+quoted(q)+' '+quoted(v)+' '+str(i)+' '+str(len(children)))
        for child in children: emit(child)

    query = plan['relation']
    input = query['input']
    if input['kind'] != 'inner_join': raise ValueError('expected planned inner Join')
    lines.append('join'); emit(expression(input['condition']))
    filters = input['filter']
    lines.append('filter '+str(int(bool(filters))))
    if filters:
        predicates = [expression(f) for f in filters]
        emit(predicates[0] if len(predicates) == 1 else (4,(2,0,0),any(p[2] for p in predicates),0,0,'','',0,predicates))
    lines.append('group '+str(int(query['group'] is not None)))
    if query['group'] is not None: emit(expression(query['group']))
    outputs = query['outputs']
    lines.append('projections '+str(len(outputs)))
    fields = []
    for i, output in enumerate(outputs,1):
        e = output['expression']
        function, argument = 0, None
        if e['kind'] == 'aggregate':
            function = {'sum':1,'count':2,'count_star':2,'min':3,'max':4}.get(e['name'])
            if function is None: raise ValueError('unsupported Join aggregate')
            args = e['args']
            if len(args) != (0 if e['name'] == 'count_star' else 1): raise ValueError('aggregate arity')
            argument = expression(args[0]) if args else None
            if argument and argument[0] != 0: raise ValueError('aggregate requires source column')
            t = (1,38,0) if function == 1 else (0,0,0) if function == 2 else argument[1]
            nullable = function != 2
            if e.get('ignores_nulls') != (e['name'] != 'count_star') or e.get('empty_result') != (0 if function == 2 else None):
                raise ValueError('unsupported aggregate NULL/empty semantics')
            expected = 'int64' if function == 2 or (function == 1 and argument[1][0] == 5) else 'numeric' if function == 1 else args[0]['type']['name']
            if e['type']['name'] != expected:
                raise ValueError('unexpected PG aggregate result type')
            if function == 1 and argument[1][0] not in (0,5): raise ValueError('SUM input type')
        else:
            argument = expression(e)
            if argument[0] != 0: raise ValueError('projection requires column')
            t, nullable = argument[1:3]
        lines.append('projection '+quoted(output['name'])+' '+str(function)+' '+str(int(argument is not None)))
        if argument is not None: emit(argument)
        fields.append('field '+str(i)+' '+quoted(output['name'])+' '+typ(t)+' '+str(int(nullable)))
    lines += ['schema '+str(len(fields)), *fields, 'end']
    return '\n'.join(lines)+'\n'


def typ(t):
    return ' '.join(str(v) for v in t)
