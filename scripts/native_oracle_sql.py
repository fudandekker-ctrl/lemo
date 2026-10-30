"""Spell explicit frontend COUNT/REGR_COUNT mappings for the pinned SQL oracle."""
import re
from decimal import Decimal


def native_numeric_sql(sql):
    # PG numeric_out gives the Binder a fixed decimal lexeme even when the
    # user's NUMERIC literal used exponent notation. DuckDB's SQL lexer would
    # otherwise classify the original exponent token as DOUBLE.
    tokens=re.compile(r"'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|(?P<number>(?<![\w.])(?:\d+(?:\.\d*)?|\.\d+)[eE][+-]?\d+(?![\w.]))")
    def replace(match):
        if match.group('number') is None:return match[0]
        value=format(Decimal(match['number']),'f')
        return value if '.' in value else value+'.'
    return tokens.sub(replace,sql)


def _arguments(sql, opening):
    depth=1;quote=None;start=opening+1;parts=[];at=start
    while at<len(sql):
        char=sql[at]
        if quote:
            if char==quote:
                if at+1<len(sql) and sql[at+1]==quote:at+=2;continue
                quote=None
        elif char in ("'",'"'):quote=char
        elif char=='(':depth+=1
        elif char==')':
            depth-=1
            if not depth:return parts+[sql[start:at].strip()],at+1
        elif char==',' and depth==1:parts.append(sql[start:at].strip());start=at+1
        at+=1
    raise AssertionError(('unbalanced oracle SQL',sql))


def native_count_sql(sql):
    # DuckDB has no COUNT(a,b) spelling. The frontend explicitly maps it to
    # complete non-NULL argument tuples; evaluation order remains DuckDB's.
    result=[];at=0
    while match:=re.search(r'\b(?:REGR_COUNT|COUNT)\s*\(',sql[at:],re.IGNORECASE):
        begin=at+match.start();opening=at+match.end()-1
        arguments,end=_arguments(sql,opening)
        result.append(sql[at:begin])
        if len(arguments)<2:result.append(sql[begin:end]);at=end;continue
        distinct=arguments[0].upper().startswith('DISTINCT ')
        if distinct:arguments[0]=arguments[0][len('DISTINCT '):].strip()
        present=['('+argument+') IS NOT NULL' for argument in arguments]
        following=re.match(r'\s*FILTER\s*\(',sql[end:],re.IGNORECASE)
        if following:
            filters,filter_end=_arguments(sql,end+following.end()-1)
            assert len(filters)==1 and filters[0].upper().startswith('WHERE '),filters
            present.insert(0,'('+filters[0][len('WHERE '):]+')');end=filter_end
        value='DISTINCT struct_pack('+','.join('v'+str(i)+':='+argument for i,argument in enumerate(arguments))+')' if distinct else '*'
        result.append('COUNT('+value+') FILTER (WHERE '+' AND '.join(present)+')');at=end
    result.append(sql[at:])
    return ''.join(result)


def prepared_definition(sql):
    match=re.match(r'\s*PREPARE\s+([a-z_][a-z_0-9]*)\s*',sql,re.IGNORECASE)
    if not match:return None
    at=match.end();types=[]
    if sql[at:at+1]=='(':types,at=_arguments(sql,at)
    body=re.match(r'\s*AS\s+(.+)\Z',sql[at:],re.IGNORECASE|re.DOTALL)
    assert body,('prepared oracle definition',sql)
    return match[1].lower(),types,body[1]


def prepared_reference(sql,definitions):
    match=re.match(r'\s*EXECUTE\s+([a-z_][a-z_0-9]*)\s*',sql,re.IGNORECASE)
    if not match:return sql
    types,body=definitions[match[1].lower()];arguments=[]
    if sql[match.end():match.end()+1]=='(':arguments,_=_arguments(sql,match.end())
    assert len(types)==len(arguments),('prepared oracle arity',sql,types,arguments)
    for index in range(len(types),0,-1):
        body=re.sub(r'\$'+str(index)+r'\b',lambda _: 'CAST('+arguments[index-1]+' AS '+types[index-1]+')',body)
    return body
