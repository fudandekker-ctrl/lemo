def order_keys(node,names,orders):
 keys=[];selected=node.get('select_list',[])
 for order in orders:
  expression=order['expression'];indices=[]
  if expression.get('type')=='COLUMN_REF':
   columns=[v.casefold() for v in expression['column_names']]
   if len(columns)>1:
    indices=[i for i,s in enumerate(selected) if s.get('type')=='COLUMN_REF' and [v.casefold() for v in s['column_names']]==columns]
   else:
    indices=[i for i,n in enumerate(names) if n.casefold()==columns[-1]]
   if not indices:
    indices=[i for i,s in enumerate(selected) if s.get('type')=='COLUMN_REF' and s['column_names'][-1].casefold()==columns[-1] and (len(columns)==1 or len(s['column_names'])==1)]
  elif expression.get('type')=='VALUE_CONSTANT':
   value=expression.get('value',{}).get('value');indices=[value-1] if isinstance(value,int) and 1<=value<=len(names) else []
  if len(indices)!=1:return None
  keys.append(indices[0])
 return keys
