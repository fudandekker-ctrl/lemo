"""Resolve only top-level ORDER BY keys with unambiguous result positions."""


def order_keys(node, names, orders):
    keys = []
    selected = node.get('select_list', [])
    aligned = len(selected) == len(names) and not any(s.get('type') == 'STAR' for s in selected)
    for order in orders:
        expression = order['expression']
        indices = set()
        if expression.get('type') == 'COLUMN_REF':
            columns = [v.casefold() for v in expression['column_names']]
            if len(columns) == 1:
                indices.update(i for i, name in enumerate(names) if name.casefold() == columns[0])
            if aligned:
                # An aliased direct column can still be ordered by its source
                # name. Never guess the table of a qualified hidden key.
                for i, item in enumerate(selected):
                    if item.get('type') != 'COLUMN_REF':
                        continue
                    source = [v.casefold() for v in item['column_names']]
                    if source == columns or (len(columns) == 1 and source[-1] == columns[0]):
                        indices.add(i)
        elif expression.get('type') == 'VALUE_CONSTANT':
            value = expression.get('value', {}).get('value')
            if type(value) is int and 1 <= value <= len(names):
                indices.add(value - 1)
        if len(indices) != 1:
            return None
        keys.append(indices.pop())
    return keys
