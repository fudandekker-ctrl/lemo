"""One-to-one matching for typed result bags with non-transitive tolerances."""


def match_rows(actual, expected, compatible):
    # Greedy pairing (even cancelling equal rows) can strand later rows.
    # Find an augmenting path iteratively, without building a dense graph.
    if len(actual) != len(expected):
        return False
    matched = [None] * len(expected)
    paired = [None] * len(actual)
    for origin in range(len(actual)):
        queue, seen_left, parent = [origin], {origin}, {}
        endpoint = None
        for current in queue:
            for target, candidate in enumerate(expected):
                if target in parent:
                    continue
                if not compatible(actual[current], candidate):
                    continue
                parent[target] = current
                previous = matched[target]
                if previous is None:
                    endpoint = target
                    break
                if previous not in seen_left:
                    seen_left.add(previous)
                    queue.append(previous)
            if endpoint is not None:
                break
        if endpoint is None:
            return False
        while endpoint is not None:
            current = parent[endpoint]
            previous = paired[current]
            matched[endpoint], paired[current] = current, endpoint
            endpoint = previous
    return True
