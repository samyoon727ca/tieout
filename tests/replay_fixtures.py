"""A fixture-only oracle. Enumerate physical copies before each predicate."""
from collections import defaultdict


def enumerate_copies(pair):
    dead, live = defaultdict(list), []
    for fact, (customer, key, _, _, _, eligible) in enumerate(pair.facts):
        gates = [(i, flag) for i, (k, ok, flag, _) in enumerate(pair.gates)
                 if ok and key is not None and k == key]
        if not gates and pair.new.gate_mode == "inner":
            dead[0].append((fact,))
            continue
        competitors = [(i, c.priority) for i, c in enumerate(pair.candidates)
                       if customer is not None and c.customer == customer and c.eligible]
        priorities = [p for _, p in competitors if p is not None]
        if not priorities or (pair.new.descending and len(priorities) < len(competitors)):
            best = None
        else:
            best = max(priorities) if pair.new.descending else min(priorities)
        winner = next((i for i, p in competitors if p == best), None)
        for gate, flag in gates or [(None, None)]:
            if winner is None and pair.old.descending:
                dead[1].append((fact, gate))
                continue
            path = (fact, gate, winner)
            if not eligible:
                dead[2].append(path)
            elif flag is not None:
                dead[3].append(path)
            else:
                live.append(path)
    return dead, live
