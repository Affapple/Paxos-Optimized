from types import ModuleType


def describe_architecture(sc: ModuleType) -> list[str]:
    """The scenario's call graph as ASCII art, left to right: clients, then each
    group drawn as NAME[replicas] one column after the groups that call it.

                            /-->G[2]--\\
        clients x1--->F[3]--+         +-->J[2]
                            \\-->H[2]--/
    """
    spec = sc.WORKLOAD["clients"]
    exposed = [g for g, s in sc.GROUPS.items() if s["role"] == "exposed"]
    per_group = spec if isinstance(spec, dict) else {exposed[0]: spec}
    root = f"clients x{sum(per_group.values())}"
    called = {c for down in sc.TOPOLOGY.values() for c in down}
    out = {root: list(per_group)}
    for g in sc.GROUPS:
        out[g] = list(sc.TOPOLOGY.get(g, []))
    # groups nobody calls and no client sends to would be missing: hang them off the root
    out[root] += [g for g in sc.GROUPS if g not in called and g not in per_group]
    labels = {
        root: root,
        **{g: f"{g}[{len(s['nodes'])}]" for g, s in sc.GROUPS.items()},
    }

    # Columns: a group goes one column right of its furthest caller.
    col = {root: 0}
    order = [root]  # topological, callers first
    pending = {g: sum(g in d for d in out.values()) for g in out}
    for n in order:
        for c in out[n]:
            col[c] = max(col.get(c, 0), col[n] + 1)
            pending[c] -= 1
            if pending[c] == 0:
                order.append(c)
    # A call that skips columns passes through a blank waypoint in each one between.
    edges = []
    for n in order:
        for c in out[n]:
            prev = n
            for k in range(col[n] + 1, col[c]):
                way = f"~{n}>{c}@{k}"
                col[way], labels[way] = k, ""
                edges.append((prev, way))
                prev = way
            edges.append((prev, c))
    kids = {n: [] for n in col}
    parents = {n: [] for n in col}
    for a, b in edges:
        kids[a].append(b)
        parents[b].append(a)

    # Rows: lay out the tree of first callers, a parent level with the middle of its
    # children; then put each group nobody calls on the middle row of its callers.
    first = {}
    for a, b in edges:
        first.setdefault(b, a)
    row, slot = {}, [0]

    def place(n: str) -> None:
        mine = [k for k in kids[n] if first.get(k) == n]
        for k in mine:
            place(k)
        if mine:
            row[n] = (row[mine[0]] + row[mine[-1]]) // 2
        else:
            row[n], slot[0] = slot[0], slot[0] + 2

    place(root)
    for n in col:
        if not kids[n] and len(parents[n]) > 1:
            ys = sorted(row[p] for p in parents[n])
            want = (ys[0] + ys[-1]) // 2
            taken = {row[m] for m in col if m != n and col[m] in (col[n], col[n] - 1)}
            if want not in taken - {row[p] for p in parents[n]}:
                row[n] = want

    # Character cells: the directions a line leaves each cell in (U D L R).
    cells: dict = {}
    ends: set = set()  # cells where a line starts, stops or turns

    def hline(y: int, x0: int, x1: int) -> None:
        for x in range(x0, x1 + 1):
            d = cells.setdefault((y, x), set())
            if x > x0:
                d.add("L")
            if x < x1:
                d.add("R")
        ends.update({(y, x0), (y, x1)})

    def vline(x: int, y0: int, y1: int) -> None:
        y0, y1 = min(y0, y1), max(y0, y1)
        for y in range(y0, y1 + 1):
            d = cells.setdefault((y, x), set())
            if y > y0:
                d.add("U")
            if y < y1:
                d.add("D")
        ends.update({(y0, x), (y1, x)})

    def lanes(spans: dict) -> dict:
        """Give each vertical span the leftmost lane it does not overlap in."""
        used: list[list] = []
        lane = {}
        for key, (lo, hi) in sorted(spans.items(), key=lambda kv: kv[1]):
            i = next(
                (i for i, l in enumerate(used) if all(hi < a or lo > b for a, b in l)),
                len(used),
            )
            if i == len(used):
                used.append([])
            used[i].append((lo, hi))
            lane[key] = i
        return lane

    arrows = set()
    x = 0
    for c in range(max(col.values()) + 1):
        layer = [n for n in col if col[n] == c]
        for n in layer:
            for i, ch in enumerate(labels[n]):
                cells[(row[n], x + i)] = ch
        width = max(len(labels[n]) for n in layer)
        for n in layer:  # waypoints: a straight line across the column
            if not labels[n]:
                hline(row[n], x - 1, x + width + 1)
        out_edges = [(a, b) for a, b in edges if col[a] == c]
        if not out_edges:
            break
        # A caller with several calls fans out on its own lane; a call into a group
        # with several callers but from a caller with one call joins that group's lane.
        fans_out = {a for a, _ in out_edges if len(kids[a]) > 1}
        fans_in = {b for _, b in out_edges if len(parents[b]) > 1}
        via = {}
        for a, b in out_edges:
            if a in fans_out:
                via[(a, b)] = ("src", a)
            elif b in fans_in:
                via[(a, b)] = ("dst", b)
            elif row[a] != row[b]:
                via[(a, b)] = ("src", a)
        spans = {}
        for (a, b), key in via.items():
            ys = [row[a], row[b]] + list(spans.get(key, ()))
            spans[key] = (min(ys), max(ys))
        src = lanes({k: v for k, v in spans.items() if k[0] == "src"})
        dst = lanes({k: v for k, v in spans.items() if k[0] == "dst"})
        start = x + width + 2
        n_src = max(src.values(), default=-1) + 1
        n_dst = max(dst.values(), default=-1) + 1
        lane_x = {k: start + 2 * i for k, i in src.items()}
        lane_x.update({k: start + 2 * n_src + 2 * i for k, i in dst.items()})
        nxt = start + 2 * (n_src + n_dst) + 2
        for a, b in out_edges:
            begin = x + len(labels[a]) if labels[a] else x + width + 1
            stop = nxt - 1 if labels[b] else nxt
            if (a, b) in via:
                lx = lane_x[via[(a, b)]]
                hline(row[a], begin, lx)
                if row[a] != row[b]:
                    vline(lx, row[a], row[b])
                hline(row[b], lx, stop)
            else:
                hline(row[a], begin, stop)
            if labels[b]:
                arrows.add((row[b], stop))
        x = nxt

    glyph = {
        frozenset("LR"): "-",
        frozenset("L"): "-",
        frozenset("R"): "-",
        frozenset("UD"): "|",
        frozenset("U"): "|",
        frozenset("D"): "|",
        frozenset("LD"): "\\",
        frozenset("UR"): "\\",
        frozenset("LU"): "/",
        frozenset("DR"): "/",
    }
    grid: dict = {}
    for (y, cx), d in cells.items():
        if isinstance(d, str):
            grid[(y, cx)] = d
        elif (y, cx) in arrows:
            grid[(y, cx)] = ">"
        elif len(d) == 4 and (y, cx) not in ends:
            grid[(y, cx)] = "|"  # two lines crossing, not joining
        else:
            grid[(y, cx)] = glyph.get(frozenset(d), "+")
    top = min(y for y, _ in grid)
    bottom = max(y for y, _ in grid)
    lines = []
    for y in range(top, bottom + 1):
        xs = [cx for yy, cx in grid if yy == y]
        lines.append(
            "".join(grid.get((y, cx), " ") for cx in range(max(xs, default=-1) + 1))
        )
    return lines
