import argparse
from pyspark.conf import SparkConf
from pyspark.context import SparkContext

from GraphColoringError import GraphColoringError
from GraphInitialization import generate_graph, print_graph, write_json_to_file
from GraphSerialization import deserialize_graph, serialize_graph

# ---------------- CLI konfiguracija ----------------

parser = argparse.ArgumentParser(description="CLI tool za bojenje grafa")

parser.add_argument("--input-file", type=str,
    help="Putanja do grafa (ako nije unesena bice kreiran novi graf)")

parser.add_argument("--size", type=int, default=8,
    help="Velicina grafa (default: 8)")

parser.add_argument("--max-degree", type=int, default=4,
    help="Maksimalan stepen grafa (default: 4)")

parser.add_argument("--graph-output", type=str, default="graph.json",
    help="Fajl za cuvanje serijalizovanog grafa (default: graph.json)")

parser.add_argument("--coloring-output", type=str, default="coloring_result.txt",
    help="Fajl za cuvanje rezultata bojenja (default: coloring_result.txt)")

parser.add_argument("--max-iters", type=int, default=10,
    help="Maksimalan broj iteracija po pokušaju (default: 10)")

parser.add_argument("--max-restarts", type=int, default=10,
    help="Maksimalan broj pokušaja po k (default: 10)")

args = parser.parse_args()

# -------------- Spark init --------------

conf = SparkConf().setAppName("graphColoring").setMaster("local[3]").set("spark.ui.port", "4040")
sc = SparkContext(conf=conf)

# -------------- Graph init --------------

if args.input_file:
    graph = deserialize_graph(args.input_file)
elif args.size and args.max_degree:
    graph = generate_graph(args.size, args.max_degree)
else:
    print("Kreiram difoltno graf sa 8 čvorova i maks stepenom 4.")
    graph = generate_graph(8, 4)

print_graph(graph)

# helper: svaki restart pocinje od neobojenih cvorova

def make_rdd():
    def reset_node(node):
        node.candidate_color = -1
        node.color = None
        node.coloring_possibility = True
        return node
    return sc.parallelize(graph).map(reset_node)

# statistika
graph_rdd = make_rdd()
average_neighbors = graph_rdd.aggregate(
    (0, 0),
    lambda a, b: (a[0] + len(b.neighbors), a[1] + 1),
    lambda a, p: (a[0] + p[0], a[1] + p[1])
)
print("Prosječan stepen čvora je: {:.2f}".format(average_neighbors[0] / max(1, average_neighbors[1])))

# gornja granica (Δ + 1)
max_neighbors = graph_rdd.map(lambda node: len(node.neighbors)).max()
UB = max_neighbors + 1
print(f"Početni k = Δ+1 = {UB}")



# -------------- Heuristika bojenja --------------

def create_edges(node):
    # nedvosmislene, neusmjerene ivice
    return [(min(node.node_id, n), max(node.node_id, n)) for n in set(node.neighbors)]

def assign_candidate_color(node, color_lookup, k):
    if node.color is not None:
        node.candidate_color = -1
        return node

    neighbor_colors = {color_lookup.get(nid) for nid in node.neighbors}
    # deterministicki: najmanja slobodna boja u [0..k-1]
    node.candidate_color = -1  # zasad ne moze
    for c in range(k):
        if c not in neighbor_colors:
            node.candidate_color = c
            break            
    return node

def resolve_conflict(edge, node_map):
    a, b = (node_map.get(node_id) for node_id in edge)
    if a is None or b is None or a.candidate_color < 0 or a.candidate_color != b.candidate_color:
        return []

    # The lower degree loses. On a tie, the higher node ID loses.
    loser = min((a, b), key=lambda n: (len(n.neighbors), -n.node_id))
    return [(loser.node_id, True)]


def commit_candidate(entry):
    _, (node, lost_conflict) = entry
    if lost_conflict:
        node.candidate_color = -1
    if node.candidate_color >= 0:
        node.color = node.candidate_color
    return node

def color_with_k(k, max_iters):

    rdd = graph_rdd

    for iteration in range(1, max_iters + 1):
        # 1) broadcast committed colors
        color_map = rdd.map(lambda n: (n.node_id, n.color)).collectAsMap()
        bc = sc.broadcast(color_map)

        # 2) dodijeli kandidate
        rdd = rdd.map(lambda n: assign_candidate_color(n, bc.value, k))

        # 3) konflikt rezolucija preko ivica
        node_map = dict(rdd.map(lambda n: (n.node_id, n)).collect())
        node_map_bc = sc.broadcast(node_map)

        # 4) Commit surviving candidates and retain every vertex, including isolates.
        conflicts = edgesRDD.flatMap(lambda e: resolve_conflict(e, node_map_bc.value)).distinct()
        rdd = rdd.keyBy(lambda n: n.node_id).leftOuterJoin(
            conflicts, numPartitions=sc.defaultParallelism
        ).map(commit_candidate)

        # 5) provjera zavrsetka
        uncolored = rdd.filter(lambda n: n.color is None).count()
        print(f"[k={k}] Iteration {iteration}: Uncolored {uncolored}/{node_count}")
        if uncolored == 0:
            return True, rdd

    return False, rdd


edgesRDD = graph_rdd.flatMap(create_edges).distinct().cache()
node_count = graph_rdd.count()
k_min = 1 if max_neighbors == 0 else 2

last_success_k = None
last_success_rdd = None

for k in range(UB, k_min - 1, -1):  # od Δ+1 nanize do k_min (1 ili 2)
    print(f"== Pokušavam sa {k} boja ==")
    success = False
    for r in range(1, args.max_restarts + 1):
        print(f"  Restart {r}/{args.max_restarts}")
        ok, rdd = color_with_k(k, args.max_iters)
        if ok:
            success = True
            last_success_k = k
            last_success_rdd = rdd
            print(f"  ✔ Uspjelo sa k={k} (restart {r})")
            break
    if not success:
        print(f"✖ Ne uspijevam sa k={k} nakon {args.max_restarts} restarta — zaustavljam se.")
        break

# -------------- Rezultati i validacija --------------

if last_success_rdd is not None:
    pairRDD = last_success_rdd.map(lambda n: (n.node_id, n))
    distinctRDD = pairRDD.reduceByKey(lambda a, b: a).map(lambda p: p[1])

    final_result = distinctRDD.collect()
    for node in final_result:
        print(f"Node {node.node_id} has color {node.color}")

    # broj boja stvarno iskoristenih
    distinct_count = distinctRDD.map(lambda n: n.color).distinct().count()
    print("Number of distinct color values:", distinct_count)

    # Heuristicki minimalan prema descendingu: ako smo stali na fail za k, onda je best = prethodni success
    print(f"Najmanji nađeni broj boja (heuristički, descending): k = {last_success_k}")

    # Validacija: susjedi razlicitih boja
    color_lookup = distinctRDD.map(lambda n: (n.node_id, n.color)).collectAsMap()
    color_broadcast = sc.broadcast(color_lookup)

    def is_color_valid(node):
        lookup = color_broadcast.value
        myc = node.color
        return myc is not None and all(
            nid in lookup and lookup[nid] != myc for nid in node.neighbors
        )

    valid_count = distinctRDD.filter(is_color_valid).count()
    if valid_count != node_count:
        raise GraphColoringError("Nevažeće bojenje: čvor nedostaje ili susjedi dijele boju.")
    else:
        print("Valid coloring ✔")

    # upisi rezultat u fajl
    if args.coloring_output:
        with open(args.coloring_output, "w", encoding="utf-8") as f:
            f.write(f"Colors used (distinct in solution): {distinct_count}\n")
            f.write(f"k_found_descending: {last_success_k}\n")
            for n in sorted(final_result, key=lambda x: x.node_id):
                f.write(f"{n.node_id}\t{n.color}\n")
        print(f"Coloring results saved to {args.coloring_output}")

else:
    print("Nisam uspio obojiti ni sa k = Δ+1. Povećaj --max-restarts ili --max-iters i probaj opet.")


# ponovo snimi graf (ako treba)
if args.graph_output:
    write_json_to_file(serialize_graph(graph), args.graph_output)
    print(f"Graph saved to {args.graph_output}")


sc.stop()
