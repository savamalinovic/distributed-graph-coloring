import argparse
import json
import random
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
from pyspark.context import SparkContext

from GraphColoringError import GraphColoringError
from GraphInitialization import *
from GraphNode import *
from GraphSerialization import *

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
    help="Maksimalan broj iteracija po pokušaju (default: 50)")

parser.add_argument("--max-restarts", type=int, default=10,
    help="Maksimalan broj nasumičnih restarta po k (default: 50)")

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
    # uzmi samo susjedske boje koje su >= 0 (ignorisi -1/None)
    neighbor_colors = set()
    for nid in node.neighbors:
        c = color_lookup.get(nid, -1)
        if c is not None and c >= 0:
            neighbor_colors.add(c)
    # deterministicki: najmanja slobodna boja u [0..k-1]
    node.candidate_color = -1  # zasad ne moze
    for c in range(k):
        if c not in neighbor_colors:
            node.candidate_color = c
            break            
    return node

def resolve_conflict(edge, node_map):
    a = node_map.get(edge[0])
    b = node_map.get(edge[1])
    if not a or not b:
        return []

    if a.candidate_color >= 0 and a.candidate_color == b.candidate_color:
        # preferirati cvor sa vecim stepenom, ako su isti uzmi manji id
        da = len(a.neighbors)
        db = len(b.neighbors)
        keep_a = False
        keep_b = False
        
        if da > db:
            keep_a = True
        elif db > da:
            keep_b = True
        else:
            keep_a = a.node_id < b.node_id
            keep_b = not keep_a

        if keep_a:
            b.candidate_color = -1
        elif keep_b:
            a.candidate_color = -1
        else:
            if a.node_id > b.node_id:
                a.candidate_color = -1
            else:
                b.candidate_color = -1

    return [a, b]

def finalize_if_stable(node, lookup):
    # ako kandidat postoji i nijedan susjed nema istu kandidat-boju, zakljucaj je
    c = node.candidate_color
    if node.color is None and c is not None and c >= 0:
        for nid in node.neighbors:
            if lookup.get(nid, -1) == c:
                return node 
        node.color = c
    return node

def color_with_k(k, max_iters):

    rdd = graph_rdd
    edgesRDD = rdd.flatMap(create_edges).distinct().cache()

    for iteration in range(1, max_iters + 1):
        # 1) broadcast trenutnih kandidata
        color_map = dict(rdd.map(lambda n: (n.node_id, n.candidate_color)).collect())
        bc = sc.broadcast(color_map)

        # 2) dodijeli kandidate
        rdd = rdd.map(lambda n: assign_candidate_color(n, bc.value, k))

        # 3) konflikt rezolucija preko ivica
        node_map = dict(rdd.map(lambda n: (n.node_id, n)).collect())
        node_map_bc = sc.broadcast(node_map)

        # 4) update samo za promijenjene, ostale ostaju iste

        updatedNodesRDD = edgesRDD.flatMap(lambda e: resolve_conflict(e, node_map_bc.value))
        updById  = updatedNodesRDD.map(lambda n: (n.node_id, n))
        
        def pick_node(n1, n2):
            if n1.candidate_color == -1:
                return n1
            if n2.candidate_color == -1:
                return n2
            return n1

        rdd = updById.reduceByKey(pick_node).map(lambda kv: kv[1])


        # 5) zakljucaj stabilne boje
        cand_map = dict(rdd.map(lambda n: (n.node_id, n.candidate_color)).collect())
        cand_bc = sc.broadcast(cand_map)
        rdd = rdd.map(lambda n: finalize_if_stable(n, cand_bc.value))

        # 6) provjera zavrsetka
        uncolored = rdd.filter(lambda n: n.color is None).count()
        total = rdd.count()
        print(f"[k={k}] Iteration {iteration}: Uncolored {uncolored}/{total}")
        if uncolored == 0:
            return True, rdd

    return False, rdd


# nema smisla pokusavati k=1 ako graf ima vise od 1 cvora
node_count = graph_rdd.count()
k_min = 1 if node_count <= 1 else 2
if k_min == 2:
    print("Skacem k=1 jer graf ima više od 1 čvora.")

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
        for nid in node.neighbors:
            if lookup.get(nid, None) == myc:
                return False
        return True

    valid_nodes = distinctRDD.filter(is_color_valid).map(lambda n: n.node_id).collect()
    if len(valid_nodes) != len(final_result):
        raise GraphColoringError("Nevažeće bojenje: neki susjedi dijele boju.")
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
    write_json_to_file(serialize_graph(graph))
    print(f"Graph saved to {args.graph_output}")


sc.stop()
