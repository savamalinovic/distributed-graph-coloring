# Distributed Graph Coloring with PySpark

A Python demo of vertex coloring with Apache Spark RDDs. A valid coloring assigns a color to every vertex of an undirected graph so that adjacent vertices have different colors. The heuristic tries to use a small palette.

## Quick Start

Tested on Linux with OpenJDK 21.0.13.1, Python 3.12.3, and PySpark 4.0.4. Make sure Java is on your PATH or set `JAVA_HOME` to its installation directory.

```bash
git clone https://github.com/savamalinovic/distributed-graph-coloring.git
cd distributed-graph-coloring
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python sparkTest.py --input-file test.json --max-iters 5 --max-restarts 1
```

The bundled graph has eight vertices. The console summary includes these lines.

```text
Number of distinct color values: 3
Najmanji nađeni broj boja (heuristički, descending): k = 3
Valid coloring ✔
```

The input is a JSON list with a `node_id`, a `color` (typically `null`), and a `neighbors` list of vertex IDs for each vertex. List each undirected edge at both endpoints. The run writes `graph.json` and `coloring_result.txt`. The text file lists the color count and each vertex ID with its assigned color. Use `--graph-output` and `--coloring-output` to choose other paths.

To generate and color a small random graph, run the command below. The edges and coloring can vary between runs.

```bash
python sparkTest.py --size 4 --max-degree 3 --max-restarts 1
```

## How the heuristic works

1. Start with a palette of `k = Δ + 1` colors, where `Δ` is the maximum vertex degree.
2. In each round, every uncolored vertex proposes the smallest color absent from its already colored neighbors. If adjacent vertices propose the same color, the higher-degree vertex takes priority. The smaller vertex ID breaks a tie. Vertices with surviving proposals commit their colors.
3. Start from an uncolored graph with a smaller palette after each success. If an attempt runs out of rounds and exhausts the configured retries, report the last successful palette, if any. The retry runs use the same deterministic rules, so one attempt per palette is enough for the demo.

`k` is the palette size and an upper bound on the number of colors in a successful attempt. The distinct count reports how many colors the result actually uses. The iteration limit can stop even the initial `Δ + 1` attempt. The search provides no guarantee of finding the graph's minimum coloring.

## Spark execution and validation

Spark runs as `local[3]` with three execution threads on one machine. The driver loads or generates the graph in memory and parallelizes its vertices. RDD operations calculate degree statistics, build distinct undirected edges, propose colors, detect conflicts, join conflict flags back to the vertices, and count vertices still uncolored.

Each round collects the committed color map and a map of complete vertex records with their proposals on the driver, then broadcasts both snapshots to workers. The full vertex map includes adjacency lists. The final vertex records are also collected for console and file output. Driver memory and data transfer limit the size of graph this implementation can handle.

For validation, the driver broadcasts the final vertex-to-color map. An RDD filter checks that every vertex has a color and that every listed neighbor exists and has a different color. The program compares the passing count with the original vertex count before reporting a valid coloring.
