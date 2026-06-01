# Distributed Graph Coloring with PySpark RDD

This project implements a distributed graph coloring algorithm using the Apache Spark RDD API in Python.

Graph coloring is the process of assigning colors to graph nodes so that no two connected nodes have the same color. The goal is to find a valid coloring while using as few colors as possible.

## Project Overview

The application generates or loads an undirected, unweighted graph and colors it in a distributed way using Spark RDD transformations and actions.

The algorithm starts by trying to color the graph with `max_degree + 1` colors and then attempts to reduce the number of colors in order to find the minimum valid coloring.

## Features

* Graph representation using a custom `Node` class
* Random graph generation based on:

  * number of nodes
  * maximum node degree
* Distributed graph coloring using Spark RDD API
* Validation of coloring results with Spark
* Average node degree calculation
* JSON serialization and deserialization of graphs
* CLI interface for running the program
* Execution time tracking

## Technologies Used

* Python
* Apache Spark
* PySpark RDD API
* JSON
* argparse

## Algorithm

The coloring process works iteratively:

1. Initialize all nodes as uncolored.
2. For each uncolored node, collect colors used by its neighbors.
3. Choose a candidate color that is not used by neighboring nodes.
4. Apply the color only if it does not create conflicts.
5. Repeat until all nodes are colored or coloring fails.

If no valid candidate color can be selected for a node, the algorithm stops and reports that coloring was not successful for the given number of colors.

## Usage

Example usage:

```bash
python main.py --nodes 100 --max-degree 5 --output-graph graph.json --output-result result.json
```

Or using an existing graph file:

```bash
python main.py --input graph.json --output-result result.json
```

## Output

The program can produce:

* a serialized graph in JSON format
* a coloring result file
* validation information
* execution time statistics

## Notes

All graph processing is implemented using the Spark RDD API. The project avoids local graph processing after collecting data and keeps the main computation distributed.
