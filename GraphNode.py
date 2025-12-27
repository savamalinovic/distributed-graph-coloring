import random

class GraphNode:
    def __init__(self, node_id, color=None, candidate_color=None):
        self.node_id = node_id
        self.neighbors = []  # Lista susjednih cvorova (cuvamo reference na objekte)
        self.color = color
        self.candidate_color = candidate_color
        self.coloring_possibility = True
    
    def add_neighbor(self, neighbor_id):
        if neighbor_id not in self.neighbors:
            self.neighbors.append(neighbor_id)
    
    def __repr__(self):
        neighbor_ids = [n for n in self.neighbors]
        return f"GraphNode(ID={self.node_id}, Color={self.color}, Neighbors={neighbor_ids})"
    
    def to_dict(self):
        return {
            "node_id": self.node_id,
            "color": self.color,
            "neighbors": [n for n in self.neighbors]
        }

    def from_dict(data, all_nodes):
        node = GraphNode(data["node_id"], data["color"])
        all_nodes[node.node_id] = node
        return node

