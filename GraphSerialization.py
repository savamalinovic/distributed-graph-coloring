
# Serijalizacija: Lista objekata u JSON string
import json
from GraphNode import GraphNode


def serialize_graph(nodes):
    nodes_data = [node.to_dict() for node in nodes]
    
    # Vracamo JSON string sa indentacijom za lepu formatiranost
    return json.dumps(nodes_data, indent=4)


# Deserijalizacija: JSON string u listu objekata
def deserialize_graph(filename):
    with open(filename, 'r') as file:
        nodes_data = json.load(file)  # Citanje podataka iz JSON fajla
    
    nodes_dict = {}
    nodes = []
    
    # Kreiranje objekata GraphNode na osnovu procitanih podataka
    for data in nodes_data:
        node = GraphNode.from_dict(data, nodes_dict)
        nodes.append(node)
    
    # Dodavanje susjeda (kroz dvosmjerno povezivanje)
    for data in nodes_data:
        node = nodes_dict[data["node_id"]]
        for neighbor_id in data["neighbors"]:
            node.add_neighbor(neighbor_id)
    
    return nodes

