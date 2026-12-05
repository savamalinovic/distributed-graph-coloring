from GraphNode import *
import random

def has_path(node1, node2, visited, nodes):
    # Ako je cvor vec posjecen, vratimo False
    if node1 in visited:
        return False
    visited.add(node1)
    
    # Ako su cvorovi isti, znaci da je vec povezan
    if node1 == node2:
        return True

    # Rekurzivno provjeravamo susjede
    for neighbor in node2.neighbors:
        if has_path(nodes[neighbor], node2, visited, nodes):
            return True
    return False

# Funkcija koja generise neusmjereni graf bez petlji
def generate_graph(num_nodes, max_degree):
    nodes = [GraphNode(i) for i in range(num_nodes)]  # Kreiranje cvorova sa ID-jevima od 0 do num_nodes-1
    edges = set()  # Set za pracenje vec stvorenih veza

    for node in nodes:
        counter=0
        limit=random.randint(1, max_degree)

        while counter < limit:  # Dok cvor ne dostigne maksimalni stepen
            counter+=1
            # Izbor slucajnog susjeda
            potential_neighbor = random.choice(nodes)
            
            # Provjera da li susjed nije sam cvor
            if potential_neighbor != node:
                # Provjera da li vec postoji veza izmedju njih (ne bi smjeli biti povezani)
                
                visited = set()
                if not has_path(node, potential_neighbor, visited, nodes):
                    node.add_neighbor(potential_neighbor.node_id)
                    potential_neighbor.add_neighbor(node.node_id)  # Neusmjereni graf
                    edges.add((node.node_id, potential_neighbor.node_id))  # Dodavanje veze u skup
            if len(node.neighbors) >= max_degree:  # Ako je dostignut maksimalni stepen, izadji iz petlje
                break

    return nodes


# Funkcija za ispis grafa (radi lakseg prikaza)
def print_graph(nodes):
    for node in nodes:
        print(f"Node {node.node_id} (Color: {node.color}) has neighbors: {[n for n in node.neighbors]}\n")

# Testiranje funkcionalnosti
def write_json_to_file(json_data, filename="test.json"):
    with open(filename, 'w', encoding="utf-8") as f:
        f.write(json_data)
