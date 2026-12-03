"""RDF/JSON output (https://www.w3.org/TR/rdf-json/): IRIs, blank nodes and literals with
their datatype or language tag (RML-IO RMLTTC0004e).

    python -m unittest discover -s tests
"""

import unittest

import rdflib
from rdfizer.functions import generate_rdfjson

XSD = rdflib.XSD


class RDFJSON(unittest.TestCase):
    def test_terms(self):
        g = rdflib.Graph()
        s, p, b = rdflib.URIRef("http://example.org/0"), rdflib.URIRef("http://example.org/p"), rdflib.BNode("x")
        g.add((s, p, rdflib.URIRef("http://example.org/1")))
        g.add((s, p, rdflib.Literal("33", datatype=XSD.integer)))
        g.add((s, p, rdflib.Literal("Monica Geller")))
        g.add((s, p, rdflib.Literal("chat", lang="fr")))
        g.add((s, p, b))
        g.add((b, p, rdflib.Literal("y")))
        data = generate_rdfjson(g)
        objects = data["http://example.org/0"]["http://example.org/p"]
        self.assertEqual(5, len(objects))
        self.assertIn({"type": "uri", "value": "http://example.org/1"}, objects)
        self.assertIn({"type": "literal", "value": "33",
                       "datatype": "http://www.w3.org/2001/XMLSchema#integer"}, objects)
        self.assertIn({"type": "literal", "value": "Monica Geller"}, objects)
        self.assertIn({"type": "literal", "value": "chat", "lang": "fr"}, objects)
        self.assertIn({"type": "bnode", "value": "_:x"}, objects)
        self.assertEqual([{"type": "literal", "value": "y"}], data["_:x"]["http://example.org/p"])


if __name__ == "__main__":
    unittest.main()
