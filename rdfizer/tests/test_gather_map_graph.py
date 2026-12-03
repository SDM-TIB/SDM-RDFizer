"""A predicate-object map without a graph map: since the graph of such a map is no longer
recorded (issue #128), its lookup must not fail. A gather map of RML-CC on JSON data stopped
with a KeyError on its predicate (RMLTC-CC-0001-List and 27 other cases of the RML-CC test
cases).

    python -m unittest discover -s tests
"""

import json
import os
import tempfile
import unittest

import rdflib
from rdfizer import semantify

MAPPING = """@prefix rml: <http://w3id.org/rml/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix ex: <http://example.com/ns#> .

<http://example.com/base#TM> a rml:TriplesMap ;
  rml:logicalSource [
    rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.json" ] ;
    rml:referenceFormulation rml:JSONPath ;
    rml:iterator "$.*" ] ;
  rml:subjectMap [ rml:template "http://example.com/e/{$.id}" ] ;
  rml:predicateObjectMap [
    rml:predicate ex:with ;
    rml:objectMap [ rml:gather ( [ rml:reference "$.values.*" ] ) ; rml:gatherAs rdf:List ] ] .
"""

DATA = [{"id": "a", "values": ["1", "2", "3"]}, {"id": "b", "values": ["4", "5"]}]
EX = rdflib.Namespace("http://example.com/ns#")


def run(mapping, files):
    d = tempfile.mkdtemp()
    for name, content in files.items():
        with open(os.path.join(d, name), "w") as f:
            f.write(content)
    with open(os.path.join(d, "mapping.ttl"), "w") as f:
        f.write(mapping)
    out = os.path.join(d, "out")
    config = ("[default]\nmain_directory: %s\n\n[datasets]\nnumber_of_datasets: 1\n"
              "output_folder: %s\nall_in_one_file: no\nremove_duplicate: yes\nenrichment: yes\n"
              "name: out\nordered: no\nlarge_file: false\nnew_formulation: yes\n\n"
              "[dataset1]\nname: out\nmapping: %s\n"
              % (d, out, os.path.join(d, "mapping.ttl")))
    with open(os.path.join(d, "config.ini"), "w") as f:
        f.write(config)
    cwd = os.getcwd()
    os.chdir(d)
    try:
        semantify(os.path.join(d, "config.ini"))
    finally:
        os.chdir(cwd)
    return rdflib.Graph().parse(os.path.join(out, "out.nt"), format="nt")


class GatherMapWithoutGraphMap(unittest.TestCase):
    def test_json_list(self):
        g = run(MAPPING, {"data.json": json.dumps(DATA)})
        for entity in DATA:
            heads = list(g.objects(rdflib.URIRef("http://example.com/e/" + entity["id"]), EX["with"]))
            self.assertEqual(1, len(heads))
            items = [str(v) for v in rdflib.collection.Collection(g, heads[0])]
            self.assertEqual(entity["values"], items)


if __name__ == "__main__":
    unittest.main()
