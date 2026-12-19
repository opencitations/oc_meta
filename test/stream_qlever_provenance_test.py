# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import json
import zipfile
from pathlib import Path

from oc_meta.run.migration.stream_qlever_provenance import convert_qlever_provenance

SNAPSHOT = "https://w3id.org/oc/meta/br/0601/prov/se/2"
GRAPH = "https://w3id.org/oc/meta/br/0601/prov/"
HAS_UPDATE_QUERY = "https://w3id.org/oc/ontology/hasUpdateQuery"
HAS_WORD = "http://qlever.cs.uni-freiburg.de/builtin-functions/has-word"
UPDATE = (
    "INSERT DATA { GRAPH <https://w3id.org/oc/meta/br/> { "
    "<https://w3id.org/oc/meta/br/0601> "
    "<http://purl.org/spar/datacite/hasIdentifier> "
    "<https://w3id.org/oc/meta/id/0601> . } }"
)


def test_links_snapshots_to_the_uris_in_their_update(tmp_path: Path) -> None:
    content = json.dumps(
        [
            {
                "@id": GRAPH,
                "@graph": [
                    {
                        "@id": SNAPSHOT,
                        HAS_UPDATE_QUERY: [
                            {
                                "@type": "http://www.w3.org/2001/XMLSchema#string",
                                "@value": UPDATE,
                            }
                        ],
                    }
                ],
            }
        ]
    )
    zip_path = tmp_path / "se.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("se.json", content)

    lines = convert_qlever_provenance(str(zip_path)).decode().splitlines()

    assert sorted(lines) == sorted(
        [
            f'<{SNAPSHOT}> <{HAS_UPDATE_QUERY}> "{UPDATE}" <{GRAPH}> .',
            *(
                f'<{SNAPSHOT}> <{HAS_WORD}> "{token}" <urn:tal:qlever:prov/> .'
                for token in (
                    "subject|https://w3id.org/oc/meta/br/0601",
                    "predicate|http://purl.org/spar/datacite/hasIdentifier",
                    "object|https://w3id.org/oc/meta/id/0601",
                )
            ),
        ]
    )
