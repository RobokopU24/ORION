"""Tests for the IntAct loader.

tests/resources/intact.zip holds the header and 23 verbatim lines of intact.txt from the
2026-10-24 IntAct release. Their line numbers in that file are:

  2       uniprot pair with a numeric pubmed id
  3, 5    intact interactor with taxid:-2 (skipped)
  45, 47  P34709 | P34708-1, the same pair reported twice with one detection method
  46, 48  P34708-1 | P34709, two hybrid
  49      P34708-1 | P34709, anti tag coimmunoprecipitation
  64, 65  self interaction reported with two detection methods
  99      PRO chain id (Q14118-PRO_0000021066)
  171     interactor A has no uniprotkb alias
  208     chebi interactor (skipped)
  461     interactor B has a quoted alias ("E(spl)m8-HLH")
  701     interactors from two different taxa
  2382    interactor B is '-' (skipped)
  2593    intact | intact (skipped)
  26037   pubmed:unassigned5 and no other publication id
  96465   imex id listed before a numeric pubmed id
  113600  pubmed:unassigned00 with a quoted doi
  114677  ensembl interactor (skipped)
  381622  pubmed:unassigned701 with both a doi and an imex id
  432545  pubmed:unassigned1114 with an imex id, the last publication in the fixture
"""
import json
import re
import shutil
from pathlib import Path

import pytest

from parsers.IntAct.src.loadIA import IALoader


TEST_INTACT_ZIP = Path(__file__).parent / 'resources' / 'intact.zip'

INTERACTS_WITH = 'RO:0002436'
IN_TAXON = 'RO:0002162'
TAXON_CURIE = re.compile(r'^NCBITaxon:\d+$')


@pytest.fixture(scope='module')
def intact_output(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp('intact')
    loader = IALoader(source_data_dir=str(tmp_path))
    shutil.copy(TEST_INTACT_ZIP, Path(loader.data_path) / loader.data_file)
    nodes_path = tmp_path / 'nodes.jsonl'
    edges_path = tmp_path / 'edges.jsonl'

    metadata = loader.load(str(nodes_path), str(edges_path))
    nodes = {}
    for line in nodes_path.read_text().splitlines():
        node = json.loads(line)
        nodes[node['id']] = node
    edges = [json.loads(line) for line in edges_path.read_text().splitlines()]
    return metadata, nodes, edges


def interaction_edges(edges, subject, obj):
    return [edge for edge in edges
            if edge['predicate'] == INTERACTS_WITH and edge['subject'] == subject and edge['object'] == obj]


def single_interaction_edge(edges, subject, obj):
    matches = interaction_edges(edges, subject, obj)
    assert len(matches) == 1, matches
    return matches[0]


def test_intact_counts_usable_and_skipped_lines(intact_output):
    metadata, _, _ = intact_output
    assert metadata['num_source_lines'] == 17
    # the six skipped interactions and the header line
    assert metadata['unusable_source_lines'] == 7


def test_intact_protein_taxon_is_a_curie(intact_output):
    _, nodes, _ = intact_output
    protein_taxa = {node['taxon'] for node_id, node in nodes.items() if node_id.startswith('UniProtKB:')}
    assert protein_taxa
    assert all(TAXON_CURIE.match(taxon) for taxon in protein_taxa), protein_taxa
    assert protein_taxa <= set(nodes)


def test_intact_only_writes_uniprot_and_taxon_nodes(intact_output):
    _, nodes, _ = intact_output
    assert all(node_id.startswith(('UniProtKB:', 'NCBITaxon:')) for node_id in nodes), sorted(nodes)
    assert all(TAXON_CURIE.match(node_id) for node_id in nodes if node_id.startswith('NCBITaxon')), sorted(nodes)
    # uniprot interactors whose only partner is a chebi, missing, or ensembl interactor
    assert not {'UniProtKB:Q91572', 'UniProtKB:Q62925', 'UniProtKB:O94983'} & set(nodes)
    assert nodes['UniProtKB:P49418']['name'] == 'AMPH'
    # a hyphen in a name is kept
    assert nodes['UniProtKB:P34709']['name'] == 'tra-2'
    # a quoted name is kept whole, without the quotes
    assert nodes['UniProtKB:P13098']['name'] == 'E(spl)m8-HLH'
    # an interactor without a uniprotkb alias has an empty name
    assert nodes['UniProtKB:Q12771']['name'] == ''


def test_intact_isoform_and_chain_ids_use_the_base_accession(intact_output):
    _, nodes, _ = intact_output
    assert 'UniProtKB:P34708' in nodes
    assert 'UniProtKB:Q14118' in nodes
    assert not [node_id for node_id in nodes if '-' in node_id]


@pytest.mark.parametrize('subject, obj, publication', [
    ('UniProtKB:O43426', 'UniProtKB:P49418', 'PMID:10542231'),
    # the imex id comes first in the source column but the pubmed id is used
    ('UniProtKB:P0CAW8', 'UniProtKB:Q9A3A9', 'PMID:16469700'),
    # without a numeric pubmed id the imex id is used ahead of the doi
    ('UniProtKB:G5EEH9', 'UniProtKB:O02333', 'IM:11985'),
    # without a numeric pubmed id or an imex id the doi is used
    ('UniProtKB:P0A3C9', 'UniProtKB:P0A420', 'DOI:10.1023/A:1005823620291'),
])
def test_intact_publication_id(intact_output, subject, obj, publication):
    _, _, edges = intact_output
    assert single_interaction_edge(edges, subject, obj)['publications'] == [publication]


def test_intact_edge_without_a_publication_id(intact_output):
    _, _, edges = intact_output
    edge = single_interaction_edge(edges, 'UniProtKB:O75051', 'UniProtKB:Q8IYU2')
    assert not edge.get('publications')
    assert edge['detection_method'] == 'MI:0018'


def test_intact_merges_detection_methods_for_repeated_interactions(intact_output):
    _, _, edges = intact_output
    # both orientations of the pair are written as one edge, ordered by id
    merged = single_interaction_edge(edges, 'UniProtKB:P34708', 'UniProtKB:P34709')
    assert merged['detection_method'] == 'MI:0007|MI:0018'
    assert merged['publications'] == ['PMID:11250902']
    assert not interaction_edges(edges, 'UniProtKB:P34709', 'UniProtKB:P34708')

    self_interaction = single_interaction_edge(edges, 'UniProtKB:O92503', 'UniProtKB:O92503')
    assert self_interaction['detection_method'] == 'MI:0018|MI:0030'


def test_intact_links_each_protein_to_its_taxon(intact_output):
    _, nodes, edges = intact_output
    taxon_edges = {(edge['subject'], edge['object']) for edge in edges if edge['predicate'] == IN_TAXON}
    protein_taxa = {(node_id, node['taxon']) for node_id, node in nodes.items() if node_id.startswith('UniProtKB:')}
    assert taxon_edges == protein_taxa
    # one interaction between proteins of two vaccinia strains
    assert ('UniProtKB:P20995', 'NCBITaxon:10249') in taxon_edges
    assert ('UniProtKB:P04303', 'NCBITaxon:10254') in taxon_edges


def test_intact_edges_carry_the_intact_provenance(intact_output):
    _, _, edges = intact_output
    assert edges
    assert {edge['primary_knowledge_source'] for edge in edges} == {'infores:intact'}
    assert {edge['predicate'] for edge in edges} == {INTERACTS_WITH, IN_TAXON}


def test_intact_writes_the_last_publication_group(intact_output):
    _, nodes, edges = intact_output
    assert 'UniProtKB:P19711' in nodes
    edge = single_interaction_edge(edges, 'UniProtKB:P19711', 'UniProtKB:P49951')
    assert edge['publications'] == ['IM:26963']


def test_intact_writes_each_edge_once(intact_output):
    _, _, edges = intact_output
    keys = [(edge['subject'], edge['predicate'], edge['object'], tuple(edge.get('publications', [])))
            for edge in edges]
    assert len(keys) == len(set(keys))
