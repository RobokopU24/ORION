import os
import enum
import re

from io import TextIOWrapper
from csv import reader
from collections import defaultdict
from itertools import takewhile
from zipfile import ZipFile

from orion.biolink_constants import *
from orion.utils import GetData
from orion.loader_interface import SourceDataLoader
from orion.prefixes import NCBITAXON, UNIPROTKB
from orion.kgxmodel import kgxnode, kgxedge


# data column enumerators
class DataCols(enum.IntEnum):
    ID_interactor_A = 0
    ID_interactor_B = 1
    Alt_ID_interactor_A = 2
    Alt_ID_interactor_B = 3
    Alias_interactor_A = 4
    Alias_interactor_B = 5
    Interaction_detection_method = 6
    Publication_1st_author = 7
    Publication_Identifier = 8
    Taxid_interactor_A = 9
    Taxid_interactor_B = 10
    Interaction_type = 11
    Source_database = 12
    Interaction_identifier = 13
    Confidence_value = 14
    Expansion_method = 15
    Biological_role_interactor_A = 16
    Biological_role_interactor_B = 17
    Experimental_role_interactor_A = 18
    Experimental_role_interactor_B = 19
    Type_interactor_A = 20
    Type_interactor_B = 21
    Xref_interactor_A = 22
    Xref_interactor_B = 23
    Interaction_Xref = 24
    Annotation_interactor_A = 25
    Annotation_interactor_B = 26
    Interaction_annotation = 27
    Host_organism = 28
    Interaction_parameter = 29
    Creation_date = 30
    Update_date = 31
    Checksum_interactor_A = 32
    Checksum_interactor_B = 33
    Interaction_Checksum = 34
    Negative = 35
    Feature_interactor_A = 36
    Feature_interactor_B = 37
    Stoichiometry_interactor_A = 38
    Stoichiometry_interactor_B = 39
    Identification_method_participant_A = 40
    Identification_method_participant_B = 41


##############
# Class: IntAct virus interaction loader
#
# By: Phil Owen
# Date: 6/12/2020
# Desc: Class that loads the Intact Virus interaction data and creates KGX files for importing into a Neo4j graph.
##############
class IALoader(SourceDataLoader):

    source_id: str = 'IntAct'
    provenance_id: str = 'infores:intact'
    parsing_version: str = '1.5'

    def __init__(self, test_mode: bool = False, source_data_dir: str = None):
        """
        :param test_mode - sets the run into test mode
        :param source_data_dir - the specific storage directory to save files in
        """
        super().__init__(test_mode=test_mode, source_data_dir=source_data_dir)

        self.ftp_site = 'ftp.ebi.ac.uk'
        self.ftp_dir = '/pub/databases/IntAct/current/psimitab/'

        self.data_file: str = 'intact.zip'
        self.source_db: str = 'IntAct Molecular Interaction Database'

    def get_latest_source_version(self) -> str:
        """
        gets the version of the data

        :return:
        """
        # get the util object
        gd = GetData()

        # get the file date
        ret_val: str = gd.get_ftp_file_date(self.ftp_site, self.ftp_dir, self.data_file)

        # return to the caller
        return ret_val

    def get_data(self) -> int:
        """
        Gets the intact data.

        """
        # get a reference to the data gathering class
        gd: GetData = GetData()
        file_count: int = gd.pull_via_ftp(self.ftp_site, self.ftp_dir, [self.data_file],
                                          self.data_path)
        return file_count

    def parse_data(self) -> dict:
        """
        Parses the data file for graph nodes/edges and writes them out the KGX tsv files.

        :param data_file_path: the path to the IntAct zip file
        :param data_file_name: the name of the intact zip file
        :return: the parsed meta data results
        """
        # get the path to the data file
        infile_path = os.path.join(self.data_path, self.data_file)

        # init the record counters
        record_counter: int = 0
        skipped_record_counter: int = 0

        # the nodes by id, the detection methods reported for each publication and pair of proteins,
        # and the distinct pairs of protein and taxon
        nodes: dict = {}
        detection_methods = defaultdict(set)
        taxon_pairs: set = set()

        # open the zipped data file
        with ZipFile(infile_path) as zf:
            # open the taxon file indexes and the uniref data file
            with zf.open('intact.txt', 'r') as fp:
                # create a csv parser
                lines = reader(TextIOWrapper(fp, "utf-8"), delimiter='\t')

                # while there are lines in the csv file
                for line in lines:
                    # did we get something usable back
                    if line[DataCols.ID_interactor_A.value].startswith('u') and \
                            line[DataCols.ID_interactor_B.value].startswith('u'):

                        # increment the counter
                        record_counter += 1

                        # get the publication id
                        pub_id: str = self.get_publication_id(line[DataCols.Publication_Identifier.value])

                        # alert the user if no pub id found
                        if pub_id == '':
                            self.logger.debug(f"No publication ID found. Source: {line[DataCols.ID_interactor_A.value]}, Object: {line[DataCols.ID_interactor_B.value]}")

                        # get the uniprot A ids, alias and taxon
                        uniprot_a: str = f'{UNIPROTKB}:' + self.find_target_val(line[DataCols.ID_interactor_A.value], 'uniprotkb')
                        uniprot_alias_a: str = self.find_target_val(line[DataCols.Alias_interactor_A.value], 'uniprotkb', until='(', trim_hyphen=False)
                        taxon_a: str = f'{NCBITAXON}:' + self.find_target_val(line[DataCols.Taxid_interactor_A.value], 'taxid', only_num=True, until='(')

                        # get the uniprot B ids, alias and taxon
                        uniprot_b: str = f'{UNIPROTKB}:' + self.find_target_val(line[DataCols.ID_interactor_B.value], 'uniprotkb')
                        uniprot_alias_b: str = self.find_target_val(line[DataCols.Alias_interactor_B.value], 'uniprotkb', until='(', trim_hyphen=False)
                        taxon_b: str = f'{NCBITAXON}:' + self.find_target_val(line[DataCols.Taxid_interactor_B.value], 'taxid', only_num=True, until='(')

                        # the interaction is symmetric, so order the pair by id to give both
                        # orientations of a pair the same subject and object
                        if uniprot_b < uniprot_a:
                            uniprot_a, uniprot_b = uniprot_b, uniprot_a
                            uniprot_alias_a, uniprot_alias_b = uniprot_alias_b, uniprot_alias_a
                            taxon_a, taxon_b = taxon_b, taxon_a

                        # get the interaction detection method
                        detection_method: str = self.find_detection_method(line[DataCols.Interaction_detection_method.value])

                        # keep the first name and taxon seen for each protein, and a node for each taxon
                        for node_id, name, properties in ((uniprot_a, uniprot_alias_a, {TAXON: taxon_a}),
                                                          (uniprot_b, uniprot_alias_b, {TAXON: taxon_b}),
                                                          (taxon_a, taxon_a, None),
                                                          (taxon_b, taxon_b, None)):
                            if node_id not in nodes:
                                nodes[node_id] = kgxnode(node_id, name=name, nodeprops=properties)

                        detection_methods[(pub_id, uniprot_a, uniprot_b)].add(detection_method)
                        taxon_pairs.add((uniprot_a, taxon_a))
                        taxon_pairs.add((uniprot_b, taxon_b))

                        # output a status indicator
                        if record_counter % 250000 == 0:
                            self.logger.debug(f'Completed {record_counter} interactions.')
                    else:
                        # increment the counter
                        skipped_record_counter += 1

        self.final_node_list.extend(nodes.values())

        # write one interaction edge for each publication and pair of proteins
        for (pub_id, subject_id, object_id), methods in sorted(detection_methods.items()):
            edge_props = {PUBLICATIONS: [pub_id] if pub_id else [],
                          "detection_method": "|".join(sorted(methods)),
                          KNOWLEDGE_LEVEL: NOT_PROVIDED,
                          AGENT_TYPE: NOT_PROVIDED}
            new_edge = kgxedge(subject_id,
                               object_id,
                               predicate="RO:0002436",
                               primary_knowledge_source=self.provenance_id,
                               edgeprops=edge_props)
            self.final_edge_list.append(new_edge)

        # write one taxon edge for each distinct pair of protein and taxon
        for protein_id, taxon_id in sorted(taxon_pairs):
            edge_props = {KNOWLEDGE_LEVEL: NOT_PROVIDED,
                          AGENT_TYPE: NOT_PROVIDED}
            new_edge = kgxedge(protein_id,
                               taxon_id,
                               predicate="RO:0002162",
                               primary_knowledge_source=self.provenance_id,
                               edgeprops=edge_props)
            self.final_edge_list.append(new_edge)

        self.logger.debug(f'Processing completed. {record_counter} total interactions processed.')

        # load up the metadata
        load_metadata: dict = {
            'num_source_lines': record_counter,
            'unusable_source_lines': skipped_record_counter
        }

        # return to the caller
        return load_metadata

    def get_publication_id(self, publications: str) -> str:
        """
        Gets a publication curie from the publication identifiers of an interaction. A numeric
        pubmed id is used first, then an imex id, then a doi.

        :param publications: the publication identifiers, separated by '|'
        :return: the publication curie or an empty string
        """
        pubmed_id = self.find_target_val(publications, 'pubmed', only_num=True)
        if pubmed_id:
            return 'PMID:' + pubmed_id

        # imex ids are in the form IM-####
        imex_id = self.find_target_val(publications, 'imex', trim_hyphen=False)
        if imex_id:
            return imex_id.replace('-', ':')

        doi = self.find_target_val(publications, 'doi', regex=r'^10\.\d{4,9}/[-._;()/:a-zA-Z0-9]+$', trim_hyphen=False)
        if doi:
            return 'DOI:' + doi

        return ''

    @staticmethod
    def find_detection_method(element: str) -> str:
        # the method id is quoted, as in psi-mi:"MI:0018"(two hybrid)
        return element.split(':"')[1].partition('"')[0]

    def find_target_val(self, element: str, target: str, only_num: bool = False, until: str = '', regex: str = '', trim_hyphen=True) -> str:
        """
        This method gets the value in an element that has IDs separated by '|' and the name/value
        is delimited with ":"

        :param element: The value to parse
        :param target: the name of the value we want to return
        :param only_num: flag to indicate to return the initial number portion of the value
        :param until: save everything in the value until the character is found
        :param regex: use this regular expression to validate the value
        :param trim_hyphen: split the return on a hyphen and keep the first part
        :return: the found value or an empty string
        """
        # find the first value with the target name
        val = next((val for val in element.split('|') if val.startswith(target)), None)
        if val is None:
            return ''

        found_val: str = val.split(':')[1]

        if only_num:
            ret_val = ''.join(takewhile(str.isnumeric, found_val))
        elif regex:
            # validate everything after the name, without the quotes
            found_val = val.partition(':')[2].replace('"', '')
            if re.match(regex, found_val):
                ret_val = found_val
            else:
                self.logger.error(f'regex failure: value: {val}')
                ret_val = ''
        elif until:
            ret_val = found_val.partition(until)[0]
        else:
            ret_val = found_val

        return ret_val.split('-')[0] if trim_hyphen else ret_val
