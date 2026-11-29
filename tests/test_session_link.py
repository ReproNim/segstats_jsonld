"""Which Session or Project add_seg_data makes the FreeSurfer stats activity part of.

The converter never creates a nidm:Session. With an input NIDM, the stats
activity is made part of the Session that the acquisition it used belongs to
(acquisition object -> prov:wasGeneratedBy -> acquisition activity ->
dct:isPartOf -> Session, as bidsmri2nidm writes it). When no used acquisition
belongs to a Session, the activity is made part of the Project instead. A new
document has no Session to reuse, so the activity is part of its new Project.

Before, every run minted a new Session, so a subject's stats sat in a Session
of their own, disconnected from the one their image was acquired in.
"""
from types import SimpleNamespace

from rdflib import BNode, Graph, Literal, Namespace, RDF, URIRef, XSD

from segstats_jsonld._pynidm import NIDM_SUBJECTID_URI, Constants
from segstats_jsonld.fs_to_nidm import add_seg_data

NFO = Namespace("http://www.semanticdesktop.org/ontologies/2007/03/22/nfo#")
BIDS = Namespace("http://bids.neuroimaging.io/")
EX = Namespace("http://example.org/")
STATS = SimpleNamespace(uri="http://example.org/entity/fsstats")
SUBJECT = "50002"
PROJECT = EX["project"]


def _t1w(ses):
    return f"sub-{SUBJECT}_ses-{ses}_T1w.nii.gz"


def _input_graph(sessions=("1", "2"), in_session=True):
    """A subject with one anatomical acquisition per session label."""
    graph = Graph()
    graph.add((PROJECT, RDF.type, Constants.NIDM["Project"]))
    subject = EX["agent/participant"]
    graph.add((subject, RDF.type, Constants.PROV["Agent"]))
    graph.add((subject, RDF.type, Constants.PROV["Person"]))
    graph.add((subject, URIRef(NIDM_SUBJECTID_URI), Literal(SUBJECT, datatype=XSD.string)))
    for ses in sessions:
        session = EX[f"session/{ses}"]
        graph.add((session, RDF.type, Constants.NIDM["Session"]))
        graph.add((session, RDF.type, Constants.PROV["Activity"]))
        graph.add((session, BIDS["session_number"], Literal(ses)))
        graph.add((session, Constants.DCT["isPartOf"], PROJECT))

        acq_activity = EX[f"activity/acq-{ses}"]
        assoc = BNode()
        graph.add((acq_activity, RDF.type, Constants.NIDM["Acquisition"]))
        graph.add((acq_activity, Constants.PROV["qualifiedAssociation"], assoc))
        graph.add((assoc, Constants.PROV["agent"], subject))
        graph.add((assoc, Constants.PROV["hadRole"], Constants.SIO["Subject"]))
        if in_session:
            graph.add((acq_activity, Constants.DCT["isPartOf"], session))

        acquisition = EX[f"acquisition/t1w-{ses}"]
        graph.add((acquisition, RDF.type, Constants.NIDM["AcquisitionObject"]))
        graph.add((acquisition, Constants.PROV["wasGeneratedBy"], acq_activity))
        graph.add((acquisition, Constants.NIDM["hadAcquisitionModality"],
                   Constants.NIDM["MagneticResonanceImaging"]))
        graph.add((acquisition, Constants.NIDM["hadImageUsageType"], Constants.NIDM["Anatomical"]))
        graph.add((acquisition, NFO["filename"],
                   Literal(f"bids::sub-{SUBJECT}/ses-{ses}/anat/{_t1w(ses)}")))
    return graph


def _sessions(graph):
    return set(graph.subjects(RDF.type, Constants.NIDM["Session"]))


def _stats_activity(graph):
    (activity,) = graph.objects(URIRef(STATS.uri), Constants.PROV["wasGeneratedBy"])
    return activity


def _part_of(graph):
    return set(graph.objects(_stats_activity(graph), Constants.DCT["isPartOf"]))


def test_the_stats_are_part_of_the_session_of_the_image_they_used():
    graph = _input_graph()
    before = _sessions(graph)

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, acq_filename=[_t1w("2")])

    assert _sessions(graph) == before
    assert _part_of(graph) == {EX["session/2"]}


def test_a_single_session_subject_reuses_its_session():
    graph = _input_graph(sessions=("1",))

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert _sessions(graph) == {EX["session/1"]}
    assert _part_of(graph) == {EX["session/1"]}


def test_an_acquisition_in_no_session_attaches_the_stats_to_the_project():
    graph = _input_graph(sessions=("1",), in_session=False)
    before = _sessions(graph)

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert _sessions(graph) == before
    assert _part_of(graph) == {PROJECT}


def test_unlinked_stats_attach_to_the_project_not_to_a_guessed_session():
    # two acquisitions and no -acq_filename: the stats use no acquisition
    graph = _input_graph()
    before = _sessions(graph)

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert _sessions(graph) == before
    assert _part_of(graph) == {PROJECT}


def test_a_new_document_has_no_session():
    graph = Graph()

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=False)

    assert _sessions(graph) == set()
    (project,) = graph.subjects(RDF.type, Constants.NIDM["Project"])
    assert _part_of(graph) == {project}
