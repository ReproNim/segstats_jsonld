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

import pytest
from rdflib import BNode, Graph, Literal, Namespace, RDF, URIRef, XSD

from segstats_jsonld._pynidm import NIDM_SUBJECTID_URI, Constants
from segstats_jsonld.fs_to_nidm import ProjectLookupError, _check_csv_subjects, add_seg_data
from segstats_jsonld.tests.test_cli_options import make_subject_dir, md5, run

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


def test_an_acquisition_activity_part_of_something_other_than_a_session_is_not_a_session():
    graph = _input_graph(sessions=("1",), in_session=False)
    graph.add((EX["activity/acq-1"], Constants.DCT["isPartOf"], EX["study-arm"]))

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert _part_of(graph) == {PROJECT}


def test_images_named_from_two_sessions_make_the_stats_part_of_both():
    graph = _input_graph()

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, acq_filename=[_t1w("1"), _t1w("2")])

    assert _part_of(graph) == {EX["session/1"], EX["session/2"]}


def test_without_a_session_the_stats_are_part_of_every_project():
    graph = _input_graph()
    other = EX["other-project"]
    graph.add((other, RDF.type, Constants.NIDM["Project"]))

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert _part_of(graph) == {PROJECT, other}


def test_csv_rows_cannot_name_an_image_so_a_multisession_subject_goes_to_the_project():
    graph = _input_graph()

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, from_csv=True)

    assert _part_of(graph) == {PROJECT}


def test_a_csv_row_of_a_single_session_subject_reuses_its_session():
    graph = _input_graph(sessions=("1",))

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, from_csv=True)

    assert _sessions(graph) == {EX["session/1"]}
    assert _part_of(graph) == {EX["session/1"]}


def test_a_subject_added_by_forcenidm_has_no_acquisition_so_the_stats_go_to_the_project():
    graph = Graph()
    graph.add((PROJECT, RDF.type, Constants.NIDM["Project"]))

    add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, forceagent=True)

    assert _sessions(graph) == set()
    assert _part_of(graph) == {PROJECT}


def test_an_input_without_a_project_is_an_error_and_is_left_unchanged():
    graph = _input_graph(sessions=("1",))
    graph.remove((PROJECT, None, None))
    before = set(graph)

    with pytest.raises(ProjectLookupError):
        add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True)

    assert set(graph) == before


def test_forcenidm_does_not_add_a_subject_to_an_input_without_a_project():
    graph = Graph()
    before = set(graph)

    with pytest.raises(ProjectLookupError):
        add_seg_data(graph, {}, SUBJECT, STATS, add_to_nidm=True, forceagent=True)

    assert set(graph) == before


def test_the_csv_pre_check_refuses_an_input_without_a_project(tmp_path):
    nidm = tmp_path / "nidm.ttl"
    nidm.write_text(MULTISESSION_TTL.replace("ex:project a nidm:Project, prov:Activity .", ""))

    with pytest.raises(ProjectLookupError):
        _check_csv_subjects(str(nidm), ["51456"], forceagent=True)


# The same rule through the command line, as the FreeSurfer BIDS app calls it.

MULTISESSION_TTL = """
@prefix prov: <http://www.w3.org/ns/prov#> .
@prefix ndar: <https://ndar.nih.gov/api/datadictionary/v2/dataelement/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix nidm: <http://purl.org/nidash/nidm#> .
@prefix dct: <http://purl.org/dc/terms/> .
@prefix sio: <http://semanticscience.org/resource/> .
@prefix nfo: <http://www.semanticdesktop.org/ontologies/2007/03/22/nfo#> .
@prefix bids: <http://bids.neuroimaging.io/> .
@prefix ex: <http://example.org/> .
ex:project a nidm:Project, prov:Activity .
ex:subject a prov:Agent, prov:Person ; ndar:src_subject_id "51456"^^xsd:string .
""" + "".join(f"""
ex:session-{ses} a nidm:Session, prov:Activity ; bids:session_number "{ses}" ; dct:isPartOf ex:project .
ex:acq-{ses} a nidm:Acquisition, prov:Activity ; dct:isPartOf ex:session-{ses} ;
    prov:qualifiedAssociation [ a prov:Association ; prov:agent ex:subject ; prov:hadRole sio:Subject ] .
ex:t1w-{ses} a nidm:AcquisitionObject, prov:Entity ; prov:wasGeneratedBy ex:acq-{ses} ;
    nidm:hadAcquisitionModality nidm:MagneticResonanceImaging ; nidm:hadImageUsageType nidm:Anatomical ;
    nfo:filename "bids::sub-0051456/ses-{ses}/anat/sub-0051456_ses-{ses}_T1w.nii.gz" .
""" for ses in ("1", "2"))


def test_the_command_line_puts_every_stats_file_in_the_named_images_session(tmp_path):
    subject_dir = make_subject_dir(tmp_path)
    nidm = tmp_path / "nidm.ttl"
    nidm.write_text(MULTISESSION_TTL)

    result = run("-s", str(subject_dir), "-n", str(nidm),
                 "-acq_filename", "sub-0051456_ses-2_T1w.nii.gz")

    assert result.returncode == 0, result.stdout + result.stderr
    g = Graph().parse(nidm, format="turtle")
    assert _sessions(g) == {EX["session-1"], EX["session-2"]}
    activities = set(g.subjects(Constants.DCT["description"], None))
    assert len(activities) == 2
    for activity in activities:
        assert set(g.objects(activity, Constants.DCT["isPartOf"])) == {EX["session-2"]}


def test_the_command_line_with_one_stats_file_uses_the_named_images_session(tmp_path):
    subject_dir = make_subject_dir(tmp_path, stats=("aseg.stats",))
    nidm = tmp_path / "nidm.ttl"
    nidm.write_text(MULTISESSION_TTL)

    result = run("-f", str(subject_dir / "stats" / "aseg.stats"), "-subjid", "sub-0051456",
                 "-n", str(nidm), "-acq_filename", "sub-0051456_ses-2_T1w.nii.gz")

    assert result.returncode == 0, result.stdout + result.stderr
    g = Graph().parse(nidm, format="turtle")
    assert _sessions(g) == {EX["session-1"], EX["session-2"]}
    (activity,) = g.subjects(Constants.DCT["description"], None)
    assert set(g.objects(activity, Constants.DCT["isPartOf"])) == {EX["session-2"]}


def test_the_command_line_refuses_an_input_without_a_project(tmp_path):
    subject_dir = make_subject_dir(tmp_path)
    nidm = tmp_path / "nidm.ttl"
    nidm.write_text(MULTISESSION_TTL.replace("ex:project a nidm:Project, prov:Activity .", ""))
    before = md5(nidm)

    result = run("-s", str(subject_dir), "-n", str(nidm), "--forcenidm")

    assert result.returncode == 1, result.stdout + result.stderr
    assert "Traceback" not in result.stderr
    last_line = result.stderr.strip().splitlines()[-1]
    assert last_line.startswith("fs_to_nidm.py: error:") and "no nidm:Project" in last_line
    assert md5(nidm) == before
    assert sorted(p.name for p in tmp_path.iterdir()) == ["nidm.ttl", "sub-0051456"]
