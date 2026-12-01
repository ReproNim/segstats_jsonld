"""The FreeSurfer version is recorded on the FreeSurfer software agent.

With -s the version comes from scripts/build-stamp.txt; it is written as
schema:softwareVersion (the predicate PyNIDM 5 reads) on the prov:SoftwareAgent
that carries nidm:NIDM_NEUROIMAGING_ANALYSIS_SOFTWARE = FreeSurfer. A missing
build stamp never prompts: the run warns on stderr and records no version.
"""
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from rdflib import Graph, Literal, URIRef

from segstats_jsonld._pynidm import Constants
from segstats_jsonld import fs_to_nidm

TESTDATA = Path(__file__).resolve().parent / "testdata"
REPO_ROOT = Path(__file__).resolve().parents[2]
SOFTWARE_VERSION = URIRef("https://schema.org/softwareVersion")
SCHEMA_NAME = URIRef("https://schema.org/name")
HTTP_SCHEMA = "http://schema.org/"
RDFS_LABEL = URIRef("http://www.w3.org/2000/01/rdf-schema#label")
NEURO_SOFT = URIRef(str(Constants.NIDM_NEUROIMAGING_ANALYSIS_SOFTWARE))
FREESURFER = URIRef(Constants.FREESURFER)
PROV = "http://www.w3.org/ns/prov#"
SOFTWARE_AGENT = URIRef(PROV + "SoftwareAgent")
WAS_ASSOCIATED_WITH = URIRef(PROV + "wasAssociatedWith")
QUALIFIED = URIRef(PROV + "qualifiedAssociation")
PROV_AGENT = URIRef(PROV + "agent")
HAD_ROLE = URIRef(PROV + "hadRole")
SUBJECT = URIRef("http://iri.nidash.org/subject-51456")

INPUT_TTL = f"""
@prefix prov: <http://www.w3.org/ns/prov#> .
@prefix ndar: <https://ndar.nih.gov/api/datadictionary/v2/dataelement/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix nidm: <http://purl.org/nidash/nidm#> .
<http://iri.nidash.org/project> a nidm:Project, prov:Activity .
<{SUBJECT}> a prov:Agent, prov:Person ;
    ndar:src_subject_id "51456"^^xsd:string .
"""

FS8_STAMP = "freesurfer-linux-ubuntu22_x86_64-8.0.0-20250204-0f2bd3a"


def _subject_dir(tmp_path, stamp=None, stats="aseg.stats"):
    subject_dir = tmp_path / "sub-0051456" / "freesurfer"
    (subject_dir / "stats").mkdir(parents=True)
    shutil.copy(TESTDATA / stats, subject_dir / "stats" / "aseg.stats")
    if stamp is not None:
        (subject_dir / "scripts").mkdir()
        (subject_dir / "scripts" / "build-stamp.txt").write_text(stamp)
    return subject_dir


def _run(tmp_path, subject_dir, nidm_text=INPUT_TTL, extra=(), returncode=0):
    nidm = tmp_path / "nidm.ttl"
    nidm.write_text(nidm_text)
    result = subprocess.run(
        [sys.executable, "-m", "segstats_jsonld.fs_to_nidm", "-s", str(subject_dir),
         "-subjid", "sub-0051456", "-n", str(nidm), "--forcenidm", *extra],
        cwd=REPO_ROOT, capture_output=True, text=True, input="", timeout=120,
    )
    assert result.returncode == returncode, result.stdout + result.stderr
    return Graph().parse(nidm, format="turtle"), result


def fs_agents(g):
    return sorted(g.subjects(NEURO_SOFT, FREESURFER), key=str)


def versions(g, agent):
    return [str(o) for o in g.objects(agent, SOFTWARE_VERSION)]


def test_the_version_in_the_build_stamp_is_recorded_on_the_freesurfer_agent(tmp_path):
    g, _ = _run(tmp_path, _subject_dir(tmp_path, FS8_STAMP + "\n"))
    (agent,) = fs_agents(g)
    assert list(g.objects(agent, SOFTWARE_VERSION)) == [Literal("8.0.0")]
    assert (agent, RDFS_LABEL, Literal("FreeSurfer")) in g
    assert (agent, SCHEMA_NAME, Literal("FreeSurfer")) in g
    # the https://schema.org/ namespace PyNIDM 5 writes; nothing under http://schema.org/
    assert not [t for t in g if any(str(x).startswith(HTTP_SCHEMA) for x in t)]
    # the agent is the one the stats activity is associated with, in both ways
    (activity,) = g.subjects(WAS_ASSOCIATED_WITH, agent)
    roles = [b for b in g.objects(activity, QUALIFIED)
             if (b, HAD_ROLE, NEURO_SOFT) in g and (b, PROV_AGENT, agent) in g]
    assert len(roles) == 1


def test_a_missing_build_stamp_and_an_id_string_header_record_no_version(tmp_path):
    # testdata/aseg.stats has "# cvs_version $Id: mri_segstats.c,v 1.121 ..."
    g, result = _run(tmp_path, _subject_dir(tmp_path, stamp=None))
    (agent,) = fs_agents(g)
    assert versions(g, agent) == []
    assert not list(g.subjects(SOFTWARE_VERSION, None))
    assert "build-stamp.txt" in result.stderr


def test_a_missing_build_stamp_falls_back_to_a_plain_version_in_the_stats_header(tmp_path):
    g, result = _run(tmp_path, _subject_dir(tmp_path, stamp=None, stats="aseg_fs8.stats"))
    (agent,) = fs_agents(g)
    assert versions(g, agent) == ["8.0.0"]
    assert "build-stamp.txt" in result.stderr


def test_a_header_version_applies_to_every_stats_file_of_the_run(tmp_path):
    # no stamp; aseg.stats says 8.0.0, rh.aparc.stats only has an RCS id: one agent for the run
    subject_dir = _subject_dir(tmp_path, stamp=None, stats="aseg_fs8.stats")
    shutil.copy(TESTDATA / "rh.aparc.stats", subject_dir / "stats" / "rh.aparc.stats")
    g, _ = _run(tmp_path, subject_dir)
    (agent,) = fs_agents(g)
    assert versions(g, agent) == ["8.0.0"]
    assert len(set(g.subjects(WAS_ASSOCIATED_WITH, agent))) == 2


def test_an_empty_build_stamp_records_no_version(tmp_path):
    # an empty stamp file is no version either; stats header is not a plain version
    g, result = _run(tmp_path, _subject_dir(tmp_path, stamp="\n"))
    (agent,) = fs_agents(g)
    assert versions(g, agent) == []
    assert "build-stamp.txt" in result.stderr


def test_the_stamp_wins_over_the_stats_header(tmp_path):
    g, _ = _run(tmp_path, _subject_dir(
        tmp_path, "freesurfer-linux-centos7_x86_64-7.4.1-20230614-7eb8460\n",
        stats="aseg_fs8.stats"))
    (agent,) = fs_agents(g)
    assert versions(g, agent) == ["7.4.1"]


@pytest.mark.parametrize("stamp, expected", [
    (FS8_STAMP, "8.0.0"),
    ("freesurfer-linux-centos7_x86_64-7.4.1-20230614-7eb8460", "7.4.1"),
    ("freesurfer-Linux-centos6_x86_64-stable-pub-v6.0.0-2beb96c", "6.0.0"),
    ("freesurfer-Linux-centos6_x86_64-stable-pub-v5.3.0-HCP-aaaa", "5.3.0"),
    ("  " + FS8_STAMP + "  ", "8.0.0"),
    # no recognizable number: the whole stamp is the best statement of the version
    ("freesurfer-linux-ubuntu22_x86_64-dev-20250204-0f2bd3a",
     "freesurfer-linux-ubuntu22_x86_64-dev-20250204-0f2bd3a"),
])
def test_version_from_build_stamp(stamp, expected):
    assert fs_to_nidm.version_from_build_stamp(stamp) == expected


@pytest.mark.parametrize("stamp", ["", "   \n", "unknown", "a\nb"])
def test_version_from_build_stamp_refuses_non_versions(stamp):
    assert fs_to_nidm.version_from_build_stamp(stamp) is None


def test_read_buildstamp_never_prompts_and_survives_a_missing_directory(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("builtins.input", lambda *a: pytest.fail("prompted"))
    assert fs_to_nidm.read_buildstamp(str(tmp_path / "nope")) is None
    assert fs_to_nidm.read_buildstamp(str(tmp_path)) is None
    assert "build-stamp.txt" in capsys.readouterr().err


def test_a_reused_agent_with_another_version_is_not_changed(tmp_path):
    prior = f"""{INPUT_TTL}
@prefix schema: <https://schema.org/> .
<http://iri.nidash.org/fs-old> a prov:Agent, prov:SoftwareAgent ;
    nidm:NIDM_0000164 <{Constants.FREESURFER}> ;
    schema:softwareVersion "6.0.0" .
"""
    g, _ = _run(tmp_path, _subject_dir(tmp_path, FS8_STAMP + "\n"), nidm_text=prior)
    old = URIRef("http://iri.nidash.org/fs-old")
    assert versions(g, old) == ["6.0.0"]
    others = [a for a in fs_agents(g) if a != old]
    assert len(others) == 1 and versions(g, others[0]) == ["8.0.0"]


def test_a_reused_agent_with_the_same_version_is_reused(tmp_path):
    prior = f"""{INPUT_TTL}
@prefix schema: <https://schema.org/> .
<http://iri.nidash.org/fs-old> a prov:Agent, prov:SoftwareAgent ;
    nidm:NIDM_0000164 <{Constants.FREESURFER}> ;
    schema:softwareVersion "8.0.0"^^xsd:string .
"""
    g, _ = _run(tmp_path, _subject_dir(tmp_path, FS8_STAMP + "\n"), nidm_text=prior)
    assert fs_agents(g) == [URIRef("http://iri.nidash.org/fs-old")]
    assert versions(g, fs_agents(g)[0]) == ["8.0.0"]


def test_an_unversioned_agent_in_the_input_is_still_reused_without_a_version(tmp_path):
    prior = f"""{INPUT_TTL}
<http://iri.nidash.org/fs-old> a prov:Agent, prov:SoftwareAgent ;
    nidm:NIDM_0000164 <{Constants.FREESURFER}> .
"""
    g, _ = _run(tmp_path, _subject_dir(tmp_path), nidm_text=prior)
    assert fs_agents(g) == [URIRef("http://iri.nidash.org/fs-old")]
    assert versions(g, fs_agents(g)[0]) == []


def _prior(version, schema="https://schema.org/"):
    return f"""{INPUT_TTL}
<http://iri.nidash.org/fs-old> a prov:Agent, prov:SoftwareAgent ;
    nidm:NIDM_0000164 <{Constants.FREESURFER}> ;
    <{schema}softwareVersion> "{version}" .
"""


@pytest.mark.parametrize("schema", ["https://schema.org/", "http://schema.org/"])
def test_an_unknown_version_does_not_reuse_a_versioned_agent(tmp_path, schema):
    # no stamp and an RCS-id header: this run's version is unknown, so it must not be
    # attributed to the 6.0.0 agent an earlier run wrote
    g, _ = _run(tmp_path, _subject_dir(tmp_path), nidm_text=_prior("6.0.0", schema))
    old = URIRef("http://iri.nidash.org/fs-old")
    others = [a for a in fs_agents(g) if a != old]
    assert len(others) == 1 and versions(g, others[0]) == []
    assert not list(g.subjects(WAS_ASSOCIATED_WITH, old))
    assert not [b for b in g.subjects(PROV_AGENT, old)]


def test_an_agent_versioned_under_http_schema_is_reused_for_the_same_version(tmp_path):
    g, _ = _run(tmp_path, _subject_dir(tmp_path, FS8_STAMP + "\n"),
                nidm_text=_prior("8.0.0", "http://schema.org/"))
    assert fs_agents(g) == [URIRef("http://iri.nidash.org/fs-old")]
    assert versions(g, fs_agents(g)[0]) == ["8.0.0"]
