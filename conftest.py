# pytest, in its default import mode, puts the directory of this file first on
# sys.path, so the tests in tests/ import segstats_jsonld from this checkout and
# not from an installed copy, whichever directory pytest is started from.
