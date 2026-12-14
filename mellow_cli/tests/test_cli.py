from mellow_cli.__main__ import build_parser, resolve_mongo_uri


def test_parser_reads_query_subcommand():
    args = build_parser().parse_args(
        ["query", "--deployment", "rs3", "--db", "mortality", "{'cid': 'X'}"])
    assert args.command == "query"
    assert args.deployment == "rs3"
    assert args.db == "mortality"
    assert args.query == "{'cid': 'X'}"


def test_bare_invocation_has_no_command():
    args = build_parser().parse_args([])
    assert args.command is None


def test_resolve_mongo_uri_prefers_explicit_override():
    assert resolve_mongo_uri(deployment=None, mongo_uri="mongodb://x:1") == "mongodb://x:1"


def test_resolve_mongo_uri_single_default():
    assert resolve_mongo_uri(deployment="single", mongo_uri=None) == \
        "mongodb://localhost:27017/?directConnection=true"


def test_main_up_without_deployment_errors_cleanly(capsys):
    from mellow_cli.__main__ import main
    rc = main(["up"])
    assert rc == 1
    assert "deployment" in capsys.readouterr().err.lower()


def test_parser_accepts_the_sharded_deployments():
    for name in ("sh1", "sh4", "sh7", "sh8"):
        assert build_parser().parse_args(["up", "--deployment", name]).deployment == name


def test_parser_accepts_every_deployment_the_cli_can_bring_up():
    # The parser kept its own hard-coded list, so a deployment added to the map
    # was still refused at the command line.
    from mellow_cli.deployment import DEPLOYMENTS
    for name in DEPLOYMENTS:
        assert build_parser().parse_args(["connect", "--deployment", name]).deployment == name


def test_up_without_deployment_lists_every_choice(capsys):
    from mellow_cli.__main__ import main
    assert main(["up"]) == 1
    err = capsys.readouterr().err
    assert all(name in err for name in ("single", "rs3", "rs5", "sh1", "sh4", "sh7", "sh8")), err


def test_parser_reads_a_shard_key_in_either_dict_syntax():
    from mellow_cli.repl import parse_dict
    for text in ("{'cid': 'hashed'}", '{"cid": "hashed"}'):
        args = build_parser().parse_args(["up", "--deployment", "sh7", "--shard-key", text])
        assert parse_dict(args.shard_key) == {"cid": "hashed"}


def test_the_shard_key_reaches_the_session(monkeypatch):
    import mellow_cli.__main__ as cli
    seen = {}
    monkeypatch.setattr(cli, "MellowSession", lambda *a, **kw: seen.update(kw))
    args = build_parser().parse_args(
        ["status", "--mongo-uri", "mongodb://x:1", "--db", "d", "--shard-key", "{'_id': 'hashed'}"])
    cli._make_session(args)
    assert seen["shard_key"] == {"_id": "hashed"}


def test_a_refused_session_is_an_error_message_not_a_traceback(monkeypatch, capsys):
    import mellow_cli.__main__ as cli

    def refuse(*a, **kw):
        raise ValueError("a sharded cluster has no secondaries to read from")
    monkeypatch.setattr(cli, "MellowSession", refuse)
    rc = cli.main(["status", "--mongo-uri", "mongodb://x:1", "--db", "d", "--read-node", "27018"])
    assert rc == 1
    assert "no secondaries" in capsys.readouterr().err


def test_load_passes_the_year_window_and_the_indexes(monkeypatch, capsys):
    import mellow_cli.__main__ as cli
    seen = {}

    class FakeSession:
        def load_csv(self, folder, **kw):
            seen.update(kw, folder=folder)
            return 16
    monkeypatch.setattr(cli, "_make_session", lambda args: FakeSession())
    rc = cli.main(["load", "--mongo-uri", "mongodb://x:1", "--db", "d", "src",
                   "--years", "1988-2003", "--index", "cid,municipio,UF"])
    assert rc == 0
    assert seen == {"folder": "src", "date_field": "RefDate", "years": (1988, 2003),
                    "index": ["cid", "municipio", "UF"]}
    assert "16 file(s)" in capsys.readouterr().out
