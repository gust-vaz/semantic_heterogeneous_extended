from datetime import datetime


def _write_csv(path, text):
    path.write_text(text, encoding="utf-8")


def test_load_csv_folder_then_query(make_session, tmp_path):
    folder = tmp_path / "src"
    folder.mkdir()
    _write_csv(folder / "y2001.csv",
               "city,RefDate,ocorrencias\nPiracicaba,2001-12-31,5\n")
    s = make_session("preprocess")
    s.load_csv(str(folder), date_field="RefDate")
    assert s.count({"city": "Piracicaba"}) == 1


def test_apply_operations_csv_translates_query(make_session, tmp_path):
    folder = tmp_path / "src"
    folder.mkdir()
    _write_csv(folder / "y2001.csv",
               "cid,RefDate,ocorrencias\nOldName,2001-12-31,5\n")
    ops = tmp_path / "ops.csv"
    _write_csv(ops, "from;to;type;valid_from;field\nOldName;NewName;translation;2002-01-01;cid\n")

    s = make_session("preprocess")
    s.load_csv(str(folder), date_field="RefDate")
    s.apply_operations_csv(str(ops))
    # the old record is now reachable under the current (new) term
    assert s.count({"cid": "NewName"}) == 1


def _yearly_folder(tmp_path):
    folder = tmp_path / "source_data"
    folder.mkdir()
    for year in (1987, 1988, 2003, 2004):
        _write_csv(folder / f"mortalidade_9_processed_{year}.csv",
                   f"cid,RefDate,ocorrencias\nC{year},{year}-12-31,1\n")
    return folder


def test_load_csv_takes_only_the_files_of_a_year_window(make_session, tmp_path):
    folder = _yearly_folder(tmp_path)
    s = make_session("preprocess")
    assert s.load_csv(str(folder), years=(1988, 2003)) == 2
    assert s.count({"cid": "C1988"}) == 1 and s.count({"cid": "C2003"}) == 1
    assert s.count({"cid": "C1987"}) == 0 and s.count({"cid": "C2004"}) == 0
    assert sorted(p.name for p in folder.iterdir()) == [   # the source folder is untouched
        f"mortalidade_9_processed_{y}.csv" for y in (1987, 1988, 2003, 2004)]


def test_load_csv_refuses_a_window_with_no_files(make_session, tmp_path):
    import pytest
    folder = _yearly_folder(tmp_path)
    with pytest.raises(ValueError, match="1990-1995"):
        make_session().load_csv(str(folder), years=(1990, 1995))


def test_load_csv_builds_one_index_per_field(make_session, tmp_path):
    folder = _yearly_folder(tmp_path)
    s = make_session("preprocess")
    s.load_csv(str(folder), index=["cid", "RefDate"])
    keys = [list(spec["key"]) for spec in
            s._collection.collection.collection_processed.index_information().values()]
    assert [("cid", 1)] in keys and [("RefDate", 1)] in keys


def test_parse_years():
    import pytest
    from mellow_cli.session import parse_years
    assert parse_years("1988-2003") == (1988, 2003)
    assert parse_years("1996") == (1996, 1996)
    with pytest.raises(ValueError):
        parse_years("2003-1988")
