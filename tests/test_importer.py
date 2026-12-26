"""Tests for the TileImporter public API.

All tests are deterministic: they work on files created in pytest's tmp_path
and never touch the network, the clock or any shared state.
"""

import csv
import json

import pytest

from plato_tile_import import TileImporter


@pytest.fixture
def importer():
    return TileImporter()


def write(path, text):
    path.write_text(text, encoding="utf-8")
    return path


# --------------------------------------------------------------------------
# import_json
# --------------------------------------------------------------------------


def test_import_json_list(importer, tmp_path):
    path = write(tmp_path / "tiles.json", json.dumps([{"content": "a"}, {"content": "b"}]))
    tiles = importer.import_json(str(path))
    assert tiles == [{"content": "a"}, {"content": "b"}]


def test_import_json_single_object_is_wrapped(importer, tmp_path):
    path = write(tmp_path / "tile.json", json.dumps({"content": "a"}))
    assert importer.import_json(str(path)) == [{"content": "a"}]


def test_import_json_empty_list(importer, tmp_path):
    path = write(tmp_path / "tiles.json", "[]")
    assert importer.import_json(str(path)) == []


def test_import_json_invalid_raises(importer, tmp_path):
    path = write(tmp_path / "bad.json", "{not json")
    with pytest.raises(json.JSONDecodeError):
        importer.import_json(str(path))


def test_import_json_missing_file_raises(importer, tmp_path):
    with pytest.raises(FileNotFoundError):
        importer.import_json(str(tmp_path / "nope.json"))


def test_import_json_reads_utf8(importer, tmp_path):
    path = write(tmp_path / "tiles.json", json.dumps([{"content": "café ☕"}]))
    assert importer.import_json(str(path))[0]["content"] == "café ☕"


# --------------------------------------------------------------------------
# import_jsonl
# --------------------------------------------------------------------------


def test_import_jsonl_skips_blank_lines(importer, tmp_path):
    path = write(tmp_path / "tiles.jsonl", '{"content": "a"}\n\n{"content": "b"}\n')
    assert importer.import_jsonl(str(path)) == [{"content": "a"}, {"content": "b"}]


def test_import_jsonl_empty_file(importer, tmp_path):
    path = write(tmp_path / "tiles.jsonl", "")
    assert importer.import_jsonl(str(path)) == []


def test_import_jsonl_invalid_line_raises(importer, tmp_path):
    path = write(tmp_path / "tiles.jsonl", '{"content": "a"}\nnope\n')
    with pytest.raises(json.JSONDecodeError):
        importer.import_jsonl(str(path))


def test_import_jsonl_missing_file_raises(importer, tmp_path):
    with pytest.raises(FileNotFoundError):
        importer.import_jsonl(str(tmp_path / "nope.jsonl"))


# --------------------------------------------------------------------------
# import_csv
# --------------------------------------------------------------------------


def test_import_csv_basic(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\nhello,test,0.9\n")
    assert importer.import_csv(str(path)) == [
        {"content": "hello", "domain": "test", "confidence": 0.9}
    ]


def test_import_csv_custom_columns(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "text,area,score\nhello,test,0.25\n")
    assert importer.import_csv(str(path), content_col="text", domain_col="area",
                               conf_col="score") == [
        {"content": "hello", "domain": "test", "confidence": 0.25}
    ]


def test_import_csv_header_only(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\n")
    assert importer.import_csv(str(path)) == []


def test_import_csv_missing_confidence_column_uses_default(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "content,domain\nhello,test\n")
    assert importer.import_csv(str(path)) == [
        {"content": "hello", "domain": "test", "confidence": TileImporter.DEFAULT_CONFIDENCE}
    ]


def test_import_csv_empty_confidence_cell_uses_default(importer, tmp_path):
    """Regression: an empty confidence cell used to raise ValueError from float()."""
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\nhello,test,\n")
    assert importer.import_csv(str(path)) == [
        {"content": "hello", "domain": "test", "confidence": TileImporter.DEFAULT_CONFIDENCE}
    ]


def test_import_csv_short_row_does_not_crash(importer, tmp_path):
    """Regression: a row with missing trailing cells used to raise TypeError."""
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\nhello,test,0.9\nshort\n")
    assert importer.import_csv(str(path)) == [
        {"content": "hello", "domain": "test", "confidence": 0.9},
        {"content": "short", "domain": "", "confidence": TileImporter.DEFAULT_CONFIDENCE},
    ]


def test_import_csv_invalid_confidence_raises(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\nhello,test,abc\n")
    with pytest.raises(ValueError, match="invalid confidence value"):
        importer.import_csv(str(path))


def test_import_csv_empty_file(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "")
    assert importer.import_csv(str(path)) == []


def test_import_csv_missing_file_raises(importer, tmp_path):
    with pytest.raises(FileNotFoundError):
        importer.import_csv(str(tmp_path / "nope.csv"))


# --------------------------------------------------------------------------
# import_markdown
# --------------------------------------------------------------------------


def test_import_markdown_headings_and_text(importer, tmp_path):
    path = write(tmp_path / "doc.md", "# Title\n\nBody text.\n\n## Section\n\nMore text.\n")
    tiles = importer.import_markdown(str(path))
    assert [t["content"] for t in tiles] == ["Title", "Section", "Body text.", "More text."]
    assert [t["domain"] for t in tiles] == ["heading", "heading", "text", "text"]


def test_import_markdown_without_headings(importer, tmp_path):
    path = write(tmp_path / "doc.md", "just a line\n")
    assert importer.import_markdown(str(path)) == [{"content": "just a line", "domain": "text"}]


def test_import_markdown_empty_file(importer, tmp_path):
    path = write(tmp_path / "doc.md", "")
    assert importer.import_markdown(str(path)) == []


# --------------------------------------------------------------------------
# import_plaintext
# --------------------------------------------------------------------------


def test_import_plaintext_splits_paragraphs(importer, tmp_path):
    path = write(tmp_path / "doc.txt", "First para.\n\nSecond para.\n")
    assert importer.import_plaintext(str(path)) == [
        {"content": "First para.", "domain": "text"},
        {"content": "Second para.", "domain": "text"},
    ]


def test_import_plaintext_empty_file(importer, tmp_path):
    path = write(tmp_path / "doc.txt", "")
    assert importer.import_plaintext(str(path)) == []


def test_import_plaintext_reads_utf8(importer, tmp_path):
    path = write(tmp_path / "doc.txt", "café ☕\n")
    assert importer.import_plaintext(str(path))[0]["content"] == "café ☕"


# --------------------------------------------------------------------------
# exports
# --------------------------------------------------------------------------


def test_export_json_roundtrip(importer, tmp_path):
    out = tmp_path / "out.json"
    tiles = [{"content": "a", "domain": "d", "confidence": 0.5}]
    importer.export_json(tiles, str(out))
    assert json.loads(out.read_text(encoding="utf-8")) == tiles
    assert importer.import_json(str(out)) == tiles


def test_export_json_empty_list(importer, tmp_path):
    out = tmp_path / "out.json"
    importer.export_json([], str(out))
    assert json.loads(out.read_text(encoding="utf-8")) == []


def test_export_jsonl_skips_private_keys(importer, tmp_path):
    out = tmp_path / "out.jsonl"
    importer.export_jsonl([{"content": "a", "_source": "secret"}], str(out))
    line = out.read_text(encoding="utf-8").strip()
    assert json.loads(line) == {"content": "a"}


def test_export_jsonl_roundtrip(importer, tmp_path):
    out = tmp_path / "out.jsonl"
    tiles = [{"content": "a", "domain": "d", "confidence": 0.5}]
    importer.export_jsonl(tiles, str(out))
    assert importer.import_jsonl(str(out)) == tiles


def test_export_jsonl_empty_list(importer, tmp_path):
    out = tmp_path / "out.jsonl"
    importer.export_jsonl([], str(out))
    assert out.read_text(encoding="utf-8") == ""


def test_export_csv_writes_header_and_rows(importer, tmp_path):
    out = tmp_path / "out.csv"
    importer.export_csv(
        [{"content": "a", "domain": "d", "confidence": 0.5, "extra": "ignored"}], str(out)
    )
    with open(out, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows[0] == ["content", "domain", "confidence"]
    assert rows[1] == ["a", "d", "0.5"]


def test_export_csv_empty_list_still_writes_header(importer, tmp_path):
    """Regression: exporting no tiles used to leave no file behind at all."""
    out = tmp_path / "out.csv"
    importer.export_csv([], str(out))
    assert out.exists()
    with open(out, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows == [["content", "domain", "confidence"]]


def test_export_csv_missing_keys_become_empty(importer, tmp_path):
    out = tmp_path / "out.csv"
    importer.export_csv([{"content": "a"}], str(out))
    with open(out, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows[1] == ["a", "", ""]


# --------------------------------------------------------------------------
# detect_format / auto_import
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name,expected",
    [
        ("tiles.jsonl", "jsonl"),
        ("tiles.json", "json"),
        ("tiles.csv", "csv"),
        ("doc.md", "markdown"),
        ("doc.markdown", "markdown"),
        ("doc.txt", "plaintext"),
        ("doc", "plaintext"),
        ("TILES.JSON", "json"),
        ("DOC.TXT", "plaintext"),
    ],
)
def test_detect_format(importer, name, expected):
    assert importer.detect_format(name) == expected


def test_auto_import_json(importer, tmp_path):
    path = write(tmp_path / "tiles.json", json.dumps([{"content": "a"}]))
    assert importer.auto_import(str(path)) == [{"content": "a"}]


def test_auto_import_jsonl(importer, tmp_path):
    path = write(tmp_path / "tiles.jsonl", '{"content": "a"}\n')
    assert importer.auto_import(str(path)) == [{"content": "a"}]


def test_auto_import_csv(importer, tmp_path):
    path = write(tmp_path / "tiles.csv", "content,domain,confidence\nhello,test,0.9\n")
    assert importer.auto_import(str(path)) == [
        {"content": "hello", "domain": "test", "confidence": 0.9}
    ]


def test_auto_import_markdown(importer, tmp_path):
    path = write(tmp_path / "doc.md", "# Title\n")
    assert importer.auto_import(str(path)) == [{"content": "Title", "domain": "heading"}]


def test_auto_import_plaintext(importer, tmp_path):
    path = write(tmp_path / "doc.txt", "Hello there.\n")
    assert importer.auto_import(str(path)) == [
        {"content": "Hello there.", "domain": "text"}
    ]


def test_auto_import_unknown_extension_uses_plaintext(importer, tmp_path):
    path = write(tmp_path / "doc.dat", "Hello there.\n")
    assert importer.auto_import(str(path)) == [
        {"content": "Hello there.", "domain": "text"}
    ]


# --------------------------------------------------------------------------
# package surface
# --------------------------------------------------------------------------


def test_package_exports_importer():
    import plato_tile_import

    assert plato_tile_import.TileImporter is TileImporter
    assert plato_tile_import.__version__ == "0.1.0"


def test_default_confidence_value():
    assert TileImporter.DEFAULT_CONFIDENCE == 0.5
