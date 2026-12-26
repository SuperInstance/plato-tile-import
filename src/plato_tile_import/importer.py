"""Tile import/export across multiple formats."""

import csv
import json
import os
import re


class TileImporter:
    """Import tiles from JSON, JSONL, CSV, Markdown or plaintext.

    Every importer returns a list of plain dicts with the keys "content",
    "domain" and (for CSV) "confidence".
    """

    #: Confidence used when a CSV row carries no confidence value.
    DEFAULT_CONFIDENCE = 0.5

    def import_json(self, path: str) -> list[dict]:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else [data]

    def import_jsonl(self, path: str) -> list[dict]:
        tiles = []
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    tiles.append(json.loads(line))
        return tiles

    def import_csv(self, path: str, content_col: str = "content",
                   domain_col: str = "domain", conf_col: str = "confidence") -> list[dict]:
        tiles = []
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                tiles.append({
                    "content": self._cell(row, content_col),
                    "domain": self._cell(row, domain_col),
                    "confidence": self._confidence(row, conf_col),
                })
        return tiles

    def import_markdown(self, path: str) -> list[dict]:
        with open(path, encoding="utf-8") as f:
            text = f.read()
        tiles = []
        for heading in re.finditer(r"^#+\s+(.+)$", text, re.MULTILINE):
            tiles.append({"content": heading.group(1), "domain": "heading"})
        for line in text.split("\n"):
            line = line.strip()
            if line and not line.startswith("#") and not line.startswith("```"):
                tiles.append({"content": line, "domain": "text"})
        return tiles

    def import_plaintext(self, path: str) -> list[dict]:
        with open(path, encoding="utf-8") as f:
            text = f.read()
        tiles = []
        for para in text.split("\n\n"):
            para = para.strip()
            if para:
                tiles.append({"content": para, "domain": "text"})
        return tiles

    def export_json(self, tiles: list[dict], path: str):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(tiles, f, indent=2)

    def export_jsonl(self, tiles: list[dict], path: str):
        with open(path, "w", encoding="utf-8") as f:
            for t in tiles:
                f.write(json.dumps({k: v for k, v in t.items() if not k.startswith("_")}) + "\n")

    def export_csv(self, tiles: list[dict], path: str):
        keys = ["content", "domain", "confidence"]
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=keys, extrasaction="ignore")
            writer.writeheader()
            for t in tiles:
                writer.writerow({k: t.get(k, "") for k in keys})

    def detect_format(self, path: str) -> str:
        ext = os.path.splitext(path)[1].lower()
        if ext == ".jsonl":
            return "jsonl"
        if ext == ".json":
            return "json"
        if ext == ".csv":
            return "csv"
        if ext in (".md", ".markdown"):
            return "markdown"
        return "plaintext"

    def auto_import(self, path: str) -> list[dict]:
        fmt = self.detect_format(path)
        return {"json": self.import_json, "jsonl": self.import_jsonl,
                "csv": self.import_csv, "markdown": self.import_markdown,
                "plaintext": self.import_plaintext}[fmt](path)

    @staticmethod
    def _cell(row: dict, column: str) -> str:
        """Text of a CSV cell; a missing or empty cell becomes an empty string."""
        value = row.get(column)
        return value if isinstance(value, str) else ""

    @classmethod
    def _confidence(cls, row: dict, column: str) -> float:
        """Confidence of a CSV row; a missing or empty cell uses the default."""
        raw = row.get(column)
        if raw is None:
            return cls.DEFAULT_CONFIDENCE
        raw = raw.strip()
        if not raw:
            return cls.DEFAULT_CONFIDENCE
        try:
            return float(raw)
        except ValueError:
            raise ValueError(
                "invalid confidence value {!r} in column {!r}".format(raw, column)
            ) from None
