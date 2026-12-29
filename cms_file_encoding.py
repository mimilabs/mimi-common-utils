# Databricks notebook source
"""Choose a CMS source file codec before Spark can silently replace bytes."""

import codecs
from pathlib import Path


def cms_csv_encoding(path, legacy_encoding="windows-1252"):
    """Read the entire file in chunks and accept only a strict decoder."""
    chunk_size = 1024 * 1024
    path = Path(path)
    for encoding in ("UTF-8", legacy_encoding):
        decoder = codecs.getincrementaldecoder(encoding)(errors="strict")
        try:
            with path.open("rb") as source:
                for chunk in iter(lambda: source.read(chunk_size), b""):
                    decoder.decode(chunk)
                decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            continue
        return encoding

    raise ValueError(f"{path}: source text is neither UTF-8 nor {legacy_encoding}")
