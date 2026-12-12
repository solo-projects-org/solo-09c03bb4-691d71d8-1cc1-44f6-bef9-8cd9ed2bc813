"""Streaming PLS (Pronunciation Lexicon Specification) parser + reading engine.

A pronunciation dictionary arrives as UTF-8 PLS XML, split across arbitrary
byte chunks::

    <?xml version="1.0" encoding="UTF-8"?>
    <lexicon version="1.0"
             xmlns="http://www.w3.org/2005/01/pronunciation-lexicon"
             xml:lang="zh-CN">
      <lexeme>
        <grapheme>单于</grapheme>
        <alias>蝉于</alias>
      </lexeme>
      ...
    </lexicon>

Domain rules (stricter than full PLS, on purpose):

* the root element must be ``lexicon`` (a namespace prefix is tolerated and
  stripped, so ``pls:lexicon`` works too);
* every child of ``lexicon`` must be a ``lexeme``;
* every ``lexeme`` contains exactly one ``grapheme`` and exactly one
  ``alias`` element, each holding non-empty character data and nothing else;
* text directly under ``lexicon`` may only be whitespace.

Every fully closed ``lexeme`` is handed to the sink once, in document order.
The parser is an expat wrapper, so a chunk may be a single byte and may split
a multibyte UTF-8 sequence, a tag name, an attribute or an entity reference;
the event stream is identical to feeding the whole document at once.  Only
the currently open lexeme is buffered, so memory is bounded by the largest
single entry, not by the number of entries.

The reading engine :func:`apply_reading` replaces original words with their
aliases.  When matches overlap, the match with the earliest start wins; at
the same start the longest grapheme wins; text produced by an alias is never
re-scanned.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Protocol

import xml.parsers.expat as expat

__all__ = ["LexiconParseError", "LexiconSink", "LexiconStreamParser", "apply_reading"]


class LexiconParseError(Exception):
    """Any PLS well-formedness or lexicon grammar error."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "LEX_PARSE_ERROR",
        line: int | None = None,
        column: int | None = None,
        offset: int | None = None,
        expat_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.line = line
        self.column = column
        self.offset = offset
        self.expat_code = expat_code

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "line": self.line,
            "column": self.column,
            "offset": self.offset,
        }


class LexiconSink(Protocol):
    def on_lexeme(self, grapheme: str, alias: str) -> None:
        """Called once when a ``</lexeme>`` end tag is fully parsed."""


def _local_name(name: str) -> str:
    """Strip an optional namespace prefix (``pls:lexicon`` -> ``lexicon``)."""
    return name.split(":", 1)[-1]


@dataclass
class _ActiveLexeme:
    grapheme: list[str] = field(default_factory=list)
    alias: list[str] = field(default_factory=list)
    # Which child element is currently open (None between children).
    open_child: str | None = None


class LexiconStreamParser:
    """Incremental PLS parser; feed arbitrary byte chunks via :meth:`feed`."""

    def __init__(self, sink: LexiconSink) -> None:
        self._sink = sink
        self._parser = expat.ParserCreate()
        self._parser.StartElementHandler = self._on_start
        self._parser.EndElementHandler = self._on_end
        self._parser.CharacterDataHandler = self._on_char
        self._parser.ProcessingInstructionHandler = self._on_pi
        self._parser.CommentHandler = self._on_comment

        self._root_seen = False
        self._lexicon_seen = False
        self._lexicon_ended = False
        self._depth = 0
        self._active: _ActiveLexeme | None = None
        self._error: LexiconParseError | None = None

    # -- public API ---------------------------------------------------------

    def feed(self, chunk: bytes) -> None:
        if self._error is not None:
            raise self._error
        if not isinstance(chunk, (bytes, bytearray)):
            err = LexiconParseError("parser expects bytes chunks")
            self._error = err
            raise err
        try:
            self._parser.Parse(bytes(chunk), False)
        except expat.ExpatError as exc:
            raise self._wrap_expat(exc) from exc
        except LexiconParseError as exc:
            self._error = exc
            raise
        except Exception as exc:  # pragma: no cover - defensive
            err = LexiconParseError(f"XML parser failure: {exc}")
            self._error = err
            raise err from exc

    def finish(self) -> None:
        """Signal end of input and flush expat; raise on truncation."""
        if self._error is not None:
            raise self._error
        try:
            self._parser.Parse(b"", True)
        except expat.ExpatError as exc:
            raise self._wrap_expat(exc) from exc
        except LexiconParseError as exc:
            self._error = exc
            raise

        if not self._lexicon_seen:
            err = LexiconParseError(
                "缺少根元素 <lexicon>：输入为空或未包含词典根节点",
                code="LEX_TRUNCATED",
            )
            self._error = err
            raise err
        if self._active is not None:  # pragma: no cover - expat already raises
            err = LexiconParseError("存在未闭合的 <lexeme>（截断）", code="LEX_TRUNCATED")
            self._error = err
            raise err

    @property
    def lexicon_ended(self) -> bool:
        return self._lexicon_ended

    # -- expat callbacks ----------------------------------------------------

    def _wrap_expat(self, exc: expat.ExpatError) -> LexiconParseError:
        no_element_code = getattr(expat.errors, "XML_ERROR_NO_ELEMENT_FOUND", 3)
        code = (
            "LEX_TRUNCATED"
            if getattr(exc, "code", None) == no_element_code
            else "LEX_PARSE_ERROR"
        )
        err = LexiconParseError(
            str(exc),
            code=code,
            line=getattr(exc, "lineno", None),
            column=getattr(exc, "offset", None),
            expat_code=getattr(exc, "code", None),
        )
        self._error = err
        return err

    def _on_pi(self, target: str, data: str) -> None:
        return None

    def _on_comment(self, data: str) -> None:
        return None

    def _on_start(self, name: str, attrs: dict[str, str]) -> None:
        local = _local_name(name)
        self._depth += 1

        if self._depth == 1:
            if self._root_seen:
                raise LexiconParseError(f"存在多个根元素：<{name}>")
            self._root_seen = True
            if local != "lexicon":
                raise LexiconParseError(
                    f"词典根元素必须是 <lexicon>，实际得到 <{name}>",
                    code="LEX_GRAMMAR_ERROR",
                )
            self._lexicon_seen = True
            return

        if self._lexicon_ended:
            raise LexiconParseError(
                f"</lexicon> 之后不允许出现元素 <{name}>",
                code="LEX_GRAMMAR_ERROR",
            )

        if self._depth == 2:
            if local != "lexeme":
                raise LexiconParseError(
                    f"<lexicon> 下只允许 <lexeme>，遇到 <{name}>",
                    code="LEX_GRAMMAR_ERROR",
                )
            self._active = _ActiveLexeme()
            return

        # depth == 3: the only legal children of a lexeme.
        if self._depth == 3 and self._active is not None:
            if local not in ("grapheme", "alias"):
                raise LexiconParseError(
                    f"<lexeme> 只允许 <grapheme> 和 <alias>，遇到 <{name}>",
                    code="LEX_GRAMMAR_ERROR",
                )
            if getattr(self._active, local) or self._active.open_child == local:
                raise LexiconParseError(
                    f"每个 <lexeme> 只能含一个 <{local}>，出现了重复元素",
                    code="LEX_GRAMMAR_ERROR",
                )
            self._active.open_child = local
            return

        raise LexiconParseError(
            f"词典中不允许更深的嵌套元素 <{name}>",
            code="LEX_GRAMMAR_ERROR",
        )

    def _on_char(self, data: str) -> None:
        active = self._active
        if active is not None and active.open_child is not None:
            getattr(active, active.open_child).append(data)
            return
        # Whitespace directly under <lexicon> (indentation/newlines) is fine.
        if data and data.strip():
            snippet = data.strip()[:20]
            raise LexiconParseError(
                f"<lexicon> 下的非空白文本必须放在 <lexeme> 中，遇到：{snippet!r}",
                code="LEX_GRAMMAR_ERROR",
            )

    def _on_end(self, name: str) -> None:
        local = _local_name(name)

        if local == "lexeme":
            if self._active is None:
                raise LexiconParseError(
                    "遇到多余的 </lexeme>", code="LEX_GRAMMAR_ERROR"
                )
            active = self._active
            self._active = None
            self._depth -= 1

            if active.open_child is not None:  # pragma: no cover - expat guards
                raise LexiconParseError(
                    "<lexeme> 子元素未闭合", code="LEX_GRAMMAR_ERROR"
                )
            if not active.grapheme or not active.alias:
                raise LexiconParseError(
                    "每个 <lexeme> 必须含一对非空的 <grapheme> 和 <alias>",
                    code="LEX_GRAMMAR_ERROR",
                )
            grapheme = "".join(active.grapheme).strip()
            alias = "".join(active.alias).strip()
            if not grapheme or not alias:
                raise LexiconParseError(
                    "每个 <lexeme> 必须含一对非空的 <grapheme> 和 <alias>",
                    code="LEX_GRAMMAR_ERROR",
                )
            self._sink.on_lexeme(grapheme, alias)
            return

        if local == "lexicon":
            if not self._lexicon_seen:  # pragma: no cover - expat guards
                raise LexiconParseError(
                    "意外的 </lexicon>", code="LEX_GRAMMAR_ERROR"
                )
            self._lexicon_ended = True
            self._depth -= 1
            return

        if local in ("grapheme", "alias") and self._active is not None:
            self._active.open_child = None
        self._depth -= 1


def apply_reading(text: str, entries: Iterable[tuple[str, str]]) -> str:
    """Apply grapheme -> alias replacements to ``text``.

    ``entries`` is an iterable of ``(grapheme, alias)`` pairs with non-empty
    graphemes.  Overlap policy: earliest start position wins; among matches
    starting at the same position the longest grapheme wins; alias output is
    appended verbatim and never re-scanned for further replacements.
    """
    # Index every match by its start position, keeping the longest grapheme
    # per position.  The table size is bounded by the length of one line.
    longest_at: dict[int, tuple[str, str]] = {}
    for grapheme, alias in entries:
        if not grapheme:
            continue
        start = 0
        while True:
            pos = text.find(grapheme, start)
            if pos < 0:
                break
            current = longest_at.get(pos)
            if current is None or len(grapheme) > len(current[0]):
                longest_at[pos] = (grapheme, alias)
            start = pos + 1  # keep overlapping occurrences

    if not longest_at:
        return text

    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        hit = longest_at.get(i)
        if hit is None:
            out.append(text[i])
            i += 1
            continue
        grapheme, alias = hit
        out.append(alias)  # alias text is never re-scanned
        i += len(grapheme)
    return "".join(out)
