import re
from argparse import Namespace
from collections.abc import Iterator
from typing import Any, NamedTuple
from weakref import WeakKeyDictionary

import duckdb
import sqlglot
from sqlglot.dialects.duckdb import DuckDB

from .snapshot import NAME, Fence, Snapshot, Table, fold_ascii

INTEGER = {"TINYINT": 3, "SMALLINT": 5, "INTEGER": 10, "BIGINT": 19, "HUGEINT": 39}
ID = rf'(?:{NAME}|"{NAME}")'
DECIMAL = r"DECIMAL\((\d+),(\d+)\)"
_PLAIN_NAME = re.compile(NAME)
_QUOTED_NAME = re.compile(rf'"{NAME}"')
_SAFE_TOKEN = re.compile(r"[ \t\n\r\f\x21-\x7e]+")
_GAP_PART = re.compile(r"[ \t\n\r\f]+|--[^\r\n]*|/\*")
_BLOCK_COMMENT_DELIMITER = re.compile(r"/\*|\*/")
_LINE_BREAK = re.compile(r"[\r\n]")
_LINE_BREAK_SEQ = re.compile(r"\r\n|[\r\n]")
_DIGITS = r"[0-9]++(?:_[0-9]++)*+"
_DOLLAR_DELIM = re.compile(r"\$(?:[A-Za-z_\x80-\U0010ffff][A-Za-z_0-9\x80-\U0010ffff]*+)?\$")
_DOLLAR_PARAM = re.compile(rf"\${_DIGITS}")
_NUMBER_TOKEN = re.compile(rf"(?:{_DIGITS}(?:\.(?!\.)(?:{_DIGITS})?)?|\.{_DIGITS})(?:[Ee][+-]?{_DIGITS})?")
_IDENT_TOKEN = re.compile(r"[A-Za-z_\x80-\U0010ffff][A-Za-z_0-9$\x80-\U0010ffff]*+")
_ESCAPE_CONT = re.compile(r"[ \t\f]*+(?:--[^\r\n]*+)?[\r\n](?:[ \t\r\n\f]++|--[^\r\n]*+)*+'")
_JOIN_MODIFIERS = frozenset({
    sqlglot.TokenType.LEFT,
    sqlglot.TokenType.RIGHT,
    sqlglot.TokenType.FULL,
    sqlglot.TokenType.INNER,
    sqlglot.TokenType.OUTER,
    sqlglot.TokenType.CROSS,
    sqlglot.TokenType.NATURAL,
    sqlglot.TokenType.SEMI,
    sqlglot.TokenType.ANTI,
    sqlglot.TokenType.ASOF,
    sqlglot.TokenType.POSITIONAL,
})
_CLAUSE_ENDERS = frozenset({
    sqlglot.TokenType.SELECT,
    sqlglot.TokenType.WHERE,
    sqlglot.TokenType.GROUP_BY,
    sqlglot.TokenType.HAVING,
    sqlglot.TokenType.QUALIFY,
    sqlglot.TokenType.ORDER_BY,
    sqlglot.TokenType.LIMIT,
    sqlglot.TokenType.OFFSET,
    sqlglot.TokenType.FETCH,
    sqlglot.TokenType.WINDOW,
    sqlglot.TokenType.UNION,
    sqlglot.TokenType.INTERSECT,
    sqlglot.TokenType.EXCEPT,
    sqlglot.TokenType.SEMICOLON,
})
_TEMPORAL_WITH = frozenset({
    sqlglot.TokenType.TIMESTAMPNTZ,
    sqlglot.TokenType.TIME,
    sqlglot.TokenType.TIMESTAMPTZ,
    sqlglot.TokenType.TIMESTAMP,
})
_QUOTED_NAME_STRING_TYPES = frozenset({
    sqlglot.TokenType.BYTE_STRING,
    sqlglot.TokenType.HEREDOC_STRING,
})
_STAR_PREFIXES = frozenset({
    sqlglot.TokenType.SELECT,
    sqlglot.TokenType.ALL,
    sqlglot.TokenType.DISTINCT,
    sqlglot.TokenType.COMMA,
    sqlglot.TokenType.DOT,
    sqlglot.TokenType.COLON,
    sqlglot.TokenType.L_PAREN,
    sqlglot.TokenType.R_PAREN,
    sqlglot.TokenType.ORDER_BY,
    sqlglot.TokenType.GROUP_BY,
})
_STAR_NAME_ENDERS = frozenset({
    sqlglot.TokenType.COMMA,
    sqlglot.TokenType.FROM,
    sqlglot.TokenType.JOIN,
    sqlglot.TokenType.TABLE,
    sqlglot.TokenType.USING,
    sqlglot.TokenType.WITH,
    sqlglot.TokenType.ALIAS,
})

class Source(NamedTuple):
    side: str
    kind: str
    start: int
    end: int
    line: int
    column: int
    end_line: int
    end_column: int

class Column(NamedTuple):
    alias: str
    name: str
    type: str
    binding: str = ""  # Exposed CTE name, independent of base column lineage.

class Predicate(NamedTuple):
    column: Column
    test: str

class QueryBinding(NamedTuple):
    snap: Snapshot
    meta: tuple[str, str, str, str, str, str]
    state: tuple[Any, ...]


class LexedSQL(NamedTuple):
    tokens: list[sqlglot.Token]
    text: str
    starts: dict[int, int]
    ends: dict[int, int]
    last_start: int
_ORIGINALS: WeakKeyDictionary["Query", QueryBinding] = WeakKeyDictionary()

def valid_source(source: object) -> bool:
    return type(source) is Source and type(source.side) is str and type(source.kind) is str and all(type(x) is int and x >= 0 for x in source[2:])

def freeze_value(x: object) -> Any:
    t = type(x)
    if t is str or (t is Source and valid_source(x)):
        return x
    if isinstance(x, (list, tuple)) and t in (Column, Predicate, Table, list, tuple):
        return t, tuple(freeze_value(v) for v in x)
    if t is dict and isinstance(x, dict):
        return dict, tuple((freeze_value(k), freeze_value(v)) for k, v in x.items())
    raise ValueError("CHECK_C")

def snapshot_query(q: "Query") -> QueryBinding:
    return QueryBinding(q.snap, (q.sql, q.side, q.fact, q.fact_key, q.by, q.measure_name), tuple(freeze_value(v) for v in (q.snap.tables, q.base, q.family, q.group, q.group_span, q.measure, q.measure_span, q.sources, q.scans, q.names, q.inputs, q.filters, q.qualifies, q.joins, q.orders, q.predicates)))

def source_location(sql: str, i: int) -> tuple[int, int]:
    return sql.count("\n", 0, i) + 1, i - sql.rfind("\n", 0, i)


def _identifier_error(sql: str, side: str, offset: int) -> Fence:
    # IDENTIFIER covers invalid identifiers, unsafe separators, and non-ASCII SQL outside string literals.
    line, col = source_location(sql, offset)
    return Fence(f"{side}:{line}:{col} IDENTIFIER")


def _validate_gap(sql: str, side: str, start: int, end: int) -> None:
    # SQLGlot skips characters that DuckDB can read as part of an identifier
    # and can desync on nested block comments.
    while start < end:
        part = _GAP_PART.match(sql, start, end)
        if part is None:
            if sql[start].isspace() or not sql[start].isascii():
                raise _identifier_error(sql, side, start)
            line, col = source_location(sql, start)
            raise Fence(f"{side}:{line}:{col} PARSE")
        start = part.end()
        if part[0] == "/*":
            depth = 1
            for delimiter in _BLOCK_COMMENT_DELIMITER.finditer(sql, start, end):
                depth += 1 if delimiter[0] == "/*" else -1
                if depth == 0:
                    start = delimiter.end()
                    break
            else:
                line, col = source_location(sql, part.start())
                raise Fence(f"{side}:{line}:{col} PARSE")


def _scan_escape_string(sql: str, start: int) -> int | None:
    """Scan a DuckDB E'...' / e'...' string starting at start, returning its exclusive end or None."""
    i, n = start + 2, len(sql)
    while True:
        while i < n:
            c = sql[i]
            if c == "\\":
                if i + 1 >= n:
                    return None
                i += 2
            elif c == "'":
                i += 1
                if i < n and sql[i] == "'":
                    i += 1
                else:
                    break
            else:
                i += 1
        else:
            return None
        if (cont := _ESCAPE_CONT.match(sql, i)) is None:
            break
        i = cont.end()
    return i


class _DuckDBTokenizer(DuckDB.Tokenizer):
    COMMANDS = DuckDB.Tokenizer.COMMANDS - DuckDB.Tokenizer.COMMANDS
    COMMAND_PREFIX_TOKENS = DuckDB.Tokenizer.COMMAND_PREFIX_TOKENS - {sqlglot.TokenType.BEGIN}

    def _scan_string(self, start: str) -> bool:
        if start in ("e'", "E'"):
            end = _scan_escape_string(self.sql, self._start)
            if end is None:
                raise sqlglot.errors.TokenError(f"Missing ' from {self._line}:{self._start}")
            raw = self.sql[self._start:end]
            if breaks := _LINE_BREAK_SEQ.findall(raw):
                self._line += len(breaks)
                self._col = len(raw) - max(raw.rfind("\n"), raw.rfind("\r")) - 1
            else:
                self._col += len(raw) - 1
            self._current = end
            self._end = end >= self.size
            self._char = self.sql[end - 1]
            self._peek = "" if self._end else self.sql[end]
            self._add(sqlglot.TokenType.BYTE_STRING, raw[2:-1])
            return True
        return super()._scan_string(start)


def _find_dollar_identifier(sql: str) -> int | None:
    """Return the first unquoted DuckDB identifier offset containing '$' without invoking DuckDB."""
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            if (brk := _LINE_BREAK.search(sql, i + 2)) is None:
                return None
            i = brk.end()
        elif ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 1
            for delimiter in _BLOCK_COMMENT_DELIMITER.finditer(sql, i + 2):
                depth += 1 if delimiter[0] == "/*" else -1
                if depth == 0:
                    i = delimiter.end()
                    break
            else:
                return None
        elif ch in ("'", '"'):
            i += 1
            while True:
                quote = sql.find(ch, i)
                if quote == -1:
                    return None
                i = quote + 1
                if i < n and sql[i] == ch:
                    i += 1
                else:
                    break
        elif ch in ("E", "e") and i + 1 < n and sql[i + 1] == "'":
            if (end := _scan_escape_string(sql, i)) is None:
                return None
            i = end
        elif ch == "$":
            if delim := _DOLLAR_DELIM.match(sql, i):
                close = sql.find(delim[0], delim.end())
                if close == -1:
                    return None
                i = close + len(delim[0])
            elif param := _DOLLAR_PARAM.match(sql, i):
                i = param.end()
            else:
                i += 1
        elif ("0" <= ch <= "9" or ch == ".") and (num := _NUMBER_TOKEN.match(sql, i)):
            i = num.end()
        elif ident := _IDENT_TOKEN.match(sql, i):
            if "$" in ident[0]:
                return i
            i = ident.end()
        else:
            i += 1
    return None


class _Frame:
    __slots__ = ("after_close", "distinct_stage", "kind", "mode")

    def __init__(self, kind: str, mode: str, after_close: str) -> None:
        self.kind = kind
        self.mode = mode
        self.after_close = after_close
        self.distinct_stage = 0


def _is_clause_ender(token_type: sqlglot.TokenType, folded: str) -> bool:
    return token_type in _CLAUSE_ENDERS or (
        token_type == sqlglot.TokenType.VAR and folded in ("group", "order")
    )


class _NameContext:
    """Track DuckDB syntactic name positions to distinguish quoted names from string literals."""

    __slots__ = ("frames", "prev_folded", "prev_type")

    def __init__(self) -> None:
        self.frames = [_Frame("query", "expr", "expr")]
        self.prev_type: sqlglot.TokenType | None = None
        self.prev_folded = ""

    def is_quoted_name(
        self,
        token_type: sqlglot.TokenType,
        folded: str,
        is_string: bool,
        next_type: sqlglot.TokenType | None = None,
    ) -> bool:
        frame = self.frames[-1]
        prev_type = self.prev_type
        prev_folded = self.prev_folded
        self.prev_type = token_type
        self.prev_folded = "" if prev_type == sqlglot.TokenType.DOT else folded
        distinct_stage = frame.distinct_stage
        frame.distinct_stage = 0

        if token_type == sqlglot.TokenType.R_PAREN:
            if len(self.frames) > 1 and frame.kind not in ("brace", "bracket"):
                closed = self.frames.pop()
                self.frames[-1].mode = closed.after_close
            return False

        if token_type == sqlglot.TokenType.R_BRACE:
            if len(self.frames) > 1 and frame.kind == "brace":
                closed = self.frames.pop()
                self.frames[-1].mode = closed.after_close
            return False

        if token_type == sqlglot.TokenType.R_BRACKET:
            if len(self.frames) > 1 and frame.kind == "bracket":
                closed = self.frames.pop()
                self.frames[-1].mode = closed.after_close
            return False

        if token_type == sqlglot.TokenType.L_BRACE:
            after = "expr" if frame.mode in ("alias", "from_as", "star_replace_as") else frame.mode
            self.frames.append(_Frame("brace", "expr", after))
            return False

        if token_type == sqlglot.TokenType.L_BRACKET:
            after = "expr" if frame.mode in ("alias", "from_as", "star_replace_as") else frame.mode
            self.frames.append(_Frame("bracket", "expr", after))
            return False

        if frame.kind == "names":
            if token_type == sqlglot.TokenType.L_PAREN:
                self.frames.append(_Frame("func", "expr", frame.mode))
                return False
            return is_string

        if token_type == sqlglot.TokenType.L_PAREN:
            if frame.kind == "query" and frame.mode == "cte_after_name":
                self.frames.append(_Frame("names", "expr", "cte_after_name"))
            elif frame.kind == "query" and frame.mode == "cte_as":
                self.frames.append(_Frame("query", "expr", "cte_after_body"))
            elif frame.kind == "query" and frame.mode == "from_target":
                self.frames.append(_Frame("query", "from_target", "from_item"))
            elif frame.kind == "query" and frame.mode == "from_table":
                self.frames.append(_Frame("func", "expr", "from_item"))
            elif frame.kind == "query" and frame.mode in ("from_alias", "using"):
                self.frames.append(_Frame("names", "expr", "from_item"))
            elif frame.kind in ("query", "func") and frame.mode == "star_exclude":
                self.frames.append(_Frame("names", "expr", "star"))
            elif frame.kind in ("query", "func") and frame.mode == "star_rename":
                self.frames.append(_Frame("names", "expr", "expr"))
            elif prev_type in (sqlglot.TokenType.VAR, sqlglot.TokenType.IDENTIFIER):
                self.frames.append(_Frame("func", "expr", frame.mode))
            else:
                after = "expr" if frame.mode in ("alias", "from_as", "star_replace_as") else frame.mode
                self.frames.append(_Frame("query", "expr", after))
            return False

        if frame.kind in ("brace", "bracket"):
            if frame.mode == "alias":
                if is_string:
                    return True
                frame.mode = "expr"
            elif token_type == sqlglot.TokenType.ALIAS and prev_type != sqlglot.TokenType.DOT:
                frame.mode = "alias"
            return False

        if frame.mode == "alias":
            if is_string:
                return True
            frame.mode = "expr"
            return False

        if frame.mode == "star_replace_as":
            if is_string:
                return True
            frame.mode = "star"
            return False

        if frame.kind in ("query", "func"):
            if frame.mode == "star":
                if token_type == sqlglot.TokenType.VAR and folded == "exclude":
                    frame.mode = "star_exclude"
                    return False
                if token_type == sqlglot.TokenType.REPLACE:
                    frame.mode = "star_replace"
                    return False
                if token_type == sqlglot.TokenType.RENAME:
                    frame.mode = "star_rename"
                    return False
                frame.mode = "expr"
            elif frame.mode in ("star_exclude", "star_rename"):
                if is_string:
                    return True
                if token_type == sqlglot.TokenType.DOT:
                    return False
                if token_type in _STAR_NAME_ENDERS or _is_clause_ender(token_type, folded):
                    frame.mode = "expr"
                else:
                    if next_type != sqlglot.TokenType.DOT:
                        frame.mode = "star" if frame.mode == "star_exclude" else "expr"
                    return False
            elif frame.mode == "star_replace":
                if prev_type != sqlglot.TokenType.DOT:
                    if token_type == sqlglot.TokenType.ALIAS:
                        frame.mode = "star_replace_as"
                        return False
                    if token_type == sqlglot.TokenType.RENAME:
                        frame.mode = "star_rename"
                        return False
                    if token_type == sqlglot.TokenType.IS:
                        frame.distinct_stage = 1
                        return False
                    if token_type == sqlglot.TokenType.NOT and distinct_stage == 1:
                        frame.distinct_stage = 2
                        return False
                    if token_type == sqlglot.TokenType.DISTINCT and distinct_stage in (1, 2):
                        frame.distinct_stage = 3
                        return False
                    if token_type == sqlglot.TokenType.FROM and distinct_stage == 3:
                        return False
                    if token_type in (sqlglot.TokenType.COMMA, sqlglot.TokenType.FROM) or _is_clause_ender(
                        token_type, folded
                    ):
                        frame.mode = "expr"
                    else:
                        return False
                else:
                    return False
            elif (
                frame.mode == "expr"
                and token_type == sqlglot.TokenType.STAR
                and (prev_type in _STAR_PREFIXES or (prev_type == sqlglot.TokenType.VAR and prev_folded == "by"))
            ):
                frame.mode = "star"
                return False

        if frame.kind == "func":
            if prev_type == sqlglot.TokenType.L_PAREN and token_type in (
                sqlglot.TokenType.SELECT,
                sqlglot.TokenType.WITH,
            ):
                frame.kind = "query"
            else:
                if token_type == sqlglot.TokenType.ALIAS and prev_type != sqlglot.TokenType.DOT:
                    frame.mode = "alias"
                return False

        if is_string and next_type == sqlglot.TokenType.COLON:
            return True

        mode = frame.mode
        if mode == "from_as":
            if is_string:
                return True
            frame.mode = "from_alias"
            return False

        if mode == "cte_name":
            if (
                token_type == sqlglot.TokenType.RECURSIVE
                and prev_type == sqlglot.TokenType.WITH
                and next_type not in (sqlglot.TokenType.ALIAS, sqlglot.TokenType.L_PAREN)
            ):
                return False
            if is_string:
                return True
            frame.mode = "cte_after_name"
            return False

        if mode == "cte_after_name":
            if token_type == sqlglot.TokenType.ALIAS:
                frame.mode = "cte_as"
                return False
            frame.mode = "expr"
        elif mode == "cte_as":
            if token_type == sqlglot.TokenType.NOT or (
                token_type == sqlglot.TokenType.VAR and folded == "materialized"
            ):
                return False
            if is_string:
                return True
            frame.mode = "expr"
        elif mode == "cte_after_body":
            if token_type == sqlglot.TokenType.COMMA:
                frame.mode = "cte_name"
                return False
            frame.mode = "expr"
        elif mode == "from_target":
            if is_string:
                return True
            if next_type == sqlglot.TokenType.COLON and token_type not in (
                sqlglot.TokenType.COMMA,
                sqlglot.TokenType.FROM,
                sqlglot.TokenType.JOIN,
            ):
                frame.mode = "from_table"
                return False
            if token_type in (
                sqlglot.TokenType.LATERAL,
                sqlglot.TokenType.ONLY,
                sqlglot.TokenType.COMMA,
                sqlglot.TokenType.FROM,
                sqlglot.TokenType.JOIN,
                sqlglot.TokenType.TABLE,
            ):
                return False
            if token_type == sqlglot.TokenType.ALIAS:
                frame.mode = "from_as"
                return False
            if (
                _is_clause_ender(token_type, folded)
                or token_type == sqlglot.TokenType.WITH
                or (token_type == sqlglot.TokenType.VALUES and next_type == sqlglot.TokenType.L_PAREN)
            ):
                frame.mode = "expr"
            else:
                frame.mode = "from_alias" if " " in folded else "from_table"
                return False
        elif mode == "from_dot":
            frame.mode = "from_alias" if " " in folded else "from_table"
            return False
        elif mode in ("from_table", "from_item", "from_alias"):
            if mode == "from_table" and token_type == sqlglot.TokenType.COLON:
                frame.mode = "from_target"
                return False
            if mode == "from_table" and token_type == sqlglot.TokenType.DOT:
                frame.mode = "from_dot"
                return False
            if mode != "from_alias" and token_type == sqlglot.TokenType.ALIAS:
                frame.mode = "from_as"
                return False
            if token_type in (sqlglot.TokenType.COMMA, sqlglot.TokenType.JOIN):
                frame.mode = "from_target"
                return False
            if token_type in _JOIN_MODIFIERS and (
                next_type == sqlglot.TokenType.JOIN or next_type in _JOIN_MODIFIERS
            ):
                frame.mode = "from_item"
                return False
            if token_type == sqlglot.TokenType.ON:
                frame.mode = "from_on"
                return False
            if token_type == sqlglot.TokenType.USING:
                frame.mode = "using"
                return False
            if _is_clause_ender(token_type, folded):
                frame.mode = "expr"
            else:
                if mode == "from_alias":
                    frame.mode = "from_item"
                elif not is_string:
                    frame.mode = "from_alias"
                return False
        elif mode == "using":
            if token_type in (sqlglot.TokenType.COMMA, sqlglot.TokenType.JOIN):
                frame.mode = "from_target"
                return False
            if _is_clause_ender(token_type, folded):
                frame.mode = "expr"
            else:
                frame.mode = "from_item"
                return False
        elif mode == "from_on":
            if token_type == sqlglot.TokenType.COMMA:
                frame.mode = "from_target"
                return False
            if prev_type == sqlglot.TokenType.DOT:
                return False
            if token_type == sqlglot.TokenType.ALIAS:
                frame.mode = "alias"
                return False
            if token_type == sqlglot.TokenType.JOIN:
                frame.mode = "from_target"
                return False
            if _is_clause_ender(token_type, folded):
                frame.mode = "expr"
            else:
                return False

        if prev_type != sqlglot.TokenType.DOT:
            if token_type == sqlglot.TokenType.IS:
                frame.distinct_stage = 1
            elif token_type == sqlglot.TokenType.NOT and distinct_stage == 1:
                frame.distinct_stage = 2
            elif token_type == sqlglot.TokenType.DISTINCT and distinct_stage in (1, 2):
                frame.distinct_stage = 3
            elif token_type == sqlglot.TokenType.WITH and prev_type not in _TEMPORAL_WITH:
                frame.mode = "cte_name"
            elif token_type == sqlglot.TokenType.ALIAS:
                frame.mode = "alias"
            elif (
                (token_type == sqlglot.TokenType.FROM and distinct_stage != 3)
                or token_type in (sqlglot.TokenType.JOIN, sqlglot.TokenType.TABLE)
            ):
                frame.mode = "from_target"
            elif token_type == sqlglot.TokenType.USING:
                frame.mode = "using"
        return False


def _merge_multiword_keywords(
    tokens: list[sqlglot.Token], merges: dict[int, sqlglot.TokenType]
) -> list[sqlglot.Token]:
    if not merges:
        return tokens
    merged: list[sqlglot.Token] = []
    i = 0
    while i < len(tokens):
        token = tokens[i]
        target = merges.get(token.start)
        if target is not None and token.token_type != target and i + 1 < len(tokens):
            nxt = tokens[i + 1]
            merged.append(
                sqlglot.Token(
                    target,
                    f"{token.text} {nxt.text}",
                    line=token.line,
                    col=nxt.col,
                    start=token.start,
                    end=nxt.end,
                    comments=[*token.comments, *nxt.comments],
                )
            )
            i += 2
        else:
            merged.append(token)
            i += 1
    return merged


def tokenize_sql(sql: str, side: str) -> LexedSQL:
    # SQLGlot can split a DuckDB identifier at '$' or mistake '$$' for a string.
    # Scan for dollar-containing unquoted identifiers independently of DuckDB
    # so user SQL never reaches DuckDB before allowlisting (CHARTER.md §3.2).
    dollar_start = _find_dollar_identifier(sql) if "$" in sql else None
    source = sql if dollar_start is None else sql[:dollar_start]

    tokenizer = _DuckDBTokenizer(use_rs_tokenizer=False)
    parse_error: sqlglot.errors.SqlglotError | None = None
    error_offset = 0
    try:
        tokens = tokenizer.tokenize(source)
    except sqlglot.errors.SqlglotError as error:
        parse_error = error
        tokens = tokenizer.tokens
        details = error.errors if isinstance(error, sqlglot.ParseError) else []
        error_offset = len(details[0]["start_context"]) if details else tokenizer._start

    text, starts, ends = "", {0: 0}, {0: 0}
    name_context = _NameContext()
    end = 0
    for index, token in enumerate(tokens):
        _validate_gap(source, side, end, token.start)
        token_end = token.end + 1
        raw = source[token.start:token_end]
        next_type = tokens[index + 1].token_type if index + 1 < len(tokens) else None
        is_single_string = (
            token.token_type == sqlglot.TokenType.STRING
            and len(raw) >= 2
            and raw[0] == "'"
            and raw[-1] == "'"
        )
        if is_single_string:
            if name_context.is_quoted_name(token.token_type, "", True, next_type):
                raise _identifier_error(source, side, token.start)
            norm = " ".join(raw.split())
        else:
            if token.token_type == sqlglot.TokenType.IDENTIFIER:
                ok = raw.isascii() and _QUOTED_NAME.fullmatch(raw) is not None
            elif token.token_type == sqlglot.TokenType.VAR:
                ok = raw.isascii() and _PLAIN_NAME.fullmatch(raw) is not None
            else:
                ok = raw.isascii() and _SAFE_TOKEN.fullmatch(raw) is not None
            if not ok:
                raise _identifier_error(source, side, token.start)
            folded = fold_ascii(raw)
            norm = " ".join(folded.split())
            is_quoted_str = token.token_type in _QUOTED_NAME_STRING_TYPES
            if name_context.is_quoted_name(token.token_type, norm, is_quoted_str, next_type):
                raise _identifier_error(source, side, token.start)
        starts[len(text)] = token.start
        text += norm + " "
        ends[len(text)] = token_end
        end = max(end, token_end)
    if parse_error is not None:
        _validate_gap(source, side, end, error_offset)
        line, col = source_location(source, error_offset)
        raise Fence(f"{side}:{line}:{col} PARSE") from parse_error
    _validate_gap(source, side, end, len(source))
    if dollar_start is not None:
        raise _identifier_error(sql, side, dollar_start)
    starts[len(text)] = len(sql)
    return LexedSQL(tokens, text, starts, ends, tokenizer._start)


def parse_queries(old_sql: str, new_sql: str, snap: Snapshot, args: Namespace) -> tuple["Query", "Query"]:
    tokenize_sql(old_sql, "old")
    tokenize_sql(new_sql, "new")
    old = Query(old_sql, "old", snap, args, check_outputs=False)
    new = Query(new_sql, "new", snap, args, check_outputs=False)
    if not old.output_names_ok or not new.output_names_ok:
        raise ValueError("OUTPUT_NAME")
    return old, new


class Query:
    """Consume whole SQLGlot tokens. Source IDs refer to half-open slices of the original."""
    def __init__(self, sql: str, side: str, snap: Snapshot, args: Namespace, *, check_outputs: bool = True):
        self.sql, self.side, self.snap = sql, side, snap
        lexed = tokenize_sql(sql, side)
        self.fact, self.fact_key = fold_ascii(args.fact).split(".")
        self.by, self.measure_name = fold_ascii(args.by), fold_ascii(args.measure)
        self.keywords = dict(snap.db.execute("SELECT keyword_name, keyword_category FROM duckdb_keywords()").fetchall())
        self.alias_id = rf"(?!(?:{'|'.join(k for k, c in self.keywords.items() if c in ('reserved','type_function'))}) )({ID}) "
        self.sources: list[Source] = []
        self.refs: dict[Source, Column] = {}
        self.scans: dict[Source, tuple[str, str]] = {}
        self.ctes: dict[str, dict[str, Column]] = {}
        self.inputs: dict[str, tuple[str, list[Predicate]]] = {}
        self.filters: dict[str, dict[Source, Predicate]] = {}
        self.qualifies: dict[str, Source] = {}
        self.joins: dict[Source, tuple[str, Column, Column]] = {}
        self.partition: dict[str, str] = {}
        self.orders: dict[str, list[tuple[Column, str, str]]] = {}
        self.plain_text: set[tuple[str, str]] = set()
        self._parser_merges: dict[int, sqlglot.TokenType] = {}
        self.text, self.i, self.starts, self.ends = lexed.text, 0, lexed.starts, lexed.ends
        dialect = sqlglot.Dialect.get_or_raise("duckdb")
        try:
            for at in self.items("with "):
                self.dimension(self.read(self.alias_id + r"as \( ")[0].strip('"'), at)
            self.select(True)
            output_names_ok = self.outputs(self.by, self.measure_name)
            self.take("; ")
            self.require(self.i == len(self.text), "TRAILING_SQL")
            parse_tokens = _merge_multiword_keywords(lexed.tokens, self._parser_merges)
            trees = dialect.parser(error_message_context=len(sql)).parse(parse_tokens, sql)
            self.require(len(trees) == 1 and isinstance(trees[0], sqlglot.exp.Select), "STATEMENT", 0)
            self.output_names_ok = output_names_ok
            if check_outputs and not output_names_ok:
                raise ValueError("OUTPUT_NAME")
            self.tree = trees[0]
            self.relations = {n for n, _ in self.scans.values()} - self.ctes.keys()
            if output_names_ok:
                _ORIGINALS[self] = snapshot_query(self)
        except sqlglot.errors.SqlglotError as error:
            details = error.errors if isinstance(error, sqlglot.ParseError) else []
            line, col = self.location(len(details[0]["start_context"]) if details else lexed.last_start)
            raise Fence(f"{side}:{line}:{col} PARSE") from error

    def location(self, i: int) -> tuple[int, int]:
        return source_location(self.sql, i)

    def mark(self, kind: str, start: int) -> Source:
        begin, end = self.starts[start], self.ends[self.i]
        s = Source(self.side, kind, begin, end, *self.location(begin), *self.location(end))
        self.sources.append(s)
        return s

    def require(self, ok: bool, code: str, at: int | None = None) -> None:
        if not ok:
            s = self.mark("error", self.i if at is None else at)
            raise Fence(f"{s.side}:{s.line}:{s.column} {code}")

    def take(self, pattern: str) -> re.Match[str] | None:
        if (match := re.compile(pattern).match(self.text, self.i)) and match.end() in self.starts:
            self.i = match.end()
            return match
        return None

    def items(self, prefix: str = "", separator: str = ", ") -> Iterator[int]:
        while self.take(prefix):
            yield self.i
            prefix = separator

    def read(self, pattern: str, code: str = "GRAMMAR") -> tuple[str, ...]:
        self.require((match := self.take(pattern)) is not None, code)
        return match.groups("") if match else ()

    def alias(self, table: bool = False) -> str:
        start, explicit = self.i, self.take("as ")
        pattern = self.alias_id if table else rf"({ID}) "
        name = self.read(pattern if explicit else rf"(?:(?!from |over ){pattern})?", "PARSE")[0]
        self.require(table or bool(explicit) or name not in self.keywords, "PARSE", start)
        return name.strip('"')

    def column(self, group: Column | None = None, group_alias: str = "") -> Column:
        start = self.i
        alias, name = (s.strip('"') for s in self.read(rf"(?:{self.alias_id}\. )?+{self.alias_id}"))
        matches = [cols[name] for a, cols in self.scope.items() if (not alias or a == alias) and name in cols]
        if not matches and group and not alias and name == group_alias:
            matches = [group]
        self.require(len(matches) == 1, "COLUMN", start)
        self.refs[self.mark("column", start)] = col = matches[0]
        self.require(col.type in INTEGER or bool(re.fullmatch(rf"{DECIMAL}|VARCHAR|DATE|BOOLEAN|TIMESTAMP(_[MN]?S| WITH TIME ZONE)?", col.type)), "TYPE", start)
        if col.type == "VARCHAR":
            relation = self.names[col.alias]
            relation = self.inputs[relation][0] if relation in self.ctes else relation
            key = (relation, col.name)
            if key not in self.plain_text:
                try:
                    self.snap.db.execute(
                        f'SELECT "{col.name}" = (\'\' COLLATE POSIX), "{col.name}" = (\'\' COLLATE C) '
                        f"FROM {self.snap.tables[relation].sql} LIMIT 0"
                    )
                except (duckdb.BinderException, duckdb.CatalogException):
                    self.require(False, "COLLATION", start)
                self.plain_text.add(key)
        return col

    def scan(self, fact: bool = False, cte: bool = False) -> str:
        start, name = self.i, self.read(self.alias_id)[0].strip('"')
        alias = self.alias(table=True) or name
        self.require((name == self.fact) == fact and alias not in self.scope, "SCAN", start)
        self.scans[self.mark("scan", start)] = name, alias
        self.names[alias] = name
        if name in self.ctes:
            self.require(not cte, "CTE", start)
            self.scope[alias] = {n: c._replace(alias=alias, binding=n) for n, c in self.ctes[name].items()}
            if name in self.partition:
                self.deduped[alias] = self.partition[name]
        else:
            self.require(name in self.snap.tables, "BASE_TABLE", start)
            table = self.snap.tables[name]
            self.require(not {"rowid", "file_row_number"}.intersection(table.columns), "IDENTITY", start)
            self.scope[alias] = {n: Column(alias, n, t) for n, t in table.columns.items()}
        return alias

    def select(self, root: bool, scope: str = "") -> None:
        self.filters[scope] = {}
        self.names: dict[str, str] = {}
        self.predicates: list[Predicate] = []
        self.scope: dict[str, dict[str, Column]] = {}
        self.deduped: dict[str, str] = {}
        self.read("select ")
        self.projection, self.end = self.i, self.i + len(self.read(rf"((?>as {ID} |[^ ]+ )*?)from ")[0])
        self.base = self.scan(root, not root)
        while root and (join := self.take(r"(?:left (?:outer )?|inner )?join ")):
            self.require(len(self.scope) <= 2, "JOIN_LIMIT", start := join.start())
            dim = self.scan()
            self.read("on ")
            a = self.column()
            self.read("= ")
            b = self.column()
            a, b = (b, a) if b.alias == self.base else (a, b)
            self.require(a.alias == self.base and b.alias == dim and self.deduped.get(dim, b.name) == b.name, "JOIN_KEY", start)
            self.require(a.type == b.type or {a.type, b.type} <= INTEGER.keys(), "JOIN_TYPE", start)
            self.joins[self.mark("join", start)] = ("left" if self.text.startswith("left ", start) else "inner", a, b)
        for start in self.items("where ", "and "):
            col = self.column()
            self.require(col.alias not in self.deduped, "DEDUPE_FILTER", start)
            test = self.i
            suffix = ""
            if not self.take("is (?:not )?null "):
                self.read("(?:=|<>|!=|<|>|<=|>=) ")
                literal, decimal = self.i, re.fullmatch(DECIMAL, col.type)
                if col.type in INTEGER or decimal:
                    whole, fraction = self.read(r"(?:- )?(?=[0-9.]{1,39} )([0-9]{1,38})(?:\.([0-9]+))? ")
                    precision, scale = map(int, decimal.groups()) if decimal else (INTEGER[col.type] if fraction else 0, 0)
                    self.require(max(precision - scale, len(whole.lstrip("0"))) + max(scale, len(fraction)) <= 38, "PRECISION", literal)
                elif col.type == "BOOLEAN":
                    self.read("(?:true|false) ")
                else:
                    self.read("'(?:[^']|'')*' ")
                    # Normalized tokens collapse whitespace inside strings.
                    value = self.sql[self.starts[literal]+1:self.ends[self.i]-1].replace("''", "'")
                    suffix = self.text[test:literal] + "'" + value.replace("'", "''") + "'"
                    if col.type == "DATE" or col.type.startswith("TIMESTAMP"):
                        valid = self.snap.db.execute(f"SELECT isfinite(TRY_CAST(? AS {col.type}))", [value]).fetchone()
                        self.require(valid == (True,), "TEMPORAL_LITERAL", literal)
            self.predicates.append(Predicate(col, suffix or self.text[test:self.i].strip()))
            self.filters[scope][self.mark("predicate", start)] = self.predicates[-1]

    def dimension(self, name: str, at: int) -> None:
        self.select(False, name)
        self.inputs[name] = self.names[self.base], self.predicates
        self.require(name != self.fact and name not in self.ctes and all(n != name for n, _ in self.scans.values()), "CTE", at)
        if qualify := self.take(r"qualify row_number \( \) over \( partition by "):
            self._parser_merges[self.starts[qualify.end() - len("partition by ")]] = sqlglot.TokenType.PARTITION_BY
            self.partition[name] = self.column().name
            order, self.orders[name] = self.i, []
            self.read("order by ")
            self._parser_merges[self.starts[order]] = sqlglot.TokenType.ORDER_BY
            for _ in self.items():
                self.require(len(self.orders[name]) < 2, "ORDER")
                col = self.column()
                direction, nulls = self.read("(?:(asc|desc) )?(?:nulls (first|last) )?")
                self.orders[name].append((col, direction or "asc", nulls or "last"))
            self.mark("order", order)
            self.read(r"\) = 1 ")
            self.qualifies[name] = self.mark("qualify", qualify.start())
        self.read(r"\) ")
        resume, self.i, self.ctes[name] = self.i, self.projection, {}
        for start in self.items():
            if self.take(r"\* "):
                self.require(not self.ctes[name], "STAR", start)
                self.ctes[name].update(self.scope[self.base])
            else:
                col = self.column()
                key = self.alias() or col.name
                self.require(key not in self.ctes[name], "CTE_COLUMN")
                self.ctes[name][key] = col
            self.mark("projection", start)
        self.require(self.i == self.end, "PROJECTION")
        self.i = resume

    def outputs(self, by: str, measure: str) -> bool:
        self.measure: list[Column] = []
        self.group_index = self.measure_index = 0
        resume, self.i = self.i, self.projection
        self.family, group, group_alias, names = "", None, "", True
        for index, start in enumerate(self.items()):
            self.require(index < 2, "OUTPUT", start)
            if match := self.take(r"(sum|count) \( "):
                self.measure_index = index
                self.family = match[1]
                if self.family != "count" or not self.take(r"\* "):
                    a = self.column()
                    self.measure.append(a)
                    if self.family == "sum":
                        self.require(a.type in INTEGER or bool(re.fullmatch(DECIMAL, a.type)), "MEASURE", start)
                        if self.take(r"\* "):
                            b = self.column()
                            self.measure.append(b)
                            self.require(a.alias == self.base and b.alias != self.base and bool(re.fullmatch(DECIMAL, b.type)), "PRODUCT", start)
                            self.require(INTEGER.get(a.type, 39) + int(b.type[8:].split(",")[0]) <= 38, "PRECISION", start)
                self.read(r"\) ")
                self.measure_span = self.mark("expression", start)
                names &= self.alias() == measure
            else:
                self.group_index = index
                self.group = group = self.column()
                self.group_span = self.sources[-1]
                self.require(group.type == "VARCHAR", "GROUP_TYPE", start)
                group_alias = self.alias() or group.binding or group.name
                names &= group_alias == by
            self.mark("projection", start)
        self.require(self.i == self.end and group is not None and bool(self.family), "OUTPUT")
        self.i = resume
        self.read("group by ")
        self._parser_merges[self.starts[resume]] = sqlglot.TokenType.GROUP_BY
        self.require(self.column(group, group_alias) == group, "GROUP", resume)
        return names
