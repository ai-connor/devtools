"""A small evaluator for the DynamoDB expression subset this repo uses.

The non-AWS table backends (``platform/tables.py``) store plain items and need to honour the
``Table`` API's expression arguments. This module parses and evaluates, over an in-memory item:

* condition / filter / key-condition expressions, as strings (``#name`` / ``:value`` placeholders)
  or as ``boto3.dynamodb.conditions`` objects (walked through ``get_expression()``, no boto3 import);
* update expressions: ``SET`` (``a = :v``, ``a = a + :n``, ``if_not_exists``, ``list_append``),
  ``REMOVE``, ``ADD`` (numbers and sets), ``DELETE`` (sets);
* projection expressions.

Supported operators: ``= <> < <= > >=``, ``BETWEEN``, ``IN``, ``AND``, ``OR``, ``NOT``,
``attribute_exists``, ``attribute_not_exists``, ``begins_with``, ``contains`` and ``size``. Anything
else raises ``NotImplementedError`` rather than quietly evaluating to something DynamoDB would not.

Values follow boto3's resource layer: numbers are ``Decimal``; sets are ``set``; ``bool`` is
distinct from numbers.

Stdlib only; ``botocore`` is used when importable so :class:`ConditionalCheckFailedException` is a
real ``ClientError``.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

try:  # a real ClientError when botocore is around (the aws/ops bundles always have it)
    from botocore.exceptions import ClientError as _Base
except ImportError:  # pragma: no cover - stdlib-only environments
    class _Base(Exception):  # type: ignore[no-redef]
        def __init__(self, error_response: dict[str, Any], operation_name: str) -> None:
            super().__init__(f"An error occurred ({error_response['Error']['Code']}) when calling "
                             f"the {operation_name} operation: {error_response['Error']['Message']}")
            self.response = error_response
            self.operation_name = operation_name


class ConditionalCheckFailedException(_Base):  # type: ignore[misc,valid-type]
    """Raised when a ``ConditionExpression`` is false; ``.response['Error']['Code']`` matches DynamoDB."""

    def __init__(self, operation_name: str = "PutItem") -> None:
        super().__init__(
            {"Error": {"Code": "ConditionalCheckFailedException",
                       "Message": "The conditional request failed"},
             "ResponseMetadata": {"HTTPStatusCode": 400}},
            operation_name,
        )


class _Missing:
    def __repr__(self) -> str:  # pragma: no cover
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING = _Missing()

# ---- value helpers -----------------------------------------------------------------------


def normalize(value: Any) -> Any:
    """Return ``value`` the way boto3's resource layer would hand it back: numbers as ``Decimal``."""
    if isinstance(value, bool) or value is None or isinstance(value, (str, bytes, Decimal)):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("DynamoDB does not support NaN or Infinity")
        return Decimal(repr(value))
    if isinstance(value, Mapping):
        return {str(k): normalize(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return {normalize(v) for v in value}
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    # boto3's Binary wrapper
    inner = getattr(value, "value", None)
    if isinstance(inner, bytes):
        return inner
    raise TypeError(f"unsupported DynamoDB value type: {type(value).__name__}")


def _kind(value: Any) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, Decimal):
        return "n"
    if isinstance(value, str):
        return "s"
    if isinstance(value, bytes):
        return "b"
    if isinstance(value, (set, frozenset)):
        return "set"
    if isinstance(value, list):
        return "l"
    if isinstance(value, dict):
        return "m"
    return "null" if value is None else "?"


def sort_key(value: Any) -> tuple[int, Any]:
    """Total order for key values: numbers numerically, strings and bytes lexicographically."""
    kind = _kind(value)
    return ({"n": 0, "s": 1, "b": 2}.get(kind, 3), value if kind in ("n", "s", "b") else str(value))


def _equal(a: Any, b: Any) -> bool:
    ka, kb = _kind(a), _kind(b)
    if ka != kb:
        return False
    if ka == "l":
        return len(a) == len(b) and all(_equal(x, y) for x, y in zip(a, b, strict=True))
    if ka == "m":
        return a.keys() == b.keys() and all(_equal(a[k], b[k]) for k in a)
    return bool(a == b)


def _compare(op: str, a: Any, b: Any) -> bool:
    if a is MISSING or b is MISSING:
        return op == "<>"
    if op == "=":
        return _equal(a, b)
    if op == "<>":
        return not _equal(a, b)
    ka, kb = _kind(a), _kind(b)
    if ka != kb or ka not in ("n", "s", "b"):
        return False
    return {"<": a < b, "<=": a <= b, ">": a > b, ">=": a >= b}[op]


# ---- tokenizer ---------------------------------------------------------------------------

_TOKEN = re.compile(
    r"\s*(?:(?P<cmp><>|<=|>=|=|<|>)|(?P<name>#[A-Za-z0-9_]+)|(?P<val>:[A-Za-z0-9_]+)"
    r"|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)|(?P<int>[0-9]+)|(?P<punct>[(),.\[\]+\-]))"
)


def _tokenize(text: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    pos = 0
    text = text.rstrip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise NotImplementedError(f"unsupported expression syntax near {text[pos:pos + 20]!r} in {text!r}")
        pos = m.end()
        kind = m.lastgroup or ""
        out.append((kind, m.group(kind)))
    return out


_UPDATE_KEYWORDS = {"SET", "REMOVE", "ADD", "DELETE"}


class _Parser:
    def __init__(self, text: str, names: Mapping[str, str] | None, values: Mapping[str, Any] | None):
        self.text = text
        self.toks = _tokenize(text)
        self.i = 0
        self.names = names or {}
        self.values = values or {}

    # token helpers
    def peek(self, offset: int = 0) -> tuple[str, str]:
        j = self.i + offset
        return self.toks[j] if j < len(self.toks) else ("eof", "")

    def next(self) -> tuple[str, str]:
        tok = self.peek()
        self.i += 1
        return tok

    def accept(self, kind: str, text: str | None = None) -> bool:
        k, t = self.peek()
        if k == kind and (text is None or t.upper() == text.upper()):
            self.i += 1
            return True
        return False

    def expect(self, kind: str, text: str | None = None) -> str:
        k, t = self.next()
        if k != kind or (text is not None and t.upper() != text.upper()):
            raise ValueError(f"expected {text or kind} but found {t or 'end'!r} in {self.text!r}")
        return t

    def at_keyword(self, word: str) -> bool:
        k, t = self.peek()
        return k == "ident" and t.upper() == word

    # operands
    def path(self) -> list[Any]:
        k, t = self.next()
        if k == "name":
            if t not in self.names:
                raise ValueError(f"expression attribute name {t} is not defined")
            parts: list[Any] = [self.names[t]]
        elif k == "ident":
            parts = [t]
        else:
            raise ValueError(f"expected an attribute path but found {t or 'end'!r} in {self.text!r}")
        while True:
            if self.accept("punct", "."):
                k, t = self.next()
                if k == "name":
                    if t not in self.names:
                        raise ValueError(f"expression attribute name {t} is not defined")
                    parts.append(self.names[t])
                elif k == "ident":
                    parts.append(t)
                else:
                    raise ValueError(f"bad attribute path in {self.text!r}")
            elif self.accept("punct", "["):
                parts.append(int(self.expect("int")))
                self.expect("punct", "]")
            else:
                return parts

    def operand(self) -> tuple[Any, ...]:
        k, t = self.peek()
        if k == "val":
            self.i += 1
            if t not in self.values:
                raise ValueError(f"expression attribute value {t} is not defined")
            return ("val", normalize(self.values[t]))
        if k == "ident" and self.peek(1) == ("punct", "(") and t.lower() == "size":
            self.i += 2
            inner = self.path()
            self.expect("punct", ")")
            return ("size", ("path", inner))
        if k == "ident" and self.peek(1) == ("punct", "(") and t.lower() in ("if_not_exists", "list_append"):
            self.i += 2
            args = [self.operand()]
            while self.accept("punct", ","):
                args.append(self.operand())
            self.expect("punct", ")")
            if len(args) != 2:
                raise ValueError(f"{t}() takes two arguments in {self.text!r}")
            return ("call", t.lower(), args)
        if k in ("name", "ident"):
            return ("path", self.path())
        raise ValueError(f"expected an operand but found {t or 'end'!r} in {self.text!r}")

    # conditions
    def condition(self) -> tuple[Any, ...]:
        node = self._or()
        if self.peek()[0] != "eof":
            raise ValueError(f"unexpected {self.peek()[1]!r} in {self.text!r}")
        return node

    def _or(self) -> tuple[Any, ...]:
        node = self._and()
        while self.accept("ident", "OR"):
            node = ("or", node, self._and())
        return node

    def _and(self) -> tuple[Any, ...]:
        node = self._not()
        while self.accept("ident", "AND"):
            node = ("and", node, self._not())
        return node

    def _not(self) -> tuple[Any, ...]:
        if self.accept("ident", "NOT"):
            return ("not", self._not())
        return self._primary()

    def _primary(self) -> tuple[Any, ...]:
        if self.accept("punct", "("):
            node = self._or()
            self.expect("punct", ")")
            return node
        k, t = self.peek()
        if k == "ident" and self.peek(1) == ("punct", "(") and t.lower() != "size":
            return self._function()
        left = self.operand()
        k, t = self.peek()
        if k == "cmp":
            self.i += 1
            return ("cmp", t, left, self.operand())
        if self.accept("ident", "BETWEEN"):
            lo = self.operand()
            self.expect("ident", "AND")
            return ("between", left, lo, self.operand())
        if self.accept("ident", "IN"):
            self.expect("punct", "(")
            items = [self.operand()]
            while self.accept("punct", ","):
                items.append(self.operand())
            self.expect("punct", ")")
            return ("in", left, items)
        raise ValueError(f"expected a comparison after the operand in {self.text!r}")

    def _function(self) -> tuple[Any, ...]:
        name = self.next()[1].lower()
        self.expect("punct", "(")
        if name in ("attribute_exists", "attribute_not_exists"):
            node = (name, ("path", self.path()))
        elif name in ("begins_with", "contains"):
            first = self.operand()
            self.expect("punct", ",")
            node = (name, first, self.operand())
        else:
            raise NotImplementedError(f"unsupported condition function {name!r} in {self.text!r}")
        self.expect("punct", ")")
        return node

    # updates
    def update(self) -> list[tuple[Any, ...]]:
        actions: list[tuple[Any, ...]] = []
        if self.peek()[0] == "eof":
            raise ValueError("empty update expression")
        while self.peek()[0] != "eof":
            k, t = self.next()
            section = t.upper()
            if k != "ident" or section not in _UPDATE_KEYWORDS:
                raise ValueError(f"expected SET, REMOVE, ADD or DELETE but found {t!r} in {self.text!r}")
            while True:
                actions.append(self._update_action(section))
                if not self.accept("punct", ","):
                    break
                # a keyword after a comma cannot start a new section
            if self.peek()[0] != "eof" and not (
                self.peek()[0] == "ident" and self.peek()[1].upper() in _UPDATE_KEYWORDS
            ):
                raise ValueError(f"unexpected {self.peek()[1]!r} in {self.text!r}")
        return actions

    def _update_action(self, section: str) -> tuple[Any, ...]:
        path = self.path()
        if section == "REMOVE":
            return ("remove", path)
        if section == "SET":
            self.expect("cmp", "=")
            left = self.operand()
            for op in ("+", "-"):
                if self.accept("punct", op):
                    return ("set", path, ("arith", op, left, self.operand()))
            return ("set", path, left)
        value = self.operand()
        return ("add" if section == "ADD" else "delete", path, value)


# ---- boto3 condition objects -------------------------------------------------------------

_BOTO_CMP = {"=", "<>", "<", "<=", ">", ">="}


def _boto_path(name: str) -> list[Any]:
    parts: list[Any] = []
    for piece in name.split("."):
        m = re.fullmatch(r"([^\[\]]+)((?:\[\d+\])*)", piece)
        if not m:
            raise NotImplementedError(f"unsupported attribute path {name!r}")
        parts.append(m.group(1))
        parts.extend(int(i) for i in re.findall(r"\[(\d+)\]", m.group(2)))
    return parts


def _from_boto(obj: Any) -> tuple[Any, ...]:
    """Convert a ``boto3.dynamodb.conditions`` object into this module's AST."""
    getter = getattr(obj, "get_expression", None)
    if getter is None:
        raise NotImplementedError(f"unsupported condition object {type(obj).__name__}")
    exp = getter()
    op, vals = exp["operator"], exp["values"]
    if op in ("AND", "OR"):
        return (op.lower(), _from_boto(vals[0]), _from_boto(vals[1]))
    if op == "NOT":
        return ("not", _from_boto(vals[0]))
    if op in _BOTO_CMP:
        return ("cmp", op, _boto_operand(vals[0]), _boto_operand(vals[1]))
    if op == "BETWEEN":
        return ("between", _boto_operand(vals[0]), _boto_operand(vals[1]), _boto_operand(vals[2]))
    if op == "IN":
        return ("in", _boto_operand(vals[0]), [_boto_operand(v) for v in vals[1]])
    if op in ("attribute_exists", "attribute_not_exists"):
        return (op, _boto_operand(vals[0]))
    if op in ("begins_with", "contains"):
        return (op, _boto_operand(vals[0]), _boto_operand(vals[1]))
    raise NotImplementedError(f"unsupported condition operator {op!r}")


def _boto_operand(v: Any) -> tuple[Any, ...]:
    cls = type(v).__name__
    if cls == "Size":
        return ("size", ("path", _boto_path(v.name)))
    if cls in ("Key", "Attr"):
        return ("path", _boto_path(v.name))
    return ("val", normalize(v))


# ---- evaluation --------------------------------------------------------------------------


def resolve(item: Mapping[str, Any] | None, path: list[Any]) -> Any:
    cur: Any = item if item is not None else MISSING
    for part in path:
        if cur is MISSING:
            return MISSING
        if isinstance(part, int):
            cur = cur[part] if isinstance(cur, list) and 0 <= part < len(cur) else MISSING
        else:
            cur = cur[part] if isinstance(cur, dict) and part in cur else MISSING
    return cur


def _value(node: tuple[Any, ...], item: Mapping[str, Any] | None) -> Any:
    kind = node[0]
    if kind == "val":
        return node[1]
    if kind == "path":
        return resolve(item, node[1])
    if kind == "size":
        v = _value(node[1], item)
        if v is MISSING or _kind(v) not in ("s", "b", "set", "l", "m"):
            return MISSING
        return Decimal(len(v))
    raise ValueError(f"cannot evaluate {kind} here")


def _eval(node: tuple[Any, ...], item: Mapping[str, Any] | None) -> bool:
    kind = node[0]
    if kind == "and":
        return _eval(node[1], item) and _eval(node[2], item)
    if kind == "or":
        return _eval(node[1], item) or _eval(node[2], item)
    if kind == "not":
        return not _eval(node[1], item)
    if kind == "cmp":
        return _compare(node[1], _value(node[2], item), _value(node[3], item))
    if kind == "between":
        v, lo, hi = (_value(n, item) for n in node[1:4])
        return _compare(">=", v, lo) and _compare("<=", v, hi)
    if kind == "in":
        v = _value(node[1], item)
        return v is not MISSING and any(_compare("=", v, _value(n, item)) for n in node[2])
    if kind == "attribute_exists":
        return _value(node[1], item) is not MISSING
    if kind == "attribute_not_exists":
        return _value(node[1], item) is MISSING
    if kind == "begins_with":
        a, b = _value(node[1], item), _value(node[2], item)
        if isinstance(a, str) and isinstance(b, str):
            return a.startswith(b)
        if isinstance(a, bytes) and isinstance(b, bytes):
            return a.startswith(b)
        return False
    if kind == "contains":
        a, b = _value(node[1], item), _value(node[2], item)
        if isinstance(a, str):
            return isinstance(b, str) and b in a
        if isinstance(a, (set, frozenset)):
            return b in a
        if isinstance(a, list):
            return any(_equal(x, b) for x in a)
        return False
    raise NotImplementedError(f"unsupported condition node {kind!r}")


class Condition:
    """A parsed condition; ``Condition.parse`` takes a string or a boto3 condition object."""

    def __init__(self, ast: tuple[Any, ...]):
        self.ast = ast

    @classmethod
    def parse(
        cls, expr: Any, names: Mapping[str, str] | None = None, values: Mapping[str, Any] | None = None
    ) -> Condition:
        if isinstance(expr, str):
            return cls(_Parser(expr, names, values).condition())
        return cls(_from_boto(expr))

    def matches(self, item: Mapping[str, Any] | None) -> bool:
        return _eval(self.ast, item)

    def clauses(self) -> list[tuple[Any, ...]]:
        """The top-level AND-ed clauses (a key condition is ``hash = :v [AND range op ...]``)."""
        out: list[tuple[Any, ...]] = []

        def walk(n: tuple[Any, ...]) -> None:
            if n[0] == "and":
                walk(n[1])
                walk(n[2])
            else:
                out.append(n)

        walk(self.ast)
        return out

    def equality(self, attr: str) -> Any:
        """The value of a top-level ``attr = value`` clause, or ``MISSING``."""
        for c in self.clauses():
            if c[0] == "cmp" and c[1] == "=":
                for a, b in ((c[2], c[3]), (c[3], c[2])):
                    if a == ("path", [attr]) and b[0] == "val":
                        return b[1]
        return MISSING


def evaluate(
    expr: Any, item: Mapping[str, Any] | None, names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
) -> bool:
    """Whether ``item`` (``None`` = absent) satisfies the condition expression or object."""
    return Condition.parse(expr, names, values).matches(item)


# ---- updates -----------------------------------------------------------------------------


def _operand_value(node: tuple[Any, ...], item: dict[str, Any]) -> Any:
    kind = node[0]
    if kind in ("val", "path", "size"):
        v = _value(node, item)
        if v is MISSING and kind != "val":
            raise ValueError("the provided expression refers to an attribute that does not exist")
        return v
    if kind == "call":
        name, (a, b) = node[1], node[2]
        if name == "if_not_exists":
            cur = _value(a, item) if a[0] == "path" else MISSING
            return cur if cur is not MISSING else _operand_value(b, item)
        la, lb = _operand_value(a, item), _operand_value(b, item)
        if not isinstance(la, list) or not isinstance(lb, list):
            raise ValueError("list_append operands must be lists")
        return la + lb
    if kind == "arith":
        left, right = _operand_value(node[2], item), _operand_value(node[3], item)
        if not isinstance(left, Decimal) or not isinstance(right, Decimal) or isinstance(left, bool):
            raise ValueError("an arithmetic update needs numeric operands")
        return left + right if node[1] == "+" else left - right
    raise NotImplementedError(f"unsupported update operand {kind!r}")


def _parent(item: dict[str, Any], path: list[Any]) -> Any:
    parent = resolve(item, path[:-1]) if len(path) > 1 else item
    if parent is MISSING or not isinstance(parent, (dict, list)):
        raise ValueError("the document path provided in the update expression is invalid for update")
    return parent


def _set_at(item: dict[str, Any], path: list[Any], value: Any) -> None:
    parent, leaf = _parent(item, path), path[-1]
    if isinstance(parent, list):
        if not isinstance(leaf, int):
            raise ValueError("the document path provided in the update expression is invalid for update")
        if leaf < len(parent):
            parent[leaf] = value
        else:
            parent.append(value)
    else:
        if isinstance(leaf, int):
            raise ValueError("the document path provided in the update expression is invalid for update")
        parent[leaf] = value


def _remove_at(item: dict[str, Any], path: list[Any]) -> None:
    if resolve(item, path) is MISSING:
        return
    del _parent(item, path)[path[-1]]


def apply_update(
    expr: str, item: Mapping[str, Any], names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], set[str]]:
    """``(new_item, touched_top_level_attributes)``; ``item`` is not modified."""
    actions = _Parser(expr, names, values).update()
    new = copy.deepcopy(dict(item))
    touched: set[str] = set()
    # DynamoDB evaluates every right-hand side against the *original* item.
    original = copy.deepcopy(new)
    for action in actions:
        kind, path = action[0], action[1]
        touched.add(str(path[0]))
        if kind == "remove":
            _remove_at(new, path)
        elif kind == "set":
            _set_at(new, path, _operand_value(action[2], original))
        else:
            operand = _operand_value(action[2], original)
            cur = resolve(new, path)
            if kind == "add":
                if isinstance(operand, Decimal) and not isinstance(operand, bool):
                    if cur is not MISSING and not isinstance(cur, Decimal):
                        raise ValueError("ADD of a number needs a numeric attribute")
                    _set_at(new, path, (Decimal(0) if cur is MISSING else cur) + operand)
                elif isinstance(operand, set):
                    if cur is not MISSING and not isinstance(cur, set):
                        raise ValueError("ADD of a set needs a set attribute")
                    _set_at(new, path, (set() if cur is MISSING else set(cur)) | operand)
                else:
                    raise ValueError("ADD supports numbers and sets only")
            else:  # delete
                if not isinstance(operand, set):
                    raise ValueError("DELETE supports sets only")
                if cur is not MISSING:
                    left = set(cur) - operand
                    if left:
                        _set_at(new, path, left)
                    else:
                        _remove_at(new, path)
    return new, touched


# ---- projection --------------------------------------------------------------------------


def project(item: Mapping[str, Any], expr: str | None, names: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Apply a ``ProjectionExpression`` (comma-separated attribute paths)."""
    if not expr:
        return dict(item)
    p = _Parser(expr, names, None)
    out: dict[str, Any] = {}
    while True:
        path = p.path()
        value = resolve(item, path)
        if value is not MISSING:
            if len(path) == 1:
                out[path[0]] = value
            else:
                _nest(out, path, value)
        if not p.accept("punct", ","):
            break
    if p.peek()[0] != "eof":
        raise ValueError(f"unexpected {p.peek()[1]!r} in projection {expr!r}")
    return out


def _nest(out: dict[str, Any], path: list[Any], value: Any) -> None:
    if any(isinstance(part, int) for part in path):
        raise NotImplementedError("list-index projection is not supported")
    cur = out
    for part in path[:-1]:
        cur = cur.setdefault(part, {})
    cur[path[-1]] = value


__all__ = [
    "MISSING", "Condition", "ConditionalCheckFailedException", "apply_update", "evaluate",
    "normalize", "project", "resolve", "sort_key",
]
