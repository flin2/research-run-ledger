# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Remind the person of writes a payload's shell scripts make outside the places a run is given.

A finding blocks submission until it is waived, so whatever cannot be told from the text is left unreported.
"""

import bisect
from collections import defaultdict, namedtuple
import os
from pathlib import Path
import posixpath
import re

from rrun.codes import LedgerError

_PLACES = ("DIR_RUN", "DIR_SCRATCH", "TMPDIR", "DIR_OUTPUT", "DIR_CHECKPOINT", "DIR_CACHE")
# Names that stand for an absolute path, and all the names that are known without an assignment in the script.
_ABSOLUTE = (*_PLACES, "DIR_SNAPSHOT", "DIR_RESUME_CHECKPOINT", "HOME", "~")
_NAMES = (*_ABSOLUTE, "USER", "RUN_ID", "RUN_JOB", "RUN_TASK_INDEX", "RUN_CPUS")

_NAME = re.compile(r"[A-Za-z_]\w*")
_ASSIGNMENT = re.compile(r"([A-Za-z_]\w*)(\[[^\]]*\])?(\+)?=")
_DEFAULTED = re.compile(r"\$\{([A-Za-z_]\w*)(?:\[[^\]]*\])?:?=")
_ARITHMETIC_SET = re.compile(
    r"([A-Za-z_]\w*)\s*(?:\[[^\]]*\]\s*)?(?:\+\+|--|(?:<<|>>|[-+*/%&^|])?=(?!=))|(?:\+\+|--)\s*([A-Za-z_]\w*)"
)
_DESCRIPTOR = re.compile(r"(\d+|\{[A-Za-z_]\w*\})(?=[<>](?!\())")
# Longest first. "<(" and ">(" are not here: they belong to a word.
_OPERATORS = (";;&", "&>>", "<<<", "<<-", ";;", ";&", "&&", "&>", "||", "|&", "<<", "<>", "<&", ">>", ">&", ">|")
_OPERATORS += (";", "&", "|", "<", ">", "(", ")", "\n")
_WRITES = (">", ">>", "&>", "&>>", ">|", ">&")
_REDIRECTS = (*_WRITES, "<", "<<<", "<>", "<&")
_CLOSERS = {"fi": "if", "done": "loop", "}": "brace", "esac": "case"}
_KEYWORDS = (*_CLOSERS, "if", "then", "elif", "else", "while", "until", "for", "select", "do", "case", "{", "!", "time")
_KEYWORDS += ("function",)
_DECLARATIONS = ("export", "readonly", "declare", "typeset", "local")
# Options of the writing commands that take a value, which is then not a destination.
_VALUED = {
    "touch": ("d", "r", "t", "--date", "--reference"),
    "mkdir": ("m", "--mode"),
    "install": ("m", "o", "g", "S", "--mode", "--owner", "--group", "--suffix"),
    "cp": ("S", "--suffix"),
    "mv": ("S", "--suffix"),
    "rsync": ("e", "f", "T", "B", "--rsh", "--filter", "--exclude", "--include", "--exclude-from", "--include-from")
    + ("--files-from", "--temp-dir", "--link-dest", "--compare-dest", "--copy-dest", "--backup-dir", "--partial-dir")
    + ("--chmod", "--chown", "--log-file", "--bwlimit", "--timeout", "--suffix"),
}


def _mark(name):
    """Stand for the value of a known name inside a path, so that a literal "$" is never mistaken for it."""
    return f"\0{name}\0"


_UNKNOWN = _mark("?")


class _Unread(Exception):
    """Something the reader does not understand; nothing is reported from there on."""


class _Word:
    def __init__(self, line, parts=None):
        self.line = line
        self.parts = parts or []  # (kind, text or name, quoted), with kind "text", "var" or "unknown"

    def add(self, kind, value="", quoted=False):
        if kind == "text" and self.parts and self.parts[-1][0] == "text" and self.parts[-1][2] == quoted:
            value = self.parts.pop()[1] + value
        self.parts.append((kind, value, quoted))

    @property
    def literal(self):
        return "".join(p[1] for p in self.parts) if all(p[0] == "text" for p in self.parts) else None

    @property
    def plain(self):
        """The text of a word with nothing quoted or expanded in it, the only kind that can be a keyword."""
        return (
            self.parts[0][1] if len(self.parts) == 1 and self.parts[0][0] == "text" and not self.parts[0][2] else None
        )


class _Reader:
    """Split a whole script into words, operators and redirects."""

    def __init__(self, text):
        self.text = text
        self.pos = 0
        self.newlines = [i for i, char in enumerate(text) if char == "\n"]
        self.heredocs = []
        self.changed = set()  # names that an expansion or arithmetic can set

    def line(self):
        return bisect.bisect_left(self.newlines, self.pos) + 1

    def at(self, *prefixes):
        return self.text.startswith(prefixes, self.pos)

    def scan(self, tokens, nested=False):
        """Append (kind, value) tokens; when nested, return after the ")" that closes the group."""
        depth = cases = 0
        start = True  # whether the next word names a command
        while self.pos < len(self.text):
            if self.at(" ", "\t", "\r"):
                self.pos += 1
            elif self.at("\\\n"):
                self.pos += 2
            elif self.at("#"):
                end = self.text.find("\n", self.pos)
                self.pos = len(self.text) if end < 0 else end
            elif self.at("((") and (end := self.arithmetic(self.pos + 2)) is not None:
                tokens.append(("word", _Word(self.line(), [("unknown", "", False)])))
                self.pos, start = end, False
            elif descriptor := _DESCRIPTOR.match(self.text, self.pos):
                if descriptor[1].startswith("{"):
                    self.changed.add(descriptor[1][1:-1])
                self.pos = descriptor.end()
            elif not self.at("<(", ">(") and (op := next((x for x in _OPERATORS if self.at(x)), None)):
                self.pos += len(op)
                if op in ("<<", "<<-"):
                    self.heredoc(op == "<<-")
                elif op in _REDIRECTS:
                    tokens.append(("redirect", op))
                    start = False
                else:
                    if op == "(":
                        depth += 1
                    elif op == ")":
                        if depth:
                            depth -= 1
                        elif nested and cases <= 0:
                            return
                    tokens.append(("op", op))
                    start = True
                    if op == "\n":
                        self.bodies()
            else:
                word = self.word(command=start)
                if start and word.plain == "[[":
                    self.condition()
                    word = _Word(word.line, [("unknown", "", False)])
                if start and word.plain in ("case", "esac"):
                    cases += 1 if word.plain == "case" else -1
                start = word.plain == "{" or (
                    start and word.plain in ("if", "then", "elif", "else", "do", "while", "until", "!", "time")
                )
                tokens.append(("word", word))
        if nested:
            raise _Unread

    def word(self, loose=False, command=False):
        """Read one word; a loose word, as inside "[[ ]]", ends only at white space."""
        word = _Word(self.line())
        while self.pos < len(self.text) and not self.at(" ", "\t", "\r", "\n"):
            char = self.text[self.pos]
            if not loose and self.at("<(", ">("):
                self.pos += 2
                self.group()
                word.add("unknown")
            elif not loose and char == "(":
                tail = word.parts[-1][1] if word.parts and word.parts[-1][0] == "text" else ""
                # An array assignment or an extended pattern; otherwise the parenthesis is an operator.
                negation = command and word.plain == "!"
                if not tail.endswith(("=", "@", "+", "*", "?", "!")) or negation:
                    break
                self.pos += 1
                self.group()
                word.add("unknown")
            elif not loose and char in ";&|<>()":
                break
            elif char == "\\":
                if not self.at("\\\n") and self.pos + 1 < len(self.text):
                    word.add("text", self.text[self.pos + 1], True)
                self.pos += 2
            elif char == "'":
                word.add("text", self.single(), True)
            elif char == '"':
                self.double(word)
            elif char == "`":
                self.backquoted()
                word.add("unknown")
            elif char == "$":
                self.dollar(word, False)
            else:
                word.add("text", char)
                self.pos += 1
        return word

    def group(self):
        self.scan([], nested=True)

    def single(self):
        end = self.text.find("'", self.pos + 1)
        if end < 0:
            raise _Unread
        text, self.pos = self.text[self.pos + 1 : end], end + 1
        return text

    def double(self, word):
        self.pos += 1
        word.add("text", "", True)
        while not self.at('"'):
            if self.pos >= len(self.text):
                raise _Unread
            if self.at("\\\n"):
                self.pos += 2
            elif self.at("\\$", "\\`", '\\"', "\\\\"):
                word.add("text", self.text[self.pos + 1], True)
                self.pos += 2
            elif self.at("`"):
                self.backquoted()
                word.add("unknown")
            elif self.at("$"):
                self.dollar(word, True)
            else:
                word.add("text", self.text[self.pos], True)
                self.pos += 1
        self.pos += 1

    def backquoted(self):
        self.pos += 1
        while not self.at("`"):
            if self.pos >= len(self.text):
                raise _Unread
            self.pos += 2 if self.at("\\") else 1
        self.pos += 1

    def dollar(self, word, quoted):
        if self.at("$((") and (end := self.arithmetic(self.pos + 3)) is not None:
            self.pos = end
            word.add("unknown")
        elif self.at("$("):
            self.pos += 2
            self.group()
            word.add("unknown")
        elif self.at("${"):
            self.braced(word, quoted)
        elif not quoted and self.at("$'"):
            self.ansi(word)
        elif not quoted and self.at('$"'):
            self.pos += 1
        elif name := _NAME.match(self.text, self.pos + 1):
            word.add("var", name[0], quoted)
            self.pos = name.end()
        elif self.pos + 1 < len(self.text) and self.text[self.pos + 1] in "0123456789@*#?$!-":
            word.add("unknown")
            self.pos += 2
        else:
            word.add("text", "$", quoted)
            self.pos += 1

    def braced(self, word, quoted):
        self.pos += 2
        start = self.pos
        while not self.at("}"):
            if self.pos >= len(self.text):
                raise _Unread
            if self.at("\\"):
                self.pos += 2
            elif self.at("'") and not quoted:
                self.single()
            elif self.at('"'):
                self.double(_Word(0))
            elif self.at("`"):
                self.backquoted()
            elif self.at("$"):
                self.dollar(_Word(0), quoted)
            else:
                self.pos += 1
        body = self.text[start : self.pos]
        self.pos += 1
        if _NAME.fullmatch(body):
            word.add("var", body, quoted)
        else:
            self.changed.update(_DEFAULTED.findall("${" + body))
            word.add("unknown")

    def ansi(self, word):
        self.pos += 2
        text, known = [], True
        while not self.at("'"):
            if self.pos >= len(self.text):
                raise _Unread
            if self.at("\\"):
                escape = self.text[self.pos + 1 : self.pos + 2]
                value = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", "'": "'", '"': '"'}.get(escape)
                known = known and value is not None
                text.append(value or "")
                self.pos += 2
            else:
                text.append(self.text[self.pos])
                self.pos += 1
        self.pos += 1
        word.add("text", "".join(text), True) if known else word.add("unknown")

    def arithmetic(self, pos):
        """Return the position after the "))" that closes an arithmetic expression, or None if it is not one."""
        start, depth = pos, 0
        while pos < len(self.text):
            char = self.text[pos]
            if char == "(":
                depth += 1
            elif char == ")":
                if depth:
                    depth -= 1
                elif self.text.startswith("))", pos):
                    self.changed.update(a or b for a, b in _ARITHMETIC_SET.findall(self.text[start:pos]))
                    return pos + 2
                else:
                    return None
            pos += 1
        return None

    def condition(self):
        """Skip the inside of "[[ ]]", where "<", ">" and "&&" are not shell operators."""
        while True:
            while self.at(" ", "\t", "\r", "\n", "\\\n"):
                self.pos += 2 if self.at("\\") else 1
            if self.pos >= len(self.text):
                raise _Unread
            if self.at("]]") and self.text[self.pos + 2 : self.pos + 3] in ("", *" \t\r\n;&|)<>"):
                self.pos += 2
                return
            self.word(loose=True)

    def heredoc(self, strip):
        while self.at(" ", "\t"):
            self.pos += 1
        start = self.pos
        self.word()
        raw = self.text[start : self.pos]
        delimiter = re.sub(r"[\"'\\]", "", raw)
        if not delimiter:
            raise _Unread
        self.heredocs.append((delimiter, strip, raw != delimiter))

    def bodies(self):
        pending, self.heredocs = self.heredocs, []
        for delimiter, strip, quoted in pending:
            while True:
                if self.pos >= len(self.text):
                    raise _Unread
                end = self.text.find("\n", self.pos)
                end = len(self.text) if end < 0 else end
                line, self.pos = self.text[self.pos : end], end + 1
                if (line.lstrip("\t") if strip else line) == delimiter:
                    break
                if not quoted:
                    self.changed.update(_DEFAULTED.findall(line))


# "top": runs exactly once, in the script's own shell; "conditional": may not run at all.
_Command = namedtuple("_Command", "words redirects top conditional repeated in_function")


def _parse(tokens, complete):
    """Group tokens into simple commands; also return the loop variables and whether everything was understood."""
    commands, loop_names, stack = [], [], []
    words, redirects = [], []
    before = mode = None  # the separator in front of the command; the part of a "case", "for" or "function" expected
    function = fresh = listed = False
    index = 0

    def finish(after):
        nonlocal words, redirects, before
        if words or redirects:
            conditional = bool(stack) or before in ("&&", "||")
            top = not conditional and before not in ("|", "|&") and after not in ("|", "|&", "&")
            repeated = any(kind == "loop" for kind, _ in stack)
            in_function = any(body for _, body in stack)
            commands.append(_Command(words, redirects, top, conditional, repeated, in_function))
            words, redirects = [], []
            before = after
        elif after != "\n":
            before = after

    def enter(kind):
        nonlocal function
        stack.append((kind, function))
        function = False

    def leave(kind):
        nonlocal before
        if not stack or stack[-1][0] != kind:
            raise _Unread
        stack.pop()
        before = None

    try:
        while index < len(tokens):
            kind, value = tokens[index]
            index += 1
            if mode == "pattern":
                if kind == "word" and value.plain == "esac" and fresh:
                    mode = None
                    leave("case")
                elif kind == "word" or value in ("(", "|", "\n"):
                    fresh = fresh and value == "\n"
                elif value == ")":
                    mode = before = None
                else:
                    raise _Unread
            elif kind == "redirect":
                if mode or index >= len(tokens) or tokens[index][0] != "word":
                    raise _Unread
                redirects.append((value, tokens[index][1]))
                index += 1
            elif kind == "word":
                if mode == "case_word":
                    mode = "case_in"
                elif mode == "case_in":
                    if value.plain != "in":
                        raise _Unread
                    mode, fresh = "pattern", True
                elif mode == "for_name":
                    loop_names.append(value.literal)
                    mode, listed = "for_list", False
                elif mode == "for_list":
                    if value.plain == "do" and not listed:
                        mode = None
                    listed = True
                elif mode == "function_name":
                    mode, function = None, True
                elif words or value.plain not in _KEYWORDS:
                    words.append(value)
                elif value.plain in _CLOSERS:
                    leave(_CLOSERS[value.plain])
                elif value.plain in ("if", "{"):
                    enter("if" if value.plain == "if" else "brace")
                elif value.plain in ("while", "until"):
                    enter("loop")
                elif value.plain in ("for", "select"):
                    enter("loop")
                    mode = "for_name"
                elif value.plain == "case":
                    enter("case")
                    mode = "case_word"
                elif value.plain == "function":
                    mode = "function_name"
            elif mode == "case_in" and value == "\n":
                pass
            elif mode == "for_list" and value in (";", "\n"):
                mode = None
            elif mode:
                raise _Unread
            elif value == "(":
                paired = tokens[index : index + 1] == [("op", ")")]
                if paired and not redirects and (len(words) == 1 or (function and not words)):
                    words, function = [], True
                    index += 1
                elif words or redirects:
                    raise _Unread
                else:
                    enter("subshell")
            elif value == ")":
                finish(value)
                leave("subshell")
            elif value in (";;", ";&", ";;&"):
                finish(value)
                if not stack or stack[-1][0] != "case":
                    raise _Unread
                mode, fresh = "pattern", True
            else:
                finish(value)
        if not complete or mode or stack:
            raise _Unread
        finish(None)
    except _Unread:
        return commands, loop_names, False
    return commands, loop_names, True


def _assignment(word, quoted=False):
    """Return (name, value) for an assignment word, with no value for "+=" and array elements; else None."""
    if not word.parts or word.parts[0][0] != "text" or (word.parts[0][2] and not quoted):
        return None
    text = word.parts[0][1]
    if match := _ASSIGNMENT.match(text):
        if match[2] or match[3]:
            return match[1], None
        return match[1], _Word(word.line, [("text", text[match.end() :], word.parts[0][2]), *word.parts[1:]])
    element = re.match(r"([A-Za-z_]\w*)\[", text)
    if element and any(kind == "text" and re.search(r"\]\+?=", part) for kind, part, _ in word.parts):
        return element[1], None
    return None


def _split(words):
    """Separate a command's leading assignments from the words of the command itself."""
    assigned = []
    for word in words:
        if not (found := _assignment(word)):
            break
        assigned.append(found)
    rest = words[len(assigned) :]
    while rest and rest[0].literal in ("command", "builtin"):
        rest = rest[1:]
    return assigned, rest


class _Script:
    """The commands of one script and what its text says about each variable and the working folder."""

    def __init__(self, text):
        reader, tokens = _Reader(text), []
        try:
            reader.scan(tokens)
            complete = True
        except (_Unread, RecursionError):  # the latter for absurdly deep nesting
            complete = False
        self.commands, loop_names, parsed = _parse(tokens, complete)
        self.complete = parsed and not reader.heredocs
        self.settings = defaultdict(list)  # name -> (command index, value if this is a plain top-level assignment)
        self.forgets = []  # commands after which earlier assignments no longer hold
        self.forgets_all = len(self.commands)  # the same inside a function, which may be called after any assignment
        self.moved = self.sourced = None  # first command that changes, or may change, the working folder
        for name in (*loop_names, *reader.changed):
            self.settings[name].append((0, None))
        for index, command in enumerate(self.commands):
            self._collect(index, command)
        # In file order, so that a value only ever needs values already filled in.
        plain = [(*entries[0], name) for name, entries in self.settings.items() if len(entries) == 1 and entries[0][1]]
        self.values = {}
        for index, word, name in sorted(plain, key=lambda item: item[0]):
            self.values[name] = self.expand(word, index)

    def _forget(self, index):
        self.forgets.append(index)
        if self.commands[index].in_function:
            self.forgets_all = min(self.forgets_all, index)

    def _collect(self, index, command):
        def sets(name, value=None):
            self.settings[name].append((index, value))

        assigned, rest = _split(command.words)
        for name, value in assigned:
            sets(name, value if command.top and not rest else None)
        head, args = (rest[0].literal, rest[1:]) if rest else (None, [])
        literals = [word.literal for word in args]
        if head in _DECLARATIONS:
            flags = set("".join(x[1:] for x in literals if x and x[0] in "-+"))
            named = []
            for word in args:
                if found := _assignment(word, quoted=True):
                    named.append(found)
                elif word.literal is None:
                    self._forget(index)
                elif head == "local" and _NAME.fullmatch(word.literal):
                    sets(word.literal)
            allowed = {"x", "r", "g"} | ({"n"} if head == "export" else set())
            plain = head != "local" and command.top and len(named) == 1 and flags <= allowed
            for name, value in named:
                sets(name, value if plain else None)
            if head != "export" and "n" in flags:  # a name reference
                self._forget(index)
        elif head in ("read", "mapfile", "readarray", "getopts", "unset"):
            implicit = {"read": ("REPLY",), "getopts": ("OPTARG", "OPTIND"), "unset": ()}
            for name in implicit.get(head, ("MAPFILE",)):
                sets(name)
            previous = ""
            for value in literals:
                if value is None and not (previous.startswith("-") and previous[-1] in "pdnNtuiOsCc"):
                    self._forget(index)
                elif value and _NAME.fullmatch(value):
                    sets(value)
                previous = value or ""
        elif head in ("printf", "wait"):
            option = "-v" if head == "printf" else "-p"
            for position, value in enumerate(literals):
                if value and value.startswith(option):
                    if name := value[2:] or next(iter(literals[position + 1 :]), None):
                        sets(name)
                    else:
                        self._forget(index)
        elif head == "let":
            for a, b in _ARITHMETIC_SET.findall(" ".join(x for x in literals if x)):
                sets(a or b)
        elif head in ("eval", "source", "."):
            self._forget(index)
            self.sourced = index if self.sourced is None else self.sourced
        elif head in ("cd", "pushd", "popd"):
            self.moved = index if self.moved is None else self.moved

    def after(self, event, index):
        """Whether the command may run after the event, which a loop or function body does wherever it stands."""
        command = self.commands[index]
        return event is not None and (index > event or command.repeated or command.in_function)

    def value(self, name, index):
        if name not in self.settings:
            return _mark(name) if name in _NAMES else _UNKNOWN
        assigned = self.settings[name][0][0]
        if not self.complete or name not in self.values or assigned >= index or self.forgets_all < index:
            return _UNKNOWN
        if any(assigned < forgotten < index for forgotten in self.forgets):
            return _UNKNOWN
        return self.values[name]

    def expand(self, word, index):
        """Fill in a word at a command; None when an unquoted expansion leaves no word at all."""
        result, brace = "", None
        for position, (kind, text, quoted) in enumerate(word.parts):
            if kind == "var":
                text = self.value(text, index)
                if not quoted and text.split() != ([text] if text else []):
                    text = _UNKNOWN
            elif kind == "unknown":
                text = _UNKNOWN
            elif not quoted:
                if position == 0 and text.startswith("~"):
                    if text.split("/")[0] == "~" and "HOME" in self.settings:
                        text = self.value("HOME", index) + text[1:]
                    else:
                        text = _mark("~") + text[1:]
                if brace is None and "{" in text:
                    brace = len(result) + text.index("{")
            result += text
        # A brace expansion keeps its words below the folder written before it, and otherwise cannot be judged.
        if brace is not None and re.search(r"\{[^{}]*(,|\.\.)[^{}]*\}", result[brace:]):
            if not result[:brace].endswith("/"):
                return _UNKNOWN
        if not result and all(kind == "var" and not quoted for kind, _, quoted in word.parts):
            return None
        return result


def hard_link_destination(tokens):
    """Find the destination of an ln command, excluding symbolic links."""
    if not tokens or os.path.basename(tokens[0]) != "ln":
        return None
    args = tokens[1:]
    if any(arg == "--symbolic" or (arg.startswith("-") and not arg.startswith("--") and "s" in arg) for arg in args):
        return None
    positional, target, ended = [], None, False
    index = 0
    while index < len(args):
        arg = args[index]
        if not ended and arg == "--":
            ended = True
        elif not ended and arg in ("-t", "--target-directory"):
            if index + 1 < len(args):
                index += 1
                target = args[index]
        elif not ended and arg.startswith("--target-directory="):
            target = arg.partition("=")[2]
        elif ended or not arg.startswith("-"):
            positional.append(arg)
        index += 1
    return (target if positional else None) if target else (positional[-1] if len(positional) >= 2 else None)


def _destinations(name, args):
    """Return the (word, path) pairs that a writing command writes to."""
    if name == "dd":
        return [(word, path[3:]) for word, path in args if path.startswith("of=")]
    if name not in ("touch", "mkdir", "rmdir", "rm", "tee", "cp", "mv", "install", "rsync"):
        return []
    valued, targeted = _VALUED.get(name, ()), name in ("cp", "mv", "install")
    positional, target, expected, ended = [], None, None, False
    for word, path in args:
        if expected:
            target = (word, path) if expected == "target" else target
            expected = None
        elif not ended and path == "--":
            ended = True
        elif not ended and path.startswith("--"):
            flag, equal, value = path.partition("=")
            if targeted and flag == "--target-directory":
                target, expected = ((word, value), None) if equal else (target, "target")
            elif not equal and flag in valued:
                expected = "value"
        elif not ended and path.startswith("-"):
            for position, letter in enumerate(path[1:], 1):
                rest = path[position + 1 :]
                if targeted and letter == "t":
                    target, expected = ((word, rest), None) if rest else (target, "target")
                    break
                if letter in valued:
                    expected = None if rest else "value"
                    break
        else:
            positional.append((word, path))
    if name in ("cp", "mv", "install", "rsync"):
        return [target] if target else positional[-1:] if len(positional) >= 2 else []
    return positional


def _outside(path, relative, allowed):
    """Whether a path can be judged and lies outside the allowed places."""
    if not path or _UNKNOWN in path:
        return False
    if not relative and not path.startswith(("/", *map(_mark, _ABSOLUTE))):
        return False
    if ".." in path.split("/"):
        return True
    path = posixpath.normpath(path)
    return not any(path == root or path.startswith(root + "/") for root in allowed)


def _shown(path):
    return re.sub("\0([^\0]*)\0", lambda match: "~" if match[1] == "~" else "$" + match[1], path)


def _findings(script, rel_path, roots, entry):
    places = [_mark(name) for name in _PLACES] + ["/dev/null", "/dev/stdout", "/dev/stderr", "/dev/fd"]
    places += [re.sub(r"\$\{?(USER|HOME)\}?", lambda m: _mark(m[1]), root).rstrip("/") for root in roots]
    findings = []

    def report(check_name, line, text):
        findings.append({"check_name": check_name, "finding": f"line {line}: {text}", "path": rel_path})

    for index, command in enumerate(script.commands):
        # The payload starts in the read-only snapshot; only there is it known where a relative path leads.
        relative = entry and not script.after(script.moved, index) and not script.after(script.sourced, index)
        assigned, rest = _split(command.words)
        words = [(word, path) for word in rest if (path := script.expand(word, index)) is not None]
        name = posixpath.basename(words[0][1]) if words else ""
        writes = []
        for op, word in command.redirects:
            path = script.expand(word, index) if op in _WRITES else None
            if path is not None and not (op == ">&" and re.fullmatch(r"\d+-?|-", path)):
                writes.append((word, path))
        writes += _destinations(name, words[1:])
        if name in (*_DECLARATIONS, "env"):
            assigned += [_assignment(word, quoted=True) for word in rest[1:]]
        for found in assigned:
            if found and found[0] == "TMPDIR" and found[1]:
                writes.append((found[1], script.expand(found[1], index)))
        lines = {}
        for word, path in writes:
            lines.setdefault(path, word.line)
        for path, line in lines.items():
            if _outside(path, relative, places):
                report("write_outside", line, f"write destination {_shown(path)!r} is outside allowed places")
        destination = hard_link_destination(["ln", *(path for _, path in words[1:])]) if name == "ln" else None
        # An unquoted unknown word may be an option that makes the link symbolic.
        if any(path.startswith(_UNKNOWN) and not word.parts[0][2] for word, path in words[1:]):
            destination = None
        if _outside(destination, relative, [_mark("DIR_SNAPSHOT")]):
            line = next(word.line for word, path in reversed(words) if path.endswith(destination))
            report("hard_link_outside", line, f"hard link destination {_shown(destination)!r} is outside the snapshot")
    return findings


def _shell_argument(args):
    """Return the script that a shell invocation runs, or "" when it runs none from a file."""
    skip = False
    for arg in args:
        if skip:
            skip = False
        elif arg.startswith("--"):
            skip = arg in ("--rcfile", "--init-file")
        elif arg.startswith(("-", "+")):
            if "c" in arg or "s" in arg:
                return ""
            skip = arg.endswith(("o", "O"))
        else:
            return arg
    return ""


def _references(script, entry):
    """Yield each referenced script below the payload's folder and whether its absence is an error."""
    snapshot = _mark("DIR_SNAPSHOT") + "/"
    for index, command in enumerate(script.commands):
        _, rest = _split(command.words)
        values = [path for word in rest if (path := script.expand(word, index)) is not None]
        if not values:
            continue
        name = posixpath.basename(values[0])
        required = not command.conditional
        if name in ("source", "."):
            target = next((x for x in values[1:] if not x.startswith("-")), "")
        elif name in ("bash", "sh", "dash"):
            target = _shell_argument(values[1:])
        elif values[0].endswith((".sh", ".bash")):
            target = values[0]
            required = required and "/" in target  # a bare name is looked up on PATH
        else:
            continue
        if target.startswith(snapshot):
            target = target[len(snapshot) :]
        elif script.after(script.moved, index):
            continue
        else:
            required = required and entry and not script.after(script.sourced, index)
        if target and not target.startswith(("/", "~")) and not any(x in target for x in "\0*?[]"):
            yield target, required


def scan_shell_text(text, rel_path, roots, entry=True):
    """Return static findings for write destinations and hard links; `entry` is false for a referenced script."""
    return _findings(_Script(text), rel_path, roots, entry)


def payload_checks(snapshot, entrypoints, roots, waivers, actor):
    """Scan committed entry scripts and literal shell-script references recursively."""
    tree = Path(snapshot.root).resolve()
    anchor = tree / snapshot.anchor_layout
    pending = [(relative, True, True) for relative in entrypoints]
    seen, raw = set(), []
    while pending:
        relative, entry, required = pending.pop(0)
        path = (anchor / relative).resolve()
        if not path.is_relative_to(tree) or not path.is_file():
            if not required:
                continue
            raise LedgerError(
                "payload_invalid", f"entry or referenced script {relative!r} is absent from committed snapshot"
            )
        rel_path = path.relative_to(tree).as_posix()
        if rel_path in seen:
            continue
        seen.add(rel_path)
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise LedgerError("payload_invalid", f"cannot read {rel_path}: {exc}") from exc
        if not (
            path.suffix in (".sh", ".bash")
            or (data.startswith(b"#!") and any(s in data.splitlines()[0] for s in (b"sh", b"bash")))
        ):
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeError as exc:
            raise LedgerError("payload_invalid", f"cannot decode shell script {rel_path}: {exc}") from exc
        script = _Script(text)
        raw.extend(_findings(script, rel_path, roots, entry))
        pending.extend((target, False, needed) for target, needed in _references(script, entry))
    grouped = {}
    for finding in raw:
        key = (finding["check_name"], finding["path"])
        grouped.setdefault(key, []).append(finding["finding"])
    parsed = {}
    for waiver in waivers:
        name, equal, reason = waiver.partition("=")
        check, colon, path = name.partition(":")
        key = (check, path if colon else None)
        if not equal or not check or (colon and not path) or not reason.strip() or key in parsed:
            raise LedgerError("waiver_invalid", f"invalid or duplicate waiver {waiver!r}; use CHECK[:PATH]=REASON")
        parsed[key] = reason.strip()
    used = set()
    findings = []
    for (check, path), messages in sorted(grouped.items()):
        key = (check, path) if (check, path) in parsed else (check, None)
        reason = parsed.get(key)
        if reason:
            used.add(key)
        findings.append(
            {
                "check_name": check,
                "path": path,
                "finding": "; ".join(messages),
                "waived": bool(reason),
                "waiver_reason": reason,
                "waiver_actor": actor if reason else None,
            }
        )
    if set(parsed) - used:
        raise LedgerError(
            "waiver_invalid",
            "waiver does not match a finding: " + ", ".join(str(x) for x in sorted(set(parsed) - used, key=str)),
        )
    return findings
