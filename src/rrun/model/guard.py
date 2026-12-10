# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Classify shell text without executing it."""

import os
import shlex


_SEPARATORS = {";", "&&", "||", "|", "&", "\n", "(", ")"}
_SSH_ARGUMENTS = set("BbcDEeFIiJLlmOopQRSWw")


def _segments(text):
    lexer = shlex.shlex(text, posix=True, punctuation_chars=";&|()\n")
    lexer.whitespace = " \t\r"
    lexer.whitespace_split = True
    lexer.commenters = "#"
    segments, current = [], []
    for token in lexer:
        if all(char in ";&|()\n" for char in token):
            if current:
                segments.append(current)
                current = []
        else:
            current.append(token)
    if current:
        segments.append(current)
    return segments


def _ssh_target(words):
    index = 1
    while index < len(words):
        word = words[index]
        if word == "--":
            index += 1
            break
        if not word.startswith("-") or word == "-":
            break
        index += 1
        if len(word) == 2 and word[1] in _SSH_ARGUMENTS:
            index += 1
    if index >= len(words):
        return None, []
    return words[index].rsplit("@", 1)[-1], words[index + 1 :]


def classify(text, protected_sites=(), aliases=None):
    """Return a verdict, matched classes and a human-readable reason."""
    aliases = aliases or {}
    protected = set(protected_sites)
    hosts = protected | {aliases[key] for key in protected if key in aliases}
    local = "local" in hosts
    matches = []

    def add(kind, words, suggestion, reason, fragment=None):
        match = {
            "class": kind,
            "fragment": fragment or shlex.join(words),
            "suggested_command": suggestion,
            "reason": reason,
        }
        if match not in matches:
            matches.append(match)

    def inspect(source, is_protected, depth=0):
        if depth > 10:
            raise ValueError("shell command nesting is too deep")
        segments = _segments(source)
        commands = []
        remote_polling = False
        loops = []
        loop_polling = False
        for words in segments:
            words = list(words)
            while words:
                keyword = words[0]
                if keyword in {"while", "until", "for"}:
                    words.pop(0)
                    loops.append({"kind": keyword, "body": False, "query": False, "sleep": False})
                    if keyword == "for":
                        words = []
                elif keyword == "do":
                    words.pop(0)
                    if loops:
                        loops[-1]["body"] = True
                elif keyword == "done":
                    words.pop(0)
                    if loops:
                        loop = loops.pop()
                        loop_polling = loop_polling or (loop["query"] and loop["sleep"])
                elif keyword in {"then", "else", "if", "elif", "!"} or ("=" in keyword and not keyword.startswith("-")):
                    words.pop(0)
                else:
                    break
            if not words:
                continue
            commands.append(words)
            name = os.path.basename(words[0])
            remote_query = False
            if name == "ssh":
                host, remote = _ssh_target(words)
                if remote:
                    remote_query = inspect(" ".join(remote), host in hosts, depth + 1)
                    remote_polling = remote_query or remote_polling
            query = name in {"squeue", "qstat", "sacct"} or words[:2] in (["rrun", "job"], ["rrun", "tasks"])
            for loop in loops:
                if loop["body"]:
                    loop["query"] |= query or remote_query
                    loop["sleep"] |= name == "sleep"
                elif loop is loops[-1] and loop["kind"] in {"while", "until"}:
                    # A query or sleep in the loop condition also runs on every iteration.
                    loop["query"] |= query or remote_query
                    loop["sleep"] |= name == "sleep"
            if name in {"sbatch", "qsub"} and is_protected:
                add("raw_submission", words, "rrun submit", "Raw submission to a protected site.")
            if name == "squeue" and any(
                w == "-j" or w.startswith("-j") or w == "--jobs" or w.startswith("--jobs=") for w in words[1:]
            ):
                add("narrow_query", words, "rrun job or rrun queue", "A narrow scheduler query omits the wider queue.")
        all_words = [word for segment in segments for word in segment]
        polling = [
            w
            for w in commands
            if os.path.basename(w[0]) in {"squeue", "qstat", "sacct"} or w[:2] in (["rrun", "job"], ["rrun", "tasks"])
        ]
        watch = [
            w
            for w in commands
            if os.path.basename(w[0]) == "watch"
            and any(
                os.path.basename(x) in {"squeue", "qstat", "sacct"}
                or x == "rrun"
                and i + 1 < len(w)
                and w[i + 1] in {"job", "tasks"}
                for i, x in enumerate(w[1:], 1)
            )
        ]
        if watch:
            add("polling_loop", watch[0], "rrun wait", "Repeated scheduler polling is better handled by the waiter.")
        elif loop_polling:
            add(
                "polling_loop",
                all_words,
                "rrun wait",
                "Repeated scheduler polling is better handled by the waiter.",
                fragment=source.strip(),
            )

        return bool(polling or remote_polling or watch)

    inspect(text, local)
    return {
        "verdict": "block" if matches else "allow",
        "classes": matches,
        "reason": "Policy matches found." if matches else "No policy matches found.",
    }
