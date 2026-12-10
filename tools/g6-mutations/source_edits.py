"""Match complete Rust tokens on the selected candidate, preserving original bytes outside each edit."""
from functools import lru_cache
import re

from cases import ALTERNATES, CRATE
from kit_common import regular, require

LEX = re.compile(
    r'\s+|//[^\n]*|/\*|(?:br|r)(?P<hash>\#*)"(?s:.*?)"(?P=hash)|'
    r'b?"(?:\\.|[^"\\])*"|b?\'(?:\\.|[^\'\\\n])\'|[\w]+|.', re.S
)
COMMENT = re.compile(r"/\*|\*/")


def tokens(source):
    pos = 0
    while pos < len(source):
        match = LEX.match(source, pos)
        text = match[0]
        pos = match.end()
        if text == "/*":
            level = 1
            for mark in COMMENT.finditer(source, pos):
                level += 1 if mark[0] == "/*" else -1
                if level == 0:
                    pos = mark.end()
                    break
            require(level == 0, "unterminated Rust comment")
        elif not text.isspace() and not text.startswith("//"):
            yield text, match.start(), pos


def occurrences(words, needle, start=0, stop=None):
    limit = (len(words) if stop is None else stop) - len(needle) + 1
    return [i for i in range(start, limit) if words[i] == needle[0] and words[i:i+len(needle)] == needle]


def resolve_case(case, original):
    source = original.decode("utf-8")
    parts = list(tokens(source))
    words = [p[0] for p in parts]
    candidates, counts = [], {}
    for layout in (case, *ALTERNATES.get(case.id, ())):
        intervals, matches = [], []
        for edit in layout.edits:
            needle = [token for token, _, _ in tokens(edit.before)]
            require(needle and edit.before != edit.after, case.id + " empty edit")
            starts = occurrences(words, needle)
            matches.append(len(starts))
            if len(starts) == 1:
                first, end = parts[starts[0]][1], parts[starts[0]+len(needle)-1][2]
                prefix = edit.before[:len(edit.before) - len(edit.before.lstrip(" \t"))]
                begin = first - len(prefix) if source[:first].endswith(prefix) else first
                after = edit.after if begin != first else edit.after.lstrip(" \t")
                intervals.append((begin, end, after))
        counts[layout.layout] = matches
        if all(n == 1 for n in matches):
            candidates.append((layout, intervals))
    require(len(candidates) == 1 and all(n < 2 for ns in counts.values() for n in ns),
            f"{case.id} requires one complete unique layout, match counts {counts}")
    selected, intervals = candidates[0]
    out, offset = [], 0
    for start, stop, text in sorted(intervals):
        require(start >= offset, case.id + " overlapping edits")
        out.extend((source[offset:start], text))
        offset = stop
    result = "".join(out + [source[offset:]]).encode()
    require(result != original, case.id + " unchanged source")
    return selected, result, counts


@lru_cache(maxsize=12)
def test_tokens(data):
    source = data.decode("utf-8")
    parts = list(tokens(source))
    return source, [p[0] for p in parts], [p[1] for p in parts]


def rust_test(tree, spec, anchor=None):
    suite, name = spec
    rel = CRATE + "tests/" + suite + ".rs"
    source, words, offsets = test_tokens(regular(tree / rel))
    headers = ("#[test] fn ", "#[tokio::test] async fn ")
    starts = []
    for header in headers:
        needle = [t for t, _, _ in tokens(header + name + "() {")]
        starts.extend(i + len(needle) for i in occurrences(words, needle))
    require(len(starts) == 1, "missing or ambiguous test: " + name)
    if anchor is None:
        return rel, None
    start = starts[0]
    depth, end = 1, start
    while depth and end < len(words):
        depth += (words[end] == "{") - (words[end] == "}")
        end += 1
    require(depth == 0, "unclosed test: " + name)
    needle = [t for t, _, _ in tokens(anchor)]
    hits = occurrences(words, needle, start, end - 1)
    require(len(hits) == 1, "missing or ambiguous assertion: " + name)
    return rel, source.count("\n", 0, offsets[hits[0]]) + 1
