"""Every CREATE TABLE in the lakehouse extension's scripts names USING heap.

extension-script-hygiene-check.sh runs this over the installed scripts. A
script runs under the session's default_table_access_method; a database
that sets it to lakehouse would otherwise make an extension table a MANAGED
table. Upgrade scripts are also executed under that setting by the shell
check; this static pass covers the install script too.

The reader keeps statement text only. It drops line comments, nested block
comments, standard and E'' strings (with doubled quotes, backslash escapes,
and an E'' string's continuation, by the lexer's quotecontinue rule),
dollar-quoted bodies (tags may contain digits and non-ASCII letters) and psql
meta-commands (from a backslash outside a literal to the end of its line,
as psql reads them), leaving a placeholder for each so that neighbouring
tokens never join. A double-quoted identifier is kept as a placeholder
identifier; a plain identifier is read whole, by the lexer's ident_start and
ident_cont classes, so that a $ inside one starts no dollar body and a word
ending in e or E before a quote is no E'' prefix. A line comment ends at a
carriage return or a newline, as in the lexer. An unterminated string,
identifier, comment or dollar body is an error, never a silent pass.

Not covered statically: a CREATE TABLE inside CREATE SCHEMA ... or inside a
DO body, and SELECT ... INTO. The scripts use none of them, and the shell
check's update under the setting catches such a table in an upgrade script:
it counts every table the extension owns, in any schema.

Usage: extension_script_tables.py --self-test
       extension_script_tables.py SCRIPT...
"""

import re
import sys

TAG = re.compile(r"\$(?:[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*)?\$")
# scan.l's quotecontinue: whitespace or -- comments, a newline, then spaces,
# newlines or whole comment lines, then the next part's quote
# A comment before the newline must run to the line end, so that the regex
# cannot split one comment into many and backtrack exponentially on a long
# one (a "------..." ruler).
CONTINUATION = re.compile(r"(?:[ \t\f\v]|--[^\n\r]*(?=[\n\r]))*[\n\r]"
                          r"(?:[ \t\n\r\f\v]|--[^\n\r]*[\n\r])*'")
LINE_END = re.compile(r"[\n\r]")
# scan.l's ident_start and ident_cont (any non-ASCII character counts)
IDENT = re.compile(r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_$\u0080-\U0010ffff]*")
CREATE_TABLE = re.compile(
    r"\s*CREATE\s+(?:(?:GLOBAL|LOCAL)\s+)?(?:(?:UNLOGGED|TEMPORARY|TEMP)\s+)?"
    r"TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([^\s(]+)", re.I)
USING_HEAP = re.compile(r"\bUSING\s+heap\b", re.I)


class Unterminated(ValueError):
    pass


def statement_text(s):
    """The script with every comment, literal and quoted name replaced."""
    out = []
    i, n = 0, len(s)
    while i < n:
        c = s[i]
        two = s[i:i + 2]
        if two == "--":
            m = LINE_END.search(s, i)
            i = n if m is None else m.start()
            out.append(" ")
        elif two == "/*":
            depth, i = 1, i + 2
            while depth:
                if i >= n:
                    raise Unterminated("block comment")
                if s.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif s.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            out.append(" ")
        elif c in "eE" and s[i + 1:i + 2] == "'":
            i += 2
            while True:
                if i >= n:
                    raise Unterminated("E'' string")
                if s[i] == "\\":
                    i += 2
                elif s.startswith("''", i):
                    i += 2
                elif s[i] == "'":
                    i += 1
                    more = CONTINUATION.match(s, i)
                    if not more:
                        break
                    i = more.end()      # the continuation keeps the escapes
                else:
                    i += 1
            out.append(" '' ")
        elif c == "'":
            i += 1
            while True:
                if i >= n:
                    raise Unterminated("string")
                if s.startswith("''", i):
                    i += 2
                elif s[i] == "'":
                    i += 1
                    break
                else:
                    i += 1
            out.append(" '' ")
        elif c == '"':
            i += 1
            while True:
                if i >= n:
                    raise Unterminated("quoted identifier")
                if s.startswith('""', i):
                    i += 2
                elif s[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
            out.append(' "q" ')
        elif c == "$" and TAG.match(s, i):
            tag = TAG.match(s, i).group(0)
            j = s.find(tag, i + len(tag))
            if j < 0:
                raise Unterminated("dollar-quoted body " + tag)
            i = j + len(tag)
            out.append(" $$ ")
        elif c == "\\":
            j = s.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif IDENT.match(s, i):
            # read whole: only a lone e or E before a quote (the branch
            # above) is an E'' prefix
            word = IDENT.match(s, i).group(0)
            out.append(word)
            i += len(word)
        else:
            out.append(c)
            i += 1
    return "".join(out)


def tables_without_heap(s):
    """(CREATE TABLE statements, names of those that do not name USING heap)."""
    total, missing = 0, []
    for stmt in statement_text(s).split(";"):
        m = CREATE_TABLE.match(stmt)
        if m:
            total += 1
            if not USING_HEAP.search(stmt):
                missing.append(m.group(1))
    return total, missing


# (script, CREATE TABLE statements, statements that do not name USING heap)
CASES = [
    ("CREATE TABLE t (x int) USING heap;", 1, 0),
    ("CREATE TABLE t (x int);", 1, 1),
    ("create unlogged table if not exists s.t (x int)\n  using HEAP;", 1, 0),
    ("CREATE TABLE t (x int); -- USING heap\n", 1, 1),
    ("CREATE TABLE t (x int) /* USING heap */;", 1, 1),
    ("CREATE TABLE t (x text DEFAULT 'USING heap');", 1, 1),
    ("COMMENT ON TABLE a IS 'x; y'; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS 'it''s'; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS ''''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'it\\'s'; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a\\\\'; CREATE TABLE t (x int) USING heap;", 1, 0),
    ("CREATE TABLE \"lakehouse\".\"t\" (x int);", 1, 1),
    ("CREATE TABLE \"we\"\"ird\" (x int) USING heap;", 1, 0),
    ("CREATE TABLE \"\"\"t\" (x int); CREATE TABLE u (y int) USING heap;", 2, 1),
    ("GRANT SELECT ON a TO \"r\"; CREATE TABLE t (x int);", 1, 1),
    ("CREATE TABLE t (\"USING heap\" int);", 1, 1),
    ("/* a /* b */ don't */ CREATE TABLE t (x int);", 1, 1),
    ("CREATE FUNCTION f() RETURNS void AS $$ CREATE TABLE x (y int); $$ LANGUAGE sql;"
     " CREATE TABLE t (x int) USING heap;", 1, 0),
    ("CREATE FUNCTION f() RETURNS void AS $fn$ BEGIN PERFORM 1; $$; END $fn$ LANGUAGE plpgsql;"
     " CREATE TABLE t (x int);", 1, 1),
    ("CREATE FUNCTION f() RETURNS void AS $f1$ CREATE TABLE x (y int); $f1$ LANGUAGE sql;"
     " CREATE TABLE t (x int);", 1, 1),
    ("CREATE FUNCTION f() RETURNS void AS $f1$ SELECT 1; CREATE TABLE x (y int); $f1$"
     " LANGUAGE sql; CREATE TABLE t (x int) USING heap;", 1, 0),
    ("SELECT $1 + 1; CREATE TABLE t (x int);", 1, 1),
    ("\\echo don't load this\nCREATE TABLE t (x int);", 1, 1),
    ("CREATE TABLE t (x int) USING heap AS SELECT 1;", 1, 0),
    ("CREATE TABLE t AS SELECT 1;", 1, 1),
    ("CREATE TABLE p (x int) PARTITION BY RANGE (x);", 1, 1),
    ("CREATE TEMP TABLE t (x int);", 1, 1),
    ("CREATE/* c */TABLE lakehouse.bad (x int);", 1, 1),
    ("CREATE TABLE t (x int) USING/**/heap;", 1, 0),
    ("SELECT date'x\\'; CREATE TABLE t (x int);", 1, 1),
    ("SELECT a$b$c FROM t; CREATE TABLE u (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS 'a'\n'b;c'; CREATE TABLE t (x int) USING heap;", 1, 0),
    ("COMMENT ON TABLE a IS E'a' -- c\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n-- c\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\r'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\v\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a' -- c\n\n  -- d\n  '\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n    '\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'   \n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a' /* c */\n'b'; CREATE TABLE t (x int);", 1, 1),
    ("SELECT a$$b$$ FROM t; CREATE TABLE u (x int);", 1, 1),
    ("SELECT x\u20ac$a$ FROM t; CREATE TABLE u (x int);", 1, 1),
    ("SELECT $$a$$$$b$$; CREATE TABLE t (x int) USING heap;", 1, 0),
    ("CREATE FUNCTION f() RETURNS void AS $a\u00e9$ SELECT 1; CREATE TABLE x (y int); $a\u00e9$"
     " LANGUAGE sql; CREATE TABLE t (x int) USING heap;", 1, 0),
    ("SELECT U&'d\\0061t\\+000061'; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS e'it\\'s'; CREATE TABLE t (x int);", 1, 1),
    ("SELECT \u00e9E'a\\'; CREATE TABLE t (x int);", 1, 1),
    ("SELECT _e'a\\'; CREATE TABLE t (x int);", 1, 1),
    ("SELECT e1e'a\\'; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\t\n'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n\f'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n\v'\\''; CREATE TABLE t (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a'\n-- c\r'\\''; CREATE TABLE t (x int);", 1, 1),
    ("SELECT 1 -- c\r, 2;\nCREATE TABLE lakehouse.bad (x int);", 1, 1),
    ("COMMENT ON TABLE a IS E'a' -- " + "-" * 70 + "\n;\nCREATE TABLE t (x int);", 1, 1),
    ("CREATE FUNCTION f() RETURNS void AS $\u00e9$ SELECT 1; CREATE TABLE x (y int); $\u00e9$"
     " LANGUAGE sql; CREATE TABLE t (x int) USING heap;", 1, 0),
]
UNTERMINATED = [
    "COMMENT ON TABLE a IS 'open; CREATE TABLE t (x int);",
    "COMMENT ON TABLE a IS E'open\\'; CREATE TABLE t (x int);",
    "CREATE TABLE \"open (x int);",
    "/* open /* nested */ CREATE TABLE t (x int);",
    "CREATE FUNCTION f() AS $fn$ body; CREATE TABLE t (x int);",
    # a block comment ends a continuation (scan.l), so the escape is not one
    "COMMENT ON TABLE a IS E'a' /* c */\n'\\''; CREATE TABLE t (x int);",
]


def _timed(script, seconds=5):
    """tables_without_heap within a time budget: a pathological regex fails
    the self-test instead of stalling the CI job."""
    import signal

    def expired(signum, frame):
        raise TimeoutError("over %d s" % seconds)

    old = signal.signal(signal.SIGALRM, expired)
    signal.alarm(seconds)
    try:
        return tables_without_heap(script)
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old)


def self_test():
    failures = []
    for script, total, missing in CASES:
        try:
            got = _timed(script)
        except TimeoutError as e:
            failures.append("%r: %s" % (script[:60], e))
            continue
        except Unterminated as e:
            failures.append("%r: read as unterminated %s" % (script, e))
            continue
        if (got[0], len(got[1])) != (total, missing):
            failures.append("%r: got %d statements, %d without heap; want %d, %d"
                            % (script, got[0], len(got[1]), total, missing))
    for script in UNTERMINATED:
        try:
            tables_without_heap(script)
            failures.append("%r: an unterminated construct was accepted" % script)
        except Unterminated:
            pass
    import contextlib
    import io
    import os
    import tempfile
    for script, want in [("CREATE TABLE t (x int) USING heap;", 0),
                         ("CREATE TABLE t (x int);", 1),
                         ("COMMENT ON TABLE a IS 'open;", 1)]:
        fd, path = tempfile.mkstemp(suffix=".sql")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(script)
            with contextlib.redirect_stdout(io.StringIO()):
                got = main([path])
        finally:
            os.unlink(path)
        if got != want:
            failures.append("main on %r: exit %r, want %r" % (script, got, want))
    for line in failures:
        print("self-test:", line)
    print("extension_script_tables self-test: %d cases, %d failures"
          % (len(CASES) + len(UNTERMINATED) + 3, len(failures)))
    return not failures


def main(argv):
    if argv == ["--self-test"]:
        return 0 if self_test() else 1
    if not argv:
        print(__doc__)
        return 2
    bad = 0
    for path in argv:
        try:
            total, missing = tables_without_heap(open(path, encoding="utf-8").read())
        except Unterminated as e:
            print("%s: unterminated %s" % (path, e))
            bad += 1
            continue
        for name in missing:
            print("%s: CREATE TABLE %s does not name USING heap" % (path, name))
        bad += len(missing)
        print("%s: %d CREATE TABLE statements, %d name USING heap"
              % (path.rsplit("/", 1)[-1], total, total - len(missing)))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
