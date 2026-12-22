# Decision record · Spec path check

## Decision · 2026-12-22

Check every link target in the text, shown by GitHub or not. Do not read
Markdown to decide which links count. The fixture tiles and their ratchet
are retired; their documents remain as test cases.

### Reason

The check answers one question: does each path a spec cites exist? Until now
it first modelled what GitHub shows, to skip what is not a link. Any error in
that model could hide a dead link, and each review of
[#434](https://github.com/anvai-labs/pgdatalake/pull/434),
[#449](https://github.com/anvai-labs/pgdatalake/pull/449) and
[#520](https://github.com/anvai-labs/pgdatalake/pull/520) found another.

A Markdown target can only follow a closing bracket and then `(` or a colon.
Checking the target after each of them covers every live link, whatever
paragraph, list, table or code span it stands in. A mistake can only report
or refuse too much, which the author sees.

### Evidence

- On the 134 specs checked at `0799ccfe2c0`, both readers give the same 2,575
  citations. One line of RULES section 7 needed rewording.
- [The cases file](../../scripts/spec_path_cases.json) holds the documents of
  the tiles and of #520 that have a live relative link, with the targets that
  cmark-gfm or GitHub shows. The previous reader misses at least one in 32 of
  them. The scan reports or refuses all of them.
- Judged by cmark-gfm on 60,000 random documents rich in definitions, the
  scan missed no live relative link; the previous reader missed one or more in
  1,140. It refused 34,132 of them, the previous reader 15,799. Over 14 other
  generators of 3,000 documents each, every miss was in superseded text.
- On 600,000 random documents rich in superseded sections and notes, with
  their extents taken from the rendered HTML, two reads differ. In both the
  link is in a footnote written in a superseded section.
- The check is 272 lines instead of 1,257.

### Trade-offs

1. Inline code that looks like a link is reported or refused. Put it in a
   fenced block or reword it.
2. Targets are plain: no angle brackets, parentheses, spaces or backslashes.
3. What is superseded is defined on the source text, not on the rendered
   page. Both extents close by construction, not by a list of bad shapes. A
   further line of a note must start as no Markdown block does. Markdown has
   three kinds of heading, and in a superseded section the check refuses a
   line that may be one it does not read. One note in RULES moved two columns
   left for this; it renders the same. This exemption and fenced
   code, for links, are the only text left out. Headings and fences still
   come from the shared block reader, which refuses what it cannot tell.
4. Change the check again only for a dead link that passes silently outside
   superseded text. If the fix needs a model of Markdown, reconsider this
   decision first.

## Superseded · 2026-12-22

The decision of 2026-12-21, replaced for the reason above. The files and
commands it names were removed with it.

Use paired Markdown fixtures and a one-way ratchet. Keep the production
reader for this slice. The cost of changing it must be justified by a
specific case. A new spelling with the right result needs only a JSON case.

### Evidence at enrollment

The [#449 review](https://github.com/anvai-labs/pgdatalake/pull/449)
took seven rounds plus a focused replay review. The handoff estimates
nine reviewer hours and twenty author hours. The check and its shared
block reader total 1,681 lines at the reviewed head. Its 2,253 citations
became 2,422 on the landing tree. The baseline covers the 101 regression
documents, 16 more probes including the review findings and open cases,
and three small probes for surviving mutations.

On Ubuntu 24.04 x86-64, system Python 3.12.3, one process, one local sample
per arm, after import, over the same 120 probes each, we observed the
following. Renderer times cover HTML generation only. The reader time
covers prose and citation extraction, including refusals.

| Arm | Elapsed (ms) | Disagreements with 23 GitHub snapshots |
|---|---:|---:|
| cmarkgfm 2025.10.22 | 0.876 | 3 |
| Same with CMARK_OPT_FOOTNOTES | 0.742 | 1 |
| markdown-it-py 4.4.0, CommonMark with tables | 6.569 | 8 |
| Same with mdit-py-plugins 0.8.0 footnotes | 6.852 | 6 |
| Existing reader | 7.551 | Different output contract |

Each snapshot stores the sorted set of decoded non-fragment link and
image destinations, presence of a table, and presence of a footnotes
section. We rendered each probe separately with GitHub's Markdown
endpoint in GFM mode on 2026-12-21. The sample includes seven cases
chosen specifically because the libraries disagreed. These counts are
diagnostic, not population estimates. Neither default enabled the two
referenced footnotes. The plugin still rendered six links inside code
on lazy lines. With footnotes enabled, the cmark binding still omitted
an inline HTML image in its default safe output.

The development judge found zero missing live targets or shown test paths
in 115 promoted probes, including 39 conservative refusals. It flagged
two of the five deferred probes. SP23 silently passed a dead reference.
SP24 reported a different, nonexistent target. SP25 reported an extra
definition. SP26 and SP27 track wording and quote cost. A finite corpus
cannot prove agreement on arbitrary Markdown.

### Decisions and trade-offs

1. **D1. Keep the source reader and its refusal contract.** A renderer
   loses unused definitions (SP22-unused) and the positions of some
   citations. The cmark wheel exposes an opaque node and no child walker
   through its Python binding. Rebuilding source positions, definition
   handling and the retirement convention would leave two readers to
   maintain. Fix the three known shapes and two nits in family PRs.
2. **D2. Use two local renderers and frozen GitHub observations.**
   Compare rendered facts separately from repository policy. Walk inline
   children in order for the development judge. Keep backticks inside
   notes during parsing. The judge checks sets of targets and synthetic
   paths in text and code. It cannot certify multiplicity, offsets
   or unused definitions. Frozen results check exact ordered
   citations or the complete refusal for each probe.
3. **D3. Make small fixtures the CI gate.** The local tile unit suite took
   0.231 seconds at enrollment, including a 0.2 CPU-second guard for the
   quote probe. The PR comparison also loads the base and repeats the
   cases. No hosted CI wall-time delta or cloud price is inferred from
   local runs. The mutation replay took 89.8 seconds locally. The previous
   handoff reported 85 minutes. Of 286 substitutions, five failed to load,
   127 were detected by tiles and 154 by fixture assertions, including
   reader crashes. None of the 281 loadable mutants survived. The wall
   times cover different runners. No pricing inputs were collected.
4. **D4. Keep parsers out of CI.** Both wheel sets installed from a
   hash lock in a local venv. Each would add three packages to the gate.
   Neither meets the source contract alone. Reconsider migration only
   after an adapter matches the citation dump and every promoted case,
   with owner approval for a CI dependency. Promote one family at a
   time. No production parser migration is scheduled.

### Reproduction

Run from the checkout. The ordinary suite uses only the standard library.
Use one worker on a shared host. The optional jobs flag distributes
categories across processes and prints results in sorted order.

```sh
python3 -B scripts/check_spec_path_tiles.py --list
python3 -B scripts/check_spec_path_tiles.py --category SP21
python3 -B scripts/check_spec_path_tiles.py --jobs 2
python3 -B scripts/check_spec_path_tiles.py --mutate
```

Mutation mode compiles trusted local substitutions in memory, verifies
the real checkout once, then reuses a temporary Git index for ordinary
fixture edits. It caches prose by text within each mutant. Restricting
the category measures that tile alone and reports survivors. The full
run falls back to fixture tests. A changed source anchor needs an explicit
update. Always inspect invalid substitutions and survivors.

For local differential work, use the development lock on the platform
above. The oracle reports disagreements for inspection. Seeded probes
require a limit. Matrices stream the full family if the limit is omitted.
A generated miss exits nonzero and needs triage against GitHub. Preserve
a minimized reproducer with a passing control.

```sh
python3 -m venv .venv
.venv/bin/pip install --require-hashes --only-binary=:all: -r scripts/requirements-spec-path-dev.txt
.venv/bin/python -B scripts/spec_path_oracle_tests.py
.venv/bin/python -B scripts/check_spec_path_tiles.py --oracle
.venv/bin/python -B scripts/check_spec_path_tiles.py --generate soup --seed 449 --limit 50
.venv/bin/python -B scripts/check_spec_path_tiles.py --generate tables --limit 50
```

The [generators](../../scripts/spec_path_documents.py) include 14 seeded
families. The seven matrices enumerate 2,467,302 bracket inputs (including
the original duplicate final separators), 34,560 tables, 50,688 definition
inputs, 33,000 list items, 6,144 lazy lines, 2,592 pipe placements and
693 quote shapes. These are generator sizes. Exhaustive runs stay outside CI.
