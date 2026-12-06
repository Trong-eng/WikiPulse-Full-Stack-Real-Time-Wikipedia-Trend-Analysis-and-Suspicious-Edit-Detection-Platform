# WikiPulse Report — Translation Guidelines

## 1. Objective

Translate the Vietnamese LaTeX report for WikiPulse into natural, clear academic English. The English version should read like a technical university report originally written in English, not like a literal translation.

Prioritize, in this order:

1. Technical accuracy and preservation of the original meaning.
2. Clarity and readability.
3. Consistent terminology.
4. Natural academic style.

Use American English. Follow `translation-glossary.md` for terminology and record progress and unresolved issues in `translation-progress.md`.

These guidelines are a proposed translation standard. The current Vietnamese report and its verified implementation details remain the authoritative sources for technical claims.

## 2. Writing style

- Translate the meaning of a paragraph, not each Vietnamese word mechanically. Read the surrounding section before translating.
- Use familiar, precise English. Do not make the report sound artificially sophisticated.
- Prefer active voice when the actor is clear. Use “we” for actions performed by the project team, and “the system,” “the collector,” or the relevant component for system behavior.
- Use passive voice when the action or result matters more than its actor.
- Prefer direct verbs to noun-heavy phrases. Split long sentences when necessary, but keep their logical relationships.
- Preserve the progression from problem and motivation to solution, implementation, and results. Do not invent explanations to improve the narrative.
- Keep established technical terms when needed: partition, offset, checkpoint, watermark, replication factor, and so on. Explain unfamiliar project-specific terms at their first relevant occurrence if the source supports the explanation.
- Avoid vague subjects, empty introductory phrases, excessive connectors, repeated conclusions, and unnecessary abbreviations.
- Maintain a professional academic tone in plain language. Vary sentence openings by naming the relevant actor or starting with the condition or result. Keep established terms consistent instead of replacing them for variety.
- Use the same term for the same technical concept. Do not vary terminology simply to avoid repetition.
- Use natural grammatical variations where appropriate. The glossary is not a mechanical substitution dictionary.

### Examples

| Avoid | Prefer |
|---|---|
| The system performs the execution of data aggregation. | The system aggregates data. |
| The group conducts an evaluation of four methodologies. | We evaluate four methods. |
| The system leverages Kafka for the ingestion of data. | The system uses Kafka to receive events. |
| The worker performs the advancement of the continuity frontier. | The worker advances $T_x$. |
| An elevated score facilitates the prioritization of review activities. | A higher score gives an edit a higher priority for review. |
| The aforementioned dataset is utilized for the evaluation. | We use this dataset for evaluation. |
| The system conducts the elimination of duplicate records. | The system removes duplicate records. |
| There exists a delay in the progression of the boundary. | The boundary advances slowly. |

Avoid words such as *leverage*, *utilize*, *facilitate*, *operationalize*, *aforementioned*, and *paradigm* when a simpler word communicates the same meaning. These are not absolute bans: use an established technical term when it is the most accurate choice.

## 3. Technical accuracy and evidence

Preserve the original architecture, implementation status, experimental design, numbers, assumptions, limitations, and conclusions. Do not introduce technical claims that the Vietnamese report does not support.

In particular:

- An **edit** is an editing action. A **revision** is a version of a page. Do not use the words interchangeably when the distinction affects the meaning.
- A suspicious edit, an edit requiring review, a reverted edit, and vandalism are different concepts. A high score is a review priority, not proof of vandalism.
- A recorded revision is evidence that a particular revision was recorded; it is not proof that every revision in the interval was recorded.
- Describe $T_x$ as the boundary of the interval for which WikiPulse has verified data continuity under its own procedure. Use the same framing for the `Full` status. Reserve wording about continuous operation or processing for claims about the running system.
- A `Gap` interval may contain recorded revisions. A gap or SSE disconnect alone does not establish revision loss. `Full` leaves open the possibility of missing upstream data.
- Distinguish the collector's ACK, a consumer's checkpoint, and the data continuity boundary $T_x$.
- Distinguish Wikimedia source offsets from WikiPulse's Kafka partition offsets. Do not imply that offsets in different partitions or source streams are directly comparable.
- Distinguish the Kafka worker (`kafka`), the repair worker (`repair`), any other software worker, and a Kubernetes worker node. Confirm component names and responsibilities against the current report and, if available, verified implementation documentation.
- Preserve the distinction between live stream analysis and revision tracking. Do not collapse their data paths or storage roles.
- Describe V1 as the deployed method and V2, Logistic Regression, and Isolation Forest as experimental only where that remains true in the current source. Do not silently update deployment claims based on old notes.
- Distinguish content-review labels from revert labels. Average Precision (AP) for revert ranking is not a measure of vandalism detection accuracy.
- Distinguish the number of Top 20 ranking positions per method and per wiki from the number of unique reviewed edits. Preserve the correct denominator and treatment of unknown labels for each metric.
- Preserve whether a result applies to a selected window, a test week, a particular wiki, or a deployment test. Do not generalize beyond that scope.
- Preserve negative results, disagreements, uncertainty, and qualifications. “The results do not establish an advantage” is not the same as “the methods are equivalent.”
- Do not claim exactly-once processing, complete data, high availability, production readiness, or successful recovery unless the source establishes that claim.

If a statement appears inaccurate, ambiguous, inconsistent, or outdated, translate it faithfully when possible and flag the issue in `translation-progress.md`. Do not silently repair the technical claim, change the reported result, or invent an explanation. If a faithful translation would require choosing between materially different meanings, leave a clearly identified unresolved item for review.

## 4. Terminology management

Before translating, inspect the current LaTeX report and identify recurring terms, project-specific concepts, component names, database names, and dashboard labels.

- Start with `translation-glossary.md`.
- Confirm the proposed terms against the current report and actual identifiers. Add missing recurring terms rather than inventing a different translation in each chapter.
- Keep the preferred English terms consistent across paragraphs, headings, tables, captions, diagrams, and the abstract.
- Introduce a long term once when necessary, then use its approved short form. For example, use “the data continuity boundary $T_x$” on introduction and “$T_x$” thereafter when unambiguous.
- Preserve the exact case and spelling of code identifiers, API endpoints, product names, and established dashboard labels. In ordinary prose, write **live** and **gap** in lowercase. Use `LIVE` for the named operating mode and `Gap` for the formal status. Preserve `Full` and `Data` when naming those statuses.
- Translate natural prose using the appropriate term for its context. In particular, use “data collection” for general collection and “data ingestion” for entry into a processing pipeline; they are not interchangeable in every sentence.
- Do not automatically replace “worker” with “worker node,” “revision” with “edit,” or “Gap” with “missing data.”
- Record proposed terminology changes in the progress file for review. Once approved, update the glossary and apply the change consistently to previously translated text.

## 5. Preserve LaTeX and report structure

Translate reader-facing text: section titles, paragraphs, abstract, keywords, captions, table headings, explanatory footnotes, and visible text in figures where appropriate.

Keep unchanged unless an explicitly approved adjustment is necessary:

- LaTeX commands, environments, and the logical document structure.
- `\label`, `\ref`, `\cite`, bibliography keys, and cross-reference targets.
- Mathematical definitions, symbols, equations, units, and numerical values, with the approved exception for descriptive subscript text below.
- Code, configuration values, database identifiers, API paths, and field names.
- Figure filenames, file paths, and bibliographic metadata.
- Actual dashboard labels and implementation identifiers. Do not translate strings that must match the application.

Translate Vietnamese descriptive words in subscripts using the approved glossary notation. In the English report, write `t_{\mathrm{end}}` for `t_{\mathrm{kết}}` and `t_{\mathrm{gap,end}}` for `t_{\mathrm{cuối\ Gap}}`. Apply each mapping to its definitions, equations, and prose references. Keep $T_x$, $T_{\mathrm{start}}$, and $T_{\mathrm{current}}$ as written. The translation does not change interval bounds or mathematical meaning.

Translate text inside formatting commands, such as `\textbf{...}`, and human-readable `\caption{...}` content. Do not change command names or reference keys.

Apply standard American English number and date formatting in reader-facing text without changing values:

| Vietnamese | English |
|---|---|
| `1.985.884` | `1,985,884` |
| `57{,}9\%` | `57.9\%` |
| `0{,}15506` | `0.15506` |
| `02/02/2026` | `February 2, 2026` |

Use unambiguous dates, preserve UTC and interval inclusivity/exclusivity, and retain all reported precision. Do not perform global punctuation replacement in formulas, code, or identifiers.

Keep figure placement, page geometry, and table layout unless English text requires an adjustment. If necessary, make the smallest layout change in the English copy and record it. Do not overwrite shared figures if doing so would alter the Vietnamese report. Keep existing English diagram labels unless a terminology correction is approved.

## 6. Translation workflow

### Stage A — Inspect and prepare

1. Identify the authoritative Vietnamese LaTeX source, entry point, chapter files, bibliography, figures, and build command.
2. Check the current directory structure before creating new files. Do not assume a particular filename or layout.
3. Propose a separate location for the English version. Preserve the Vietnamese source unchanged.
4. Read and refine the proposed glossary using the report. Identify ambiguous terms, conflicting definitions, and implementation details that need confirmation.
5. Select one representative technical subsection for a pilot translation. Prefer the subsection on combining historical and live data (Section 4.3.2 if that numbering still matches the current report).
6. Present the pilot translation, glossary changes, and technical questions for review before translating the rest of the report.

### Stage B — Translate chapter by chapter

After the pilot is approved:

1. Read the entire chapter and consult relevant definitions from other chapters.
2. Translate into the English copy, preserving the LaTeX structure and technical content.
3. Revise literal or awkward English into natural prose without changing meaning.
4. Check the glossary and use consistent component names and terminology.
5. Compare numbers, equations, labels, citations, dates, and results against the Vietnamese source.
6. Review the translation for technical meaning, particularly claims about data continuity, scoring, evaluation, and deployment.
7. Update `translation-progress.md` with the chapter's status, files changed, and issues requiring review.

Do not translate the whole report in one uncontrolled pass. Do not modify the application source code, deployment configuration, experimental artifacts, or unrelated files. If there is a necessary report-specific build adjustment, isolate it to the English copy and record it.

### Stage C — Review and compile

- Re-read the English document as a reader who has no prior knowledge of WikiPulse.
- Check that technical terms are introduced clearly, sentences are natural, and the argument is easy to follow.
- Check that all numbers, formulas, cross-references, limitations, and conclusions remain faithful to the source.
- Compare terminology and notation across all chapters, captions, tables, and the abstract. Check that the report distinguishes recorded revisions, verified continuity, and service operation.
- Compile the English LaTeX document using the available build tools. Verify references, citations, figures, fonts, table overflow, and page layout.
- Inspect the generated output when rendering tools are available. Do not claim successful compilation or visual verification unless it was performed.
- Report unresolved issues and verification limitations separately from the translated text.

## 7. Definition of done

A chapter is complete only when its translation has been checked for meaning, terminology, and LaTeX integrity. A compiled document is not automatically a good translation.

The final deliverable should include the English LaTeX report, the agreed glossary, the progress and issue log, and a compiled PDF if the build environment supports it.

## 8. Initial prompt to give Codex

Use the following instruction after placing these Markdown files in the report directory:

> Translate the WikiPulse Vietnamese LaTeX report into natural, clear academic English. Read `translation-guidelines.md`, `translation-glossary.md`, and `translation-progress.md` first and follow them throughout the task. Preserve the Vietnamese source and all technical claims, results, and LaTeX identifiers. First inspect the report structure, propose an English output directory, review the glossary against the current source, and translate one representative technical subsection (preferably the historical/live data integration subsection). Record terminology decisions and unresolved issues in the progress file. Present the pilot and proposed glossary changes for review before translating the remaining chapters. Do not translate the entire report or modify unrelated files at this stage.

After approving the pilot, give Codex a separate instruction to continue with the next chapter or a specified set of chapters, using the same three files and updating progress after each chapter.
