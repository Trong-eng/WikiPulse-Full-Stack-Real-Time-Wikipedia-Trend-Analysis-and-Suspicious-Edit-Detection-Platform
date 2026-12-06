# WikiPulse Report — Translation Progress

This is a working log for Codex and the report author. Update it after each translation or review session. Do not mark a check as complete unless it has actually been performed.

## 1. Project setup

| Item | Status / details |
|---|---|
| Authoritative Vietnamese source | `docs/bao-cao-ky-thuat/` in the main workspace |
| LaTeX entry point | Vietnamese `main.tex` includes the cover, glossary, abstract, and six chapters. `chapters/phu-luc-ma-nguon.tex` is present but omitted from the build. |
| English output directory | `docs/bao-cao-ky-thuat-en/`, with the same chapter and figure filenames |
| Build command and compiler | From the English directory, run `latexmk -xelatex -halt-on-error -interaction=nonstopmode -outdir=build main.tex`. The full report also uses BibTeX. |
| Translation guidelines | `translation-guidelines.md` |
| Terminology glossary | `translation-glossary.md` — author feedback applied to continuity, capitalization, and notation |
| Pilot subsection | §4.3.2, Historical Data and Continuity Tracking |
| Pilot approval | The author approved the revised §4.3.2 pilot as the style reference for the full translation. |

## 2. Translation progress

| Section / file | Translation status | Terminology checked | Technical content checked | LaTeX checked | Notes |
|---|---|---|---|---|---|
| §4.3.2 Historical Data and Continuity Tracking | Reviewed | Checked against glossary | Checked against the Vietnamese subsection | Verified in full PDF | Approved style reference. Final wording refinements applied. |
| Cover, Terms and Abbreviations, and Abstract | Reviewed | Checked | Checked against the source | Verified in full PDF | Includes 94 glossary entries. |
| Chapter 1 — Introduction | Reviewed | Checked | Checked against the source | Verified in full PDF | Preserves the stated scope and team responsibilities. |
| Chapter 2 — Theoretical Background and Technologies | Reviewed | Checked | Checked against the source | Verified in full PDF | Six figures and the watermark equation checked. |
| Chapter 3 — Related Tools and Methods | Reviewed | Checked | Checked against the source | Verified in full PDF | Keeps all cited tools and methods. |
| Chapter 4 — System Analysis and Design | Reviewed | Checked | Checked against the source | Verified in full PDF | Pilot refinements applied. Checked equations, identifiers, and 25 figures. |
| Chapter 5 — Testing and Evaluation | Reviewed | Checked | Checked against the latest Vietnamese source | Verified in full PDF | Checked evaluation labels, experimental values, and the intentional deletion in §5.5. |
| Chapter 6 — Conclusion and Future Work | Reviewed | Checked | Checked against the source | Verified in full PDF | Preserves achieved results, limitations, and future work. |
| Source-code appendix | Reviewed | Checked | Commands and paths preserved | Standalone XeLaTeX build and visual review passed | Translated in the English source directory. Excluded from the main PDF, as the author directed. |
| Final document review | Reviewed | Checked across chapters | Compared against the latest Vietnamese source | XeLaTeX/BibTeX build, 80 pages rendered and inspected | Open source issues are recorded below. |

## 3. Terminology decisions

Log additions or changes to the glossary, including their rationale and approval status. The starter entries below are review priorities, not claims about the latest implementation.

| Vietnamese / concept | Proposed English | Rationale / context | Status |
|---|---|---|---|
| Mốc xác nhận tính liên tục | data continuity boundary ($T_x$) | Marks the end of the interval with verified data continuity under WikiPulse's procedure. System operation is a separate concept. | Author feedback applied |
| Full, Data, Gap | Formal status labels | Full indicates verified continuity under the project procedure. Gap may contain recorded revisions. Upstream completeness remains uncertain. | Author feedback applied |
| Descriptive formula subscripts | $t_{\mathrm{end}}$, $t_{\mathrm{gap,end}}$ | English forms of the original query end and gap end variables. Same interval bounds and formula. | Author approved |
| Capitalization | live / gap in prose, LIVE / Gap as labels | Preserve exact names of operating modes and statuses. | Author feedback applied |
| Tiến trình đọc Kafka | Kafka reader / Kafka worker | Use the exact named worker where the context identifies it | Proposed |
| Tiến trình bổ sung dữ liệu | repair worker | Distinguish from a Kubernetes worker node | Proposed |
| Chỉnh sửa cần kiểm tra | edit requiring review | Distinguish from suspicious edit, reverted edit, and vandalism | Proposed |
| Chưa đủ căn cứ / chưa xác định | Insufficient evidence / Undetermined | Preserve distinct content-review and revert-status labels and denominator rules | Proposed |
| Vị trí đọc tiếp SSE | SSE resume position | Use for the saved value used with `Last-Event-ID`. Reserve Wikimedia source offset for an explicitly identified upstream offset and Kafka partition offset for the Kafka position. | Proposed |
| Mốc ACK cuối | last consecutively acknowledged position | Use when the report describes the stored boundary. ACK ledger refers to the store. | Proposed |
| Bộ dữ liệu lịch sử cố định / kho theo dõi revision | fixed historical dataset / revision tracking store | Preserve the distinction between fixed Parquet and the store that receives new revisions. | Proposed |
| Cần xem xét / Hợp lý | Requires review / Reasonable edit | Use these as the content-review labels in tables. In prose, use the glossary wording. | Proposed |

## 4. Questions and technical ambiguities

Record an issue rather than silently changing a technical claim. Include the source path, section, or line range, quote the relevant text briefly, and explain what requires confirmation. Do not put unresolved editorial comments into the final report without the author's agreement.

| ID | Source location | Issue / question | Proposed handling | Status |
|---|---|---|---|---|
| TR-01 | Chapter 4, §4.3.2, backfill calculation | The formula uses $T_{\mathrm{current}}$ without explicitly naming the clock. | Preserve the notation. Confirm whether the source should define it as current UTC wall-clock time. | Open |
| TR-02 | Chapter 4, §4.3.2, Figure 4.8 | The diagram shows the no-Gap branch where Kafka has caught up. The prose explains the Gap branch. | Preserve both. Any expansion of the prose requires author review. | Open |
| TR-03 | Chapter 4, §4.3.2, Figure 4.5 | The timeline shows December 1, 3, and 4 without saying whether the dates are illustrative. | Preserve the existing figure and dates. Confirm how the text should describe the example. | Open |
| TR-04 | Chapter 4, Overview under Dashboard Design | The deployed Hour view includes the hour currently accumulating. The report describes hourly grouping and KPI comparison. | Translate the report as written. Review whether to update the technical source in a separate edit. | Open |

| TR-05 | Chapter 4, §4.3.1, and Chapter 6, §6.1 | The current Vietnamese source refers to undefined table labels `tab:eks-collector-ledger` and `tab:eks-tx-first-batches`. | The English report preserves the surrounding claims and omits the dangling pointers. The keys are recorded here for source review. | Open |
| TR-06 | Chapter 5, §5.4, live data collection | The introductory sentence mentions three independent tests. The table and subsequent discussion cover two runs. | Preserve the count and the table as written. Confirm whether a third run was omitted from the table. | Open |
| TR-07 | Source-code appendix, common commands | The appendix describes `make up` as starting the entire system. The Makefile also provides `make up-full` for the HDFS configuration. | Preserve the original command and description. | Open |
| TR-08 | Chapter 5, §5.5 | The author confirmed the removal of the final Cassandra benchmark qualification was intentional. | The English subsection ends at the same result as the current Vietnamese source. The remaining measurement caveat is preserved. | Resolved in translation |

## 5. Layout or build changes

Record adjustments in the English copy, including table widths, figure labels, language packages, or compiler settings. Do not alter the Vietnamese source or shared resources inadvertently.

| File / section | Change | Reason | Verification |
|---|---|---|---|
| English `main.tex` | American English language setting, original margins and spacing, shared figures with English overrides, and pilot counters | Compile §4.3.2 independently with the same section, figure, and table numbers. | Section 4.3.2, Figures 4.5–4.8, and Table 4.3 verified. |
| English `main.tex` | Prevent a paragraph's first line from being isolated at a page break in the pilot. | Keep the example paragraph together at the start of page 3. | Checked on the rendered pages. |

| English entry point | Assembled the full report in the original order with English automatic labels and the original BibTeX style. | Preserve the scope of the Vietnamese PDF. | Checked all nine inputs. The separately translated appendix is outside the entry point. |
| English tables and cover | Left-aligned narrow prose columns, widened the evaluation-period column from 30 to 34 mm, wrapped the machine learning results headings, and balanced the cover title across two lines. | Fit the English text without changing table contents or page geometry. | Checked in the rendered PDF. |
| English bibliography | Translated seven access-date notes and used left alignment and the report's small text size. | Fit the bibliography on one page. | Verified every publication field, citation key, URL, and access date value after normalization. |
| Dashboard figures | Preserved the deployed-interface screenshots and described the controls and charts in English captions and prose. | Let readers interpret the screenshots while preserving the original evidence. | Visually checked all nine dashboard screenshots. |

## 6. Per-chapter review checklist

Copy this checklist into a new session entry for each chapter.

- [ ] Read the entire source chapter and its relevant context.
- [ ] Translated all reader-facing content into natural American English.
- [ ] Checked the glossary and component names.
- [ ] Preserved edit/revision, data/continuity, and review/revert distinctions where relevant.
- [ ] Checked numerical values, units, dates, formulas, and denominators against the source.
- [ ] Preserved limitations, uncertainty, and scope of conclusions.
- [ ] Preserved LaTeX commands, labels, references, citations, and identifiers.
- [ ] Checked captions, table headings, and relevant figure labels.
- [ ] Recorded any ambiguity, decision, or layout adjustment.
- [ ] Compiled or checked LaTeX integrity where possible; recorded unavailable checks.
- [ ] Completed the language review and recorded reviewer approval if applicable.

## 7. Session log

### December 6, 2026 — Section 4.3.2 pilot

- Added the English entry point and subsection, and copied the bibliography byte for byte. The pilot uses the four existing English-language figures.
- Completed a language editing pass and compared the translation with the Vietnamese subsection. Preserved its limitations, half-open intervals, identifiers, equation variables, numeric values, and references. The formula retains its original subscript names.
- The XeLaTeX build produced three pages. Inspected the page images and checked the PDF text and final log for unresolved references, missing glyphs, and overflow. The PDF driver drops the embedded figures' accessibility tags.
- The Vietnamese LaTeX sources, bibliography, and shared figure files matched their pre-edit hashes.
- Author review of the pilot and terminology proposals remains pending.

### December 6, 2026 — Pilot review revisions

- Applied the author's wording and notation feedback to §4.3.2 and updated the shared guidelines and glossary. The revised subsection distinguishes recorded revisions, verified data continuity, and continuous service operation.
- Checked equations against the Vietnamese source with only the approved descriptive subscripts and translated units substituted. Preserved the example times, interval boundaries, figure paths, and reference keys.
- Rebuilt the pilot with XeLaTeX and inspected all three pages. The original source and figure hashes matched the earlier pilot check. The question about the clock in the repair formula remains open.

### Full translation — scope and assembly

- Use the approved §4.3.2 revision as the style reference. Apply the requested wording refinements within the meaning of the source.
- Translate the source-code appendix at its matching path in the English edition. Keep it outside the English entry point, matching the Vietnamese PDF. Preserve its commands and identifiers.
- Use the original chapter order and captions. Keep the original dashboard screenshots as evidence of the deployed interface and explain any Vietnamese controls in English prose.

### Full English report — completion and verification

- Translated and edited the front matter, all six chapters, and the separate source-code appendix. Checked all chapter and subsection levels, LaTeX environments, labels, citation and reference keys, and figure paths against the captured source.
- Checked the scoring and continuity equations and the evaluation dates, counts, denominators, and metrics. The approved English notation is used for the descriptive backfill subscripts. The source's experimental qualifications remain in the English text.
- Built with `latexmk -xelatex -halt-on-error -interaction=nonstopmode -outdir=build main.tex`, using an external build directory for the review. Rendered and inspected all 80 pages. The final log had no unresolved citations, missing glyphs, or overfull boxes. The glossary's page-split diagnostic also occurs in the Vietnamese build. The PDF driver discards tags from imported diagram PDFs.
- Of 86 Vietnamese source and asset hashes, 85 match the start of the translation. Chapter 5 changed in the working copy during translation. Verified that the initial Chapter 5 hash matches the repository snapshot and recorded the later deletion in TR-08.
- The source entry point is `docs/bao-cao-ky-thuat-en/main.tex`. The compiled deliverable is `WikiPulse-Technical-Report-EN.pdf`.

### Final source-fidelity and language review

- Compared the front matter, six chapters, and detached appendix against the latest Vietnamese LaTeX. Edited the targeted passages on scoring, data continuity, Cassandra ranking, pseudonymization, dashboard descriptions, and evaluation. Preserved the reported values, equations, table and figure labels, citation keys, and assets.
- Moved the two unresolved EKS table pointers to TR-05. Kept the live collection test count as written (TR-06) and followed the author's deletion of the older Cassandra benchmark qualification (TR-08).
- Ran `latexmk -xelatex -halt-on-error -interaction=nonstopmode -outdir=build main.tex` using an external build directory. Inspected all 80 rendered pages. The final LaTeX log had no unresolved citations or references, missing glyphs, or overfull boxes. The existing glossary page-split diagnostic and imported figure tag notice remain.
- Verified 87 pre-edit hashes for Vietnamese LaTeX, bibliography, PDFs, and shared assets. All match. The final compiled deliverable is `WikiPulse-Technical-Report-EN-Final.pdf`.

### Session template

- Date:
- Chapter / subsection:
- Source files inspected:
- English files created or modified:
- Terminology additions / changes:
- Issues flagged:
- Checks actually performed:
- Build / visual inspection result:
- Remaining work and review requirements:

## 8. Final acceptance checklist

- [ ] All report sections translated and approved.
- [x] Terminology checked across the full document.
- [x] Numerical results and technical claims checked against the captured Vietnamese source.
- [x] Open source issues documented above.
- [x] Vietnamese source and shared figures left untouched by the translation. The external Chapter 5 edit is recorded in TR-08.
- [x] English LaTeX compiled successfully.
- [x] References, bibliography, figures, and tables checked.
- [x] Generated report visually inspected.
- [x] Final output paths and remaining limitations recorded.
