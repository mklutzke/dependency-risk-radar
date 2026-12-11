"""Build docs/Final_Dependency_Risk_Radar.pptx from a copy of the week 8 check-in deck.
Keeps the relevant check-in slides (edited where facts changed) and adds new result slides
in the same style (theme colors, Calibri, cards, chips, takeaway line)."""
import copy
import re
import sys

from lxml import etree
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION
from pptx.enum.dml import MSO_THEME_COLOR
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt

SRC, OUT = sys.argv[1], sys.argv[2]
p = Presentation(SRC)
OLD = list(p.slides)                  # check-in slides in presentation order
LAYOUT = p.slide_layouts[2]           # CONTENT
T = MSO_THEME_COLOR
SLDNUM = copy.deepcopy([sh for sh in OLD[1].shapes if sh.name.startswith("Slide Number")][0]._element)
TITLE_EL = None   # set below, once title_shape exists


# ------------------------------------------------------------------ text edits on existing slides
def paras(slide):
    for sh in slide.shapes:
        if sh.has_text_frame:
            yield from sh.text_frame.paragraphs
        if sh.has_table:
            for row in sh.table.rows:
                for cell in row.cells:
                    yield from cell.text_frame.paragraphs


def replace(slide, old, new, required=True):
    hit = False
    for para in paras(slide):
        runs = para.runs
        txt = "".join(r.text for r in runs)
        if old in txt:
            runs[0].text = txt.replace(old, new)
            for r in runs[1:]:
                r.text = ""
            hit = True
    if required and not hit:
        raise SystemExit(f"text not found on slide: {old!r}")


def title_shape(slide):
    """The title is a placeholder at the top; some check-in slides don't mark it as type=title."""
    return [sh for sh in slide.shapes if sh.is_placeholder and sh.has_text_frame
            and sh.top < Inches(0.6) and not sh.name.startswith("Slide Number")][0]


def set_title(slide, text):
    runs = title_shape(slide).text_frame.paragraphs[0].runs
    runs[0].text = text
    for r in runs[1:]:
        r.text = ""


TITLE_EL = copy.deepcopy(title_shape(OLD[1])._element)

# ------------------------------------------------------------------ drawing helpers (deck style)
def new_slide(title, notes=""):
    s = p.slides.add_slide(LAYOUT)
    old = title_shape(s)._element                       # layout's title: swap for the check-in's exact box
    new = copy.deepcopy(TITLE_EL)
    old.addprevious(new)
    old.getparent().remove(old)
    runs = title_shape(s).text_frame.paragraphs[0].runs
    runs[0].text = title
    for r in runs[1:]:
        r.text = ""
    s.shapes._spTree.append(copy.deepcopy(SLDNUM))
    if notes:
        s.notes_slide.notes_text_frame.text = notes
    return s


def _color(font, c):
    if isinstance(c, str):
        font.color.rgb = RGBColor.from_string(c)
    else:
        font.color.theme_color = c


def text(s, x, y, w, h, content, size=13, color=T.TEXT_1, bold=False, italic=False, align=None,
         anchor=MSO_ANCHOR.TOP, font=None, space_after=4, name=None):
    """content: str, or list of paragraphs; a paragraph is str or list of (text, opts) runs."""
    tb = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    if name:
        tb.name = name
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    tf.vertical_anchor = anchor
    items = content if isinstance(content, list) else [content]
    for i, item in enumerate(items):
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        if align:
            para.alignment = align
        para.space_after = Pt(space_after)
        runs = item if isinstance(item, list) else [(item, {})]
        for t, o in runs:
            r = para.add_run()
            r.text = t
            f = r.font
            f.size = Pt(o.get("size", size))
            f.bold = o.get("bold", bold)
            f.italic = o.get("italic", italic)
            if o.get("font", font):
                f.name = o.get("font", font)
            _color(f, o.get("color", color))
    return tb


def card(s, x, y, w, h, fill=T.BACKGROUND_2, adj=0.05926, name="card"):
    sh = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    sh.name = name
    sh.adjustments[0] = adj
    sh.fill.solid()
    sh.fill.fore_color.theme_color = fill
    sh.line.fill.solid()
    sh.line.fill.fore_color.theme_color = fill
    sh.shadow.inherit = False
    return sh


def chip(s, x, y, w, label, fill=T.ACCENT_4):
    card(s, x, y, w, 0.26, fill=fill, adj=0.5, name="chip")
    text(s, x, y, w, 0.26, label, size=9, color=T.BACKGROUND_1, bold=True, align=PP_ALIGN.CENTER,
         anchor=MSO_ANCHOR.MIDDLE, space_after=0)


def takeaway(s, msg):
    bg = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.5), Inches(6.45), Inches(12.33), Inches(0.45))
    bg.name = "takeaway_bg"
    bg.adjustments[0] = 0.13333
    bg.shadow.inherit = False
    spPr = bg._element.spPr
    for tag in ("a:solidFill", "a:ln"):
        for e in spPr.findall(qn(tag)):
            spPr.remove(e)
    fill = etree.SubElement(spPr, qn("a:solidFill"))
    clr = etree.SubElement(fill, qn("a:schemeClr"), val="accent1")
    etree.SubElement(clr, qn("a:alpha"), val="8000")
    ln = etree.SubElement(spPr, qn("a:ln"))
    etree.SubElement(ln, qn("a:noFill"))
    text(s, 0.7, 6.45, 11.93, 0.45, msg, size=15, italic=True, anchor=MSO_ANCHOR.MIDDLE, space_after=0)


def stat(s, x, y, w, big, label, tag="MEASURED", big_size=30, label_size=12, h=1.25, tag_fill=T.ACCENT_4):
    card(s, x, y, w, h)
    text(s, x + 0.2, y + 0.12, w - 1.4, 0.55, big, size=big_size, color=T.ACCENT_1, bold=True,
         anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    if tag:
        chip(s, x + w - 1.17, y + 0.15, 0.97, tag, fill=tag_fill)
    text(s, x + 0.2, y + 0.72, w - 0.4, h - 0.8, label, size=label_size, color=T.TEXT_1)


def arrow(s, x, y, w):
    ln = s.shapes.add_connector(1, Inches(x), Inches(y), Inches(x + w), Inches(y))
    ln.line.color.theme_color = T.TEXT_2
    ln.line.width = Pt(1.5)
    tail = etree.SubElement(ln.line._get_or_add_ln(), qn("a:tailEnd"), type="triangle")
    return ln


def style_chart(ch, legend=False, size=11):
    ch.font.size = Pt(size)
    ch.font.name = "Calibri"
    ch.has_legend = legend
    if legend:
        ch.legend.position = XL_LEGEND_POSITION.TOP
        ch.legend.include_in_layout = False
        ch.legend.font.size = Pt(size)
    va, ca = ch.value_axis, ch.category_axis
    va.has_major_gridlines = True
    va.major_gridlines.format.line.color.rgb = RGBColor(0xD9, 0xD9, 0xD9)
    va.format.line.fill.background()
    va.tick_labels.font.size = Pt(size)
    va.tick_labels.font.color.theme_color = T.TEXT_2
    ca.tick_labels.font.size = Pt(size)
    ca.tick_labels.font.color.theme_color = T.TEXT_2
    ca.format.line.color.rgb = RGBColor(0xD9, 0xD9, 0xD9)
    ca.has_major_gridlines = False


def color_series(ser, c):
    ser.format.fill.solid()
    ser.format.fill.fore_color.theme_color = c
    ser.format.line.fill.background()


def labels(plot, fmt, size=11, pos=XL_LABEL_POSITION.OUTSIDE_END):
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format = fmt
    dl.number_format_is_linked = False
    dl.font.size = Pt(size)
    dl.font.color.theme_color = T.TEXT_1
    dl.position = pos


# ------------------------------------------------------------------ edit kept check-in slides
title, problem, arch, built, why_spark, layers, model, grain, eda1, eda2, eda3, eda4, case, plan, app_year, app_types = OLD

# footer (on the layout) and the title slide's date line
for sh in LAYOUT.shapes:
    if sh.has_text_frame and "Week 8 check-in" in sh.text_frame.text:
        for para in sh.text_frame.paragraphs:
            for r in para.runs:
                r.text = r.text.replace("Week 8 check-in", "Final")
replace(title, "Week 8 check-in  ·  November 17, 2026", "Final presentation  ·  December 11, 2026")
title.notes_slide.notes_text_frame.text = (
    "One line: a pipeline that finds npm dependencies whose control just changed hands, from public GitHub "
    "and npm data, with the evidence. Story: problem, architecture as built, what ran, the score and how "
    "honest it is, checks, live data, demo, conclusions.")

set_title(arch, "Architecture as built, end to end")
replace(arch, "every public GitHub event, hourly JSON, 2015→", "every public GitHub event, hourly JSON; 2015–2019 used")
replace(arch, "parse 87,672 hourly files (2015–2024) in parallel; keep 9,993 target repos; monthly windows",
        "parsed 43,796 hourly files (2015–2019, 757 GiB); kept 9,745 target repos: 27.5 M events")
replace(arch, "same format, live: 1 file per hour", "same format; live layer: last 24 hours")
replace(arch, "each new hour from OpenDigger → same transforms → append",
        "replay of the last 24 OpenDigger hours → alerts → Atlas")
replace(arch, "one risk document per repo + Atlas Search over labeled issue text",
        "one document per repo, live alerts, labeled issue text")
replace(arch, "Ranked list + dashboard", "Ranked list + evidence")
replace(arch, "top-N risky dependencies with the evidence behind each",
        "repos whose control changed, with the evidence")
replace(arch, "Class tools: Spark · Kubernetes (GKE) · DuckDB · MongoDB Atlas + Atlas Search · Claude via MongoDB MCP",
        "Class tools used: Spark + Structured Streaming · Kubernetes (GKE) · DuckDB · MongoDB Atlas · Claude via MongoDB MCP")
arch.notes_slide.notes_text_frame.text = (
    "Same shape as the week 8 target, now built. Batch: GH Archive 2015-2019 lands raw in GCS, Spark on GKE "
    "filters to the 9,745 target repos (Silver) and builds the Gold star schema; DuckDB computes the score and "
    "backtest; Atlas serves one document per repo. Changes from the plan: window 2015-2019 (measured cost), "
    "streaming became a live layer over the last 24 OpenDigger hours (GH Archive collapsed in 2026), Atlas "
    "Search was cut because streaming covers the search-or-streaming requirement.")

L = layers
replace(L, "parse every hourly file; keep fields as JSON text; add _source_file, _ingested_at",
        "raw .json.gz exactly as downloaded + manifest (bytes, sha256, lines)")
replace(L, "bronze.events", "gs://…/bronze")
replace(L, "(Parquet by hour)", "757 GiB, raw")
replace(L, "events per file = lines in the file; every hour in the manifest loaded exactly once",
        "✓ lines read = manifest lines (2018: 479,212,075 both); every landed hour read once")
replace(L, "typed columns; keep the 9,993 target repos by repo.id; flag bots; dedupe on event id",
        "regex prefilter, explicit schema; 9,745 target repos by repo.id; bots; dedupe")
replace(L, "silver.events", "silver/events")
replace(L, "(by month)", "by month, 27.5 M")
replace(L, "silver.packages", "fact_package_release")
replace(L, "silver.text_labels", "text_labels")
replace(L, "event id unique; every repo.id maps to a tracked repo; bot share in the range EDA found",
        "✓ event id unique; prefilter id = parsed id; parse failures counted")
replace(L, "join npm maintainers + publishers, deps.dev links + advisories; Claude labels issue/PR text",
        "npm publisher history (3.46 M releases); Claude labels issue/PR text")
replace(L, "label agreement vs 200 hand labels (target ≥ 90%); package join rate reported",
        "✓ 96% agreement on 200 hand labels (κ 0.64, slide 15); package→repo join 95%")
replace(L, "star schema: repo × month facts on surrogate keys", "star schema; dense repo × month; coverage from the manifest")
replace(L, "monthly totals reconcile to Silver; 10 repos spot-checked on GitHub",
        "✓ monthly totals = Silver in 60/60 months; no landed hour missing")
replace(L, "risk score + evidence per repo; one document per repo pushed to Atlas",
        "risk score + evidence (DuckDB); one document per repo in Atlas")
replace(L, "backtest vs later advisories / silence; one score equal in DuckDB SQL and Atlas MQL",
        "✓ backtest; DuckDB = MQL on 29,016 repo-months")
replace(L, "Checks that must pass", "Checks (✓ = passed on the full run)")
L.notes_slide.notes_text_frame.text = (
    "The five layers from week 8, now with what actually passed on the full run. Bronze is the raw files plus a "
    "manifest; the Silver check compares lines Spark read with the manifest. Two bugs were caught by these checks "
    "or their tests: Spark's from_json returning partial rows for truncated lines, and a later Silver run that "
    "could overwrite an earlier run's month (fixed with a spill folder).")

replace(model, "maintenance_threads (Claude)", "stars · forks · months_since_last_control")
replace(model, "gha_coverage_ok (from EDA)", "coverage (from the manifest)")

set_title(why_spark, "Appendix · Why Spark (week 8 plan)")
set_title(grain, "Appendix · Data model: grain, keys, answers")
replace(grain, "MAL reports first, then GHSA", "GHSA (no MAL reports before 2023)")
replace(grain, "(MAL first, GHSA second)", "(GHSA; MAL reports only from 2023)", required=False)
for s, t in ((eda1, "EDA · GitHub events and their traps"),
             (eda2, "EDA · Is GH Archive complete enough?"),
             (eda3, "EDA · The npm packages we track"),
             (eda4, "Appendix · EDA · How the sources join")):
    set_title(s, t)
replace(eda1, "backtest on 2015–2024; flag months", "backtest on 2015–2019; coverage per month")
replace(eda2, "Backtest only on 2015–2024, before the May 2025 step change",
        "Backtest on 2015–2019: before the 2025 drops, and what the trial cluster could process")
replace(eda2, "Day-level coverage flag (data/gha_day_flags.csv) feeds dim_month, so a quiet repo isn't mistaken for a quiet archive",
        "Coverage feeds dim_month, so a quiet repo isn't mistaken for a quiet archive (final version: from the landing manifest)")

# ------------------------------------------------------------------ new slides
# 4 · what ran
s = new_slide("What ran in the cloud: 2015–2019 on GKE",
              "Measured from the run logs. Bronze: 757 GiB of raw hourly files, 43,796 hours (28 missing upstream, "
              "all 404s in the manifest). Silver: 27.5 M events on the target repos, one Spark job per year, 20-33 "
              "minutes each on 5 e2-standard-4 nodes (2019 not recorded). The regex prefilter keeps 1.3% of lines "
              "and gives identical output 1.3x faster; the rest is reading and gunzip, since gzip can't be split. "
              "Gold: 338k repo-months that reconcile to Silver in every month.")
stat(s, 0.5, 1.35, 3.0, "757 GiB", "raw GH Archive files landed in GCS (Bronze): 43,796 hourly files")
stat(s, 3.7, 1.35, 3.0, "27.5 M", "Silver events on 9,745 target repos, keyed on repo.id")
stat(s, 0.5, 2.8, 3.0, "1.3×", "faster with the regex prefilter, same output (Sep 2018: 301 s vs 398 s)")
stat(s, 3.7, 2.8, 3.0, "338 k", "Gold repo-months (dense), reconciled to Silver in all 60 months")
card(s, 0.5, 4.25, 6.2, 1.95)
text(s, 0.7, 4.37, 5.8, 0.32, "Cluster and cost", size=15, bold=True)
text(s, 0.7, 4.75, 5.8, 1.4, [
    "5 × e2-standard-4 (20 vCPU, the trial's 24-CPU cap minus a surge node), pd-standard disks",
    "One landing Job per year in parallel; one Spark job per year: 20 · 25 · 30 · 33 min (2015–2018)",
    "Torn down after Gold; only the bucket bills (~$0.50/day)"], size=12)
cd = CategoryChartData()
cd.categories = ["2015", "2016", "2017", "2018", "2019"]
cd.add_series("Silver events (M)", (3.19, 4.67, 6.01, 6.32, 7.36))
gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(7.1), Inches(1.35), Inches(5.73), Inches(4.85), cd)
ch = gf.chart
style_chart(ch)
ch.has_title = True
ch.chart_title.text_frame.text = "Silver events per year, target repos (millions)"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(13)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
color_series(ch.plots[0].series[0], T.ACCENT_1)
labels(ch.plots[0], '0.0" M"')
ch.plots[0].gap_width = 60
ch.value_axis.visible = False
takeaway(s, "Five years of raw history in one pass on a 5-node cluster; everything after Silver fits on a laptop.")

# 8 · the score
s = new_slide("The score: five signals of a change in control",
              "Per repo and month. Each signal is checked monthly for established repos (12+ months of history, "
              "12+ months into the window); the score is the weighted sum of signals that fired in the trailing 3 "
              "months, 0 to 10. Weights reflect the threat model: an abandoned project picked up by a stranger is "
              "the core pattern. Event-stream fires all five in September 2018. Say it plainly: the signals were "
              "designed from this case, so this is a sanity check; the next slides test it.")
rows = [("3", "handoff", "a new controller after ≥ 6 months with no control events"),
        ("2", "new_ctrl", "a newcomer does ≥ 50% of the month's control events"),
        ("2", "top_pusher", "the month's top pusher isn't the previous 12 months' top pusher"),
        ("2", "publisher", "an npm version published by someone who never published it before"),
        ("1", "member", "someone was given write access")]
y = 1.35
for wgt, name, desc in rows:
    card(s, 0.5, y, 6.5, 0.72)
    card(s, 0.68, y + 0.16, 0.4, 0.4, fill=T.ACCENT_1, adj=0.5, name="weight")
    text(s, 0.68, y + 0.16, 0.4, 0.4, wgt, size=15, bold=True, color=T.BACKGROUND_1, align=PP_ALIGN.CENTER,
         anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    text(s, 1.28, y + 0.08, 5.6, 0.3, name, size=13, bold=True, font="Courier New")
    text(s, 1.28, y + 0.38, 5.6, 0.3, desc, size=12, color=T.TEXT_2)
    y += 0.82
text(s, 0.5, 5.45, 6.5, 0.8, [[("Score", {"bold": True}), (" = weighted signals in the trailing 3 months (0–10), "
     "established repos only: ≥ 12 months of history. Control = push, merged PR (merger), member added, release, tag; "
     "bots excluded.", {})]], size=12)
card(s, 7.45, 1.35, 5.38, 4.9)
text(s, 7.65, 1.47, 3.6, 0.32, "event-stream · Sep 2018", size=15, bold=True)
chip(s, 11.68, 1.5, 0.97, "MEASURED")
text(s, 7.65, 1.9, 5.0, 0.7, [[("10", {"size": 44, "bold": True, "color": T.ACCENT_1}),
                               (" / 10", {"size": 20, "color": T.TEXT_2})]], space_after=0)
text(s, 7.65, 2.7, 5.0, 2.3, [
    "handoff: right9ctrl after 11 months without control",
    "new controller right9ctrl did 92% of control",
    "top pusher right9ctrl (100%), before: dominictarr",
    "new npm publisher: event-stream@3.3.5 by right9ctrl",
    "write access: right9ctrl"], size=11, font="Courier New", space_after=6)
text(s, 7.65, 4.45, 5.0, 1.1, [[("1 of 3", {"bold": True, "color": T.ACCENT_1}),
                                (" of 6,050 established repos at 10 that month; disclosure came on Nov 26, "
                                 "two months later.", {})]], size=13)
takeaway(s, "Designed from the event-stream case, so this is a sanity check, not validation: the next slides test it.")

# 9 · robust, but handoffs not intent
s = new_slide("Robust to its design, but finds handoffs, not intent",
              "Left: event-stream's rank when the score is changed. 17 variants in docs/SCORING.md; the worst is a "
              "12-month dormancy threshold (event-stream had 11 months), which still leaves it in the top 0.4%. "
              "Weights hardly matter because event-stream fires all five signals. The npm publisher signal alone "
              "fires for 3% of repos a month: weak without the GitHub signals. Right: the other two repos at 10 in "
              "the same month show the same pattern with no advisory; mcollina is a long-standing Node.js maintainer. "
              "56 repos reached 10 in 2016-2019; one was malicious.")
cd = CategoryChartData()
var = [("chosen weights", 0.05), ("equal weights", 0.05), ("drop new_ctrl", 0.05), ("drop publisher", 0.066),
       ("drop top_pusher", 0.099), ("drop member", 0.149), ("handoff gap 3 mo", 0.165), ("drop handoff", 0.231),
       ("handoff gap 12 mo", 0.38)]
cd.categories = [v[0] for v in reversed(var)]
cd.add_series("% of established repos scoring ≥ event-stream", [v[1] for v in reversed(var)])
gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.5), Inches(1.35), Inches(6.4), Inches(4.35), cd)
ch = gf.chart
style_chart(ch)
ch.has_title = True
ch.chart_title.text_frame.text = "Repos scoring ≥ event-stream, Sep–Oct 2018 (% of 6,050)"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(13)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
color_series(ch.plots[0].series[0], T.ACCENT_1)
labels(ch.plots[0], '0.00"%"')
ch.plots[0].gap_width = 50
ch.value_axis.visible = False
ch.value_axis.maximum_scale = 0.5
text(s, 0.5, 5.75, 6.4, 0.5, "npm publisher signal alone: 3.0% (183 repos). All 17 variants: docs/SCORING.md §5.",
     size=11, color=T.TEXT_2)
card(s, 7.3, 1.35, 5.53, 3.25)
text(s, 7.5, 1.47, 5.1, 0.32, "Score 10 in Sep 2018: same pattern, three repos", size=15, bold=True)
tbl_rows = [("Repo", "New controller", "Advisory"),
            ("event-stream", "right9ctrl", "Nov 2018 (malicious)"),
            ("seamless-immutable", "crudh", "none"),
            ("hdr-histogram-percentiles-obj", "mcollina", "none")]
gt = s.shapes.add_table(4, 3, Inches(7.5), Inches(1.95), Inches(5.13), Inches(1.6))
tbl = gt.table
tbl.columns[0].width, tbl.columns[1].width, tbl.columns[2].width = Inches(2.35), Inches(1.15), Inches(1.63)
for i, r in enumerate(tbl_rows):
    for j, v in enumerate(r):
        c = tbl.cell(i, j)
        c.text = v
        c.fill.solid()
        c.fill.fore_color.theme_color = T.ACCENT_1 if i == 0 else T.BACKGROUND_1
        f = c.text_frame.paragraphs[0].runs[0].font
        f.size = Pt(11)
        f.bold = i == 0 or (i == 1 and j == 2)
        _color(f, T.BACKGROUND_1 if i == 0 else (T.ACCENT_1 if (i == 1 and j == 2) else T.TEXT_1))
        c.margin_left = c.margin_right = Inches(0.06)
text(s, 7.5, 3.7, 5.1, 0.8, "All three: handoff after 6–11 quiet months, ~90% of control by the newcomer, "
     "100% of pushes, a new npm publisher, write access.", size=12, color=T.TEXT_2)
stat(s, 7.3, 4.8, 5.53, "56 handoffs", "repos at score 10 in 2016–2019 (≈ 1 a month among ~7,000); "
     "1 malicious, 1 more with ordinary bugs reported afterwards (marked)", tag="MEASURED", big_size=26, h=1.45)
takeaway(s, "The score answers \"did control change hands?\". A person reads the evidence to judge intent.")

# 10 · backtest
s = new_slide("It doesn't predict ordinary vulnerabilities",
              "Backtest: 192 testable GHSA advisories disclosed Jul 2016 to Jan 2020 on repos with full history. "
              "Flagged = score of 3 or more in the 6 months before disclosure, using only data from before it. "
              "Raw: 18% flagged vs a 10.7% base rate, lift 1.7. But repos with advisories are much busier (median "
              "24.5 control events in 6 months vs 3). Within activity tiers the lift is about 1; the 0-control tier "
              "has 28 incidents and 1 flag, too few to read. Excluded: 27 'disclosures' dated 2017-10-24, GitHub's "
              "bulk import of old advisories. No MAL reports exist for these packages before 2023.")
cd = CategoryChartData()
cd.categories = ["all (raw), n=192", "0 control events, n=28", "1–29, n=76", "30+, n=88"]
cd.add_series("flagged before the advisory", (18.2, 3.6, 15.8, 25.0))
cd.add_series("base rate: all repo-months", (10.7, 1.1, 12.4, 28.0))
gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.5), Inches(1.35), Inches(7.2), Inches(4.9), cd)
ch = gf.chart
style_chart(ch, legend=True)
ch.has_title = True
ch.chart_title.text_frame.text = "Score ≥ 3 in the 6 months before disclosure (%), by control events in those months"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(13)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
color_series(ch.plots[0].series[0], T.ACCENT_1)
color_series(ch.plots[0].series[1], T.ACCENT_6)
labels(ch.plots[0], '0"%"')
ch.plots[0].gap_width = 80
ch.value_axis.visible = False
stat(s, 8.05, 1.35, 4.78, "1.7× → ≈ 1", "raw lift, then lift within activity tiers (0.89 for the busiest repos)",
     big_size=26, h=1.3)
card(s, 8.05, 2.85, 4.78, 3.4)
text(s, 8.25, 2.97, 4.4, 0.32, "How it was tested", size=15, bold=True)
text(s, 8.25, 3.37, 4.4, 2.8, [
    "192 GHSA advisories, Jul 2016 – Jan 2020, on repos with ≥ 12 months of history",
    "Only data from before disclosure (as_of_month < disclosed)",
    "Repos with advisories are busier: median 24.5 vs 3 control events in 6 months",
    "Excluded 27 'disclosures' on 2017-10-24: GitHub's bulk import of old advisories",
    "No MAL (malicious package) reports for these packages before 2023"], size=12)
takeaway(s, "Busy repos get more bug reports and fire more signals: the score detects control changes, not bugs.")

# 11 · checking the answers
s = new_slide("Checking the answers: two engines and a person",
              "Ask it twice: pipeline/10 loads only the monthly signals into Atlas, and an MQL pipeline recomputes "
              "every score (each signal counts for its month and the next two, weighted sum). It matches DuckDB on "
              "all 29,016 scored repo-months, with the same score distribution. AI step: Claude Haiku labels issue "
              "and PR text into four classes with the prompt in skills/issue-labeling; the same definitions were "
              "used for the hand labels, so agreement measures the model. Read kappa, not accuracy: 190 of 200 hand labels "
              "are 'other', so always guessing 'other' scores 95%. Kappa 0.64 is substantial agreement. Claude found 6 of "
              "8 security reports; its main error is over-calling maintenance_concern on release requests. Three of the "
              "8 disagreements were rows flagged as possible hand-label slips before Claude ran; the hand labels were "
              "not changed after seeing Claude's answers, because that would inflate agreement. On all 2,000 texts "
              "Claude labeled 71 security reports, 36 maintenance concerns and 20 maintainer changes.")
card(s, 0.5, 1.35, 6.0, 4.9)
text(s, 0.7, 1.47, 4.4, 0.32, "Ask it twice: DuckDB SQL vs MongoDB MQL", size=15, bold=True)
chip(s, 5.33, 1.5, 0.97, "MEASURED")
text(s, 0.7, 1.95, 5.6, 0.75, [[("29,016 = 29,016", {"size": 36, "bold": True, "color": T.ACCENT_1})]], space_after=0)
text(s, 0.7, 2.75, 5.6, 0.35, "scored repo-months, 0 mismatches, identical score distribution", size=13)
text(s, 0.7, 3.2, 5.6, 1.1, [
    [("SQL: ", {"bold": True}), ("lag, arg_max over 12 months, bool_or over the trailing 3 (sql/duckdb/03)", {})],
    [("MQL: ", {"bold": True}), ("from the monthly signals alone: $unwind each over 3 months, $group max, "
                                 "weighted sum (sql/mongodb/01)", {})],
    [("event-stream: ", {"bold": True}), ("10 / 10 / 10 in Sep–Nov 2018 both ways", {})]], size=12, space_after=8)
cd = CategoryChartData()
cd.categories = [str(i) for i in range(1, 11)]
dist = (4833, 13062, 2825, 3831, 1663, 1084, 1079, 321, 178, 140)
cd.add_series("DuckDB", dist)
cd.add_series("MongoDB", dist)
gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(4.25), Inches(5.8), Inches(1.9), cd)
ch = gf.chart
style_chart(ch, legend=True, size=10)
ch.has_title = True
ch.chart_title.text_frame.text = "Repo-months per score, both engines"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(11)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
ch.legend.position = XL_LEGEND_POSITION.RIGHT
color_series(ch.plots[0].series[0], T.ACCENT_1)
color_series(ch.plots[0].series[1], T.ACCENT_6)
ch.plots[0].gap_width = 40
ch.value_axis.visible = False
ch.value_axis.has_major_gridlines = False
card(s, 6.83, 1.35, 6.0, 4.9)
text(s, 7.03, 1.47, 4.4, 0.32, "AI step: Claude labels vs hand labels", size=15, bold=True)
chip(s, 11.66, 1.5, 0.97, "MEASURED")
text(s, 7.03, 1.95, 5.6, 0.75, [[("κ = 0.64", {"size": 36, "bold": True, "color": T.ACCENT_1})]], space_after=0)
text(s, 7.03, 2.75, 5.6, 0.35, "96% agreement on 200 hand labels, but always 'other' would score 95%", size=13)
text(s, 7.03, 3.2, 5.6, 1.1, [
    [("Security reports: ", {"bold": True}), ("Claude found 6 of 8 (precision 0.86)", {})],
    [("Main error: ", {"bold": True}), ("over-calls maintenance_concern (4 of 8 disagreements, e.g. "
                                        "\"publish a patch\")", {})],
    [("Rare labels: ", {"bold": True}), ("1 hand example each, too few to judge", {})]], size=12, space_after=8)
cd = CategoryChartData()
cd.categories = ["security_report", "maintenance_concern", "maintainer_change"]
cd.add_series("hand", (8, 1, 1))
cd.add_series("Claude", (7, 4, 2))
gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(6.93), Inches(4.25), Inches(5.8), Inches(1.9), cd)
ch = gf.chart
style_chart(ch, legend=True, size=10)
ch.has_title = True
ch.chart_title.text_frame.text = "Labels on the 200 rows, excluding 'other' (190 vs 187)"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(11)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
ch.legend.position = XL_LEGEND_POSITION.RIGHT
color_series(ch.plots[0].series[0], T.ACCENT_1)
color_series(ch.plots[0].series[1], T.ACCENT_6)
labels(ch.plots[0], "0", size=10)
ch.plots[0].gap_width = 60
ch.value_axis.visible = False
ch.value_axis.has_major_gridlines = False
takeaway(s, "One score from two independent engines; the AI step is measured against a person, not trusted.")

# 12 · live data
s = new_slide("Live data: GH Archive collapsed, OpenDigger didn't",
              "eda/03: the same 15:00 UTC hours from both archives on five dates, Sep-Dec 2026, plus a healthy GH "
              "Archive hour from June 2024. GH Archive fell to about 2% of its 2024 volume with no pushes from "
              "October. OpenDigger contains 99.4% of all events seen in either archive and runs at 2.2x GH Archive's "
              "2024 rate. But GitHub stripped the payloads in October 2025: closed PRs carry only URL, id, number and "
              "branches, so who merged is invisible in every archive.")
cd = CategoryChartData()
cd.categories = ["OpenDigger, Sep–Dec 2026", "GH Archive, Oct–Dec 2026", "GH Archive, Sep 2026", "GH Archive, Jun 2024"]
cd.add_series("events per hour", (592998, 4924, 81142, 264870))
gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.5), Inches(1.35), Inches(7.0), Inches(4.4), cd)
ch = gf.chart
style_chart(ch)
ch.has_title = True
ch.chart_title.text_frame.text = "Events per hour, same 15:00 UTC hours"
ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(13)
ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
ser = ch.plots[0].series[0]
color_series(ser, T.ACCENT_6)
pt = ser.points[0]
pt.format.fill.solid()
pt.format.fill.fore_color.theme_color = T.ACCENT_1
labels(ch.plots[0], '#,##0')
ch.plots[0].gap_width = 50
ch.value_axis.visible = False
ch.value_axis.maximum_scale = 750000
text(s, 0.5, 5.8, 7.0, 0.45, "eda/03_opendigger_coverage.py · GH Archive Oct–Dec = average of 4 sampled hours",
     size=10, color=T.TEXT_2)
stat(s, 7.85, 1.35, 4.98, "99.4%", "of all events seen in either archive are in OpenDigger (GH Archive: 4%)", h=1.25)
stat(s, 7.85, 2.8, 4.98, "0 → 323", "control events per hour on our target repos: GH Archive vs OpenDigger "
     "(2024: 478)", h=1.25)
card(s, 7.85, 4.25, 4.98, 1.5)
text(s, 8.05, 4.37, 4.6, 0.32, "GitHub stripped the payloads (Oct 2025)", size=15, bold=True)
text(s, 8.05, 4.77, 4.6, 1.4, "Closed PRs: URL, id, number, branches only. No merged flag, no merger, no commits: "
     "merges are invisible in every archive.", size=12)
takeaway(s, "A live GitHub feed is still possible, but only from OpenDigger, and without merges.")

# 13 · live layer
s = new_slide("Live layer: 24 hours through Spark Structured Streaming",
              "pipeline/06 fetches each OpenDigger hour (~450 MB) and keeps the events on our target repos (~3,900 "
              "an hour); replay hands them to the stream one file at a time. pipeline/07 is Spark Structured "
              "Streaming, one hour per micro-batch, checkpointed so each batch is processed exactly once. Signals "
              "that need no recent GitHub history: write access granted, and for every release or tag, the npm "
              "publisher compared with Gold's full npm history. First run: 3 'new publisher' alerts were all GitHub "
              "Actions, i.e. projects moving to npm trusted publishing; now info-level. Result for the day: one new "
              "collaborator, no handoff, which is the expected quiet day.")
steps = [("OpenDigger hour", "~450 MB, ~600 k events"), ("poller", "keep target repos: ~3,900 events"),
         ("Structured Streaming", "1 hour per micro-batch, checkpointed"), ("alerts", "write access · new npm publisher"),
         ("Atlas → Claude", "live_alerts, read over MCP")]
x = 0.5
for i, (h1, h2) in enumerate(steps):
    card(s, x, 1.35, 2.25, 1.15, fill=T.ACCENT_1 if i == 2 else T.BACKGROUND_2)
    col = T.BACKGROUND_1 if i == 2 else T.TEXT_1
    text(s, x + 0.15, 1.45, 1.95, 0.35, h1, size=13, bold=True, color=col)
    text(s, x + 0.15, 1.82, 1.95, 0.6, h2, size=11, color=col)
    if i < 4:
        arrow(s, x + 2.27, 1.92, 0.22)
    x += 2.52
nums = [("24", "micro-batches"), ("94,468", "events on target repos"), ("77", "releases checked against npm history"),
        ("1", "new collaborator (napi-rs)"), ("0", "handoff alerts")]
x = 0.5
for big, lab in nums:
    card(s, x, 2.75, 2.25, 1.35)
    text(s, x + 0.15, 2.85, 1.95, 0.6, big, size=28, bold=True, color=T.ACCENT_1, anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    text(s, x + 0.15, 3.47, 1.95, 0.6, lab, size=11)
    x += 2.52
card(s, 0.5, 4.35, 12.33, 1.6)
text(s, 0.7, 4.47, 9.5, 0.32, "The first replay found a false-positive class 2015–2019 couldn't show", size=15, bold=True)
chip(s, 11.68, 4.5, 0.97, "MEASURED")
text(s, 0.7, 4.87, 11.9, 1.3, [
    [("3 'new npm publisher' alerts were all ", {}), ("GitHub Actions", {"font": "Courier New"}),
     (": npm trusted publishing, projects moving releases to CI. That's a security improvement, not a handoff, "
      "so it's now an info-level publisher_to_ci alert.", {})],
    "Accepted invitations are logged with the invitee as the actor; those alerts now say \"accepted write access\"."],
    size=13, space_after=8)
takeaway(s, "A quiet day is the expected result: about 3 repos a month reached the top score in 2016–2019.")

# 14 · demo
s = new_slide("Demo: ask Claude about my dependencies",
              "Claude Desktop with the MongoDB MCP server in read-only mode, connected as a database user that can "
              "only read. Paste a dependency list, then ask the questions on the right; docs/DEMO.md has the "
              "expected answers. Point out that Claude quotes the evidence text, and that question 3 is the honest "
              "one: same pattern, no advisories.")
card(s, 0.5, 1.35, 4.9, 4.9)
text(s, 0.7, 1.47, 4.5, 0.32, "Claude Desktop → MongoDB MCP → Atlas", size=15, bold=True)
text(s, 0.7, 1.9, 4.5, 0.6, "read-only server flag and a read-only database user", size=12, color=T.TEXT_2)
colls = [("repos", "7,510: score, peak, evidence, handoffs, advisories"), ("live_alerts", "the 24-hour replay"),
         ("text_labels", "Claude's issue/PR labels"), ("repo_month_signals", "13,728: for ask it twice")]
y = 2.55
for c_, d_ in colls:
    text(s, 0.7, y, 4.5, 0.3, c_, size=13, bold=True, font="Courier New", color=T.ACCENT_1)
    text(s, 0.7, y + 0.3, 4.5, 0.35, d_, size=12)
    y += 0.88
qs = ["Which of these dependencies changed hands? Show each repo's peak score, when, and the evidence.",
      "For event-stream: what happened in 2018, and how long before the advisory was it flagged?",
      "Do seamless-immutable and hdr-histogram-percentiles-obj have advisories? What does that say about the score?",
      "What did the live stream see? List the high and medium alerts.",
      "Which issues were labeled maintainer_change or maintenance_concern for these repos?"]
y = 1.35
for i, q in enumerate(qs, 1):
    card(s, 5.75, y, 7.08, 0.88)
    card(s, 5.93, y + 0.22, 0.44, 0.44, fill=T.ACCENT_1, adj=0.5, name="num")
    text(s, 5.93, y + 0.22, 0.44, 0.44, str(i), size=14, bold=True, color=T.BACKGROUND_1, align=PP_ALIGN.CENTER,
         anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    text(s, 6.55, y + 0.1, 6.1, 0.7, q, size=13, anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    y += 1.0
takeaway(s, "The evidence text is what makes the answer usable: Claude quotes it, a person decides.")

# 15 · conclusions
s = new_slide("Conclusions, limits, and where it lives in the repo",
              "What holds, what doesn't, what's next. Then the repo walkthrough: pipeline/ in order 00 to 10, sql/, "
              "infra/, tests/, docs/SCORING.md and DEMO.md, skills/ and CLAUDE.md.")
cols = [("What holds", T.ACCENT_4, [
            "Control changes show up in public GitHub and npm data before advisories",
            "event-stream: flagged two months before disclosure, 1 of 3 repos at 10",
            "Complete handoffs are rare: ≈ 1 a month among 7,000 repos",
            "Same score from DuckDB and MongoDB, every repo-month"]),
        ("What doesn't", T.ACCENT_1, [
            "Intent: friendly and hostile handoffs look the same",
            "Credential theft (eslint-scope) and ordinary bugs",
            "One takeover in the window: recall can't be measured",
            "GitHub history ends 2019; merges invisible since 2025"]),
        ("Next", T.ACCENT_3, [
            "Hand-label the 56 handoffs: benign vs malicious",
            "Backfill OpenDigger so live repos get history signals",
            "A --follow mode for a continuous live run",
            "Owner transfers as a sixth signal (1,605 in the window)"])]
x = 0.5
for head, colr, items in cols:
    card(s, x, 1.35, 3.95, 3.85)
    card(s, x + 0.2, 1.5, 0.28, 0.28, fill=colr, adj=0.5, name="dot")
    text(s, x + 0.6, 1.47, 3.2, 0.35, head, size=16, bold=True)
    text(s, x + 0.2, 1.97, 3.55, 3.15, [[("• ", {"color": colr, "bold": True}), (it, {})] for it in items],
         size=14, space_after=10)
    x += 4.19
card(s, 0.5, 5.35, 12.33, 0.9)
text(s, 0.7, 5.42, 11.9, 0.78, [
    [("Repo: ", {"bold": True}), ("pipeline/00–10 · sql/{bigquery,duckdb,mongodb} · infra/00–99 · tests/ · eda/", {"font": "Courier New", "size": 12})],
    [("Read first: ", {"bold": True}), ("README.md · docs/SCORING.md · docs/DEMO.md · skills/issue-labeling · CLAUDE.md", {"font": "Courier New", "size": 12})]],
    size=13, space_after=4)
takeaway(s, "Detect the handoff early, show the evidence, and let a person decide.")

# queries · after the data model
s = new_slide("Hard queries, with results and checks",
              "Four of the queries that do the work, each with its result and how it was checked. 1: Spark, the "
              "'new controller' window over five years of history, the one the week 8 feedback asked for: the first "
              "control event per repo and account, then counted per month. 2: DuckDB window functions for the score: "
              "lag, arg_max over the previous 12 months, bool_or over the trailing 3. 3: the backtest joins all three "
              "sources: deps.dev advisories, npm packages and the GitHub-based score, using only data from before "
              "disclosure. 4: MQL recomputes the score in Atlas from the monthly signals alone. Performance: the Spark "
              "regex prefilter (1.3x, same output), one BigQuery snapshot partition, sparse signal docs for MQL.")
qs_rows = [
    ("Spark · new controller over full history (pipeline/03)",
     'first = ctl.groupBy("repo_id", "control_actor_id")\n'
     '           .agg(F.min("month_idx").alias("first_idx"))\n'
     'newc  = first.groupBy("repo_id", "first_idx").count()',
     "18,118 repo-months with a new controller; Gold totals = Silver in 60/60 months · 10 min on 5 nodes"),
    ("DuckDB · score with window functions (sql/duckdb/03)",
     "lag(months_since_last_control) OVER w           AS prev_gap,\n"
     "arg_max(top_pusher_login, top_pusher_pushes) OVER\n"
     "  (w ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING) AS prior_top",
     "338 k repo-months scored in ~6 s; 17 sensitivity variants (eda/04)"),
    ("DuckDB · backtest across 3 sources (sql/duckdb/04)",
     "FROM adv a JOIN pkg p USING (package)          -- deps.dev x npm\n"
     "JOIN lead6 l USING (repo_id, anchor_sk)        -- x GitHub score\n"
     "WHERE l.eligible  -- only months before disclosure",
     "192 incidents; raw lift 1.7×, activity-matched ≈ 1; 27 bulk-import dates excluded"),
    ("MQL · ask it twice in Atlas (sql/mongodb/01)",
     '{$unwind: "$k"}  // each signal counts for 3 months\n'
     '{$group: {_id: {repo_id, as_of_idx}, handoff: {$max: "$handoff"}, ...}}\n'
     '{$set: {risk_score: {$add: [{$multiply: [3, "$handoff"]}, ...]}}}',
     "29,016 = 29,016 scored repo-months vs DuckDB, 0 mismatches"),
]
y = 1.3
for head, code, res in qs_rows:
    card(s, 0.5, y, 12.33, 1.2)
    text(s, 0.7, y + 0.08, 7.7, 0.28, head, size=13, bold=True, color=T.ACCENT_1)
    text(s, 0.7, y + 0.4, 7.7, 0.75, code.split("\n"), size=10, font="Courier New", space_after=0)
    text(s, 8.65, y + 0.08, 3.98, 1.05, res, size=12, anchor=MSO_ANCHOR.MIDDLE, space_after=0)
    y += 1.27
takeaway(s, "Every key number is checked against its source or a second engine; the prefilter is the performance win.")

# ------------------------------------------------------------------ order, drop, save
NEW = list(p.slides)[len(OLD):]
what_ran, score, robust, backtest, checks, live_data, live_layer, demo, concl, queries = NEW
order = [title, problem, eda3, eda1, eda2, arch, what_ran, layers, model, queries, case, score, robust, backtest,
         checks, live_data, live_layer, demo, concl, why_spark, grain, eda4, app_year, app_types]
sldIdLst = p.slides._sldIdLst
ids = {s.slide_id: el for el, s in zip(list(sldIdLst), list(p.slides))}
order_ids = [s.slide_id for s in order]          # before the list is emptied
for el in list(sldIdLst):
    sldIdLst.remove(el)
for sid in order_ids:
    sldIdLst.append(ids[sid])
for s in (built, plan):
    rid = [r for r, rel in p.part.rels.items() if rel.target_part is s.part][0]
    p.part.drop_rel(rid)
p.save(OUT)
print("saved", OUT, len(order), "slides")
