#!/usr/bin/env python3
"""Build EAS 587 Phase 3 presentation using Phase 1/2 UB template design."""

from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt
from lxml import etree

ROOT = Path(__file__).resolve().parents[1]
ASSETS = Path(__file__).resolve().parent / "_template_assets"
CHARTS = Path(__file__).resolve().parent / "_charts"
OUT = Path(__file__).resolve().parent / "EAS587_Phase3_UB.pptx"

# Design tokens from Phase 1 / Phase 2 UB decks
UB_BLUE = RGBColor(0x00, 0x5B, 0xBB)
UB_DARK = RGBColor(0x00, 0x3D, 0x82)
CARD_BLUE = RGBColor(0xED, 0xF4, 0xFC)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
NEAR_BLACK = RGBColor(0x1F, 0x29, 0x37)
MUTED = RGBColor(0x4B, 0x55, 0x63)
ACCENT_RED = RGBColor(0xC0, 0x50, 0x4D)

SLIDE_W = Inches(13.33)
SLIDE_H = Inches(7.5)
MARGIN = Inches(0.6)
TOTAL_SLIDES = 26  # set after building; updated in footer calls via closure


def set_run(run, *, size=18, bold=False, color=NEAR_BLACK, font="Calibri"):
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color
    run.font.name = font


def add_textbox(slide, left, top, width, height, text, *, size=18, bold=False,
                color=NEAR_BLACK, align=PP_ALIGN.LEFT, font="Calibri", anchor=MSO_ANCHOR.TOP):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    tf.auto_size = None
    try:
        tf._txBodyBodyPr = None
    except Exception:
        pass
    p = tf.paragraphs[0]
    p.alignment = align
    run = p.add_run()
    run.text = text
    set_run(run, size=size, bold=bold, color=color, font=font)
    return box


def add_paras(slide, left, top, width, height, lines, *, size=14, color=NEAR_BLACK,
              bold_first=False, spacing=6):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.LEFT
        p.space_after = Pt(spacing)
        run = p.add_run()
        run.text = line
        set_run(run, size=size, bold=(bold_first and i == 0), color=color)
    return box


def add_bullets(slide, left, top, width, height, items, *, size=14, color=NEAR_BLACK):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    for i, item in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.LEFT
        p.space_after = Pt(6)
        p.level = 0
        run = p.add_run()
        run.text = f"•  {item}"
        set_run(run, size=size, color=color)
    return box


def rounded_rect(slide, left, top, width, height, fill):
    shape = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill
    shape.line.fill.background()
    # softer corners
    try:
        shape.adjustments[0] = 0.1
    except Exception:
        pass
    return shape


def set_slide_bg(slide, image_path: Path):
    """Set full-bleed background image (same approach as Phase 2)."""
    # Add as picture behind content by inserting first, then send to back via XML reorder
    pic = slide.shapes.add_picture(str(image_path), 0, 0, width=SLIDE_W, height=SLIDE_H)
    spTree = slide.shapes._spTree
    pic_el = pic._element
    spTree.remove(pic_el)
    # insert after nvGrpSpPr (first child)
    spTree.insert(2, pic_el)
    return pic


def add_logo(slide, top=True):
    logo = ASSETS / "image2.png"
    if top:
        slide.shapes.add_picture(str(logo), MARGIN, Inches(0.22), width=Inches(3.2))
    else:
        slide.shapes.add_picture(str(logo), MARGIN, Inches(6.55), width=Inches(3.2))


def footer(slide, n, total):
    add_textbox(
        slide, Inches(12.2), Inches(7.05), Inches(0.9), Inches(0.3),
        f"{n} / {total}", size=10, color=MUTED, align=PP_ALIGN.RIGHT,
    )


def section_label(slide, text):
    add_textbox(slide, MARGIN, Inches(0.95), Inches(12), Inches(0.28),
                text.upper(), size=11, bold=True, color=ACCENT_RED)


def title(slide, text, top=Inches(1.2)):
    add_textbox(slide, MARGIN, top, Inches(12.1), Inches(0.55),
                text, size=28, bold=True, color=UB_DARK)


def new_content(prs):
    slide = prs.slides.add_slide(prs.slide_layouts[6])  # Blank
    set_slide_bg(slide, ASSETS / "image3.jpg")
    add_logo(slide, top=True)
    return slide


def new_title_bg(prs):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    set_slide_bg(slide, ASSETS / "image1.jpg")
    return slide


def metric_card(slide, left, top, width, height, value, label, fill=UB_BLUE):
    rounded_rect(slide, left, top, width, height, fill)
    add_textbox(slide, left + Inches(0.12), top + Inches(0.12), width - Inches(0.2), Inches(0.45),
                value, size=26, bold=True, color=WHITE, align=PP_ALIGN.CENTER)
    add_textbox(slide, left + Inches(0.12), top + Inches(0.55), width - Inches(0.2), height - Inches(0.65),
                label, size=11, color=WHITE, align=PP_ALIGN.CENTER)


def light_card(slide, left, top, width, height, heading, body_lines, size=13):
    rounded_rect(slide, left, top, width, height, CARD_BLUE)
    add_textbox(slide, left + Inches(0.18), top + Inches(0.12), width - Inches(0.3), Inches(0.35),
                heading, size=14, bold=True, color=UB_DARK)
    add_paras(slide, left + Inches(0.18), top + Inches(0.48), width - Inches(0.3),
              height - Inches(0.55), body_lines, size=size, color=NEAR_BLACK, spacing=4)


def notes(slide, text):
    slide.notes_slide.notes_text_frame.text = text


def build():
    prs = Presentation()
    prs.slide_width = SLIDE_W
    prs.slide_height = SLIDE_H
    slides_meta = []  # (slide, index) filled as we go
    total = 26

    def track(slide):
        slides_meta.append(slide)
        return slide

    # ---------- 1. Title ----------
    s = track(new_title_bg(prs))
    add_textbox(s, MARGIN, Inches(1.85), Inches(8.5), Inches(0.35),
                "EAS 587 · DATA-INTENSIVE COMPUTING · PHASE 3",
                size=13, bold=True, color=WHITE)
    box = s.shapes.add_textbox(MARGIN, Inches(2.25), Inches(8.8), Inches(1.6))
    tf = box.text_frame
    tf.word_wrap = True
    for i, line in enumerate([
        "Predicting & Explaining",
        "Flight-Delay Cascades",
        "Across the U.S. Air Network",
    ]):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        run = p.add_run()
        run.text = line
        set_run(run, size=32, bold=True, color=WHITE)
    add_textbox(s, MARGIN, Inches(4.05), Inches(8.5), Inches(0.55),
                "Phase 3: Databricks, Machine Learning, ai_query & Secondary Data",
                size=16, color=WHITE)
    add_textbox(s, MARGIN, Inches(4.75), Inches(8.5), Inches(0.3),
                "Instructor:  Dr. Justin Del Vecchio", size=14, color=WHITE)
    add_textbox(s, MARGIN, Inches(5.1), Inches(8.5), Inches(0.3),
                "Team:  Lahari Talasila  ·  Karthika Sundararajan", size=14, color=WHITE)
    add_textbox(s, MARGIN, Inches(5.45), Inches(8.5), Inches(0.3),
                "University at Buffalo · Fall 2026 · December 10, 2026", size=14, color=WHITE)
    add_logo(s, top=False)
    notes(s, "Hi everyone, we're Lahari and Karthika. Our project follows one simple idea: when a plane "
             "is late, how much of that lateness reaches the next flight, and can we see it coming? "
             "In Phase 3 we rebuilt everything on Databricks, added weather data, trained Spark ML "
             "models and used ai_query to explain the worst days.")

    # ---------- 2. Agenda ----------
    s = track(new_content(prs))
    section_label(s, "Agenda")
    title(s, "The next 30 minutes")
    agenda = [
        ("1", "Two use cases", "Questions, why they matter, who benefits, the data"),
        ("2", "Databricks walkthrough", "Bronze, Silver, Gold, weather, how it reruns"),
        ("3", "Machine learning", "What we trained, how we judged it, what worked"),
        ("4", "ai_query", "Experiments, live demo, how we checked quality"),
        ("5", "Results & findings", "Evidence for each use case + Phase 2 feedback"),
        ("6", "Recap", "Lessons learned and what we'd do next"),
    ]
    for i, (num, head, body) in enumerate(agenda):
        col = i % 3
        row = i // 3
        left = MARGIN + Inches(col * 4.15)
        top = Inches(2.0) + Inches(row * 2.1)
        rounded_rect(s, left, top, Inches(3.95), Inches(1.85), CARD_BLUE)
        add_textbox(s, left + Inches(0.2), top + Inches(0.2), Inches(0.5), Inches(0.45),
                    num, size=28, bold=True, color=UB_BLUE)
        add_textbox(s, left + Inches(0.75), top + Inches(0.28), Inches(3.0), Inches(0.4),
                    head, size=16, bold=True, color=UB_DARK)
        add_textbox(s, left + Inches(0.2), top + Inches(0.85), Inches(3.55), Inches(0.8),
                    body, size=13, color=NEAR_BLACK)
    footer(s, 2, total)
    notes(s, "Suggested split: Lahari takes 1 and 3, Karthika takes 2 and 4, and we share 5 and 6. "
             "We'll do the live workspace walkthrough during part 2.")

    # ---------- 3. Use cases ----------
    s = track(new_content(prs))
    section_label(s, "1 · Use cases")
    title(s, "Two questions about late planes")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "Use case 1 — Delay cascades, and who stops them",
               [
                   "When a plane arrives late, how much of that delay reaches its next flight?",
                   "Does it grow through the day? What absorbs it?",
                   "Which airlines handle it best once size is accounted for?",
                   "",
                   "Why it matters: late-arriving aircraft is ~4 in 10 delay minutes.",
                   "Who benefits: schedule planners, airport ops, passengers, analysts.",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.5),
               "Use case 2 — Predicting delays & explaining worst days",
               [
                   "How well, and how early, can we tell a departure will be 15+ min late?",
                   "What does weather add? What drove the worst disruption days of 2024?",
                   "",
                   "Why it matters: day-ahead warning helps people plan; at-gate warning protects connections.",
                   "Who benefits: airline ops control, airports, travellers and travel apps.",
               ], size=13)
    footer(s, 3, total)
    notes(s, "Use case 1 is about how delays travel. Phase 2 found slope ~0.93; the professor asked us "
             "to break that down by carrier. Use case 2 is prediction plus explaining the worst days.")

    # ---------- 4. Data ----------
    s = track(new_content(prs))
    section_label(s, "1 · Data")
    title(s, "The data we brought in")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.3),
               "Primary · BTS On-Time Performance, 2024",
               [
                   "7.08 M flight records  ·  12 monthly CSVs (~3 GB)  ·  109 columns",
                   "Scheduled and actual times, delays, and the 5 delay causes",
                   "Tail numbers — follow each plane through its day",
                   "Cancelled and diverted flights kept separately",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.3),
               "Secondary · NOAA GHCN-Daily weather",
               [
                   "37 airport weather stations  ·  19 in the Texas→Baltimore corridor",
                   "Daily rain, snow, temperature, wind gusts",
                   "Observed thunder, fog, ice and hail flags",
                   "",
                   "Why weather, not T-100: Phase 2 feedback asked about July storms "
                   "and the weather cause. T-100 is monthly seats — can't explain daily spikes.",
               ], size=13)
    footer(s, 4, total)

    # ---------- 5. Medallion ----------
    s = track(new_content(prs))
    section_label(s, "2 · Databricks implementation")
    title(s, "Our medallion pipeline, in one workspace")
    cols = [
        ("Bronze", "Raw files as strings + lineage",
         "bronze_ontime: 7,079,061 × 112\nbronze_weather: 37 stations"),
        ("Silver", "Typed, cleaned, validated",
         "silver_flights: 6,965,247\nsilver_cancelled: 113,814\nsilver_weather_daily"),
        ("Gold", "Shaped for each question",
         "gold_flights_weather\ngold_rotation_pairs\ngold_carrier_scorecard\n…18+ tables"),
        ("Use it", "Everything after reads Gold",
         "05 Spark ML\n06 ai_query\n07 use cases\n08 story + dashboard"),
    ]
    for i, (h, sub, body) in enumerate(cols):
        left = MARGIN + Inches(i * 3.15)
        rounded_rect(s, left, Inches(2.0), Inches(3.0), Inches(4.2), CARD_BLUE if i < 3 else UB_BLUE)
        hc = UB_DARK if i < 3 else WHITE
        bc = NEAR_BLACK if i < 3 else WHITE
        add_textbox(s, left + Inches(0.15), Inches(2.15), Inches(2.7), Inches(0.4),
                    h, size=18, bold=True, color=hc)
        add_textbox(s, left + Inches(0.15), Inches(2.6), Inches(2.7), Inches(0.7),
                    sub, size=12, color=hc)
        add_textbox(s, left + Inches(0.15), Inches(3.4), Inches(2.7), Inches(2.5),
                    body, size=13, color=bc)
    add_textbox(s, MARGIN, Inches(6.4), Inches(12), Inches(0.35),
                "Unity Catalog: workspace.eas587  ·  /Volumes/workspace/eas587/raw  ·  45 Delta tables",
                size=12, color=MUTED)
    footer(s, 5, total)
    notes(s, "Live walkthrough here: open Catalog, show raw volume (bts + weather), eas587 schema, "
             "notebooks 01–04 outputs. No need to rerun.")

    # ---------- 6. Bronze/Silver ----------
    s = track(new_content(prs))
    section_label(s, "2 · Bronze and Silver")
    title(s, "Moved to Spark, matched Phase 2 exactly")
    metric_card(s, MARGIN, Inches(2.0), Inches(3.9), Inches(1.3), "7,079,061", "raw rows in Bronze")
    metric_card(s, Inches(4.7), Inches(2.0), Inches(3.9), Inches(1.3), "6,965,247", "completed flights in Silver")
    metric_card(s, Inches(8.8), Inches(2.0), Inches(3.9), Inches(1.3), "113,814", "cancelled / diverted set aside")
    add_bullets(s, MARGIN, Inches(3.55), Inches(12), Inches(3.0), [
        "Bronze keeps raw strings so Silver can always be rebuilt",
        "try_cast typing (ANSI mode): blanks become null, not crashes",
        "hhmm clock times → minutes after midnight; cancelled flights never get invented delays",
        "Blank delay causes → 0 with cause_unreported flag; Tukey fences flag outliers, never delete them",
        "New for Phase 3 (professor feedback): early_arrival and minutes_early",
        "Validation: 5 of 6 rules returned 0 every month; 16 flights over 48h kept and flagged",
    ], size=14)
    footer(s, 6, total)

    # ---------- 7. Gold ----------
    s = track(new_content(prs))
    section_label(s, "2 · Gold")
    title(s, "Gold tables that answer the research questions")
    rows = [
        ("gold_rotation_pairs", "Aircraft turns with absorbed / passed_on"),
        ("gold_carryover_by_carrier", "0.93-style slope by carrier & group"),
        ("gold_chain_growth", "Does a late start grow? Legs 1–7"),
        ("gold_connection_cities", "Which airports absorb cascades"),
        ("gold_tail_routes", "Do planes keep the same route?"),
        ("gold_carrier_scorecard", "Size, delays, early arrivals, resilience"),
        ("gold_airport_carrier_top15", "Top-15 delay airports × carrier"),
        ("gold_flights_weather", "Flights + NOAA at origin & destination"),
    ]
    for i, (name, desc) in enumerate(rows):
        col = i % 2
        row = i // 2
        left = MARGIN + Inches(col * 6.2)
        top = Inches(1.95) + Inches(row * 1.05)
        rounded_rect(s, left, top, Inches(5.95), Inches(0.92), CARD_BLUE)
        add_textbox(s, left + Inches(0.2), top + Inches(0.15), Inches(5.5), Inches(0.3),
                    name, size=14, bold=True, color=UB_DARK)
        add_textbox(s, left + Inches(0.2), top + Inches(0.48), Inches(5.5), Inches(0.35),
                    desc, size=13, color=NEAR_BLACK)
    footer(s, 7, total)

    # ---------- 8. Engineering challenges ----------
    s = track(new_content(prs))
    section_label(s, "2 · Engineering challenges")
    title(s, "Significant transformations and hard problems")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "What bit us",
               [
                   "Weather files: different column order per station → silent wrong join until thunder days = 0. Fixed with unionByName per file.",
                   "ANSI cast of '' crashed jobs → try_cast everywhere.",
                   "Free Edition: no outbound BTS/NOAA download; model size cap; upload volumes.",
                   "Previous-leg without location check would link unrelated flights across a cancellation.",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.5),
               "How the workflow stays reproducible",
               [
                   "01→08 folders, each with README + notebook",
                   "%run ../_common for catalog/schema/volume/save()",
                   "run_all.py can resume from any stage",
                   "Seed 42; time-based model split; findings generated from tables, never typed by hand",
                   "GitHub databricks/ mirrors the workspace",
               ], size=13)
    footer(s, 8, total)

    # ---------- 9. Secondary data ----------
    s = track(new_content(prs))
    section_label(s, "2 · Secondary data")
    title(s, "NOAA weather: what value it added")
    chart = CHARTS / "clean_july_corridor.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.95), width=Inches(6.2))
    add_bullets(s, Inches(7.0), Inches(2.0), Inches(5.7), Inches(4.5), [
        "Joined daily weather to every flight at origin and destination",
        "July corridor theory confirmed: 41% thunder days / 36% late vs 17% / 28% elsewhere",
        "Heavy-rain days: 38% late (1.7× overall)",
        "On storm days only 12% of delay minutes are coded Weather — causes hide weather inside NAS / late aircraft",
        "Lifts day-ahead model PR AUC from 0.26 → 0.40",
        "Feeds ai_query fact sheets for the worst days",
    ], size=14)
    footer(s, 9, total)

    # ---------- 10. ML overview ----------
    s = track(new_content(prs))
    section_label(s, "3 · Machine learning")
    title(s, "What we trained, and why")
    headers = ["Algorithm", "Why we picked it", "How we judged"]
    rows_ml = [
        ["Logistic regression", "Fast, readable; shows what each feature block adds",
         "Time split Jan–Aug train / Sep tune / Oct–Dec test"],
        ["Random forest", "Handles interactions (evening × stormy hub)",
         "PR AUC + precision/recall (17% base rate)"],
        ["Gradient-boosted trees", "Strongest on tabular; light depth tuning",
         "Baselines: always-on-time + weekday-hour lookup"],
        ["Linear regression", "Readable cascade coefficients (Task B)",
         "Feature sets A schedule · B +weather · C +inbound"],
        ["GBT regressor", "Checks whether absorption is non-linear",
         "RMSE / MAE / R² on late inbound turns"],
    ]
    # header bar
    y0 = Inches(1.95)
    rounded_rect(s, MARGIN, y0, Inches(12.1), Inches(0.4), UB_BLUE)
    xs = [MARGIN + Inches(0.1), MARGIN + Inches(3.2), MARGIN + Inches(7.6)]
    for x, h in zip(xs, headers):
        add_textbox(s, x, y0 + Inches(0.05), Inches(3.5), Inches(0.3), h, size=12, bold=True, color=WHITE)
    for i, row in enumerate(rows_ml):
        top = y0 + Inches(0.45) + Inches(i * 0.75)
        bg = CARD_BLUE if i % 2 == 0 else WHITE
        # draw light stripe
        shape = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, MARGIN, top, Inches(12.1), Inches(0.7))
        shape.fill.solid(); shape.fill.fore_color.rgb = bg; shape.line.fill.background()
        for x, cell in zip(xs, row):
            add_textbox(s, x, top + Inches(0.1), Inches(4.2) if x != xs[0] else Inches(3.0),
                        Inches(0.55), cell, size=12, color=NEAR_BLACK)
    footer(s, 10, total)
    notes(s, "Task A = classification for UC2. Task B = regression for UC1. 15% sample for Free Edition.")

    # ---------- 11. Model results ----------
    s = track(new_content(prs))
    section_label(s, "3 · Model results · Oct–Dec test")
    title(s, "Weather helps; the inbound plane helps most")
    chart = CHARTS / "clean_model_pr_auc.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.9), width=Inches(7.4))
    metric_card(s, Inches(8.3), Inches(2.0), Inches(4.4), Inches(1.2), "0.26", "schedule only (base 0.17)")
    metric_card(s, Inches(8.3), Inches(3.4), Inches(4.4), Inches(1.2), "0.40", "GBT + weather (day-ahead)")
    metric_card(s, Inches(8.3), Inches(4.8), Inches(4.4), Inches(1.2), "0.71", "GBT + inbound · 78% prec / 53% rec")
    footer(s, 11, total)

    # ---------- 12. Worked / didn't ----------
    s = track(new_content(prs))
    section_label(s, "3 · What worked and what did not")
    title(s, "What we learned from the models")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "Worked",
               [
                   "Trees beat logistic at every stage (0.40 vs 0.29 day-ahead; 0.71 vs 0.51 at gate)",
                   "Weather is real signal: 21% of day-ahead importance",
                   "Calibration ranks well: 6% late in lowest risk group, 86–93% in top",
                   "Top features: destination, planned turn, origin, hour",
                   "Task B: each inbound minute → +0.84; each turn minute → −0.19; storm → +7.5",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.5),
               "Didn't, or only a little",
               [
                   "Tuning: depth 7 beat depth 5 by only 0.003 PR AUC",
                   "Schedule-only barely beat the heat-map lookup (0.26 vs 0.24)",
                   "Middle risk groups over-predict (35% vs 23%): Jan–Aug had more delays than Oct–Dec",
                   "Observed weather ≈ perfect forecast → 0.40 is an upper bound for a real day-ahead system",
                   "R² 0.34 on absorption: crews/gates/maintenance still missing",
               ], size=13)
    footer(s, 12, total)

    # ---------- 13. ai_query evolution ----------
    s = track(new_content(prs))
    section_label(s, "4 · ai_query")
    title(s, "How our use of the LLM changed")
    steps = [
        ("Try 0 · predict", "Will this flight be late?\nROC 0.46 vs GBT 0.73\n→ dropped"),
        ("v1 · free text", "Why was this day bad?\nReadable, but 80\nparagraphs can't be checked"),
        ("v2 · structured", "JSON categories +\nconfidence + evidence\n40% rule agreement"),
        ("v3 · domain notes", "Teach airline coding\nof storm delays\n55% agreement · final"),
    ]
    for i, (h, body) in enumerate(steps):
        left = MARGIN + Inches(i * 3.15)
        rounded_rect(s, left, Inches(2.0), Inches(3.0), Inches(3.6), CARD_BLUE)
        add_textbox(s, left + Inches(0.15), Inches(2.15), Inches(2.7), Inches(0.7),
                    h, size=14, bold=True, color=UB_DARK)
        add_textbox(s, left + Inches(0.15), Inches(2.95), Inches(2.7), Inches(2.4),
                    body, size=13, color=NEAR_BLACK)
    add_textbox(s, MARGIN, Inches(5.9), Inches(12), Inches(0.7),
                "Every version runs as SQL over a Gold table: ai_query(endpoint, prompt, responseFormat => schema, "
                "failOnError => false). An LLM is a poor predictor here, but a useful explainer.",
                size=13, color=MUTED)
    footer(s, 13, total)

    # ---------- 14. Live demo ----------
    s = track(new_content(prs))
    section_label(s, "4 · Live demo")
    title(s, "Atlanta, Friday July 19, 2024")
    light_card(s, MARGIN, Inches(1.95), Inches(6.2), Inches(4.5),
               "Facts we send (from Gold tables)",
               [
                   "86% of ATL departures left 15+ min late; U.S. was at 62%",
                   "No thunder, fog or snow observed at ATL",
                   "Delta was the hardest-hit carrier at ATL",
                   "Delta also had the most cancellations nationwide that day",
                   "",
                   "LLM returned: airline_operational_or_IT_failure (high confidence)",
                   "That's the CrowdStrike outage that grounded Delta — found from the numbers alone.",
               ], size=13)
    light_card(s, Inches(7.0), Inches(1.95), Inches(5.7), Inches(4.5),
               "Demo path",
               [
                   "Run 06_ai_query/demo_ai_query.sql in the SQL editor (~5 seconds)",
                   "Or show the saved row in gold_ai_disruption_labels",
                   "",
                   "Point at: facts → primary_driver → explanation → confidence",
                   "Endpoint widget: databricks-meta-llama-3-3-70b-instruct",
               ], size=13)
    footer(s, 14, total)

    # ---------- 15. Quality ----------
    s = track(new_content(prs))
    section_label(s, "4 · Quality and value")
    title(s, "We checked its answers instead of trusting them")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "How we judged quality",
               [
                   "Rule-based second opinion from the same facts: 40% → 55% agreement (v2→v3)",
                   "Weather claims on days with no weather observed: 0",
                   "Failed calls: 0 of 80 (failOnError => false)",
                   "We read every disagreement — some LLM mistakes, some rule mistakes",
                   "v3 still over-calls airline failure on ~15 storm days at big hubs",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.5),
               "What it gave the project",
               [
                   "80 worst airport-days → labelled table explaining monthly spikes",
                   "Picked out Delta's July 19–23 meltdown from numbers alone",
                   "Blind carrier review: American & Frontier high stress; Spirit moderate",
                   "Lesson: good first-pass explainer, poor predictor; labels are hypotheses to check",
               ], size=13)
    footer(s, 15, total)

    # ---------- 16. UC1 cascades ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 1")
    title(s, "A late start fades through the day")
    chart = CHARTS / "clean_chain_growth.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.9), width=Inches(7.3))
    metric_card(s, Inches(8.2), Inches(2.0), Inches(4.5), Inches(1.2), "41 → 8", "median min late, leg 1→7 (30–59 start)")
    metric_card(s, Inches(8.2), Inches(3.4), Inches(4.5), Inches(1.2), "0.80–0.90", "min passed on per inbound minute")
    metric_card(s, Inches(8.2), Inches(4.8), Inches(4.5), Inches(1.2), "27%", "late arrivals that still leave on time")
    footer(s, 16, total)
    notes(s, "Professor asked '30 min late, does it grow?' Answer: no. Each turn passes most delay, "
             "but slack chips it away. 0.90 matches Phase 2 bin-median method (was 0.93).")

    # ---------- 17. What absorbs ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 1")
    title(s, "Schedule slack is what stops a cascade")
    chart = CHARTS / "clean_turn_buffer.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.9), width=Inches(6.3))
    chart2 = CHARTS / "clean_early_arrival.png"
    if chart2.exists():
        s.shapes.add_picture(str(chart2), Inches(7.0), Inches(1.9), width=Inches(5.7))
    add_textbox(s, MARGIN, Inches(5.9), Inches(12), Inches(0.8),
                "9% → 63% absorbed as turn goes from <45 min to ≥2 hours. After an early arrival only 10% of "
                "next departures are late (47% otherwise). Connection cities: SEA absorbs 40%, BNA 16%. "
                "Republic lands early on 73% of flights — schedule padding.",
                size=13, color=NEAR_BLACK)
    footer(s, 17, total)

    # ---------- 18. Carriers ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 1")
    title(s, "The 0.93 by carrier: size isn't the split")
    chart = CHARTS / "clean_carrier_groups.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.9), width=Inches(7.0))
    add_bullets(s, Inches(7.3), Inches(2.1), Inches(5.5), Inches(4.5), [
        "Ultra low cost pass on almost everything: slope 0.97, only 18% absorbed",
        "Regionals absorb the most: 36%. Big 4 sit in between: 0.81 / 24%",
        "Southwest absorbs 13% with 45-min turns; United 38% with 72-min turns",
        "Size vs late arrivals: correlation −0.06",
        "Most resilient: Hawaiian, SkyWest, Envoy",
        "Weakest: Spirit, Allegiant, Frontier",
        "At BWI alone, carriers range 13%–34% late",
    ], size=13)
    footer(s, 18, total)

    # ---------- 19. Tails + bankruptcy ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 1")
    title(s, "Tail routes & the bankruptcy question")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "Do tail numbers follow the same route?",
               [
                   "Median aircraft: 281 distinct routes in 2024",
                   "Only 2% of days repeat the previous day's sequence",
                   "84% of aircraft never put 5% of flights on one route",
                   "More route-loyal planes absorb more (39% vs 26%) — pattern, not proven cause",
                   "A delay can travel anywhere in a carrier's network",
               ], size=13)
    chart = CHARTS / "clean_spirit.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), Inches(6.9), Inches(1.95), width=Inches(5.9))
    add_textbox(s, Inches(6.9), Inches(5.7), Inches(5.9), Inches(0.9),
                "Spirit Chapter 11 (Nov 18, 2024): on-time 12th/15 — not unique. Blind LLM: moderate. "
                "Signal was capacity: −8% flights Jan→Dec vs typical +15%.",
                size=12, color=NEAR_BLACK)
    footer(s, 19, total)

    # ---------- 20. UC2 weather ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 2")
    title(s, "July delays follow Gulf and Southeast storms")
    chart = CHARTS / "clean_july_corridor.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.95), width=Inches(6.3))
    chart2 = CHARTS / "clean_cause_shares.png"
    if chart2.exists():
        s.shapes.add_picture(str(chart2), Inches(6.9), Inches(1.95), width=Inches(5.9))
    add_textbox(s, MARGIN, Inches(5.9), Inches(12), Inches(0.8),
                "Professor's Phase 2 hunch was right. Corridor storm share and delay rate move together "
                "in May/July/August. January's spike (26% late, few storms) is winter/holidays. "
                "Only 12% of storm-day delay minutes are coded as Weather.",
                size=13, color=NEAR_BLACK)
    footer(s, 20, total)

    # ---------- 21. Worst days + heatmaps ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Use case 2")
    title(s, "Worst days (ai_query) and filtered heat maps")
    chart = CHARTS / "clean_ai_drivers.png"
    if chart.exists():
        s.shapes.add_picture(str(chart), MARGIN, Inches(1.9), width=Inches(6.2))
    chart2 = CHARTS / "clean_heatmap_filtered.png"
    if chart2.exists():
        s.shapes.add_picture(str(chart2), Inches(6.8), Inches(1.9), width=Inches(6.0))
    add_textbox(s, MARGIN, Inches(5.85), Inches(12), Inches(0.85),
                "ai_query separated fixable airline problems from weather. Labels are a first pass "
                "(v3 over-calls airline failure on ~15 storm hub days). Heat maps: severe delays "
                "pile up evenings Thu–Sun after cascades build — answering the January / worst-10% request.",
                size=13, color=NEAR_BLACK)
    footer(s, 21, total)

    # ---------- 22. Feedback table ----------
    s = track(new_content(prs))
    section_label(s, "5 · Results · Phase 2 feedback")
    title(s, "Your Phase 2 questions, answered")
    feedback = [
        ("Do the .93 by carrier, big vs small", "ULCC 0.97 · Big 4 0.81 · regionals 0.74"),
        ("30 min late: does it grow?", "No: 41 → 24 → 13 → 8 min by leg 7"),
        ("Carriers better at delays / volume", "HA, OO, MQ best; size↔delay corr −0.06"),
        ("Top 15 airports by carrier", "Same airport, different carriers: BWI 13–34%"),
        ("Heat map filtered: Jan, worst 10%", "Both peak evening, Thu–Sun"),
        ("Tail numbers, same route?", "No: median 281 routes / year"),
        ("Early arrivals / make money?", "10% vs 47% next late; padding measurable, $ open"),
        ("Delay cause / July Southeast", "12% coded weather; corridor 41% thunder days"),
        ("Connection cities", "SEA 40% absorb · BNA 16%"),
        ("Predict next bankruptcy?", "Spirit capacity cut was the signal, not delays"),
    ]
    y = Inches(1.85)
    rounded_rect(s, MARGIN, y, Inches(12.1), Inches(0.32), UB_BLUE)
    add_textbox(s, MARGIN + Inches(0.15), y + Inches(0.02), Inches(5.5), Inches(0.28),
                "You asked", size=11, bold=True, color=WHITE)
    add_textbox(s, MARGIN + Inches(5.8), y + Inches(0.02), Inches(6.0), Inches(0.28),
                "What we found", size=11, bold=True, color=WHITE)
    for i, (q, a) in enumerate(feedback):
        top = y + Inches(0.35) + Inches(i * 0.42)
        bg = CARD_BLUE if i % 2 == 0 else WHITE
        shape = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, MARGIN, top, Inches(12.1), Inches(0.4))
        shape.fill.solid(); shape.fill.fore_color.rgb = bg; shape.line.fill.background()
        add_textbox(s, MARGIN + Inches(0.15), top + Inches(0.05), Inches(5.5), Inches(0.3),
                    q, size=11, color=NEAR_BLACK)
        add_textbox(s, MARGIN + Inches(5.8), top + Inches(0.05), Inches(6.1), Inches(0.3),
                    a, size=11, color=NEAR_BLACK)
    footer(s, 22, total)

    # ---------- 23. Why it matters ----------
    s = track(new_content(prs))
    section_label(s, "5 · Why it matters")
    title(s, "Practical value, and what's still open")
    light_card(s, MARGIN, Inches(1.95), Inches(6.0), Inches(4.5),
               "Practical value",
               [
                   "Planners: cheapest place to stop a cascade is turn time at first stops — especially tight-turn carriers",
                   "Operations: at-gate warning right 78% of the time; day-ahead score with weather",
                   "Passengers: airline and connection choice matters more than airline size",
                   "Analysts: watch capacity cuts, not just on-time numbers",
               ], size=13)
    light_card(s, Inches(6.85), Inches(1.95), Inches(6.0), Inches(4.5),
               "Questions that remain unanswered",
               [
                   "How much of the day-ahead score survives with real forecasts?",
                   "Is route-loyalty causal, or just who flies shuttles?",
                   "What do padded schedules / early arrivals cost in dollars?",
                   "Does Spirit's capacity signal repeat for other struggling carriers and years?",
               ], size=13)
    footer(s, 23, total)

    # ---------- 24. Recap ----------
    s = track(new_content(prs))
    section_label(s, "6 · Recap")
    title(s, "What we built this semester")
    metric_card(s, MARGIN, Inches(1.95), Inches(2.95), Inches(1.35), "7.08 M", "flights, CSVs → answers")
    metric_card(s, Inches(3.75), Inches(1.95), Inches(2.95), Inches(1.35), "45", "Delta tables B/S/G")
    metric_card(s, Inches(6.9), Inches(1.95), Inches(2.95), Inches(1.35), "13", "models & baselines")
    metric_card(s, Inches(10.05), Inches(1.95), Inches(2.7), Inches(1.35), "80", "worst days via ai_query")
    light_card(s, MARGIN, Inches(3.55), Inches(6.0), Inches(2.9),
               "Biggest technical challenges",
               [
                   "Silent column shift across weather files",
                   "ANSI casting and Spark Connect on serverless",
                   "Free Edition limits: uploads, no outside net, model size",
                   "Getting an LLM to give answers we could measure",
               ], size=13)
    light_card(s, Inches(6.85), Inches(3.55), Inches(6.0), Inches(2.9),
               "From Phase 1 to Phase 3",
               [
                   "Phase 1: a question and a dataset",
                   "Phase 2: pandas cleaning, EDA, the 0.93 finding",
                   "Phase 3: same pipeline at scale on Databricks + weather + ML + ai_query + your feedback answered",
               ], size=13)
    footer(s, 24, total)

    # ---------- 25. Lessons ----------
    s = track(new_content(prs))
    section_label(s, "6 · Lessons and next steps")
    title(s, "What we learned, and where we'd go next")
    cols3 = [
        ("What we learned", [
            "Check results against the real world — a test set hid our weather bug",
            "Pick metrics for rare events: PR AUC, not accuracy",
            "LLMs need domain context; outputs need checking",
            "Medallion layers make fixes cheap: rebuild Silver from Bronze",
        ]),
        ("What we'd do differently", [
            "Profile a new source's columns before joining it",
            "Use a time-based split from day one",
            "Build a small hand-labelled set to grade the LLM",
            "Settle on two use cases earlier",
        ]),
        ("With three more months", [
            "Real weather forecasts for a true day-ahead model",
            "Add 2019–2025 to test findings across years",
            "Model how one hub's delay spreads to others",
            "Turn-buffer what-if tool for planners",
            "Test capacity signal on other struggling carriers",
        ]),
    ]
    for i, (h, items) in enumerate(cols3):
        left = MARGIN + Inches(i * 4.15)
        rounded_rect(s, left, Inches(1.95), Inches(3.95), Inches(4.6), CARD_BLUE)
        add_textbox(s, left + Inches(0.15), Inches(2.1), Inches(3.65), Inches(0.4),
                    h, size=14, bold=True, color=UB_DARK)
        add_bullets(s, left + Inches(0.1), Inches(2.6), Inches(3.7), Inches(3.7),
                    items, size=12)
    footer(s, 25, total)

    # ---------- 26. Close ----------
    s = track(new_title_bg(prs))
    add_textbox(s, MARGIN, Inches(1.6), Inches(9), Inches(0.4),
                "IN ONE SENTENCE EACH", size=13, bold=True, color=WHITE)
    box = s.shapes.add_textbox(MARGIN, Inches(2.2), Inches(9), Inches(2.8))
    tf = box.text_frame
    tf.word_wrap = True
    close_lines = [
        "Built: a reproducible Databricks pipeline from 7 million raw flights to answers, with weather, Spark ML and ai_query.",
        "",
        "Discovered: delays pass on almost fully at each turn but fade through the day; slack decides who copes; weather plus the inbound plane make delays predictable.",
        "",
        "Why it matters: a few minutes of turn time at the right stops, and a warning at the gate, could stop many cascades before they start.",
    ]
    for i, line in enumerate(close_lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(4)
        run = p.add_run()
        run.text = line if line else " "
        set_run(run, size=16 if line else 8, color=WHITE)
    add_textbox(s, MARGIN, Inches(5.3), Inches(9), Inches(0.4),
                "Thank you. Questions?", size=24, bold=True, color=WHITE)
    add_textbox(s, MARGIN, Inches(5.9), Inches(9), Inches(0.35),
                "Instructor: Dr. Justin Del Vecchio  ·  Team: Lahari Talasila · Karthika Sundararajan",
                size=13, color=WHITE)
    add_logo(s, top=False)
    notes(s, "Close on the professor's framing: what we built, what we discovered, and why it matters.")

    # Fix footers with actual total
    total = len(slides_meta)
    # footers already baked with 26; regenerate only if mismatch
    assert total == 26, total

    prs.save(OUT)
    print(f"Wrote {OUT} with {total} slides")


if __name__ == "__main__":
    build()
