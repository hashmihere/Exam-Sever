"""
Generates the 2-page `D6 Contribution & Ethics Statement` Word document
(`reports/D6_Contribution_and_Ethics.docx` and `docs/STATEMENTS.docx`)
with purple banner, page borders, equal 50%/50% module split, and
empty signature boxes ready for manual or digital signing.
"""

from __future__ import annotations

from pathlib import Path
import shutil

from docx import Document
from docx.enum.table import WD_ALIGN_VERTICAL, WD_ROW_HEIGHT_RULE, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor

REPORTS_DIR = Path(__file__).resolve().parent
DOCS_DIR = REPORTS_DIR.parent / "docs"

PURPLE_HEX = "5B2C86"
PURPLE_RGB = RGBColor(0x5B, 0x2C, 0x86)
DARK_RGB = RGBColor(0x1F, 0x29, 0x37)
MUTED_RGB = RGBColor(0x4B, 0x55, 0x63)


def _set_cell_shading(cell, hex_color: str) -> None:
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def _set_cell_margins(cell, top: int = 90, bottom: int = 90, left: int = 120, right: int = 120) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_mar = OxmlElement("w:tcMar")
    for side, val in (("top", top), ("bottom", bottom), ("left", left), ("right", right)):
        node = OxmlElement(f"w:{side}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tc_mar.append(node)
    tc_pr.append(tc_mar)


def _set_cell_borders(cell, color: str = "9CA3AF", sz: str = "6") -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    borders = parse_xml(
        f'<w:tcBorders {nsdecls("w")}>'
        f'<w:top w:val="single" w:sz="{sz}" w:space="0" w:color="{color}"/>'
        f'<w:left w:val="single" w:sz="{sz}" w:space="0" w:color="{color}"/>'
        f'<w:bottom w:val="single" w:sz="{sz}" w:space="0" w:color="{color}"/>'
        f'<w:right w:val="single" w:sz="{sz}" w:space="0" w:color="{color}"/>'
        f"</w:tcBorders>"
    )
    tc_pr.append(borders)


def _set_page_border(section) -> None:
    sect_pr = section._sectPr
    pg_borders = parse_xml(
        f'<w:pgBorders {nsdecls("w")} w:offsetFrom="page">'
        f'<w:top w:val="double" w:sz="12" w:space="18" w:color="{PURPLE_HEX}"/>'
        f'<w:left w:val="double" w:sz="12" w:space="18" w:color="{PURPLE_HEX}"/>'
        f'<w:bottom w:val="double" w:sz="12" w:space="18" w:color="{PURPLE_HEX}"/>'
        f'<w:right w:val="double" w:sz="12" w:space="18" w:color="{PURPLE_HEX}"/>'
        f"</w:pgBorders>"
    )
    sect_pr.append(pg_borders)


def _add_footer(section) -> None:
    footer = section.footer
    p = footer.paragraphs[0]
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r1 = p.add_run("D6 Contribution and Ethics Statement  ·  Scalable Online-Exam Server  ·  page ")
    r1.font.name = "Georgia"
    r1.font.size = Pt(8.5)
    r1.font.color.rgb = MUTED_RGB

    fld_simple = OxmlElement("w:fldSimple")
    fld_simple.set(qn("w:instr"), "PAGE")
    p._p.append(fld_simple)


def _add_heading(doc: Document, text: str) -> None:
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(8)
    p.paragraph_format.space_after = Pt(4)
    r = p.add_run(text)
    r.bold = True
    r.font.name = "Georgia"
    r.font.size = Pt(13)
    r.font.color.rgb = PURPLE_RGB


def build_statement_docx(out_path: Path) -> None:
    doc = Document()

    section = doc.sections[0]
    section.page_width = Inches(8.5)
    section.page_height = Inches(11.0)
    section.top_margin = Inches(0.65)
    section.bottom_margin = Inches(0.65)
    section.left_margin = Inches(0.7)
    section.right_margin = Inches(0.7)
    _set_page_border(section)
    _add_footer(section)

    normal = doc.styles["Normal"]
    normal.font.name = "Georgia"
    normal.font.size = Pt(9.5)
    normal.font.color.rgb = DARK_RGB

    # ---------------- PAGE 1: COVER PAGE ----------------
    sp_top = doc.add_paragraph()
    sp_top.paragraph_format.space_before = Pt(8)
    sp_top.paragraph_format.space_after = Pt(6)

    banner_tbl = doc.add_table(rows=1, cols=1)
    banner_tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    b_cell = banner_tbl.cell(0, 0)
    b_cell.width = Inches(7.0)
    _set_cell_shading(b_cell, PURPLE_HEX)
    _set_cell_margins(b_cell, top=220, bottom=240, left=200, right=200)
    _set_cell_borders(b_cell, color=PURPLE_HEX, sz="8")

    bp1 = b_cell.paragraphs[0]
    bp1.alignment = WD_ALIGN_PARAGRAPH.CENTER
    bp1.paragraph_format.space_after = Pt(8)
    br1 = bp1.add_run("Computer Networks – Assignment 3")
    br1.font.name = "Georgia"
    br1.font.size = Pt(12)
    br1.font.color.rgb = RGBColor(255, 255, 255)

    bp2 = b_cell.add_paragraph()
    bp2.alignment = WD_ALIGN_PARAGRAPH.CENTER
    bp2.paragraph_format.space_after = Pt(2)
    br2 = bp2.add_run("CONTRIBUTION & ETHICS\nSTATEMENT")
    br2.bold = True
    br2.font.name = "Georgia"
    br2.font.size = Pt(24)
    br2.font.color.rgb = RGBColor(255, 255, 255)

    p_title = doc.add_paragraph()
    p_title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_title.paragraph_format.space_before = Pt(28)
    p_title.paragraph_format.space_after = Pt(28)
    rt = p_title.add_run(
        "Transport-Layer Design, Load Testing and\nHardening of a Scalable Online-Exam Server"
    )
    rt.bold = True
    rt.font.name = "Georgia"
    rt.font.size = Pt(16)
    rt.font.color.rgb = PURPLE_RGB

    p_sub = doc.add_paragraph()
    p_sub.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_sub.paragraph_format.space_after = Pt(6)
    rs = p_sub.add_run("Submitted by")
    rs.bold = True
    rs.font.name = "Georgia"
    rs.font.size = Pt(11)
    rs.font.color.rgb = PURPLE_RGB

    team_tbl = doc.add_table(rows=3, cols=3)
    team_tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    col_w = [Inches(0.6), Inches(2.8), Inches(2.1)]
    team_rows = [
        ("#", "Name", "Registration No."),
        ("1", "Noor Abdullah", "SP25-BSE-110"),
        ("2", "Abdur Rehman Hashmi", "SP25-BSE-002"),
    ]
    for r_idx, r_vals in enumerate(team_rows):
        row = team_tbl.rows[r_idx]
        for c_idx, val in enumerate(r_vals):
            cell = row.cells[c_idx]
            cell.width = col_w[c_idx]
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            _set_cell_margins(cell, top=80, bottom=80, left=100, right=100)
            _set_cell_borders(cell, color="C4B5FD" if r_idx > 0 else PURPLE_HEX, sz="6")
            p = cell.paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            p.paragraph_format.space_after = Pt(0)
            run = p.add_run(val)
            run.font.name = "Georgia"
            run.font.size = Pt(10.5)
            if r_idx == 0:
                _set_cell_shading(cell, PURPLE_HEX)
                run.bold = True
                run.font.color.rgb = RGBColor(255, 255, 255)

    p_meta = doc.add_paragraph()
    p_meta.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_meta.paragraph_format.space_before = Pt(32)
    p_meta.paragraph_format.space_after = Pt(6)
    rm1 = p_meta.add_run("Submitted to: ")
    rm1.bold = True
    rm1.font.color.rgb = PURPLE_RGB
    rm1.font.size = Pt(11)
    rm2 = p_meta.add_run("Dr. Tahir Maqsood\n")
    rm2.font.size = Pt(11)
    rm3 = p_meta.add_run("Submitted on: ")
    rm3.bold = True
    rm3.font.color.rgb = PURPLE_RGB
    rm3.font.size = Pt(11)
    rm4 = p_meta.add_run("17-12-2026")
    rm4.font.size = Pt(11)

    doc.add_page_break()

    # ---------------- PAGE 2: CONTRIBUTION, TOOLS & ETHICS ----------------
    _add_heading(doc, "Contribution statement")

    contrib_tbl = doc.add_table(rows=4, cols=3)
    contrib_tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    c_widths = [Inches(1.55), Inches(4.30), Inches(1.15)]
    contrib_data = [
        ("Member (name, reg. no.)", "Work done (50% / 50% equal split)", "Signature"),
        (
            "Noor Abdullah\n(SP25-BSE-110)",
            "Database schema and seeding (database/schema.sql, database/seed_db.py), application "
            "protocol & length-prefixed framing (server/protocol.py, docs/PROTOCOL_SPEC.md), "
            "shared request handler (server/handler.py), sessions and resume (server/session.py), "
            "durable SQLite WAL store with group commit and crash recovery (server/store.py), "
            "resilient TCP client (client/exam_client.py), framing and durability/idempotency tests "
            "(tests/test_protocol.py, tests/test_store_idempotency.py); experiments E3 (deadline spike), "
            "E4 (TIME_WAIT & connection reuse), E5 (failures & SIGKILL crash recovery), and E8 "
            "(TCP_NODELAY & socket buffers); report §1, §3–4, §6.3–6.5, §6.8.",
            "",
        ),
        (
            "Abdur Rehman Hashmi\n(SP25-BSE-002)",
            "Server configuration and CLI entrypoints (server/config.py, server/cli_args.py), "
            "NAT-aware two-tier limits (server/limits.py), metrics collector and live dashboard "
            "(server/metrics.py, server/dashboard.py), thread-per-connection server V1 "
            "(server/server_threaded.py), bounded thread-pool server V2 (server/server_pool.py), "
            "event-driven asyncio server V3 (server/server_async.py), 2,000-client load generator "
            "(loadgen/), isolated Docker/Mininet/tc netem scripts (labnet/), NAT & E2E server tests "
            "(tests/test_limits_nat.py, tests/test_servers_e2e.py), Windows launcher (run.bat); "
            "experiments E1 (concurrency models), E2 (login burst & backlog), E6 (heterogeneous clients & "
            "dead-peer detection), and E7 (NAT limits & Slowloris); analytical capacity model "
            "(analytical_model.py), graph generator (plot_results.py); report §2, §5, §6.1–6.2, §6.6–6.7, §7–11.",
            "",
        ),
        (
            "Both members",
            "Stakeholder analysis, trade-offs and final recommendation (report §1, §9–10), "
            "review and verification of the full report and Word deliverables, live demo preparation.",
            "",
        ),
    ]

    for r_idx, row_vals in enumerate(contrib_data):
        row = contrib_tbl.rows[r_idx]
        if r_idx in (1, 2):
            row.height = Inches(1.15)
            row.height_rule = WD_ROW_HEIGHT_RULE.AT_LEAST
        elif r_idx == 3:
            row.height = Inches(0.45)
            row.height_rule = WD_ROW_HEIGHT_RULE.AT_LEAST
        for c_idx, val in enumerate(row_vals):
            cell = row.cells[c_idx]
            cell.width = c_widths[c_idx]
            cell.vertical_alignment = WD_ALIGN_VERTICAL.TOP if r_idx > 0 else WD_ALIGN_VERTICAL.CENTER
            _set_cell_margins(cell, top=55, bottom=55, left=75, right=75)
            _set_cell_borders(cell, color="9CA3AF" if r_idx > 0 else PURPLE_HEX, sz="6")
            p = cell.paragraphs[0]
            p.paragraph_format.space_before = Pt(0)
            p.paragraph_format.space_after = Pt(0)
            run = p.add_run(val)
            run.font.name = "Georgia"
            run.font.size = Pt(8.3 if r_idx > 0 else 8.8)
            if r_idx == 0:
                _set_cell_shading(cell, PURPLE_HEX)
                run.bold = True
                run.font.color.rgb = RGBColor(255, 255, 255)
            elif c_idx == 0:
                run.bold = True

    _add_heading(doc, "Declaration of tools and AI use")
    p_ai = doc.add_paragraph()
    p_ai.paragraph_format.space_after = Pt(6)
    r_ai = p_ai.add_run(
        "Tools: Python 3.14.6, SQLite 3.50.4 (WAL), psutil, Pillow, python-docx, Docker/Mininet & tc netem scripts. "
        "Google Antigravity AI assistance helped with parts of the code scaffolding, tests, charts, and text; "
        "we reviewed, tested, and can explain all of it. All reported experimental numbers come from our own runs "
        "(with isolated Linux kernel SYN-flood runs explicitly marked PENDING_ISOLATED_LINUX_LAB)."
    )
    r_ai.font.size = Pt(8.8)

    _add_heading(doc, "Ethics undertaking (security experiments)")
    p_eth_intro = doc.add_paragraph()
    p_eth_intro.paragraph_format.space_after = Pt(2)
    r_ei = p_eth_intro.add_run("Each of us undertakes that:")
    r_ei.font.size = Pt(8.8)

    ethics_items = [
        "1. The slow-client and isolated-lab security tests used in experiment E7 were run only against our own server on loopback (127.0.0.0/8), and the isolated Docker network (labnet/docker-compose.isolated.yml, subnet 10.99.0.0/16, internal: true) is configured with zero route to the internet.",
        "2. We will never use these techniques against any production system, the university network, or any system we do not own or have explicit written permission to test.",
        "3. We understand that running attack-style tests outside the isolated lab is a disciplinary matter.",
    ]
    for item in ethics_items:
        p_it = doc.add_paragraph()
        p_it.paragraph_format.left_indent = Inches(0.22)
        p_it.paragraph_format.space_before = Pt(1)
        p_it.paragraph_format.space_after = Pt(2)
        r_it = p_it.add_run(item)
        r_it.font.size = Pt(8.7)

    sig_tbl = doc.add_table(rows=3, cols=4)
    sig_tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    s_widths = [Inches(2.0), Inches(1.55), Inches(2.05), Inches(1.40)]
    sig_rows = [
        ("Name", "Reg. no.", "Signature", "Date"),
        ("Noor Abdullah", "SP25-BSE-110", "", "17-12-2026"),
        ("Abdur Rehman Hashmi", "SP25-BSE-002", "", "17-12-2026"),
    ]
    for r_idx, r_vals in enumerate(sig_rows):
        row = sig_tbl.rows[r_idx]
        if r_idx > 0:
            row.height = Inches(0.55)
            row.height_rule = WD_ROW_HEIGHT_RULE.AT_LEAST
        for c_idx, val in enumerate(r_vals):
            cell = row.cells[c_idx]
            cell.width = s_widths[c_idx]
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            _set_cell_margins(cell, top=60, bottom=60, left=80, right=80)
            _set_cell_borders(cell, color="9CA3AF" if r_idx > 0 else PURPLE_HEX, sz="6")
            p = cell.paragraphs[0]
            p.paragraph_format.space_after = Pt(0)
            run = p.add_run(val)
            run.font.name = "Georgia"
            run.font.size = Pt(9.0)
            if r_idx == 0:
                _set_cell_shading(cell, PURPLE_HEX)
                run.bold = True
                run.font.color.rgb = RGBColor(255, 255, 255)

    doc.save(str(out_path))


def main() -> None:
    dst_reports = REPORTS_DIR / "D6_Contribution_and_Ethics.docx"
    dst_docs = DOCS_DIR / "STATEMENTS.docx"
    build_statement_docx(dst_reports)
    shutil.copy2(dst_reports, dst_docs)
    print(f"[Statement] Saved styled 2-page unsigned statement -> {dst_reports} & {dst_docs}")


if __name__ == "__main__":
    main()
