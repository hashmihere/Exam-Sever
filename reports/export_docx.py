"""
Exports Deliverable Markdown files (`D1_Proposal.md`, `D4_Final_Report.md`,
`D5_Demo_and_Viva_Guide.md`, `D6_Contribution_and_Ethics.md`) into clean,
submission-ready Microsoft Word `.docx` files with formatted tables,
monospaced code/diagram blocks, and embedded PNG figures from `graphs/`.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from docx import Document
from docx.enum.table import WD_ROW_HEIGHT_RULE, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor

REPORTS_DIR = Path(__file__).resolve().parent


def _set_cell_shading(cell, hex_color: str) -> None:
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def _set_cell_margins(cell, top: int = 80, bottom: int = 80, left: int = 120, right: int = 120) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_mar = OxmlElement("w:tcMar")
    for side, val in (("top", top), ("bottom", bottom), ("left", left), ("right", right)):
        node = OxmlElement(f"w:{side}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tc_mar.append(node)
    tc_pr.append(tc_mar)


def _add_inline_runs(paragraph, text: str, base_size_pt: float = 10.5) -> None:
    """Renders **bold** and `inline code` spans cleanly inside a docx paragraph."""
    # Clean common inline LaTeX markers into readable plain math symbols for Word
    text = (
        text.replace(r"\times", "×")
        .replace(r"\le", "≤")
        .replace(r"\ge", "≥")
        .replace(r"\implies", "⇒")
        .replace(r"\to", "→")
        .replace(r"\pm", "±")
        .replace(r"\approx", "≈")
        .replace(r"\lambda", "λ")
        .replace(r"\mu", "μ")
        .replace(r"\rho", "ρ")
        .replace(r"\infty", "∞")
        .replace(r"\xrightarrow{\text{LOGIN / RESUME}}", "—(LOGIN/RESUME)→")
        .replace(r"\xrightarrow{\text{FIN / Timeout / Error}}", "—(FIN/Timeout/Error)→")
        .replace(r"\frac{1}{30}", "1/30")
        .replace(r"\frac{1}{15}", "1/15")
        .replace(r"\cdot", "·")
        .replace(r"\text{", "")
        .replace("}", "")
        .replace("$", "")
    )
    pattern = re.compile(r"(\*\*[^*]+\*\*|`[^`]+`)")
    pos = 0
    for m in pattern.finditer(text):
        if m.start() > pos:
            r = paragraph.add_run(text[pos : m.start()])
            r.font.size = Pt(base_size_pt)
        tok = m.group(0)
        if tok.startswith("**") and tok.endswith("**"):
            r = paragraph.add_run(tok[2:-2])
            r.bold = True
            r.font.size = Pt(base_size_pt)
        elif tok.startswith("`") and tok.endswith("`"):
            r = paragraph.add_run(tok[1:-1])
            r.font.name = "Consolas"
            r.font.size = Pt(max(9.0, base_size_pt - 1.0))
            r.font.color.rgb = RGBColor(30, 64, 175)
        pos = m.end()
    if pos < len(text):
        r = paragraph.add_run(text[pos:])
        r.font.size = Pt(base_size_pt)


def _add_markdown_table(doc: Document, table_lines: list[str]) -> None:
    rows_raw: list[list[str]] = []
    for idx, line in enumerate(table_lines):
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if idx == 1 and all(re.fullmatch(r":?-{2,}:?", c) for c in cells if c):
            continue
        rows_raw.append(cells)

    if not rows_raw:
        return

    ncols = max(len(r) for r in rows_raw)
    has_signature_col = any("signature" in h.lower() for h in rows_raw[0])
    table = doc.add_table(rows=len(rows_raw), cols=ncols)
    table.style = "Table Grid"
    table.alignment = WD_TABLE_ALIGNMENT.CENTER

    for r_idx, row_vals in enumerate(rows_raw):
        row = table.rows[r_idx]
        if r_idx > 0 and has_signature_col:
            row.height = Inches(0.55)
            row.height_rule = WD_ROW_HEIGHT_RULE.AT_LEAST
        for c_idx in range(ncols):
            cell = row.cells[c_idx]
            val = row_vals[c_idx] if c_idx < len(row_vals) else ""
            val = val.replace("<br>", "\n")
            p = cell.paragraphs[0]
            p.paragraph_format.space_before = Pt(2)
            p.paragraph_format.space_after = Pt(2)
            _set_cell_margins(cell, top=60, bottom=60, left=90, right=90)
            if r_idx == 0:
                _set_cell_shading(cell, "1E3A8A")
                run = p.add_run(val.replace("**", "").replace("`", ""))
                run.bold = True
                run.font.size = Pt(9.0)
                run.font.color.rgb = RGBColor(255, 255, 255)
            else:
                if r_idx % 2 == 0:
                    _set_cell_shading(cell, "F8FAFC")
                _add_inline_runs(p, val, base_size_pt=8.8)

    spacer = doc.add_paragraph()
    spacer.paragraph_format.space_before = Pt(0)
    spacer.paragraph_format.space_after = Pt(4)


def convert_md_to_docx(md_path: Path, docx_path: Path) -> None:
    doc = Document()

    for section in doc.sections:
        section.top_margin = Inches(0.7)
        section.bottom_margin = Inches(0.7)
        section.left_margin = Inches(0.75)
        section.right_margin = Inches(0.75)

    normal_style = doc.styles["Normal"]
    normal_style.font.name = "Calibri"
    normal_style.font.size = Pt(10.5)

    lines = md_path.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()

        if not stripped or stripped == "---":
            i += 1
            continue

        # Code block
        if stripped.startswith("```"):
            code_lines = []
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i])
                i += 1
            i += 1
            p = doc.add_paragraph()
            p.paragraph_format.space_before = Pt(4)
            p.paragraph_format.space_after = Pt(6)
            p.paragraph_format.left_indent = Inches(0.2)
            r = p.add_run("\n".join(code_lines))
            r.font.name = "Consolas"
            r.font.size = Pt(8.2)
            continue

        # Embedded PNG image: ![Caption](path)
        img_match = re.match(r"^!\[([^\]]*)\]\(([^)]+)\)$", stripped)
        if img_match:
            caption = img_match.group(1)
            rel_img = img_match.group(2)
            img_path = (md_path.parent / rel_img).resolve()
            if img_path.exists():
                p_img = doc.add_paragraph()
                p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
                p_img.paragraph_format.space_before = Pt(6)
                p_img.paragraph_format.space_after = Pt(2)
                p_img.add_run().add_picture(str(img_path), width=Inches(6.2))
                p_cap = doc.add_paragraph()
                p_cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
                p_cap.paragraph_format.space_after = Pt(8)
                rc = p_cap.add_run(caption)
                rc.italic = True
                rc.font.size = Pt(9.0)
                rc.font.color.rgb = RGBColor(71, 85, 105)
            i += 1
            continue

        # Markdown Table
        if stripped.startswith("|"):
            tbl_lines = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                tbl_lines.append(lines[i])
                i += 1
            _add_markdown_table(doc, tbl_lines)
            continue

        # Headings
        if stripped.startswith("# "):
            h = doc.add_heading(stripped[2:].strip(), level=1)
            h.runs[0].font.color.rgb = RGBColor(15, 23, 42)
            i += 1
            continue
        if stripped.startswith("## "):
            h = doc.add_heading(stripped[3:].strip(), level=2)
            h.runs[0].font.color.rgb = RGBColor(30, 58, 138)
            i += 1
            continue
        if stripped.startswith("### "):
            h = doc.add_heading(stripped[4:].strip(), level=3)
            h.runs[0].font.color.rgb = RGBColor(30, 64, 175)
            i += 1
            continue

        # Blockquote
        if stripped.startswith(">"):
            p = doc.add_paragraph()
            p.paragraph_format.left_indent = Inches(0.25)
            p.paragraph_format.space_after = Pt(6)
            _add_inline_runs(p, stripped.lstrip(">").strip(), base_size_pt=9.5)
            i += 1
            continue

        # Bullet or numbered list
        if re.match(r"^([-*]|\d+\.)\s+", stripped):
            content = re.sub(r"^([-*]|\d+\.)\s+", "", stripped)
            style_name = "List Number" if re.match(r"^\d+\.\s+", stripped) else "List Bullet"
            p = doc.add_paragraph(style=style_name)
            p.paragraph_format.space_before = Pt(1)
            p.paragraph_format.space_after = Pt(2)
            _add_inline_runs(p, content, base_size_pt=10.0)
            i += 1
            continue

        # Regular paragraph (handling trailing two-space line breaks)
        p = doc.add_paragraph()
        p.paragraph_format.space_before = Pt(2)
        p.paragraph_format.space_after = Pt(4)
        _add_inline_runs(p, stripped, base_size_pt=10.2)
        i += 1

    doc.save(str(docx_path))


def main() -> None:
    import shutil

    docs_dir = REPORTS_DIR.parent / "docs"
    docs_dir.mkdir(parents=True, exist_ok=True)

    targets = [
        ("D1_Proposal.md", "D1_Proposal.docx", "Proposal.docx"),
        ("D4_Final_Report.md", "D4_Final_Report.docx", "Technical_Report.docx"),
        ("D5_Demo_and_Viva_Guide.md", "D5_Demo_and_Viva_Guide.docx", "Demo_and_Viva_Guide.docx"),
        ("D6_Contribution_and_Ethics.md", "D6_Contribution_and_Ethics.docx", "STATEMENTS.docx"),
    ]
    for md_name, docx_name, docs_alias in targets:
        src = REPORTS_DIR / md_name
        dst = REPORTS_DIR / docx_name
        if md_name == "D6_Contribution_and_Ethics.md":
            from generate_statement_docx import build_statement_docx

            build_statement_docx(dst)
            shutil.copy2(dst, docs_dir / docs_alias)
            if src.exists():
                shutil.copy2(src, docs_dir / "STATEMENTS.md")
            print(f"[DOCX] Exported {dst} & docs/{docs_alias} ({dst.stat().st_size} bytes)")
            continue
        if src.exists():
            convert_md_to_docx(src, dst)
            shutil.copy2(dst, docs_dir / docs_alias)
            print(f"[DOCX] Exported {dst} & docs/{docs_alias} ({dst.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
