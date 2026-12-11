from html import escape
from io import BytesIO

import pandas as pd


def spreadsheet_safe(value):
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def export(frame, format_name, title):
    safe = frame.map(spreadsheet_safe)
    if format_name == "CSV":
        return safe.to_csv(index=False).encode("utf-8-sig"), "text/csv", "csv"
    if format_name == "Excel":
        target = BytesIO()
        with pd.ExcelWriter(target, engine="openpyxl") as writer:
            safe.to_excel(writer, index=False, sheet_name="SmartCommerce")
            writer.sheets["SmartCommerce"].freeze_panes = "A2"
        return target.getvalue(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"
    if format_name != "PDF":
        raise ValueError("Format inconnu.")
    import pymupdf

    report = pymupdf.open()
    clean = frame.fillna("").astype(str)
    sections = max(1, (len(clean) + 17) // 18)
    for batch in range(sections):
        page = report.new_page(width=842, height=595)
        table = clean.iloc[18 * batch:18 * (batch + 1)].to_html(index=False, border=0, escape=True, classes="report")
        content = f"<h1>{escape(title)}</h1>{table}<p>SmartCommerce · {batch + 1} / {sections}</p>"
        css = ("body{font-family:sans-serif;color:#10283a;font-size:9pt} h1{font-size:20pt} "
               "table{width:100%;border-collapse:collapse} th,td{padding:5pt;border:1px solid #dce4e8} "
               "th{background:#e8f3ef;text-align:left}")
        result = page.insert_htmlbox(pymupdf.Rect(32, 28, 810, 565), content, css=css)
        if result[0] < 0:
            raise ValueError("Ce tableau est trop large pour être exporté en PDF.")
    try:
        return report.tobytes(), "application/pdf", "pdf"
    finally:
        report.close()
