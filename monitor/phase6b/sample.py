"""独立 HTML 样页。只嵌入事后行情视图，不读取私人库，不包含后续标签。"""
import json
from pathlib import Path
from .facts import Archive, DEFAULT, ROOT

ASSETS = Path(__file__).resolve().parent
EXAMPLE = ROOT / "runtime/phase6b_20261225/day_2026-12-16.html"


def example(archive=None):
    view = (archive or Archive()).review(DEFAULT, final=True)
    css = (ASSETS/"daily.css").read_text("utf-8")
    js = (ASSETS/"daily.js").read_text("utf-8")
    html = (ASSETS/"index.html").read_text("utf-8")
    data = json.dumps(view, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).replace("<", "\\u003c")
    html = html.replace('<meta name="review-key" content="__REVIEW_KEY__">',
                        """<meta http-equiv="Content-Security-Policy" content="default-src 'none'; """
                        """style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; """
                        """base-uri 'none'; form-action 'none'">""")
    html = html.replace('<link rel="stylesheet" href="/daily.css">', f"<style>{css}</style>")
    html = html.replace('<script src="/daily.js" defer></script>', '')
    html = html.replace("</body>", f'<script type="application/json" id="review-snapshot">{data}</script>'
                        f"<script>{js}</script></body>")
    return html


if __name__ == "__main__":
    html = example()
    if EXAMPLE.resolve() != EXAMPLE:
        raise ValueError("样页输出路径不可重定向")
    EXAMPLE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with EXAMPLE.open("x", encoding="utf-8") as fp:
        fp.write(html)
    print(EXAMPLE)
