import os
R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
rd = lambda p: open(os.path.join(R, p), encoding="utf-8").read()
arch, seq = rd("docs/architecture.svg"), rd("docs/switching.svg")
seq = seq.replace('id="', 'id="s').replace("url(#", "url(#s")  # two inline SVGs must not share marker ids
html = rd("site/template.html").replace("__ARCH__", arch).replace("__SEQ__", seq).replace("__DATA__", rd("results/summary.json"))
open(os.path.join(R, "site/index.html"), "w", encoding="utf-8").write(html)
