"""Gera uma versão do painel que abre em qualquer navegador, sem o Claude.

Uso: python exportar_html.py <index.html do painel> <pasta com os JSON de preparar_painel.py> <arquivo de saída>
Os dados vão embutidos no HTML (só as linhas), e uma camada pequena imita as funções do painel
(dash.data, dash.calc, dash.draw) para que os mesmos scripts desenhem os gráficos.
"""
import json
import pathlib
import sys

pagina, pasta, saida = sys.argv[1:4]
dados = {p.stem: json.loads(p.read_text(encoding="utf-8"))["rows"] for p in sorted(pathlib.Path(pasta).glob("*.json"))}
html = pathlib.Path(pagina).read_text(encoding="utf-8")

TEMA = """
:root {
  --font-anthropic-sans: "Inter", system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  --font-anthropic-serif: Georgia, "Times New Roman", serif;
  --cds-font-size-caption: 12px; --cds-font-size-body: 14px; --cds-font-size-heading: 18px; --cds-font-size-title: 28px;
  --cds-font-weight-medium: 550;
  --cds-gap-xs: 4px; --cds-gap-sm: 8px; --cds-gap-md: 14px; --cds-gap-lg: 20px; --cds-gap-xl: 32px;
  --cds-pad-xs: 4px; --cds-pad-sm: 8px; --cds-pad-md: 14px; --cds-pad-lg: 18px; --cds-pad-xl: 28px;
  --cds-radius: 8px; --cds-dur-slow: 320ms; --cds-ease-out: cubic-bezier(.2,.7,.2,1);
  --color-bg: #f0f5fa; --color-panel: #ffffff; --color-fg: #0f2233; --color-fg-muted: #5a6d80; --color-border-line: #d8e2ec;
  --color-ok: #006300; --color-warn: #734500; --color-bad: #8e2626;
  --c0: #1d4e89; --c1: #2a78d6; --c2: #0c99ae; --c3: #00344c; --c4: #578a66; --c5: #7a4fb8; --c6: #7a8b99; --c7: #998a63;
  --cds-chart-muted: #b7c4d1; --cds-chart-grid: #e6edf3; --cds-chart-axis: #c3cfda; --cds-chart-reference: #8a9aab; --cds-chart-status-critical: #8e2626;
  --cds-text-secondary: #5a6d80; --cds-surface-popover: #ffffff; --cds-border: #d8e2ec; --cds-shadow-popover: 0 6px 24px rgba(15, 34, 51, .12);
  color-scheme: light;
}
@media (prefers-color-scheme: dark) { :root {
  --color-bg: #0b1219; --color-panel: #15202b; --color-fg: #f0efec; --color-fg-muted: #9a9993; --color-border-line: #26313c;
  --color-ok: #25b020; --color-warn: #db9300; --color-bad: #ec7e7e;
  --c0: #608fcc; --c1: #2f7fe8; --c2: #49b2c2; --c3: #81cffe; --c4: #9deac8; --c5: #a58be8; --c6: #93a3b1; --c7: #edddb6;
  --cds-chart-muted: #3b4a58; --cds-chart-grid: #1f2a35; --cds-chart-axis: #34414e; --cds-chart-reference: #7d8b99; --cds-chart-status-critical: #ec7e7e;
  --cds-text-secondary: #9a9993; --cds-surface-popover: #1b2733; --cds-border: #2c3a47; --cds-shadow-popover: 0 6px 24px rgba(0, 0, 0, .45);
  color-scheme: dark;
} }
html, body { margin: 0; background: var(--color-bg); color: var(--color-fg); font-family: var(--font-anthropic-sans); font-size: 14px; }
#dash-root { max-width: 1240px; margin: 0 auto; padding: 24px max(16px, env(safe-area-inset-right, 0px)) 48px max(16px, env(safe-area-inset-left, 0px)); }
.fv-rodape { margin-top: 32px; font-size: 12px; color: var(--color-fg-muted); }
"""

CAMADA = """
(function () {
  const D = window.FV_DADOS, calcs = {}, desenhos = [];
  const cor = (i) => `var(--c${i})`;
  function data(id) {
    if (id in D) return { status: "ok", data: D[id], columns: D[id].length ? Object.keys(D[id][0]) : [] };
    const c = calcs[id];
    if (!c) return { status: "missing", data: [] };
    if (!("valor" in c)) c.valor = c.fn(...c.inputs.map((i) => data(i).data));
    return { status: "ok", data: c.valor };
  }
  function rodar(nome, fn) {
    for (const el of document.querySelectorAll(`[data-draw="${nome}"]`)) {
      if (typeof fn === "function") fn(el);
      else { if (!el.fvFeito) { el.fvFeito = fn.mount ? fn.mount(el) : true; } if (fn.update) fn.update(el, el.fvFeito); }
    }
  }
  window.dash = {
    colors: [0, 1, 2, 3, 4, 5, 6, 7].map(cor),
    data, calc: (id, o) => { calcs[id] = { inputs: o.inputs, fn: o.fn }; },
    draw: (nome, fn) => { if (fn === undefined) { const d = desenhos.find((x) => x.nome === nome); if (d) rodar(nome, d.fn); return; } desenhos.push({ nome, fn }); },
    onData: (fn) => fn(), params: () => ({}), setParams() {}, resetParams() {}, setLink() {}, refresh() {}, loader() {}
  };
  window.fvDesenhar = function () {
    for (const d of desenhos) rodar(d.nome, d.fn);
    const larguras = new WeakMap();
    const ro = new ResizeObserver((entradas) => {
      for (const e of entradas) {
        const w = Math.round(e.contentRect.width);
        if (larguras.get(e.target) === w) continue;
        const antes = larguras.has(e.target); larguras.set(e.target, w);
        if (!antes) continue;
        const nome = e.target.getAttribute("data-draw"); const d = desenhos.find((x) => x.nome === nome); if (d) (typeof d.fn === "function" ? d.fn : d.fn.update)(e.target, e.target.fvFeito);
      }
    });
    for (const el of document.querySelectorAll("[data-draw]")) ro.observe(el);
  };
})();
"""

dados_js = json.dumps(dados, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
doc = f"""<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Favorita · vendas e qualidade</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;550;650&display=swap">
<style>{TEMA}</style>
<script src="https://cdn.jsdelivr.net/npm/d3@7.9.0/dist/d3.min.js"></script>
<script>window.FV_DADOS = {dados_js};</script>
<script>{CAMADA}</script>
</head>
<body>
<div id="dash-root">
{html}
<p class="fv-rodape">Dados: Kaggle, Store Sales – Time Series Forecasting (Corporación Favorita). Arquivos gerados por <code>painel/preparar_painel.py</code> a partir dos CSVs e do notebook de data quality.</p>
</div>
<script>window.fvDesenhar();</script>
</body>
</html>
"""
pathlib.Path(saida).write_text(doc, encoding="utf-8")
print(f"{saida}: {len(doc) / 1024:.0f} KB, {len(dados)} conjuntos de dados")
