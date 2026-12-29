"""Prepara os arquivos do painel (vendas históricas e data quality) a partir dos CSVs da base Favorita (Kaggle).

Uso: python preparar_painel.py <pasta com os CSVs> <pasta da tabela data_quality em parquet> <pasta de saída>
Cada arquivo de saída é JSON {rows, meta}; meta traz este script e a origem, para conferência.
"""
import json
import os
import sys

import numpy as np
import pandas as pd

RAW, DQ, OUT = sys.argv[1:4]
CODIGO = open(__file__, encoding="utf-8").read()
os.makedirs(OUT, exist_ok=True)


def salvar(nome, df, origem):
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = df[c].dt.strftime("%Y-%m-%d")
    rows = json.loads(df.to_json(orient="records", force_ascii=False))
    meta = [{"label": "preparar_painel.py", "value": CODIGO, "type": "code", "lang": "python"},
            {"label": "Entrada", "value": origem}]
    with open(f"{OUT}/{nome}.json", "w", encoding="utf-8") as f:
        json.dump({"rows": rows, "meta": meta}, f, ensure_ascii=False)
    print(f"{nome}: {len(df)} linhas")


v = pd.read_csv(f"{RAW}/train.csv", parse_dates=["date"])
lojas = pd.read_csv(f"{RAW}/stores.csv")
t = pd.read_csv(f"{RAW}/transactions.csv", parse_dates=["date"])
fer = pd.read_csv(f"{RAW}/holidays_events.csv", parse_dates=["date"])
oil = pd.read_csv(f"{RAW}/oil.csv", parse_dates=["date"])

ULTIMO_MES_COMPLETO = pd.Timestamp("2017-07-01")      # ago/2017 só tem 15 dias
v["mes"] = v.date.dt.to_period("M").dt.to_timestamp()
t["mes"] = t.date.dt.to_period("M").dt.to_timestamp()

# 1 · vendas mensais da rede + transações, promoção e petróleo
rede = v.groupby("mes").agg(vendas=("sales", "sum"), itens_em_promocao=("onpromotion", "sum")).join(
    t.groupby("mes").transactions.sum().rename("transacoes"))
rede = rede.join(oil.assign(mes=oil.date.dt.to_period("M").dt.to_timestamp()).groupby("mes").dcoilwtico.mean().rename("preco_petroleo"))
rede = rede[rede.index <= ULTIMO_MES_COMPLETO].reset_index()
rede["vendas"] = rede.vendas.round(0)
rede["preco_petroleo"] = rede.preco_petroleo.round(2)
salvar("vendas_mes_rede", rede, "train.csv, transactions.csv, oil.csv (meses completos: jan/2013 a jul/2017)")

# 2 · vendas mensais por tipo de loja
vt = v.merge(lojas[["store_nbr", "type"]], on="store_nbr")
tipo = (vt[vt.mes <= ULTIMO_MES_COMPLETO].groupby(["mes", "type"]).sales.sum().round(0).rename("vendas").reset_index()
        .rename(columns={"type": "tipo_loja"}))
salvar("vendas_mes_tipo", tipo, "train.csv, stores.csv (meses completos)")

# 3 · lojas
primeira = v[v.sales > 0].groupby("store_nbr").date.min().rename("primeira_venda")
dias = v[v.sales > 0].groupby("store_nbr").date.nunique().rename("dias_com_venda")
tot = v.groupby("store_nbr").sales.sum().rename("vendas_total")
lj = lojas.set_index("store_nbr").join([primeira, dias, tot]).reset_index()
lj["venda_media_dia"] = (lj.vendas_total / lj.dias_com_venda).round(0)
lj["participacao_pct"] = (100 * lj.vendas_total / lj.vendas_total.sum()).round(2)
lj["vendas_total"] = lj.vendas_total.round(0)
lj = lj.rename(columns={"store_nbr": "id_loja", "city": "cidade", "state": "estado", "type": "tipo_loja"}).sort_values("vendas_total", ascending=False)
salvar("lojas", lj, "train.csv, stores.csv")

# 4 · famílias
fam = v.groupby("family").agg(vendas=("sales", "sum"), pct_linhas_promo=("onpromotion", lambda s: (s > 0).mean()))
fam["participacao_pct"] = (100 * fam.vendas / fam.vendas.sum()).round(2)
fam["pct_linhas_promo"] = (100 * fam.pct_linhas_promo).round(1)
fam["vendas"] = fam.vendas.round(0)
salvar("familias", fam.reset_index().rename(columns={"family": "familia"}).sort_values("vendas", ascending=False), "train.csv")

# 5 · padrões: dia da semana e dia do mês (índice: venda média do dia ÷ média geral)
d = v.groupby("date").sales.sum()
d = d[d.index >= "2014-01-01"]           # a partir de 2014, quando todas as famílias já têm registro
NOMES = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"]
sem = d.groupby(d.index.dayofweek).mean() / d.mean()
salvar("padrao_semana", pd.DataFrame({"ordem": range(7), "dia": NOMES, "indice": sem.round(3).values}), "train.csv (2014 a 2017)")
dm = d.groupby(d.index.day).mean() / d.mean()
salvar("padrao_dia_mes", pd.DataFrame({"dia_mes": dm.index, "indice": dm.round(3).values}), "train.csv (2014 a 2017)")

# 6 · índice sazonal por mês do ano (anos completos 2013 a 2016)
mm = rede.set_index("mes").vendas
mm = mm[(mm.index.year >= 2013) & (mm.index.year <= 2016)]
idx = (mm / mm.groupby(mm.index.year).transform("mean")).groupby(mm.index.month).mean()
MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
salvar("indice_sazonal", pd.DataFrame({"mes_num": idx.index, "mes": MESES, "indice": idx.round(3).values}), "train.csv (2013 a 2016)")

# 7 · terremoto: 2016 × mesmo dia da semana de 2015
dd = v.groupby("date").sales.sum()
jan = dd.loc["2016-03-15":"2016-05-31"]
ant = dd.shift(364, freq="D").reindex(jan.index)
salvar("terremoto", pd.DataFrame({"data": jan.index, "vendas_2016": jan.round(0).values, "vendas_2015": ant.round(0).values}),
       "train.csv (15/03 a 31/05/2016 e mesmo dia da semana em 2015)")

# 8 · feriados nacionais: vendas do dia × média do mesmo dia da semana nas 2 semanas antes e depois
efet = fer[(fer.locale == "National") & fer.type.isin(["Holiday", "Transfer", "Additional", "Bridge"]) & ~fer.transferred]
efet = efet[efet.date.isin(dd.index)].copy()


def efeito(dia):
    ref = dd.reindex([dia + pd.Timedelta(weeks=k) for k in (-2, -1, 1, 2)]).dropna()
    return 100 * (dd[dia] / ref.mean() - 1) if len(ref) else np.nan


efet["efeito_pct"] = efet.date.map(efeito)
efet["feriado"] = efet.description.str.replace(r"^(Traslado|Puente)\s+", "", regex=True).str.strip()   # Navidad-1 etc. ficam separados
fe = efet.groupby("feriado").agg(efeito_pct=("efeito_pct", "mean"), dias=("date", "count")).round(1).reset_index().sort_values("efeito_pct")
salvar("feriados_efeito", fe, "holidays_events.csv, train.csv")

# 9 · data quality (resultado do notebook 03_data_quality) e motivos da venda zero
dq = pd.read_parquet(DQ)[["tabela", "dimensao", "coluna", "regra", "linhas_avaliadas", "linhas_com_problema", "pct_ok", "status", "exemplo"]]
dq = dq.sort_values(["tabela", "dimensao", "regra"]).reset_index(drop=True)
dq.insert(0, "id_regra", [f"R{i:02d}" for i in range(1, len(dq) + 1)])
salvar("data_quality", dq, "favorita_controle.data_quality (notebook 03_data_quality, base completa)")

ini_loja = v[v.sales > 0].groupby("store_nbr").date.min()
ini_fam = v[v.sales > 0].groupby(["store_nbr", "family"]).date.min().rename("ini_fam")
z = v.merge(ini_fam.reset_index(), on=["store_nbr", "family"], how="left")
z["ini_loja"] = z.store_nbr.map(ini_loja)
z["tot_dia"] = z.groupby(["date", "store_nbr"]).sales.transform("sum")
z = z[z.sales == 0]
motivo = np.select([z.date < z.ini_loja, z.ini_fam.isna() | (z.date < z.ini_fam), z.tot_dia == 0],
                   ["loja ainda não inaugurada", "família ainda sem registro na loja", "loja fechada no dia"], "venda zero de fato")
zm = pd.Series(motivo).value_counts().rename_axis("motivo").reset_index(name="linhas")
zm["pct_da_base"] = (100 * zm.linhas / len(v)).round(1)
salvar("zeros_motivo", zm, "train.csv")

# 10 · resumo
r = pd.DataFrame([{
    "linhas_vendas": len(v), "lojas": lojas.store_nbr.nunique(), "familias": v.family.nunique(),
    "inicio": v.date.min().strftime("%Y-%m-%d"), "fim": v.date.max().strftime("%Y-%m-%d"),
    "lojas_inauguradas_no_periodo": int((ini_loja > v.date.min() + pd.Timedelta(days=30)).sum()),
    "pct_venda_zero": round(100 * (v.sales == 0).mean(), 1),
    "regras_ok": int((dq.status == "OK").sum()), "regras_atencao": int((dq.status == "ATENÇÃO").sum()),
    "regras_falha": int((dq.status == "FALHA").sum()), "regras_total": int((dq.status != "info").sum()),
    "linhas_quarentena": 0,
}])
salvar("resumo", r, "train.csv, stores.csv, favorita_controle.data_quality")


# ── Achados da análise exploratória (notebooks 04 a 08) ──────────────────────
# 11 · venda zero por família
zf = v.groupby("family").agg(pct_zero=("sales", lambda s: 100 * (s == 0).mean()), vendas=("sales", "sum")).reset_index()
zf = zf.rename(columns={"family": "familia"}).round({"pct_zero": 1, "vendas": 0}).sort_values("pct_zero", ascending=False)
salvar("zeros_familia", zf, "train.csv")

# 12 · promoção: venda média com e sem item em promoção, por família, a partir do 1º mês com promoção
ini_promo = v.loc[v.onpromotion > 0, "mes"].min()
vp = v[v.date >= ini_promo]
pf = vp.groupby("family").apply(lambda g: pd.Series({
    "com_promo": g.loc[g.onpromotion > 0, "sales"].mean(),
    "sem_promo": g.loc[g.onpromotion == 0, "sales"].mean(),
    "pct_linhas_promo": 100 * (g.onpromotion > 0).mean()}), include_groups=False).reset_index().rename(columns={"family": "familia"})
pf["razao"] = pf.com_promo / pf.sem_promo
pf = pf.round({"com_promo": 1, "sem_promo": 1, "pct_linhas_promo": 1, "razao": 2}).sort_values("razao", ascending=False)
salvar("promocao_familia", pf, f"train.csv (a partir de {ini_promo:%m/%Y}, 1º mês com promoção)")

# 13 · venda por cidade
vc = v.merge(lojas[["store_nbr", "city"]], on="store_nbr").groupby("city").agg(vendas=("sales", "sum"), lojas=("store_nbr", "nunique")).reset_index()
vc["pct_vendas"] = (100 * vc.vendas / vc.vendas.sum()).round(1)
vc = vc.rename(columns={"city": "cidade"}).round({"vendas": 0}).sort_values("vendas", ascending=False)
salvar("vendas_cidade", vc, "train.csv, stores.csv")

# 14 · transações: unidades por compra por tipo de loja (dias-loja com venda e com transações)
dl = v.groupby(["date", "store_nbr"]).sales.sum().rename("vendas").reset_index().merge(t[["date", "store_nbr", "transactions"]], on=["date", "store_nbr"], how="left")
dl = dl.merge(lojas[["store_nbr", "type"]], on="store_nbr")
ok = dl[(dl.vendas > 0) & dl.transactions.notna()]
tt = ok.groupby("type").agg(vendas=("vendas", "sum"), transacoes=("transactions", "sum"), transacoes_dia=("transactions", "mean")).reset_index()
tt["unidades_por_transacao"] = (tt.vendas / tt.transacoes).round(2)
tt = tt.rename(columns={"type": "tipo_loja"})[["tipo_loja", "unidades_por_transacao", "transacoes_dia"]].round({"transacoes_dia": 0})
salvar("transacoes_tipo", tt, "train.csv, transactions.csv, stores.csv")

# 15 · petróleo: calendário completo como na Silver (último preço conhecido, depois o primeiro) e correlação com a venda mensal
dias = pd.date_range(v.date.min(), v.date.max(), freq="D")
oc = oil.set_index("date").dcoilwtico.reindex(dias)
completados = oc.isna().mean()
oc = oc.ffill().bfill()
mv = v.groupby("mes").sales.sum()
m = pd.concat([mv.rename("vendas"), oc.resample("MS").mean().rename("preco")], axis=1, join="inner").iloc[:-1]
pc = pd.DataFrame([{"defasagem_meses": k,
                    "corr_nivel": round(m.vendas.corr(m.preco.shift(k)), 2),
                    "corr_variacao": round(m.vendas.pct_change(12).corr(m.preco.pct_change(12).shift(k)), 2)} for k in range(7)])
salvar("petroleo_correlacao", pc, "train.csv, oil.csv (meses completos)")

# 16 · resumo dos achados
dl_venda = dl[dl.vendas > 0]
fe_nac = efet.efeito_pct.mean()
re = pd.DataFrame([{
    "cobertura_pct": round(100 * len(v) / (((v.date.max() - v.date.min()).days + 1) * v.store_nbr.nunique() * v.family.nunique()), 2),
    "dias_sem_registro": int(((v.date.max() - v.date.min()).days + 1) - v.date.nunique()),
    "combinacoes_nunca_venderam": int((v.groupby(["store_nbr", "family"]).sales.sum() == 0).sum()),
    "inicio_promocao": ini_promo.strftime("%Y-%m-%d"),
    "cidades": int(lojas.city.nunique()), "estados": int(lojas.state.nunique()), "clusters": int(lojas.cluster.nunique()),
    "corr_transacoes_vendas": round(ok.transactions.corr(ok.vendas), 2),
    "dias_loja_sem_transacao": int(dl_venda.transactions.isna().sum()),
    "efeito_medio_feriados_pct": round(fe_nac, 1),
    "petroleo_dias_completados_pct": round(100 * completados, 1),
}])
salvar("resumo_eda", re, "train.csv, stores.csv, transactions.csv, holidays_events.csv, oil.csv")

# 17 · venda diária da rede (dias sem nenhum registro ficam de fora)
vd = v.groupby("date").sales.sum().round(0).rename("vendas").reset_index().rename(columns={"date": "data"})
salvar("vendas_dia", vd, "train.csv")
