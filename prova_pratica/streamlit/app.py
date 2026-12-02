"""Dashboard analítico CVM (Bloco 4) em Streamlit — consome a camada Gold enriquecida no MongoDB."""

from __future__ import annotations

import os
import time
from urllib.parse import quote_plus

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import OperationFailure

st.set_page_config(
    page_title="CVM Fundos — Analytics",
    page_icon="favicon.png",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Paleta institucional (teal / slate / aço / âmbar / grafite)
PALETTE = ["#0F766E", "#1E3A5F", "#3B82A6", "#D97706", "#64748B", "#0D9488", "#94A3B8"]
PLOTLY_CONFIG = {"displayModeBar": False}

CUSTOM_CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap');

html, body, [class*="css"] {
    font-family: 'IBM Plex Sans', -apple-system, BlinkMacSystemFont, sans-serif;
    color: #0F172A;
}

header[data-testid="stHeader"] { background: transparent; height: 2.2rem; }
[data-testid="stToolbar"], [data-testid="stDecoration"], #MainMenu, footer {
    display: none !important;
}

.block-container {
    padding-top: 1.5rem;
    padding-bottom: 2.5rem;
    max-width: 1440px;
}

.page-kicker {
    font-family: 'IBM Plex Mono', monospace;
    font-size: 0.72rem;
    letter-spacing: 0.09em;
    text-transform: uppercase;
    color: #0F766E;
    font-weight: 600;
    margin-bottom: 0.2rem;
}
.page-title {
    font-size: 1.75rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    color: #0F172A;
    margin: 0;
    line-height: 1.2;
}
.page-subtitle {
    font-size: 0.92rem;
    color: #475569;
    margin-top: 0.35rem;
    margin-bottom: 1.25rem;
}

[data-testid="stMetric"] {
    background: #FFFFFF;
    border: 1px solid #E2E8F0;
    border-radius: 10px;
    padding: 1rem 1.15rem;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
}
[data-testid="stMetricLabel"] p {
    font-size: 0.74rem !important;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: #64748B !important;
    font-weight: 600 !important;
}
[data-testid="stMetricValue"] {
    font-family: 'IBM Plex Mono', monospace !important;
    font-size: 1.55rem !important;
    font-weight: 600 !important;
    color: #0F172A !important;
}
[data-testid="stMetricDelta"] {
    font-size: 0.78rem !important;
}

section[data-testid="stSidebar"] {
    background-color: #FFFFFF;
    border-right: 1px solid #E2E8F0;
}
section[data-testid="stSidebar"] .block-container {
    padding-top: 1.4rem;
}

.stTabs [data-baseweb="tab-list"] {
    gap: 1.5rem;
    border-bottom: 1px solid #E2E8F0;
}
.stTabs [data-baseweb="tab"] {
    background: transparent !important;
    border: none !important;
    padding: 0.6rem 0.2rem !important;
    font-weight: 600;
    font-size: 0.92rem;
    color: #64748B;
}
.stTabs [aria-selected="true"] {
    color: #0F766E !important;
    border-bottom: 2px solid #0F766E !important;
}

.section-label {
    font-size: 0.95rem;
    font-weight: 600;
    color: #0F172A;
    margin-bottom: 0.15rem;
}
.section-note {
    font-size: 0.8rem;
    color: #64748B;
    margin-bottom: 0.6rem;
}
</style>
"""

st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


def style_fig(fig: go.Figure, height: int = 420) -> go.Figure:
    """Aplica estilo visual padronizado e limpo aos gráficos Plotly."""
    fig.update_layout(
        template="plotly_white",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="IBM Plex Sans, sans-serif", size=12, color="#1E293B"),
        height=height,
        margin=dict(l=8, r=16, t=12, b=32),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
            title_text="",
            font=dict(size=11, color="#475569"),
        ),
        hoverlabel=dict(
            bgcolor="#0F172A",
            bordercolor="#0F172A",
            font=dict(family="IBM Plex Sans, sans-serif", size=12, color="#F8FAFC"),
        ),
    )
    fig.update_xaxes(showgrid=True, gridcolor="#EEF2F6", zeroline=False, linecolor="#CBD5E1")
    fig.update_yaxes(showgrid=False, zeroline=False, linecolor="#CBD5E1")
    return fig


@st.cache_resource
def get_mongo_db():
    """Conecta ao MongoDB local (mybridge) ou nuvem (Cosmos DB / Atlas via MONGO_URI)."""
    db_name = os.environ.get("MONGO_DB", "cvm")
    uri = os.environ.get("MONGO_URI")
    if not uri:
        host = os.environ.get("MONGO_HOST", "cvm-mongo")
        port = os.environ.get("MONGO_PORT", "27017")
        user = quote_plus(os.environ["MONGO_USER"])
        password = quote_plus(os.environ["MONGO_PASS"])
        uri = f"mongodb://{user}:{password}@{host}:{port}/?authSource=admin"
    client = MongoClient(uri, serverSelectionTimeoutMS=10000, retryWrites=False)
    return client[db_name]


@st.cache_data(ttl=600)
def load_collection(name: str, dt_comptc: str | None = None) -> pd.DataFrame:
    """Carrega uma coleção Gold do MongoDB/Cosmos DB com retry automático em 429 (16500)."""
    db = get_mongo_db()
    query = {"dt_comptc": dt_comptc} if dt_comptc else {}
    for attempt in range(8):
        try:
            docs = list(db[name].find(query, {"_id": 0, "loaded_at": 0}).batch_size(400))
            return pd.DataFrame(docs)
        except OperationFailure as exc:
            if exc.code == 16500 or "16500" in str(exc) or "429" in str(exc):
                time.sleep(0.6 * (attempt + 1))
                continue
            raise
    return pd.DataFrame()


@st.cache_data(ttl=600)
def list_competencias() -> list[str]:
    """Lista as competências disponíveis na camada Gold."""
    db = get_mongo_db()
    for attempt in range(8):
        try:
            return sorted(db["gold_carteira_fundos"].distinct("dt_comptc"), reverse=True)
        except OperationFailure as exc:
            if exc.code == 16500 or "16500" in str(exc) or "429" in str(exc):
                time.sleep(0.6 * (attempt + 1))
                continue
            raise
    return []


def fmt_brl(valor: float) -> str:
    """Formata valores financeiros grandes em R$ (Mil / Mi / Bi)."""
    abs_v = abs(valor)
    sinal = "-" if valor < 0 else ""
    if abs_v >= 1e9:
        return f"{sinal}R$ {abs_v / 1e9:,.2f} Bi"
    if abs_v >= 1e6:
        return f"{sinal}R$ {abs_v / 1e6:,.2f} Mi"
    if abs_v >= 1e3:
        return f"{sinal}R$ {abs_v / 1e3:,.1f} Mil"
    return f"{sinal}R$ {abs_v:,.2f}"


def apply_segment_filters(
    df: pd.DataFrame,
    classes_sel: list[str],
    publicos_sel: list[str],
    excluir_bancoes: bool,
    excluir_exclusivos: bool,
    excluir_prev_fmp: bool,
    excluir_masters: bool,
) -> pd.DataFrame:
    """Aplica os filtros cadastrais da CVM consistentemente em qualquer tabela Gold."""
    if df.empty or "classe_cvm" not in df.columns:
        return df

    out = df.copy()
    if classes_sel:
        out = out[out["classe_cvm"].isin(classes_sel)]
    if publicos_sel:
        out = out[out["publico_alvo"].isin(publicos_sel)]
    if excluir_bancoes:
        if "eh_bancao" in out.columns:
            out = out[~out["eh_bancao"].fillna(False)]
        if "gestor" in out.columns:
            pat_bancos = r"BANCO|BTG PACTUAL|GOLDMAN SACHS|SICREDI|DAYCOVAL|MERCANTIL|DISTRIBUIDORA|DTVM|CORRETORA"
            out = out[~out["gestor"].fillna("").str.upper().str.contains(pat_bancos, regex=True)]
    if excluir_exclusivos and "exclusivo" in out.columns:
        out = out[out["exclusivo"] != "S"]
    if excluir_prev_fmp:
        if "eh_previdencia" in out.columns:
            out = out[~out["eh_previdencia"].fillna(False)]
        if "eh_fmp_fgts" in out.columns:
            out = out[~out["eh_fmp_fgts"].fillna(False)]
    if excluir_masters and "eh_master" in out.columns:
        out = out[~out["eh_master"].fillna(False)]
    return out


# Cabeçalho principal
st.markdown('<div class="page-kicker">CVM · CDA Bloco 4 + Cadastro 175 · Camada Gold</div>', unsafe_allow_html=True)
st.markdown('<h1 class="page-title">Painel Analítico de Carteiras de Fundos</h1>', unsafe_allow_html=True)
st.markdown(
    '<div class="page-subtitle">Análise de ativos, gestoras independentes, fluxo mensal, concentração e exposição a emissores ligados.</div>',
    unsafe_allow_html=True,
)

try:
    competencias = list_competencias()
except Exception as exc:
    st.error(f"Não foi possível conectar ao MongoDB (cvm-mongo): {exc}")
    st.stop()

if not competencias:
    st.warning("Nenhum dado encontrado nas coleções Gold. Execute a DAG pipeline_cvm_blc4_medalhao no Airflow.")
    st.stop()

# Carrega competência selecionada
with st.sidebar:
    st.markdown('<div class="page-kicker">Período</div>', unsafe_allow_html=True)
    comp_sel = st.selectbox("Competência", competencias, index=0)

df_ativos_raw = load_collection("gold_ranking_ativos", comp_sel)
df_fundos_raw = load_collection("gold_carteira_fundos", comp_sel)
df_aloc_raw = load_collection("gold_alocacao_mercado", comp_sel)

# Opções dinâmicas de filtro cadastral
classes_disp = sorted(df_fundos_raw["classe_cvm"].dropna().unique().tolist()) if "classe_cvm" in df_fundos_raw.columns else []
default_classes = [c for c in ["Ações", "Multimercado"] if c in classes_disp] or classes_disp

publicos_disp = sorted(df_fundos_raw["publico_alvo"].dropna().unique().tolist()) if "publico_alvo" in df_fundos_raw.columns else []
default_publicos = [p for p in ["Público Geral", "Qualificado", "Profissional"] if p in publicos_disp] or publicos_disp

with st.sidebar:
    st.divider()
    st.markdown('<div class="page-kicker">Recorte de Fundos (CVM)</div>', unsafe_allow_html=True)
    classes_sel = st.multiselect("Classe CVM", classes_disp, default=default_classes)
    publicos_sel = st.multiselect("Público-alvo", publicos_disp, default=default_publicos)

    excluir_bancoes = st.checkbox("Excluir bancos e DTVMs", value=True)
    excluir_exclusivos = st.checkbox("Excluir fundos exclusivos", value=True)
    excluir_prev_fmp = st.checkbox("Excluir previdência e FMP-FGTS", value=True)
    excluir_masters = st.checkbox(
        "Excluir fundos Master",
        value=False,
        help="Gestoras independentes (Verde, SPX, Gávea, Dynamo, Kinea, Legacy, Alaska...) operam em estrutura Master-Feeder: as ações ficam no fundo Master (BLC_4), enquanto o fundo de varejo só compra cotas do Master (BLC_2).",
    )

    st.divider()
    st.markdown('<div class="page-kicker">Exibição</div>', unsafe_allow_html=True)
    top_n = st.slider("Limite nos rankings (Top N)", min_value=5, max_value=25, value=12, step=1)
    apenas_codificados = st.checkbox("Ocultar ativos sem código", value=True)

    if st.button("Recarregar dados", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

# Aplica os filtros de segmento nas 3 tabelas Gold
df_fundos = apply_segment_filters(
    df_fundos_raw, classes_sel, publicos_sel, excluir_bancoes, excluir_exclusivos, excluir_prev_fmp, excluir_masters
)
df_ativos_seg = apply_segment_filters(
    df_ativos_raw, classes_sel, publicos_sel, excluir_bancoes, excluir_exclusivos, excluir_prev_fmp, excluir_masters
)
df_aloc_seg = apply_segment_filters(
    df_aloc_raw, classes_sel, publicos_sel, excluir_bancoes, excluir_exclusivos, excluir_prev_fmp, excluir_masters
)

# Reagrega Gold 1 (ativos) e Gold 3 (alocação) sobre os segmentos filtrados
if not df_ativos_seg.empty:
    df_ativos = (
        df_ativos_seg.groupby(["cd_ativo", "tp_ativo"], as_index=False)
        .agg(
            ds_ativo=("ds_ativo", "first"),
            tp_aplic=("tp_aplic", "first"),
            qtd_fundos=("qtd_fundos", "sum"),
            qtd_posicoes=("qtd_posicoes", "sum"),
            vl_merc_total=("vl_merc_total", "sum"),
            vl_custo_total=("vl_custo_total", "sum"),
            vl_aquis_total=("vl_aquis_total", "sum"),
            vl_venda_total=("vl_venda_total", "sum"),
            vl_emprestado=("vl_emprestado", "sum"),
            fluxo_liquido=("fluxo_liquido", "sum"),
            resultado_nao_realizado=("resultado_nao_realizado", "sum"),
        )
    )
    df_ativos["ticket_medio_fundo"] = df_ativos.apply(
        lambda r: round(r["vl_merc_total"] / r["qtd_fundos"], 2) if r["qtd_fundos"] > 0 else 0.0,
        axis=1,
    )
    df_ativos["fluxo_pct_posicao"] = df_ativos.apply(
        lambda r: round((r["fluxo_liquido"] / r["vl_merc_total"]) * 100.0, 2)
        if r["vl_merc_total"] > 0
        else 0.0,
        axis=1,
    )
else:
    df_ativos = pd.DataFrame()

if not df_aloc_seg.empty:
    df_aloc = (
        df_aloc_seg.groupby(["tp_aplic", "tp_ativo", "tp_negoc"], as_index=False)
        .agg(
            qtd_fundos=("qtd_fundos", "sum"),
            qtd_posicoes=("qtd_posicoes", "sum"),
            vl_merc_total=("vl_merc_total", "sum"),
            fluxo_liquido=("fluxo_liquido", "sum"),
            vl_merc_emissor_ligado=("vl_merc_emissor_ligado", "sum"),
        )
    )
    tot_aloc = df_aloc["vl_merc_total"].sum()
    df_aloc["share_mercado_pct"] = (
        (df_aloc["vl_merc_total"] / tot_aloc * 100.0).round(2) if tot_aloc > 0 else 0.0
    )
else:
    df_aloc = pd.DataFrame()

if df_fundos.empty:
    st.info(
        "Nenhum fundo corresponde à combinação atual de filtros. "
        "Experimente desmarcar 'Excluir fundos Master' ou ampliar 'Público-alvo' na barra lateral."
    )
    st.stop()

# KPIs globais do recorte filtrado
vol_total = float(df_fundos["vl_merc_total"].sum())
qtd_fundos = int(df_fundos["cnpj_fundo"].nunique())
qtd_gestoras = int(df_fundos["gestor"].nunique()) if "gestor" in df_fundos.columns else 0
fluxo_total = float(df_fundos["fluxo_liquido_mes"].sum())
vol_emissor_ligado = float(df_fundos["vl_merc_emissor_ligado"].sum())
pct_emissor_ligado = (vol_emissor_ligado / vol_total * 100.0) if vol_total > 0 else 0.0
fundos_com_ligado = int((df_fundos["vl_merc_emissor_ligado"] > 0).sum())

k1, k2, k3, k4 = st.columns(4)
k1.metric("Volume Total (BLC_4)", fmt_brl(vol_total))
k2.metric("Fundos no Recorte", f"{qtd_fundos:,}", delta=f"{qtd_gestoras} gestoras", delta_color="off")
k3.metric("Fluxo Líquido no Mês", fmt_brl(fluxo_total), help="Aquisições menos vendas no período")
k4.metric(
    "Exposição Emissor Ligado",
    f"{pct_emissor_ligado:.2f}%",
    delta=f"{fundos_com_ligado} fundos com exposição",
    delta_color="off",
)

st.markdown("<div style='height: 0.75rem'></div>", unsafe_allow_html=True)

aba_ativos, aba_fundos, aba_aloc = st.tabs(
    ["Ativos e Fluxo", "Fundos e Gestoras", "Alocação de Mercado"]
)

# ------------------------------------------------------------------
# ABA 1: ATIVOS E FLUXO
# ------------------------------------------------------------------
with aba_ativos:
    df_a = df_ativos.copy()
    if df_a.empty or "tp_ativo" not in df_a.columns:
        st.info("Nenhum dado de ativos disponível para a competência e filtros selecionados.")
    else:
        if apenas_codificados:
            df_a = df_a[df_a["cd_ativo"] != "NAO_CODIFICADO"]

        tipos_disp = sorted(df_a["tp_ativo"].dropna().unique().tolist())
        tipos_sel = st.multiselect(
            "Tipo de ativo",
            tipos_disp,
            default=tipos_disp[:5] if len(tipos_disp) > 5 else tipos_disp,
        )
        if tipos_sel:
            df_a = df_a[df_a["tp_ativo"].isin(tipos_sel)]

        c1, c2 = st.columns(2)
        with c1:
            st.markdown(f'<div class="section-label">Top {top_n} Ativos por Volume Alocado</div>', unsafe_allow_html=True)
            st.markdown('<div class="section-note">Soma do valor de mercado nas carteiras filtradas</div>', unsafe_allow_html=True)
            top_vol = df_a.sort_values("vl_merc_total", ascending=False).head(top_n)
            fig_vol = px.bar(
                top_vol,
                x="vl_merc_total",
                y="cd_ativo",
                color="tp_ativo",
                color_discrete_sequence=PALETTE,
                orientation="h",
                hover_data={"ds_ativo": True, "qtd_fundos": True, "vl_merc_total": ":,.2f"},
                labels={"vl_merc_total": "Volume de Mercado (R$)", "cd_ativo": "", "tp_ativo": "Tipo"},
            )
            fig_vol.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(style_fig(fig_vol, 430), use_container_width=True, config=PLOTLY_CONFIG)

        with c2:
            st.markdown(f'<div class="section-label">Top {top_n} Ativos Mais Presentes nas Carteiras</div>', unsafe_allow_html=True)
            st.markdown('<div class="section-note">Quantidade de fundos com posição no ativo</div>', unsafe_allow_html=True)
            top_pop = df_a.sort_values("qtd_fundos", ascending=False).head(top_n)
            fig_pop = px.bar(
                top_pop,
                x="qtd_fundos",
                y="cd_ativo",
                color="tp_ativo",
                color_discrete_sequence=PALETTE,
                orientation="h",
                hover_data={"ds_ativo": True, "vl_merc_total": ":,.2f"},
                labels={"qtd_fundos": "Fundos com posição", "cd_ativo": "", "tp_ativo": "Tipo"},
            )
            fig_pop.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(style_fig(fig_pop, 430), use_container_width=True, config=PLOTLY_CONFIG)

        c3, c4 = st.columns(2)
        with c3:
            st.markdown('<div class="section-label">Maiores Compras e Vendas Líquidas no Mês</div>', unsafe_allow_html=True)
            st.markdown('<div class="section-note">Aquisições menos vendas negociadas na competência</div>', unsafe_allow_html=True)
            metade = max(4, top_n // 2)
            top_compras = df_a[df_a["fluxo_liquido"] > 0].nlargest(metade, "fluxo_liquido")
            top_vendas = df_a[df_a["fluxo_liquido"] < 0].nsmallest(metade, "fluxo_liquido")
            df_fluxo = pd.concat([top_compras, top_vendas]).drop_duplicates(subset=["cd_ativo", "tp_ativo"])
            if not df_fluxo.empty:
                df_fluxo["direcao"] = df_fluxo["fluxo_liquido"].apply(
                    lambda x: "Compra líquida" if x >= 0 else "Venda líquida"
                )
                fig_fluxo = px.bar(
                    df_fluxo.sort_values("fluxo_liquido"),
                    x="fluxo_liquido",
                    y="cd_ativo",
                    color="direcao",
                    color_discrete_map={"Compra líquida": "#0F766E", "Venda líquida": "#B91C1C"},
                    orientation="h",
                    hover_data={"ds_ativo": True, "vl_aquis_total": ":,.2f", "vl_venda_total": ":,.2f"},
                    labels={"fluxo_liquido": "Fluxo Líquido (R$)", "cd_ativo": "", "direcao": ""},
                )
                fig_fluxo.add_vline(x=0, line_width=1, line_color="#94A3B8")
                st.plotly_chart(style_fig(fig_fluxo, 400), use_container_width=True, config=PLOTLY_CONFIG)
            else:
                st.info("Sem movimentação líquida para os filtros selecionados.")

        with c4:
            st.markdown('<div class="section-label">Ativos Cedidos em Empréstimo (BTC)</div>', unsafe_allow_html=True)
            st.markdown('<div class="section-note">Volume de ações e TVMs cedidos em aluguel</div>', unsafe_allow_html=True)
            df_emp = df_a[df_a["vl_emprestado"] > 0].sort_values("vl_emprestado", ascending=False).head(top_n)
            if not df_emp.empty:
                fig_emp = px.bar(
                    df_emp,
                    x="vl_emprestado",
                    y="cd_ativo",
                    orientation="h",
                    hover_data={"ds_ativo": True, "qtd_fundos": True, "vl_merc_total": ":,.2f"},
                    labels={"vl_emprestado": "Volume Emprestado (R$)", "cd_ativo": ""},
                    color_discrete_sequence=["#D97706"],
                )
                fig_emp.update_layout(yaxis={"categoryorder": "total ascending"})
                st.plotly_chart(style_fig(fig_emp, 400), use_container_width=True, config=PLOTLY_CONFIG)
            else:
                st.info("Nenhuma posição em empréstimo para os filtros selecionados.")

        with st.expander("Ver tabela completa de ativos"):
            st.dataframe(
                df_a.sort_values("vl_merc_total", ascending=False)[
                    ["cd_ativo", "ds_ativo", "tp_ativo", "qtd_fundos", "vl_merc_total", "ticket_medio_fundo", "fluxo_liquido", "fluxo_pct_posicao", "vl_emprestado"]
                ],
                use_container_width=True,
                hide_index=True,
            )

# ------------------------------------------------------------------
# ABA 2: FUNDOS E GESTORAS
# ------------------------------------------------------------------
with aba_fundos:
    b1, b2 = st.columns([2, 1])
    with b1:
        busca = st.text_input("Buscar por nome do fundo, gestora ou CNPJ", placeholder="Ex.: VERDE, DYNAMO, SPX ou 00.102.322")
    with b2:
        gestoras_disp = sorted(df_fundos["gestor"].dropna().unique().tolist()) if "gestor" in df_fundos.columns else []
        gestoras_sel = st.multiselect("Filtrar gestoras", gestoras_disp)

    df_f = df_fundos.copy()
    if gestoras_sel:
        df_f = df_f[df_f["gestor"].isin(gestoras_sel)]
    if busca:
        termo = busca.strip().lower()
        df_f = df_f[
            df_f["denom_social"].fillna("").str.lower().str.contains(termo, regex=False)
            | df_f["cnpj_fundo"].fillna("").str.lower().str.contains(termo, regex=False)
            | df_f["gestor"].fillna("").str.lower().str.contains(termo, regex=False)
        ]

    f1, f2 = st.columns(2)
    with f1:
        st.markdown(f'<div class="section-label">Top {top_n} Gestoras por Volume Alocado</div>', unsafe_allow_html=True)
        st.markdown('<div class="section-note">Soma do valor de mercado dos fundos no recorte atual</div>', unsafe_allow_html=True)
        top_g = (
            df_f.groupby("gestor", as_index=False)
            .agg(vl_merc_total=("vl_merc_total", "sum"), qtd_fundos=("cnpj_fundo", "nunique"))
            .sort_values("vl_merc_total", ascending=False)
            .head(top_n)
        )
        top_g["gestor_curto"] = top_g["gestor"].str.slice(0, 36)
        fig_g = px.bar(
            top_g,
            x="vl_merc_total",
            y="gestor_curto",
            orientation="h",
            color_discrete_sequence=["#0F766E"],
            hover_data={"gestor": True, "qtd_fundos": True, "vl_merc_total": ":,.2f", "gestor_curto": False},
            labels={"vl_merc_total": "Volume de Mercado (R$)", "gestor_curto": ""},
        )
        fig_g.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(style_fig(fig_g, 430), use_container_width=True, config=PLOTLY_CONFIG)

    with f2:
        st.markdown(f'<div class="section-label">Top {top_n} Fundos por Volume no Bloco 4</div>', unsafe_allow_html=True)
        st.markdown('<div class="section-note">Maiores carteiras no recorte selecionado</div>', unsafe_allow_html=True)
        top_f = df_f.sort_values("vl_merc_total", ascending=False).head(top_n).copy()
        top_f["nome_curto"] = top_f["denom_social"].fillna(top_f["cnpj_fundo"]).str.slice(0, 38)
        fig_f = px.bar(
            top_f,
            x="vl_merc_total",
            y="nome_curto",
            color="classe_cvm",
            color_discrete_sequence=PALETTE,
            orientation="h",
            hover_data={
                "cnpj_fundo": True,
                "gestor": True,
                "publico_alvo": True,
                "concentracao_top1_pct": ":.1f",
                "nome_curto": False,
            },
            labels={"vl_merc_total": "Volume de Mercado (R$)", "nome_curto": "", "classe_cvm": "Classe"},
        )
        fig_f.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(style_fig(fig_f, 430), use_container_width=True, config=PLOTLY_CONFIG)

    st.markdown('<div class="section-label">Diversificação vs. Concentração na Maior Posição</div>', unsafe_allow_html=True)
    st.markdown('<div class="section-note">Eixo X em escala logarítmica; linha tracejada indica concentração acima de 30%</div>', unsafe_allow_html=True)
    df_sc = df_f[
        (df_f["vl_merc_total"] > 0)
        & (df_f["qtd_ativos_distintos"] > 0)
        & (df_f["concentracao_top1_pct"].between(0, 100))
    ].copy()
    if not df_sc.empty:
        df_sc["perfil_risco"] = df_sc.apply(
            lambda r: "Emissor ligado" if r["pct_emissor_ligado"] > 0 else (
                "Concentrado (>30%)" if r["concentracao_top1_pct"] > 30 else "Diversificado"
            ),
            axis=1,
        )
        fig_sc = px.scatter(
            df_sc,
            x="qtd_ativos_distintos",
            y="concentracao_top1_pct",
            size="vl_merc_total",
            size_max=26,
            log_x=True,
            color="perfil_risco",
            color_discrete_map={
                "Diversificado": "#0F766E",
                "Concentrado (>30%)": "#D97706",
                "Emissor ligado": "#B91C1C",
            },
            hover_name="denom_social",
            hover_data={
                "gestor": True,
                "classe_cvm": True,
                "cnpj_fundo": True,
                "vl_merc_total": ":,.2f",
                "qtd_ativos_distintos": True,
                "concentracao_top1_pct": ":.1f",
                "pct_emissor_ligado": ":.1f",
                "perfil_risco": False,
            },
            labels={
                "qtd_ativos_distintos": "Ativos distintos na carteira (escala log)",
                "concentracao_top1_pct": "Peso da maior posição (%)",
                "perfil_risco": "",
            },
        )
        fig_sc.add_hline(y=30, line_dash="dash", line_width=1, line_color="#94A3B8")
        fig_sc.update_yaxes(range=[-3, 105], showgrid=True, gridcolor="#EEF2F6")
        fig_sc.update_traces(marker=dict(opacity=0.82, line=dict(width=1, color="#FFFFFF")))
        st.plotly_chart(style_fig(fig_sc, 420), use_container_width=True, config=PLOTLY_CONFIG)

    st.markdown('<div class="section-label">Governança CVM — Fundos com Exposição a Emissor Ligado</div>', unsafe_allow_html=True)
    df_lig = df_f[df_f["vl_merc_emissor_ligado"] > 0].sort_values("pct_emissor_ligado", ascending=False)
    if not df_lig.empty:
        st.dataframe(
            df_lig[
                ["cnpj_fundo", "denom_social", "gestor", "classe_cvm", "vl_merc_total", "vl_merc_emissor_ligado", "pct_emissor_ligado", "concentracao_top1_pct"]
            ],
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("Nenhum fundo com exposição a emissor ligado para o recorte atual.")

# ------------------------------------------------------------------
# ABA 3: ALOCAÇÃO DE MERCADO
# ------------------------------------------------------------------
with aba_aloc:
    a1, a2 = st.columns(2)
    with a1:
        st.markdown('<div class="section-label">Participação por Classe de Aplicação</div>', unsafe_allow_html=True)
        st.markdown('<div class="section-note">Proporção do volume total alocado no recorte</div>', unsafe_allow_html=True)
        por_aplic = (
            df_aloc.groupby("tp_aplic", as_index=False)["vl_merc_total"]
            .sum()
            .query("vl_merc_total > 0")
            .sort_values("vl_merc_total", ascending=False)
        )
        fig_pie = px.pie(
            por_aplic,
            names="tp_aplic",
            values="vl_merc_total",
            hole=0.52,
            color_discrete_sequence=PALETTE,
        )
        fig_pie.update_traces(textposition="inside", textinfo="percent")
        st.plotly_chart(style_fig(fig_pie, 420), use_container_width=True, config=PLOTLY_CONFIG)

    with a2:
        st.markdown('<div class="section-label">Volume por Tipo de Ativo</div>', unsafe_allow_html=True)
        st.markdown('<div class="section-note">Principais instrumentos do Bloco 4 por valor de mercado</div>', unsafe_allow_html=True)
        por_ativo = (
            df_aloc.groupby("tp_ativo", as_index=False)
            .agg(vl_merc_total=("vl_merc_total", "sum"), qtd_posicoes=("qtd_posicoes", "sum"))
            .sort_values("vl_merc_total", ascending=False)
            .head(10)
        )
        fig_bar = px.bar(
            por_ativo,
            x="vl_merc_total",
            y="tp_ativo",
            orientation="h",
            color_discrete_sequence=["#0F766E"],
            hover_data={"qtd_posicoes": True, "vl_merc_total": ":,.2f"},
            labels={"vl_merc_total": "Volume de Mercado (R$)", "tp_ativo": ""},
        )
        fig_bar.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(style_fig(fig_bar, 420), use_container_width=True, config=PLOTLY_CONFIG)

    st.markdown('<div class="section-label">Detalhamento por Classe e Negociação</div>', unsafe_allow_html=True)
    st.dataframe(
        df_aloc.sort_values("vl_merc_total", ascending=False)[
            ["tp_aplic", "tp_ativo", "tp_negoc", "qtd_fundos", "qtd_posicoes", "vl_merc_total", "share_mercado_pct", "fluxo_liquido"]
        ],
        use_container_width=True,
        hide_index=True,
    )
