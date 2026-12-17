"""AgriMaroc - Tableau de bord ET0 (membre D, couche Restitution).

Lit MySQL 8.4 (base "agrimaroc") et affiche :
  0. une vue d'ensemble : carte des villes coloriee par l'ET0 prevue pour un jour donne,
  1. les predictions ET0 J+1 d'une ville (et le reel quand il est connu),
  2. les indicateurs batch (ET0 journaliere, ET0 mensuelle, pluie annuelle),
  3. la qualite du modele (MAE, RMSE, R2, biais, comparaison a la persistance).

Lancement (depuis la racine du depot, pour que .streamlit/config.toml soit lu) :
  python -m streamlit run restitution/dashboard.py

Variables d'environnement (infra/.env, jamais commite) :
  MYSQL_HOST (127.0.0.1) | MYSQL_PORT (3307) | MYSQL_USER (agrimaroc)
  MYSQL_DATABASE (agrimaroc) | MYSQL_PASSWORD (obligatoire)

Mode maquette (sans base) : DASHBOARD_SOURCE=csv lit docs/preuves_lot4.
Les indicateurs batch n'ont pas de CSV : cet onglet reste vide dans ce mode.
Par defaut (version connectee) aucune donnee fictive n'est jamais affichee.
"""
import os
from datetime import datetime
from html import escape
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import pymysql
import streamlit as st

try:
    from dotenv import load_dotenv
except ImportError:  # facultatif : les variables d'environnement suffisent
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[1]
PREUVES = ROOT / "docs" / "preuves_lot4"
if load_dotenv:
    load_dotenv(ROOT / "infra" / ".env")

MODE_CSV = os.getenv("DASHBOARD_SOURCE", "mysql").lower() == "csv"
CACHE_TTL_S = 10  # duree de vie du cache : borne le retard d'affichage d'une nouvelle ligne

# ------------------------------------------------------------------ identite visuelle
ENCRE = "#14263A"      # texte et titres
BLEU = "#2A47C9"       # bleu Majorelle : la prediction du modele
SAFRAN = "#C98A00"     # la valeur reelle observee
PALMIER = "#1B7F5C"    # gain / bon resultat
ARDOISE = "#6B7A8F"    # references, elements secondaires
TRAIT = "#D3DCD8"
GRILLE = "#E3EAE6"
PALETTE_VILLES = [BLEU, PALMIER, SAFRAN, "#B23A48", ARDOISE, "#7B4FB5"]
# ET0 faible (frais, humide) -> ET0 forte (chaud, sec, besoin d'irrigation eleve)
ECHELLE_ET0 = [[0.0, "#CFE6F2"], [0.35, "#9AD0C2"], [0.6, "#EFD58A"], [0.82, "#E0873A"], [1.0, "#A63D14"]]
FONT_TITRE = "'Bricolage Grotesque', 'Segoe UI', sans-serif"
FONT_TEXTE = "'Figtree', 'Segoe UI', sans-serif"

# Positions approximatives des 50 villes (degres), pour la carte schematique uniquement.
# Pas de fond de carte : seules les villes sont placees. Une ville absente de cette liste
# reste dans le classement mais n'apparait pas sur la carte.
COORDS = {
    "AGADIR": (30.43, -9.60), "AZILAL": (31.96, -6.57), "BENI_MELLAL": (32.34, -6.36),
    "BENSLIMANE": (33.62, -7.12), "BERKANE": (34.92, -2.32), "BERRECHID": (33.27, -7.59),
    "BOUJDOUR": (26.13, -14.48), "CASABLANCA": (33.57, -7.59), "CHICHAOUA": (31.54, -8.76),
    "CHTOUKA_AIT_BAHA": (30.08, -9.16), "DAKHLA": (23.68, -15.96), "EL_JADIDA": (33.23, -8.50),
    "ERRACHIDIA": (31.93, -4.43), "ESSAOUIRA": (31.51, -9.77), "FES": (34.03, -5.00),
    "FQUIH_BEN_SALAH": (32.50, -6.69), "GUELMIM": (28.99, -10.06), "GUERCIF": (34.23, -3.35),
    "IFRANE": (33.53, -5.11), "KELAAT_SRAGHNA": (32.05, -7.41), "KENITRA": (34.26, -6.58),
    "KHENIFRA": (32.94, -5.67), "KHOURIBGA": (32.88, -6.91), "KSAR_EL_KEBIR": (35.00, -5.90),
    "LAAYOUNE": (27.15, -13.20), "LARACHE": (35.19, -6.15), "MARRAKECH": (31.63, -8.01),
    "MEKNES": (33.89, -5.55), "MIDELT": (32.68, -4.74), "NADOR": (35.17, -2.93),
    "OUARZAZATE": (30.92, -6.89), "OUJDA": (34.68, -1.91), "RABAT": (34.02, -6.84),
    "SAFI": (32.30, -9.24), "SALE": (34.04, -6.80), "SEFROU": (33.83, -4.83),
    "SETTAT": (33.00, -7.62), "SIDI_BENNOUR": (32.65, -8.43), "SIDI_IFNI": (29.38, -10.17),
    "SIDI_KACEM": (34.22, -5.71), "SIDI_SLIMANE": (34.26, -5.92), "SMARA": (26.74, -11.67),
    "TAN_TAN": (28.44, -11.10), "TAOURIRT": (34.41, -2.90), "TAROUDANT": (30.47, -8.88),
    "TAZA": (34.21, -4.01), "TINGHIR": (31.51, -5.53), "TIZNIT": (29.70, -9.73),
    "YOUSSOUFIA": (32.25, -8.53), "ZAGORA": (30.33, -5.84),
}

st.set_page_config(page_title="AgriMaroc - ET0", page_icon="🌾", layout="wide")

CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,500;12..96,700&family=Figtree:wght@400;500;600&display=swap');

html, body, .stApp, [data-testid="stSidebar"] {{ font-family: {FONT_TEXTE}; color: {ENCRE}; }}
h1, h2, h3, [data-testid="stMetricValue"], .marque, .synthese {{
    font-family: {FONT_TITRE}; letter-spacing: -0.015em; color: {ENCRE};
}}
footer, .stDeployButton {{ visibility: hidden; }}
.block-container {{ padding-top: 2.2rem; max-width: 1400px; }}

/* titre de page */
h1 {{ font-size: 2.6rem; font-weight: 700; margin-bottom: .1rem; }}
.sous-titre {{ font-size: 1.08rem; color: {ARDOISE}; max-width: 62ch; margin: 0 0 1.4rem 0; }}

/* chiffres : sobres, sans carte ni ombre */
[data-testid="stMetric"] {{ background: transparent; padding: 0; }}
[data-testid="stMetricLabel"] p {{ color: {ARDOISE}; font-size: .92rem; font-weight: 500; }}
[data-testid="stMetricValue"] {{ font-size: 2rem; font-weight: 700; }}

/* onglets */
.stTabs [data-baseweb="tab-list"] {{ gap: 1.6rem; border-bottom: 1px solid {TRAIT}; }}
.stTabs [data-baseweb="tab"] {{ font-family: {FONT_TITRE}; font-size: 1.05rem; font-weight: 500;
    padding: .55rem 0; color: {ARDOISE}; }}
.stTabs [aria-selected="true"] {{ color: {BLEU}; font-weight: 700; }}
.stTabs [data-baseweb="tab-highlight"] {{ background-color: {BLEU}; height: 3px; }}

/* phrase de synthese de la vue d'ensemble */
.synthese {{ font-size: 1.5rem; line-height: 1.4; font-weight: 500; max-width: 46ch; margin: .4rem 0 1.2rem 0; }}
.synthese b {{ font-weight: 700; }}
.note {{ color: {ARDOISE}; font-size: .92rem; max-width: 70ch; }}

/* barre laterale */
[data-testid="stSidebar"] {{ border-right: 1px solid {TRAIT}; }}
.marque {{ font-size: 1.7rem; font-weight: 700; margin: .2rem 0 0 0; color: {BLEU}; }}
.marque-sous {{ color: {ARDOISE}; font-size: .92rem; margin-bottom: 1rem; }}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)


# ------------------------------------------------------------------ acces aux donnees
class BaseIndisponible(Exception):
    """Erreur de connexion ou de requete, avec un message lisible."""


def connecter():
    mot_de_passe = os.getenv("MYSQL_PASSWORD")
    if not mot_de_passe:
        raise BaseIndisponible(
            "La variable MYSQL_PASSWORD est absente. Renseignez-la dans infra/.env "
            "(voir infra/.env.example) puis relancez le dashboard."
        )
    try:
        return pymysql.connect(
            host=os.getenv("MYSQL_HOST", "127.0.0.1"),
            port=int(os.getenv("MYSQL_PORT", "3307")),
            user=os.getenv("MYSQL_USER", "agrimaroc"),
            password=mot_de_passe,
            database=os.getenv("MYSQL_DATABASE", "agrimaroc"),
            charset="utf8mb4",
            connect_timeout=5,
            cursorclass=pymysql.cursors.DictCursor,
        )
    except pymysql.MySQLError as e:
        if e.args and e.args[0] == 1045:
            raise BaseIndisponible(
                "MySQL refuse les identifiants : verifiez MYSQL_PASSWORD (infra/.env) "
                "et MYSQL_USER."
            ) from e
        raise BaseIndisponible(
            f"Connexion MySQL impossible ({os.getenv('MYSQL_HOST', '127.0.0.1')}:"
            f"{os.getenv('MYSQL_PORT', '3307')}). Le conteneur agrimaroc-mysql est-il demarre ? "
            f"Detail : {e}"
        ) from e


def requete(sql, params=()):
    """Requete parametree -> DataFrame (les filtres utilisateur ne sont jamais concatenes)."""
    cnx = connecter()
    try:
        with cnx.cursor() as cur:
            cur.execute(sql, params)
            lignes = cur.fetchall()
            colonnes = [d[0] for d in cur.description]
    except pymysql.MySQLError as e:
        raise BaseIndisponible(f"Erreur SQL : {e}") from e
    finally:
        cnx.close()
    return pd.DataFrame(lignes, columns=colonnes)


def _dates(df, *colonnes):
    for c in colonnes:
        if c in df.columns:
            df[c] = pd.to_datetime(df[c])
    return df


# --- sources CSV (mode maquette uniquement) ---
def _csv_predictions():
    p = pd.read_csv(PREUVES / "predictions_et0.csv", encoding="utf-8-sig")
    r = pd.read_csv(PREUVES / "comparaison_reel.csv", encoding="utf-8-sig")
    r = r[["region_id", "date_cible", "et0_reel", "erreur"]]
    return p.merge(r, on=["region_id", "date_cible"], how="left")


def _csv_metriques():
    m = pd.read_csv(PREUVES / "metriques_globales.csv", encoding="utf-8-sig")
    m.insert(0, "modele", "model_et0")
    m.insert(1, "periode", "2025-01")
    return m[["modele", "periode", "n", "mae", "rmse", "r2", "biais",
              "mae_persistance", "rmse_persistance"]]


COLONNES_PRED = ["region_id", "date", "date_cible", "et0_jour", "et0_predit_j_plus_1",
                 "modele", "pred_ts", "latence_s", "et0_reel", "erreur"]


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_villes():
    if MODE_CSV:
        return sorted(_csv_predictions()["region_id"].unique())
    df = requete(
        "SELECT region_id FROM predictions_et0 UNION "
        "SELECT region_id FROM et0_journalier UNION "
        "SELECT region_id FROM et0_mensuel UNION "
        "SELECT region_id FROM pluie_annuelle ORDER BY region_id"
    )
    return df["region_id"].tolist()


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_bornes():
    """Premiere et derniere date disponibles (predictions + ET0 journaliere)."""
    if MODE_CSV:
        d = pd.to_datetime(_csv_predictions()["date_cible"])
        return d.min().date(), d.max().date()
    df = requete(
        "SELECT MIN(d) AS dmin, MAX(d) AS dmax FROM ("
        " SELECT date_cible AS d FROM predictions_et0"
        " UNION ALL SELECT `date` FROM et0_journalier) t"
    )
    dmin, dmax = df.loc[0, "dmin"], df.loc[0, "dmax"]
    return (dmin, dmax) if dmin is not None else (None, None)


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_predictions(villes, debut, fin):
    """Predictions dont la date cible est dans [debut, fin], pour les villes donnees."""
    if MODE_CSV:
        df = _csv_predictions()
        df = df[df["region_id"].isin(villes)]
        df = df[(pd.to_datetime(df["date_cible"]) >= pd.Timestamp(debut)) &
                (pd.to_datetime(df["date_cible"]) <= pd.Timestamp(fin))]
        df = df.reindex(columns=COLONNES_PRED)
    else:
        marques = ",".join(["%s"] * len(villes))
        df = requete(
            f"SELECT {', '.join('`%s`' % c for c in COLONNES_PRED)} FROM predictions_et0 "
            f"WHERE region_id IN ({marques}) AND date_cible BETWEEN %s AND %s "
            "ORDER BY region_id, date_cible",
            (*villes, debut, fin),
        )
    return _dates(df, "date", "date_cible")


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_et0_journalier(villes, debut, fin):
    if MODE_CSV:
        return pd.DataFrame(columns=["region_id", "date", "et0_jour_mm"])
    marques = ",".join(["%s"] * len(villes))
    df = requete(
        f"SELECT region_id, `date`, et0_jour_mm FROM et0_journalier "
        f"WHERE region_id IN ({marques}) AND `date` BETWEEN %s AND %s "
        "ORDER BY region_id, `date`",
        (*villes, debut, fin),
    )
    return _dates(df, "date")


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_et0_mensuel(villes, annee_min, annee_max):
    if MODE_CSV:
        return pd.DataFrame(columns=["region_id", "year", "month", "et0_moyen"])
    marques = ",".join(["%s"] * len(villes))
    return requete(
        f"SELECT region_id, year, month, et0_moyen FROM et0_mensuel "
        f"WHERE region_id IN ({marques}) AND year BETWEEN %s AND %s "
        "ORDER BY region_id, year, month",
        (*villes, annee_min, annee_max),
    )


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_pluie(villes, annee_min, annee_max):
    if MODE_CSV:
        return pd.DataFrame(columns=["region_id", "year", "pluie_mm"])
    marques = ",".join(["%s"] * len(villes))
    return requete(
        f"SELECT region_id, year, pluie_mm FROM pluie_annuelle "
        f"WHERE region_id IN ({marques}) AND year BETWEEN %s AND %s "
        "ORDER BY region_id, year",
        (*villes, annee_min, annee_max),
    )


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def charger_metriques():
    if MODE_CSV:
        return _csv_metriques()
    return requete(
        "SELECT modele, periode, n, mae, rmse, r2, biais, mae_persistance, rmse_persistance "
        "FROM metriques_modele ORDER BY periode DESC, modele"
    )


# ------------------------------------------------------------------ utilitaires d'affichage
MOIS_FR = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
           "septembre", "octobre", "novembre", "décembre"]


def date_fr(d):
    d = pd.Timestamp(d)
    return f"{d.day}{'er' if d.day == 1 else ''} {MOIS_FR[d.month - 1]} {d.year}"


def fr(v, nd=2, unite=""):
    """Nombre au format francais (virgule decimale) ; 'n/d' si absent."""
    if v is None or pd.isna(v):
        return "n/d"
    return f"{v:.{nd}f}".replace(".", ",") + unite


def entier(v):
    return "n/d" if v is None or pd.isna(v) else f"{int(v):,}".replace(",", " ")


def nom_ville(region_id):
    return region_id.replace("_", " ").title()


def delta_pct(modele, persistance):
    """Gain relatif du modele par rapport a la persistance (positif = meilleur)."""
    if modele is None or persistance is None or pd.isna(modele) or pd.isna(persistance) or persistance == 0:
        return None
    return f"{(1 - modele / persistance) * 100:.1f} % vs persistance".replace(".", ",")


def mise_en_forme(fig, titre, y, x=None, hauteur=420):
    fig.update_layout(
        title=dict(text=titre, x=0, xanchor="left", font=dict(size=18, family=FONT_TITRE, color=ENCRE)),
        yaxis_title=y, xaxis_title=x, height=hauteur,
        margin=dict(l=10, r=10, t=62, b=10), hovermode="x unified",
        legend=dict(orientation="h", y=-0.2, x=0),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT_TEXTE, color=ENCRE, size=13),
        hoverlabel=dict(font_family=FONT_TEXTE),
    )
    fig.update_xaxes(showgrid=False, linecolor=TRAIT, tickcolor=TRAIT, ticks="outside")
    fig.update_yaxes(gridcolor=GRILLE, zeroline=False)
    return fig


def metriques_par_ville(df):
    """MAE / RMSE / biais par ville (lignes dont le reel est connu) + persistance."""
    ev = df.dropna(subset=["et0_reel"]).copy()
    if ev.empty:
        return pd.DataFrame()
    ev["err"] = ev["et0_predit_j_plus_1"] - ev["et0_reel"]
    ev["err_pers"] = ev["et0_jour"] - ev["et0_reel"]
    g = ev.groupby("region_id")
    out = pd.DataFrame({
        "n": g.size(),
        "MAE (mm/j)": g["err"].apply(lambda s: s.abs().mean()),
        "RMSE (mm/j)": g["err"].apply(lambda s: (s ** 2).mean() ** 0.5),
        "Biais (mm/j)": g["err"].mean(),
        "MAE persistance (mm/j)": g["err_pers"].apply(lambda s: s.abs().mean()),
    }).reset_index().rename(columns={"region_id": "Ville"})
    return out.sort_values("MAE (mm/j)", ascending=False).reset_index(drop=True)


# ------------------------------------------------------------------ onglet 0 : vue d'ensemble
def figure_carte(carte, ville, vmin, vmax):
    """Villes placees par longitude/latitude, coloriees par l'ET0 prevue. Pas de fond de carte."""
    col = "et0_predit_j_plus_1"
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=carte["lon"], y=carte["lat"], mode="markers", name="",
        marker=dict(size=15, color=carte[col], colorscale=ECHELLE_ET0, cmin=vmin, cmax=vmax,
                    line=dict(width=1.2, color="white"),
                    colorbar=dict(title=dict(text="mm/jour", side="right"), thickness=12,
                                  len=0.6, outlinewidth=0)),
        text=[nom_ville(r) for r in carte["region_id"]], customdata=carte[[col]],
        hovertemplate="<b>%{text}</b><br>ET₀ prévue : %{customdata[0]:.2f} mm/jour<extra></extra>",
    ))
    choisie = carte[carte["region_id"] == ville]
    if not choisie.empty:  # anneau autour de la ville selectionnee dans la barre laterale
        fig.add_trace(go.Scatter(
            x=choisie["lon"], y=choisie["lat"], mode="markers", hoverinfo="skip", showlegend=False,
            marker=dict(size=25, color="rgba(0,0,0,0)", line=dict(width=3, color=ENCRE))))
    etiquettes = pd.concat([carte.nlargest(3, col), carte.nsmallest(1, col), choisie]).drop_duplicates("region_id")
    fig.add_trace(go.Scatter(
        x=etiquettes["lon"], y=etiquettes["lat"], mode="text", hoverinfo="skip", showlegend=False,
        text=[nom_ville(r) for r in etiquettes["region_id"]], textposition="middle right",
        textfont=dict(family=FONT_TITRE, size=13, color=ENCRE)))
    fig.update_layout(
        height=640, margin=dict(l=0, r=0, t=10, b=0), hovermode="closest", showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT_TEXTE, color=ENCRE, size=13),
        xaxis=dict(visible=False, range=[carte["lon"].min() - 1.5, carte["lon"].max() + 4.5]),
        yaxis=dict(visible=False, range=[carte["lat"].min() - 1.0, carte["lat"].max() + 1.0],
                   scaleanchor="x", scaleratio=1.18),  # 1 degre de longitude est plus court a 30° N
    )
    return fig


def figure_classement(sub, vmin, vmax):
    top = sub.nlargest(10, "et0_predit_j_plus_1").iloc[::-1]
    fig = go.Figure(go.Bar(
        x=top["et0_predit_j_plus_1"], y=[nom_ville(r) for r in top["region_id"]], orientation="h",
        marker=dict(color=top["et0_predit_j_plus_1"], colorscale=ECHELLE_ET0, cmin=vmin, cmax=vmax),
        text=[fr(v, 2) for v in top["et0_predit_j_plus_1"]], textposition="outside", cliponaxis=False,
        hovertemplate="%{y} : %{x:.2f} mm/jour<extra></extra>"))
    fig.update_layout(
        title=dict(text="Les dix villes où l'eau s'évapore le plus", x=0, xanchor="left",
                   font=dict(size=17, family=FONT_TITRE, color=ENCRE)),
        height=420, margin=dict(l=10, r=40, t=56, b=10), hovermode="closest",
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT_TEXTE, color=ENCRE, size=13),
        xaxis=dict(visible=False, range=[0, top["et0_predit_j_plus_1"].max() * 1.18]),
        yaxis=dict(linecolor=TRAIT))
    return fig


def onglet_apercu(ville, debut, fin, villes):
    df = charger_predictions(tuple(villes), debut, fin)
    if df.empty:
        st.info("Aucune prédiction sur cette période : élargissez les dates dans la barre latérale.")
        return
    jours = sorted(df["date_cible"].dt.date.unique())
    if st.session_state.get("jour_apercu") not in jours:
        st.session_state.pop("jour_apercu", None)  # la plage a change : on repart du dernier jour
    if len(jours) > 1:
        jour = st.select_slider("Jour prédit", options=jours, value=jours[-1],
                                format_func=date_fr, key="jour_apercu")
    else:
        jour = jours[0]
    sub = df[df["date_cible"].dt.date == jour].dropna(subset=["et0_predit_j_plus_1"])
    if sub.empty:
        st.info("Aucune prédiction pour ce jour.")
        return

    bas, haut = sub.loc[sub["et0_predit_j_plus_1"].idxmin()], sub.loc[sub["et0_predit_j_plus_1"].idxmax()]
    moyenne = sub["et0_predit_j_plus_1"].mean()
    st.markdown(
        f"<p class='synthese'>Le <b>{date_fr(jour)}</b>, l'ET₀ prévue va de "
        f"<b>{fr(bas['et0_predit_j_plus_1'], 1)} mm</b> à {escape(nom_ville(bas['region_id']))} "
        f"à <b>{fr(haut['et0_predit_j_plus_1'], 1)} mm</b> à {escape(nom_ville(haut['region_id']))}. "
        f"Moyenne sur {len(sub)} villes : {fr(moyenne, 1)} mm.</p>", unsafe_allow_html=True)

    vmin, vmax = float(sub["et0_predit_j_plus_1"].min()), float(sub["et0_predit_j_plus_1"].max())
    if vmin == vmax:
        vmax = vmin + 0.01
    coords = pd.DataFrame([(k, *v) for k, v in COORDS.items()], columns=["region_id", "lat", "lon"])
    carte = sub.merge(coords, on="region_id", how="inner")

    g, d = st.columns([3, 2], gap="large")
    with g:
        if carte.empty:
            st.info("Aucune coordonnée connue pour ces villes : la carte n'est pas disponible.")
        else:
            st.plotly_chart(figure_carte(carte, ville, vmin, vmax), key="carte_et0")
    with d:
        st.plotly_chart(figure_classement(sub, vmin, vmax), key="classement_et0")
        st.markdown(
            "<p class='note'>L'ET₀ mesure l'eau que l'atmosphère peut prélever au sol et aux plantes en une "
            "journée. Plus elle est élevée, plus les cultures ont soif et plus le besoin d'irrigation augmente. "
            "La carte place les villes selon leurs coordonnées, sans fond de carte. "
            "Le cercle noir marque la ville choisie dans la barre latérale.</p>", unsafe_allow_html=True)


# ------------------------------------------------------------------ onglet 1 : predictions
def onglet_predictions(ville, debut, fin):
    df = charger_predictions((ville,), debut, fin)
    if df.empty:
        st.info(f"Aucune prédiction pour {nom_ville(ville)} sur cette période.")
        return
    avec_reel = df.dropna(subset=["et0_reel"])

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Prédictions", entier(len(df)))
    c2.metric("Avec ET₀ réelle connue", f"{len(avec_reel)} / {len(df)}")
    if len(avec_reel):
        err = avec_reel["et0_predit_j_plus_1"] - avec_reel["et0_reel"]
        c3.metric("Erreur moyenne (MAE)", fr(err.abs().mean(), 3, " mm/j"))
        c4.metric("Erreur type (RMSE)", fr((err ** 2).mean() ** 0.5, 3, " mm/j"))
    else:
        c3.metric("Erreur moyenne (MAE)", "n/d")
        c4.metric("Erreur type (RMSE)", "n/d")

    fig = go.Figure()
    if len(avec_reel):
        fig.add_trace(go.Scatter(x=avec_reel["date_cible"], y=avec_reel["et0_reel"], name="ET₀ réelle",
                                 mode="lines+markers", line=dict(color=SAFRAN, width=2.5, dash="dot"),
                                 marker=dict(size=6)))
        # la zone entre les deux courbes = l'ecart entre prediction et realite
        fig.add_trace(go.Scatter(x=df["date_cible"], y=df["et0_predit_j_plus_1"], name="ET₀ prédite (J+1)",
                                 mode="lines+markers", line=dict(color=BLEU, width=2.5), marker=dict(size=6),
                                 fill="tonexty", fillcolor="rgba(42,71,201,0.10)"))
        e = avec_reel.assign(ecart=(avec_reel["et0_predit_j_plus_1"] - avec_reel["et0_reel"]))
        pire = e.loc[e["ecart"].abs().idxmax()]
        fig.add_annotation(x=pire["date_cible"], y=max(pire["et0_predit_j_plus_1"], pire["et0_reel"]),
                           text=f"Plus grand écart : {fr(pire['ecart'], 2, ' mm/j')}", showarrow=True,
                           arrowhead=2, arrowcolor=ARDOISE, ax=0, ay=-42, font=dict(size=12, color=ENCRE))
    else:
        fig.add_trace(go.Scatter(x=df["date_cible"], y=df["et0_predit_j_plus_1"], name="ET₀ prédite (J+1)",
                                 mode="lines+markers", line=dict(color=BLEU, width=2.5), marker=dict(size=6)))
        st.caption("L'ET₀ réelle n'est pas encore connue pour ces dates : seule la prédiction est tracée.")
    st.plotly_chart(mise_en_forme(fig, f"ET₀ réelle et prédite à {nom_ville(ville)}", "ET₀ (mm/jour)",
                                  "Jour prédit (J+1)"), key="courbe_pred")

    if len(avec_reel):
        e = avec_reel.copy()
        e["erreur"] = e["et0_predit_j_plus_1"] - e["et0_reel"]
        fig_e = go.Figure(go.Bar(x=e["date_cible"], y=e["erreur"],
                                 marker_color=[BLEU if v > 0 else SAFRAN for v in e["erreur"]]))
        fig_e.add_hline(y=0, line_color=ARDOISE)
        st.plotly_chart(mise_en_forme(fig_e, "Erreur du jour : prédit moins réel", "mm/jour", "Jour prédit", 300),
                        key="erreur_pred")
        st.caption("Bleu : le modèle a vu trop haut (sur-estimation). Ocre : il a vu trop bas (sous-estimation).")

    with st.expander("Détail des prédictions"):
        detail = df[["region_id", "date", "date_cible", "et0_jour", "et0_predit_j_plus_1",
                     "et0_reel", "erreur", "modele", "latence_s"]].copy()
        detail["date"] = detail["date"].dt.date
        detail["date_cible"] = detail["date_cible"].dt.date
        st.dataframe(detail.sort_values("date_cible", ascending=False), hide_index=True)
    st.caption("`date` = jour observé J ; `date_cible` = jour prédit J+1. Erreur = prédit - réel.")


# ------------------------------------------------------------------ onglet 2 : batch
def onglet_batch(ville, comparaison, debut, fin, familles):
    if MODE_CSV:
        st.warning("Mode maquette (CSV) : les indicateurs batch ne sont disponibles qu'avec MySQL.")
        return
    villes = tuple(dict.fromkeys([ville, *comparaison]))
    a_min, a_max = debut.year, fin.year
    vide = True

    if "ET0 journaliere" in familles:
        df = charger_et0_journalier(villes, debut, fin)
        if not df.empty:
            vide = False
            fig = go.Figure()
            for i, (v, g) in enumerate(df.groupby("region_id")):
                fig.add_trace(go.Scatter(x=g["date"], y=g["et0_jour_mm"], name=nom_ville(v), mode="lines",
                                         line=dict(color=PALETTE_VILLES[i % len(PALETTE_VILLES)], width=1.6)))
            fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.06))
            st.plotly_chart(mise_en_forme(fig, "ET₀ journalière", "ET₀ (mm/jour)", None, 470), key="batch_jour")
            st.caption("Somme des 24 valeurs horaires de la journée complète, en mm/jour. "
                       "Le curseur sous le graphique permet de zoomer sur une période.")
        else:
            st.info("Aucune ET₀ journalière sur cette période.")

    if "ET0 mensuelle" in familles:
        df = charger_et0_mensuel(villes, a_min, a_max)
        if not df.empty:
            vide = False
            df = df.assign(mois=pd.to_datetime(dict(year=df["year"], month=df["month"], day=1)))
            fig = go.Figure()
            for i, (v, g) in enumerate(df.groupby("region_id")):
                fig.add_trace(go.Scatter(x=g["mois"], y=g["et0_moyen"], name=nom_ville(v), mode="lines+markers",
                                         line=dict(color=PALETTE_VILLES[i % len(PALETTE_VILLES)], width=2),
                                         marker=dict(size=4)))
            st.plotly_chart(mise_en_forme(fig, "ET₀ mensuelle (moyenne des valeurs horaires)",
                                          "ET₀ moyenne horaire (mm/h)", None), key="batch_mois")
            st.caption("Formule : moyenne des ET₀ horaires du mois (`AVG` sur les lignes horaires). "
                       "Ce n'est PAS un cumul mensuel en mm : ne pas l'additionner ni la lire en mm/mois.")
        else:
            st.info("Aucune ET₀ mensuelle sur cette période.")

    if "Pluie annuelle" in familles:
        df = charger_pluie(villes, a_min, a_max)
        if not df.empty:
            vide = False
            fig = go.Figure()
            for i, (v, g) in enumerate(df.groupby("region_id")):
                fig.add_trace(go.Bar(x=g["year"].astype(str), y=g["pluie_mm"], name=nom_ville(v),
                                     marker_color=PALETTE_VILLES[i % len(PALETTE_VILLES)]))
            fig.update_layout(barmode="group")
            st.plotly_chart(mise_en_forme(fig, "Précipitations annuelles", "Pluie (mm/an)", None),
                            key="batch_pluie")
            st.caption("Somme des précipitations horaires de l'année ; une année partielle donne un cumul partiel.")
        else:
            st.info("Aucune pluie annuelle sur cette période.")

    if vide and not familles:
        st.info("Sélectionnez au moins un type d'indicateur dans la barre latérale.")


# ------------------------------------------------------------------ onglet 3 : modele
def onglet_ml(villes_filtre, debut, fin):
    m = charger_metriques()
    df = charger_predictions(tuple(villes_filtre), debut, fin)

    if m.empty:
        st.info("La table metriques_modele est vide : lancez restitution/load_predictions.py.")
    else:
        choix = m.assign(cle=m["modele"] + " / " + m["periode"])
        cle = st.selectbox("Évaluation", choix["cle"].tolist(), key="eval_modele")
        r = choix[choix["cle"] == cle].iloc[0]
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Prédictions évaluées", entier(r["n"]))
        c2.metric("Erreur moyenne (MAE)", fr(r["mae"], 3, " mm/j"), delta_pct(r["mae"], r["mae_persistance"]))
        c3.metric("Erreur type (RMSE)", fr(r["rmse"], 3, " mm/j"), delta_pct(r["rmse"], r["rmse_persistance"]))
        c4.metric("R²", fr(r["r2"], 3))
        c5.metric("Biais", fr(r["biais"], 3, " mm/j"))
        st.caption("Un biais négatif signifie que le modèle sous-estime en moyenne. "
                   "Le gain est mesuré face à la persistance : prédire que l'ET₀ de demain sera celle d'aujourd'hui.")

        g1, g2 = st.columns(2, gap="large")
        with g1:
            if pd.notna(r["mae_persistance"]) and pd.notna(r["rmse_persistance"]):
                fig = go.Figure()
                fig.add_trace(go.Bar(name="Persistance", x=["MAE", "RMSE"],
                                     y=[r["mae_persistance"], r["rmse_persistance"]], marker_color=ARDOISE,
                                     text=[fr(r["mae_persistance"], 3), fr(r["rmse_persistance"], 3)],
                                     textposition="outside"))
                fig.add_trace(go.Bar(name="Modèle", x=["MAE", "RMSE"], y=[r["mae"], r["rmse"]],
                                     marker_color=BLEU, text=[fr(r["mae"], 3), fr(r["rmse"], 3)],
                                     textposition="outside"))
                fig.update_layout(barmode="group", hovermode="closest")
                fig.update_yaxes(range=[0, max(r["rmse_persistance"], r["rmse"]) * 1.25])
                st.plotly_chart(mise_en_forme(fig, "Modèle contre persistance (mm/jour)", None, None, 400),
                                key="ml_compare")
        with g2:
            ev = df.dropna(subset=["et0_reel"])
            if len(ev) > 5000:
                ev = ev.sample(5000, random_state=0)
            if not ev.empty:
                lim = [0, float(max(ev["et0_reel"].max(), ev["et0_predit_j_plus_1"].max())) * 1.05]
                fig = go.Figure()
                fig.add_trace(go.Scattergl(x=ev["et0_reel"], y=ev["et0_predit_j_plus_1"], mode="markers",
                                           marker=dict(size=6, color=BLEU, opacity=0.35), name="Ville et jour",
                                           hovertemplate="Réel : %{x:.2f}<br>Prédit : %{y:.2f}<extra></extra>"))
                fig.add_trace(go.Scatter(x=lim, y=lim, mode="lines", name="Prédiction parfaite",
                                         line=dict(color=SAFRAN, width=2, dash="dash"), hoverinfo="skip"))
                fig.update_layout(hovermode="closest")
                fig.update_xaxes(range=lim, showgrid=True, gridcolor=GRILLE)
                fig.update_yaxes(range=lim, scaleanchor="x")
                st.plotly_chart(mise_en_forme(fig, "Prédit contre réel (mm/jour)", "ET₀ prédite",
                                              "ET₀ réelle", 400), key="ml_scatter")

    if "latence_s" in df.columns and df["latence_s"].notna().any():
        lat = df["latence_s"].dropna()
        st.metric("Délai moyen d'une prédiction", fr(lat.mean(), 1, " s"))
        st.caption(f"Temps écoulé entre la dernière observation reçue dans Kafka pour la journée et la prédiction "
                   f"publiée (maximum : {fr(lat.max(), 1, ' s')}).")

    st.subheader("Erreurs par ville")
    tab = metriques_par_ville(df)
    if tab.empty:
        st.info("Pas d'ET₀ réelle disponible sur cette période : impossible de calculer les erreurs par ville.")
        return
    st.caption("Calculé en direct depuis predictions_et0 (période de la barre latérale), "
               "classé de la plus grande à la plus petite erreur.")
    config = {c: st.column_config.NumberColumn(format="%.3f")
              for c in tab.columns if c not in ("Ville", "n")}
    config["MAE (mm/j)"] = st.column_config.ProgressColumn(
        "MAE (mm/j)", format="%.3f", min_value=0.0, max_value=float(tab["MAE (mm/j)"].max()))
    st.dataframe(tab, hide_index=True, column_config=config)
    pires = tab.head(15).iloc[::-1]
    fig = go.Figure(go.Bar(x=pires["MAE (mm/j)"], y=[nom_ville(v) for v in pires["Ville"]], orientation="h",
                           marker_color=SAFRAN))
    fig.update_layout(hovermode="closest")
    st.plotly_chart(mise_en_forme(fig, "Villes les moins bien prédites (MAE)", None, "MAE (mm/jour)", 460),
                    key="ml_pires")


# ------------------------------------------------------------------ page
st.title("AgriMaroc")
st.markdown("<p class='sous-titre'>Combien d'eau l'atmosphère va-t-elle prélever demain ? "
            "Prévision de l'évapotranspiration de référence (ET₀), en millimètres par jour, ville par ville.</p>",
            unsafe_allow_html=True)
if MODE_CSV:
    st.warning("MODE MAQUETTE : données lues dans docs/preuves_lot4 (CSV), pas dans MySQL.")

try:
    toutes_villes = charger_villes()
    borne_min, borne_max = charger_bornes()
except BaseIndisponible as e:
    st.error(str(e))
    st.stop()

if not toutes_villes or borne_min is None:
    st.warning("La base est joignable mais vide. Chargez d'abord les données "
               "(restitution/load_predictions.py, load_batch.py), puis rechargez la page.")
    st.stop()

with st.sidebar:
    st.markdown("<p class='marque'>AgriMaroc</p>"
                f"<p class='marque-sous'>{len(toutes_villes)} villes suivies</p>", unsafe_allow_html=True)
    st.subheader("Filtres")
    ville = st.selectbox("Ville", toutes_villes, format_func=nom_ville,
                         index=toutes_villes.index("FES") if "FES" in toutes_villes else 0)
    comparaison = st.multiselect("Comparer avec (indicateurs batch)",
                                 [v for v in toutes_villes if v != ville], format_func=nom_ville)
    plage = st.date_input("Période", value=(borne_min, borne_max),
                          min_value=borne_min, max_value=borne_max)
    if not (isinstance(plage, (tuple, list)) and len(plage) == 2):
        st.info("Choisissez une date de fin.")
        st.stop()
    debut, fin = plage
    familles = st.multiselect("Indicateurs batch",
                              ["ET0 journaliere", "ET0 mensuelle", "Pluie annuelle"],
                              default=["ET0 journaliere", "ET0 mensuelle", "Pluie annuelle"])
    st.divider()
    auto = st.toggle("Actualisation automatique", value=True)
    periode_s = st.select_slider("Intervalle (secondes)", options=[10, 30, 60, 120], value=30,
                                 disabled=not auto)
    if st.button("Actualiser maintenant"):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("Les prévisions sont calculées par Spark à partir des flux Kafka, "
               "puis stockées dans MySQL.")


@st.fragment(run_every=periode_s if auto else None)
def zone_resultats():
    """Relit MySQL a chaque execution (cache de CACHE_TTL_S secondes au plus)."""
    try:
        tab_apercu, tab_pred, tab_batch, tab_ml = st.tabs(
            ["Vue d'ensemble", "Prédictions par ville", "Indicateurs batch", "Qualité du modèle"])
        with tab_apercu:
            onglet_apercu(ville, debut, fin, toutes_villes)
        with tab_pred:
            onglet_predictions(ville, debut, fin)
        with tab_batch:
            onglet_batch(ville, comparaison, debut, fin, familles)
        with tab_ml:
            onglet_ml(toutes_villes, debut, fin)
        st.caption(f"Dernière lecture de la base : {datetime.now():%H:%M:%S}"
                   + (f", actualisation toutes les {periode_s} s" if auto else ", actualisation manuelle"))
    except BaseIndisponible as e:
        st.error(str(e))


zone_resultats()