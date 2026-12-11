"""Crée (ou recrée) le dashboard « Consommation électrique » par l'API REST de Superset.

À lancer dans le conteneur, qui a déjà les identifiants dans son environnement :
    docker compose exec -T superset python - < superset/creer_dashboard.py
Relançable : la connexion et les datasets sont mis à jour, les graphiques et le dashboard recréés.
Import d'un export (zip copié dans le conteneur) :
    docker compose exec -T superset python - importer /tmp/dashboard.zip < superset/creer_dashboard.py
"""
import json
import os
import sys
import zipfile

import requests

URL = os.getenv("SUPERSET_URL", "http://localhost:8088")
TITRE = "Consommation électrique"
BASE = "conso"
URI = (f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
       f"@postgres:5432/conso")

# Même couleur pour un même profil sur tous les graphiques
COULEURS = {"Nuit": "#b45309", "Matin tôt": "#7c3aed", "Journée": "#2e7d32", "Soir": "#1f4e79",
            "Réel": "#1f2937", "Prévu (GBT)": "#2563eb", "Référence J-7": "#9ca3af"}

NOM_PROFIL = ("CASE p.profil WHEN 0 THEN 'Nuit' WHEN 1 THEN 'Matin tôt' "
              "WHEN 2 THEN 'Journée' WHEN 3 THEN 'Soir' END")
VIRTUELS = {
    # Un foyer par ligne : profil nommé, quartier, conso moyenne par jour et tercile de cette conso
    "v_profils_foyers": f"""
WITH conso AS (
  SELECT household_id, MIN(quartier) AS quartier, AVG(conso_kwh) AS kwh_jour
  FROM gold_conso_foyer_jour GROUP BY household_id
), f AS (
  SELECT p.household_id, p.profil, {NOM_PROFIL} AS profil_nom, c.quartier, c.kwh_jour,
         NTILE(3) OVER (ORDER BY c.kwh_jour) AS tercile
  FROM profils_foyers p JOIN conso c USING (household_id)
)
SELECT household_id, profil, profil_nom, quartier, kwh_jour,
       CASE tercile WHEN 1 THEN '1. Faible' WHEN 2 THEN '2. Moyenne' ELSE '3. Forte' END AS niveau_conso
FROM f""",
    "v_profils_courbes": f"""
SELECT p.profil, {NOM_PROFIL} AS profil_nom, p.heure, p.kwh_moyen
FROM profils_courbes p""",
    # Dernière valeur de chaque métrique (la table garde l'historique des calculs)
    "v_metriques_dernieres": """
SELECT DISTINCT ON (modele, metrique) modele, metrique, valeur, date_calcul
FROM metriques_modeles
ORDER BY modele, metrique, date_calcul DESC""",
    # Prévision du lendemain du dernier jour connu (conso réelle encore inconnue)
    "v_prevision_lendemain": f"""
SELECT v.household_id, v.date, v.conso_prevue, v.conso_reference, q.quartier, {NOM_PROFIL} AS profil_nom
FROM previsions_conso v
LEFT JOIN (SELECT household_id, MIN(quartier) AS quartier FROM gold_conso_foyer_jour GROUP BY household_id) q
  USING (household_id)
LEFT JOIN profils_foyers p USING (household_id)
WHERE v.conso_reelle IS NULL""",
}
TABLES = ["gold_conso_foyer_jour", "profils_foyers", "profils_courbes", "previsions_conso", "metriques_modeles"]


def metrique(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def filtre(sql):
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


class Api:
    def __init__(self):
        self.s = requests.Session()
        r = self.s.post(f"{URL}/api/v1/security/login", json={
            "username": os.environ["SUPERSET_ADMIN_USER"], "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        self.s.headers["X-CSRFToken"] = self.get("/api/v1/security/csrf_token/")["result"]
        self.s.headers["Referer"] = URL

    def appel(self, methode, chemin, **kw):
        r = self.s.request(methode, f"{URL}{chemin}", **kw)
        if r.status_code >= 400:
            sys.exit(f"ERREUR {methode} {chemin} : {r.status_code} {r.text[:500]}")
        return r.json() if r.content else {}

    def get(self, chemin, **kw):
        return self.appel("GET", chemin, **kw)

    def chercher(self, ressource, colonne, valeur):
        q = json.dumps({"filters": [{"col": colonne, "opr": "eq", "value": valeur}], "page_size": 100})
        return self.get(f"/api/v1/{ressource}/", params={"q": q})["result"]


def base(api):
    trouve = api.chercher("database", "database_name", BASE)
    corps = {"database_name": BASE, "sqlalchemy_uri": URI, "expose_in_sqllab": True}
    if trouve:
        api.appel("PUT", f"/api/v1/database/{trouve[0]['id']}", json=corps)
        return trouve[0]["id"]
    return api.appel("POST", "/api/v1/database/", json=corps)["id"]


def datasets(api, id_base):
    ids = {}
    for nom in TABLES + list(VIRTUELS):
        trouve = [d for d in api.chercher("dataset", "table_name", nom) if d["database"]["id"] == id_base]
        corps = {"database": id_base, "schema": "public", "table_name": nom}
        if nom in VIRTUELS:
            corps["sql"] = VIRTUELS[nom].strip()
        if trouve:
            ids[nom] = trouve[0]["id"]
            if nom in VIRTUELS:
                api.appel("PUT", f"/api/v1/dataset/{ids[nom]}", json={"sql": corps["sql"]})
            api.appel("PUT", f"/api/v1/dataset/{ids[nom]}/refresh")
        else:
            ids[nom] = api.appel("POST", "/api/v1/dataset/", json=corps)["id"]
    return ids


def serie(viz, x, metriques, groupby=(), titre_x="", titre_y="", **extra):
    p = {"viz_type": viz, "x_axis": x, "metrics": metriques, "groupby": list(groupby), "adhoc_filters": [],
         "time_range": "No filter", "row_limit": 10000, "color_scheme": "supersetColors",
         "show_legend": True, "legendType": "scroll", "legendOrientation": "top", "rich_tooltip": True,
         "x_axis_title": titre_x, "x_axis_title_margin": 30, "y_axis_title": titre_y,
         "y_axis_title_margin": 50, "y_axis_title_position": "Left", "y_axis_format": "SMART_NUMBER",
         "truncateYAxis": False, "zoomable": False, "markerEnabled": False}
    if x == "date":
        p.update(time_grain_sqla="P1D", x_axis_time_format="%d/%m/%Y")
    p.update(extra)
    return p


def requete(p):
    """Requête équivalente au graphique, gardée avec lui pour que son endpoint /data réponde."""
    q = {"filters": [], "extras": {}, "orderby": [], "row_limit": p.get("row_limit", 10000)}
    wheres = [f["sqlExpression"] for f in p.get("adhoc_filters", [])]
    if wheres:
        q["extras"]["where"] = " AND ".join(f"({w})" for w in wheres)
    v = p["viz_type"]
    if v.startswith("echarts_timeseries"):
        x = p["x_axis"]
        axe = ({"columnType": "BASE_AXIS", "sqlExpression": x, "label": x, "expressionType": "SQL",
                "timeGrain": "P1D"} if x == "date" else x)
        q.update(columns=[axe] + p["groupby"], metrics=p["metrics"], orderby=[[x, True]] if x != "date" else [])
    elif v == "big_number_total":
        q.update(columns=[], metrics=[p["metric"]])
    elif v == "pivot_table_v2":
        q.update(columns=p["groupbyRows"] + p["groupbyColumns"], metrics=p["metrics"])
    elif v == "table":
        q.update(columns=p["all_columns"], metrics=[],
                 orderby=[json.loads(o) for o in p.get("order_by_cols", [])])
    return q


def graphiques(ids):
    g = "gold_conso_foyer_jour"
    pf, pc, prev = "v_profils_foyers", "v_profils_courbes", "previsions_conso"
    nb = metrique("COUNT(*)", "Nombre de foyers")
    return {
        # Page 1
        "conso_jour": ("Consommation totale par jour", g, serie(
            "echarts_timeseries_line", "date", [metrique("SUM(conso_kwh)", "Consommation totale (kWh)")],
            titre_x="Jour", titre_y="kWh", show_legend=False),
            "Somme de la consommation des foyers, du 01/10 au 31/12/2012."),
        "nb_foyers": ("Nombre de foyers", g, {
            "viz_type": "big_number_total", "metric": metrique("COUNT(DISTINCT household_id)", "Foyers"),
            "adhoc_filters": [], "time_range": "No filter", "subheader": "foyers suivis", "y_axis_format": ",d"},
            "Foyers présents dans la couche Gold."),
        "kwh_total": ("Consommation totale (kWh)", g, {
            "viz_type": "big_number_total", "metric": metrique("SUM(conso_kwh)", "kWh"),
            "adhoc_filters": [], "time_range": "No filter", "subheader": "kWh sur la période",
            "y_axis_format": ",.0f"},
            "Somme de la consommation de tous les foyers sur la période."),
        "conso_quartier": ("Consommation moyenne par foyer et par jour, par quartier", g, serie(
            "echarts_timeseries_bar", "quartier", [metrique("AVG(conso_kwh)", "kWh par foyer et par jour")],
            titre_x="Quartier (groupe Acorn)", titre_y="kWh / jour", show_value=True, show_legend=False),
            "Moyenne des consommations journalières des foyers de chaque quartier."),
        "pic_quartier": ("Pic de demi-heure moyen par quartier", g, serie(
            "echarts_timeseries_bar", "quartier", [metrique("AVG(pic_demi_heure)", "Pic moyen (kWh)")],
            titre_x="Quartier (groupe Acorn)", titre_y="kWh en 30 min", show_value=True, show_legend=False),
            "Moyenne, sur les foyers et les jours, du plus fort relevé d'une demi-heure de la journée."),
        # Page 2
        "foyers_profil": ("Nombre de foyers par profil", pf, serie(
            "echarts_timeseries_bar", "profil", [nb], ["profil_nom"], titre_x="Profil",
            titre_y="Foyers", stack="Stack", show_value=True),
            "Profils 0 (4 foyers) et 1 (1 foyer) : trop petits pour une conclusion générale."),
        "courbes_profil": ("Courbe type sur 24 h de chaque profil", pc, serie(
            "echarts_timeseries_line", "heure", [metrique("MAX(kwh_moyen)", "kWh moyen par demi-heure")],
            ["profil_nom"], titre_x="Heure de la journée", titre_y="kWh par demi-heure"),
            "Formes compatibles avec un usage de nuit (heures creuses), un appareil programmé tôt le matin, "
            "une présence en journée ou une consommation surtout le soir. Ce sont des hypothèses, pas des causes mesurées."),
        "quartier_profil": ("Répartition des profils dans chaque quartier (%)", pf, {
            "viz_type": "pivot_table_v2", "groupbyRows": ["quartier"], "groupbyColumns": ["profil_nom"],
            "metrics": [nb], "aggregateFunction": "Sum as Fraction of Rows", "valueFormat": ".1%",
            "rowTotals": True, "colTotals": True, "metricsLayout": "COLUMNS", "adhoc_filters": [],
            "time_range": "No filter", "row_limit": 10000, "order_desc": True},
            "Part des foyers de chaque quartier dans chaque profil (chaque ligne fait 100 %)."),
        "niveau_conso": ("Foyers par niveau de consommation", pf, serie(
            "echarts_timeseries_bar", "niveau_conso", [nb], ["profil_nom"],
            titre_x="Niveau (terciles de la consommation moyenne par jour)", titre_y="Foyers", stack="Stack"),
            "Foyers répartis en trois groupes égaux selon leur consommation moyenne par jour."),
        # Page 3
        "reel_prevu": ("Réel, prévu et référence J-7 (moyenne par foyer)", prev, serie(
            "echarts_timeseries_line", "date", [
                metrique("AVG(conso_reelle)", "Réel"), metrique("AVG(conso_prevue)", "Prévu (GBT)"),
                metrique("AVG(conso_reference)", "Référence J-7")],
            titre_x="Jour", titre_y="kWh par foyer", markerEnabled=True),
            "Jours de test et lendemain du dernier jour connu (sans valeur réelle)."),
        "erreurs": ("Erreurs du dernier calcul (kWh)", "v_metriques_dernieres", {
            "viz_type": "pivot_table_v2", "groupbyRows": ["modele"], "groupbyColumns": ["metrique"],
            "metrics": [metrique("MAX(valeur)", "Valeur")], "aggregateFunction": "Sum", "valueFormat": ",.3f",
            "rowTotals": False, "colTotals": False, "metricsLayout": "COLUMNS", "time_range": "No filter",
            "adhoc_filters": [filtre("metrique IN ('rmse', 'mae')")], "row_limit": 100},
            "RMSE et MAE sur les jours de test : plus c'est bas, mieux c'est."),
        "lendemain": ("Prévision du lendemain par foyer", "v_prevision_lendemain", {
            "viz_type": "table", "query_mode": "raw",
            "all_columns": ["date", "household_id", "quartier", "profil_nom", "conso_prevue", "conso_reference"],
            "order_by_cols": [json.dumps(["conso_prevue", False])], "row_limit": 1000,
            "adhoc_filters": [], "time_range": "No filter", "table_timestamp_format": "%d/%m/%Y",
            "column_config": {"conso_prevue": {"d3NumberFormat": ",.2f"},
                              "conso_reference": {"d3NumberFormat": ",.2f"}}},
            "Consommation prévue par le GBT pour le jour suivant le dernier jour connu, et référence J-7."),
    }


DISPOSITION = [
    ("Vue globale", [[("nb_foyers", 3, 30), ("kwh_total", 3, 30), ("conso_jour", 6, 60)],
                     [("conso_quartier", 6, 55), ("pic_quartier", 6, 55)]]),
    ("Profils", [[("courbes_profil", 8, 60), ("foyers_profil", 4, 60)],
                 [("quartier_profil", 6, 50), ("niveau_conso", 6, 50)]]),
    ("Prévisions", [[("reel_prevu", 8, 60), ("erreurs", 4, 60)],
                    [("lendemain", 12, 70)]]),
]
AVERTISSEMENT = ("**À lire avant d'interpréter.** Les profils Nuit (4 foyers) et Matin tôt (1 foyer) décrivent "
                 "des cas isolés. Le choix de 4 profils est serré (silhouette 0,339 contre 0,331 pour 3). "
                 "Les noms décrivent la forme des courbes, pas une cause mesurée.")


def disposition(ids_graphiques, noms):
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS-pages"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": TITRE}},
           "TABS-pages": {"type": "TABS", "id": "TABS-pages", "children": [], "parents": ["ROOT_ID"], "meta": {}}}
    for t, (titre, lignes) in enumerate(DISPOSITION):
        tab = f"TAB-{t}"
        pos["TABS-pages"]["children"].append(tab)
        pos[tab] = {"type": "TAB", "id": tab, "children": [], "meta": {"text": titre},
                    "parents": ["ROOT_ID", "TABS-pages"]}
        if titre == "Profils":
            lignes = [[("__md__", 12, 12)]] + lignes
        for l, ligne in enumerate(lignes):
            row = f"ROW-{t}-{l}"
            pos[tab]["children"].append(row)
            parents = ["ROOT_ID", "TABS-pages", tab, row]
            pos[row] = {"type": "ROW", "id": row, "children": [], "parents": parents[:-1],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for cle, largeur, hauteur in ligne:
                if cle == "__md__":
                    el = f"MARKDOWN-{t}"
                    pos[el] = {"type": "MARKDOWN", "id": el, "children": [], "parents": parents,
                               "meta": {"code": AVERTISSEMENT, "width": largeur, "height": hauteur}}
                else:
                    el = f"CHART-{cle}"
                    pos[el] = {"type": "CHART", "id": el, "children": [], "parents": parents,
                               "meta": {"chartId": ids_graphiques[cle], "width": largeur, "height": hauteur,
                                        "sliceName": noms[cle]}}
                pos[row]["children"].append(el)
    return pos


def importer(chemin):
    """Importe un export zip ; le mot de passe de la base, masqué dans l'export, vient de l'environnement."""
    api = Api()
    with zipfile.ZipFile(chemin) as z:
        bases = [n.split("/", 1)[1] for n in z.namelist() if "/databases/" in n]
    with open(chemin, "rb") as f:
        api.appel("POST", "/api/v1/dashboard/import/", files={"formData": ("dashboard.zip", f, "application/zip")},
                  data={"passwords": json.dumps({b: os.environ["POSTGRES_PASSWORD"] for b in bases}),
                        "overwrite": "true"})
    print(f"Import OK : {chemin}")


def main():
    if len(sys.argv) > 2 and sys.argv[1] == "importer":
        return importer(sys.argv[2])
    api = Api()
    id_base = base(api)
    ids_ds = datasets(api, id_base)

    # Dashboard et graphiques recréés à chaque lancement
    for d in api.chercher("dashboard", "dashboard_title", TITRE):
        for c in api.get(f"/api/v1/dashboard/{d['id']}/charts")["result"]:
            api.appel("DELETE", f"/api/v1/chart/{c['id']}")
        api.appel("DELETE", f"/api/v1/dashboard/{d['id']}")
    id_dash = api.appel("POST", "/api/v1/dashboard/", json={
        "dashboard_title": TITRE, "slug": "consommation-electrique", "published": True})["id"]

    ids_g, noms = {}, {}
    for cle, (nom, ds, params, description) in graphiques(ids_ds).items():
        params = dict(params, datasource=f"{ids_ds[ds]}__table")
        contexte = {"datasource": {"id": ids_ds[ds], "type": "table"}, "force": False,
                    "queries": [requete(params)], "form_data": params,
                    "result_format": "json", "result_type": "full"}
        ids_g[cle] = api.appel("POST", "/api/v1/chart/", json={
            "slice_name": nom, "viz_type": params["viz_type"], "datasource_id": ids_ds[ds],
            "datasource_type": "table", "params": json.dumps(params), "query_context": json.dumps(contexte),
            "description": description, "dashboards": [id_dash]})["id"]
        noms[cle] = nom

    meta = {"label_colors": COULEURS, "shared_label_colors": COULEURS, "color_scheme": "supersetColors",
            "refresh_frequency": 0, "timed_refresh_immune_slices": [], "expanded_slices": {},
            "cross_filters_enabled": False}
    api.appel("PUT", f"/api/v1/dashboard/{id_dash}", json={
        "position_json": json.dumps(disposition(ids_g, noms)), "json_metadata": json.dumps(meta)})
    print(json.dumps({"dashboard": id_dash, "base": id_base, "datasets": ids_ds, "graphiques": ids_g}))


if __name__ == "__main__":
    main()
