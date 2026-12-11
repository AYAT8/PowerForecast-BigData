# Dashboard Superset

## Accès

http://localhost:8088, avec `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` du `.env`.
Dashboard : **Consommation électrique** (`/superset/dashboard/consommation-electrique/`).

Superset lit la base PostgreSQL `conso`, remplie par les jobs Spark (lancer le DAG Airflow au moins une fois).

## Contenu

| Onglet | Graphiques | Source |
|---|---|---|
| Vue globale | nombre de foyers, kWh total, consommation totale par jour, consommation moyenne par foyer et par jour par quartier, pic de demi-heure moyen par quartier | `gold_conso_foyer_jour` |
| Profils | courbe type sur 24 h de chaque profil, foyers par profil, répartition des profils par quartier (%), foyers par niveau de consommation | `v_profils_courbes`, `v_profils_foyers` |
| Prévisions | réel / prévu / référence J-7 par jour, RMSE et MAE du dernier calcul, prévision du lendemain par foyer | `previsions_conso`, `v_metriques_dernieres`, `v_prevision_lendemain` |

Les datasets `v_…` sont des requêtes SQL (datasets virtuels) : noms des profils (0 Nuit, 1 Matin tôt, 2 Journée,
3 Soir), quartier de chaque foyer, terciles de consommation, dernière valeur de chaque métrique. Un même profil
garde la même couleur sur tous les graphiques.

## Recréer le dashboard

```bash
docker compose exec -T superset python - < superset/creer_dashboard.py
```

Le script utilise l'API REST et les identifiants de l'environnement du conteneur (aucun mot de passe dans le fichier).
Il peut être relancé : la connexion `conso` et les datasets sont mis à jour, les graphiques et le dashboard recréés.

## Réimporter l'export

`dashboard_consommation.zip` contient le dashboard, ses graphiques, ses datasets et la connexion `conso`.
Le mot de passe de la base n'y figure pas (`XXXXXXXXXX`) : il faut le fournir à l'import.

- Interface : **Dashboards → Import**, choisir le zip, saisir le mot de passe PostgreSQL (`POSTGRES_PASSWORD` du `.env`).
- Ligne de commande (le mot de passe est lu dans `POSTGRES_PASSWORD`, dans l'environnement du conteneur) :

```bash
docker compose cp superset/dashboard_consommation.zip superset:/tmp/dashboard.zip
docker compose exec -T superset python - importer /tmp/dashboard.zip < superset/creer_dashboard.py
```

`superset import-dashboards` ne convient pas sur un Superset neuf : il ne permet pas de fournir le mot de passe masqué.
L'export ne garde que les datasets utilisés par les graphiques (6 sur 9) ; `creer_dashboard.py` recrée les 9.
