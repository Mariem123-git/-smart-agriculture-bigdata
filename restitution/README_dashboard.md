# Restitution - dashboard Streamlit (membre D)

Tableau de bord AgriMaroc lu directement dans MySQL 8.4 (base `agrimaroc`).

## Prerequis
- MySQL demarre (service `mysql` de `infra/docker-compose.yml`), tables chargees par B (`load_batch.py`) et C (`load_predictions.py`).
- `infra/.env` contenant `MYSQL_PASSWORD=...` (jamais commite).

## Lancement (depuis la racine du depot)
```bash
git pull
python -m pip install -r restitution/requirements.txt
python -m streamlit run restitution/dashboard.py
```
Le dashboard s'ouvre sur http://localhost:8501.

| Variable | Defaut |
|---|---|
| MYSQL_HOST | 127.0.0.1 (depuis Docker : `mysql`) |
| MYSQL_PORT | 3307 (depuis Docker : 3306) |
| MYSQL_USER / MYSQL_DATABASE | agrimaroc |
| MYSQL_PASSWORD | obligatoire |
| DASHBOARD_SOURCE | `mysql` ; `csv` = maquette sur docs/preuves_lot4 (sans batch) |

## Contenu
- **Predictions** : ET0 predite J+1 vs ET0 reelle (si connue), erreur signee (predit - reel), detail.
- **Indicateurs batch** : ET0 journaliere (mm/jour), ET0 mensuelle (moyenne horaire en mm/h, **pas un cumul mensuel**), pluie annuelle (mm/an).
- **Performance ML** : MAE, RMSE, R², biais vs persistance (table `metriques_modele`) et erreurs par ville (calculees depuis `predictions_et0`).
- Filtres : ville, villes de comparaison, periode, types d'indicateurs.

## Actualisation automatique
Une zone `st.fragment` relit MySQL toutes les 10 a 120 s (reglable, desactivable ; bouton « Actualiser maintenant »). Le dashboard ne cree pas de donnees : une nouvelle ligne apparait apres insertion en base par les loaders B/C (cache de 10 s au plus).
