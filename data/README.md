# Données
Seul `echantillon.csv` (quelques lignes, pour montrer le format) est versionné dans Git. Les jeux complets restent sur vos machines.

Pour la démo, générer `data/dataset_sample.csv` (non versionné, environ 38 Mo) après avoir placé dans `data/`
le dossier `Small LCL Data/` et le fichier `informations_households.csv` :

```bash
python scripts/make_sample.py --n 200 --seed 42
```

Format imposé : voir `docs/contrat_de_donnees.md`.
