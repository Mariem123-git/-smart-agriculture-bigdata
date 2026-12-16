# Restitution - predictions et metriques (membre C)

## MySQL pour tester (en attendant le service du membre A)

```bash
docker run -d --name agrimaroc-mysql -p 3307:3306 \
  -e MYSQL_DATABASE=agrimaroc -e MYSQL_USER=agrimaroc \
  -e MYSQL_PASSWORD=choisir_un_mot_de_passe -e MYSQL_RANDOM_ROOT_PASSWORD=yes \
  mysql:8.4
```

Attendre environ 30 secondes, puis mettre `MYSQL_PASSWORD=...` dans `infra/.env` (jamais commite).

## Service a ajouter dans infra/docker-compose.yml (membre A)

```yaml
  mysql:
    image: mysql:8.4
    container_name: agrimaroc-mysql
    environment:
      MYSQL_DATABASE: agrimaroc
      MYSQL_USER: agrimaroc
      MYSQL_PASSWORD: ${MYSQL_PASSWORD}
      MYSQL_RANDOM_ROOT_PASSWORD: "yes"
    ports:
      - "3307:3306"
    volumes:
      - mysql_data:/var/lib/mysql
    networks:
      - bigdata-net
    restart: unless-stopped
```

Ajouter aussi `mysql_data:` dans la section `volumes:`.

## Lancement (depuis la racine du depot)

```bash
python -m pip install -r restitution/requirements.txt
python restitution/load_predictions.py                              # CSV : 1550 lignes
python restitution/load_predictions.py --source hdfs --watch 30     # snapshots du lot 4
docker exec -i agrimaroc-mysql mysql -u agrimaroc -p agrimaroc < restitution/sql/verification_predictions.sql
```

Sous PowerShell, remplacer la derniere commande par :
`Get-Content restitution/sql/verification_predictions.sql | docker exec -i agrimaroc-mysql mysql -u agrimaroc -pVOTRE_MOT_DE_PASSE agrimaroc`

| Variable | Defaut |
|---|---|
| MYSQL_HOST | 127.0.0.1 |
| MYSQL_PORT | 3307 |
| MYSQL_USER / MYSQL_DATABASE | agrimaroc |
| MYSQL_PASSWORD | obligatoire |
