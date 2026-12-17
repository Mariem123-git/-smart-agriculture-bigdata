# Restitution : MySQL 8.4

Depuis la racine du depot : copier `infra/.env.example` vers `infra/.env`, definir `MYSQL_PASSWORD`, puis :

```
docker compose --env-file infra/.env -f infra/docker-compose.yml up -d mysql
docker cp restitution/sql/schema.sql agrimaroc-mysql:/tmp/schema.sql
docker cp restitution/sql/schema_predictions.sql agrimaroc-mysql:/tmp/schema_predictions.sql
docker exec agrimaroc-mysql sh -c 'MYSQL_PWD=$MYSQL_PASSWORD mysql -u agrimaroc agrimaroc < /tmp/schema.sql'
docker exec agrimaroc-mysql sh -c 'MYSQL_PWD=$MYSQL_PASSWORD mysql -u agrimaroc agrimaroc < /tmp/schema_predictions.sql'
```

Connexion : `localhost:3307` depuis le PC, `mysql:3306` depuis Docker. Base et utilisateur : `agrimaroc`.
