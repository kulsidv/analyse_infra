как собрать:
1. обрать postgres, minio, clickhouse
    docker compose up -d postgres minio clickhouse

2. создаем БД для prefect (он там хранит свою инфу)
    docker exec dwh_postgres psql -U postgres -c "CREATE DATABASE prefect;"

3. запускаем prefect-server и проверяем его здоровье (может понадобиться какое-то время на запуск,
   можно в логах смотреть)
    docker compose up -d prefect-server
    docker inspect dwh_prefect_server --format='{{.State.Health.Status}}'

4. когда prefect-server здоров, можно запускать prefect-cli (запускать с vpn/прокси)
    docker compose up -d prefect-cli

5. по адресу http://loacalhost:9001/ можно посмотреть все ли перенеслось в minio и
   по http://127.0.0.1:4200/api проверить доступность prefect-server

! В Clickhouse БД TMP не создается автоматически (она будет дефолтной при подключении, но ее еще нет)