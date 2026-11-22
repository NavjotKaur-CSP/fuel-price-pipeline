# Short commands for the fuel price pipeline. Run them from the project folder.
.PHONY: env up down status test query logs clean-all

env:        ## create .env with fresh passwords (first run on a new machine)
	python3 scripts/make_env.py

up:         ## build and start all services
	docker compose up -d --build

down:       ## stop all services (data is kept)
	docker compose down

status:     ## show all containers and their health
	docker compose ps

test:       ## run the unit tests for the cleaning and ranking rules
	docker compose exec airflow-scheduler python -m unittest discover -s /opt/pipeline/tests -v

query:      ## example: brand ranking for Super E5 in Q3 2022 (read-only ML user)
	docker compose exec warehouse psql -U ml_reader -d fuel -c "SELECT brand_group, avg_price, price_rank, stations FROM mart.brand_quarterly WHERE snapshot_id='2022Q3' AND fuel='e5' ORDER BY price_rank NULLS LAST;"

logs:       ## follow the scheduler log (Spark jobs run here)
	docker compose logs -f airflow-scheduler

clean-all:  ## stop everything and DELETE all data volumes
	docker compose down -v
