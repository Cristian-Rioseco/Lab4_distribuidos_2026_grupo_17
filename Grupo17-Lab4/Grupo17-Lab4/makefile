.PHONY: docker-VM1 down-VM1 docker-VM2 down-VM2 docker-VM3 down-VM3 docker-VM4 down-VM4 docker-local down-local

docker-VM1:
	docker compose -f docker-compose-mv1.yml up --build -d

down-VM1:
	docker compose -f docker-compose-mv1.yml down

docker-VM2:
	docker compose -f docker-compose-mv2.yml up --build -d

down-VM2:
	docker compose -f docker-compose-mv2.yml down

docker-VM3:
	docker compose -f docker-compose-mv3.yml up --build -d

down-VM3:
	docker compose -f docker-compose-mv3.yml down

docker-VM4:
	docker compose -f docker-compose-mv4.yml up --build -d

down-VM4:
	docker compose -f docker-compose-mv4.yml down

docker-local:
	docker compose -f docker-compose-local.yml up --build -d

down-local:
	docker compose -f docker-compose-local.yml down