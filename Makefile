.PHONY: build test run up down fmt

build:
	dotnet build -c Release

test:
	dotnet test

fmt:
	dotnet format

up:
	docker compose up --build -d

down:
	docker compose down -v
