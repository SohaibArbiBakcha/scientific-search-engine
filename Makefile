# Sous Windows sans make : utiliser scripts/up.ps1 et scripts/check.ps1
up:
	powershell -ExecutionPolicy Bypass -File scripts/up.ps1
check:
	powershell -ExecutionPolicy Bypass -File scripts/check.ps1
down:
	docker compose down
reset:
	docker compose down -v
setup:
	powershell -ExecutionPolicy Bypass -File scripts/setup.ps1
run:
	.venv/Scripts/python.exe -m uvicorn src.api.main:app --port 8000
