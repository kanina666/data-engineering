# ДЗ №7. Потоковая обработка больших данных

Команды выполняются в PowerShell из корня репозитория. Нужны Docker с Linux-контейнерами и доступом к NVIDIA GPU, Python 3.11 и исходный `it_vacancies_2024.csv` из ДЗ №2.

```powershell
$env:HW7_DATASET = (Resolve-Path ../eng_dan/it_vacancies_2024.csv).Path
$env:COMPOSE_PROJECT_NAME = 'hw7-lab'
python hw7/scripts/run.py prepare
python hw7/scripts/run.py experiment
python hw7/scripts/run.py stream
```

Для работы с существующим томом ДЗ №6 задайте его имя в `HW7_CATALOG` перед запуском. По умолчанию каталог ДЗ №6 распаковывается из архива в том `hw7-catalog`.

[Ответы из Iceberg](results/answers.csv)
