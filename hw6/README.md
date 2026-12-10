# ДЗ №6. Пакетная обработка больших данных

Команды выполняются в PowerShell из корня репозитория. Нужны Docker с Linux-контейнерами, Python 3.11 и исходный `it_vacancies_2024.csv` из ДЗ №2.

## Расчёт

```powershell
docker build -t hw6-lakehouse hw6
$dataset = (Resolve-Path ../eng_dan/it_vacancies_2024.csv).Path
python hw6/scripts/reference.py --dataset $dataset --output hw6/work/reference
$reference = (Resolve-Path hw6/work/reference).Path
$outDir = (New-Item -ItemType Directory -Force hw6/work/run).FullName
$volume = 'hw6-run'
docker volume create $volume

docker run --rm `
  --mount "type=volume,source=$volume,target=/lake" `
  --mount "type=bind,source=$outDir,target=/results" `
  --mount "type=bind,source=$dataset,target=/input/it_vacancies_2024.csv,readonly" `
  --mount "type=bind,source=$reference,target=/reference,readonly" `
  hw6-lakehouse build --dataset /input/it_vacancies_2024.csv `
  --reference /reference --output /results `
  --archive /results/lakehouse-silver-gold.zip --as-of 2026-12-10
```

Для повторного расчёта задайте новые имена тома и каталога вывода.

[Архив с каталогом SQLite и таблицами Silver и Gold](results/lakehouse-silver-gold.zip).
