SELECT snapshot_id, parent_id, operation
FROM lake.vacancies.gold.snapshots
ORDER BY committed_at, snapshot_id;

SELECT name, type, snapshot_id
FROM lake.vacancies.gold.refs
ORDER BY name;

SELECT 'hw3' AS version, stack_size, count(*) AS stacks, count(median_salary) AS medians
FROM lake.vacancies.gold VERSION AS OF 'hw3'
GROUP BY stack_size
UNION ALL
SELECT 'current', stack_size, count(*), count(median_salary)
FROM lake.vacancies.gold
GROUP BY stack_size
ORDER BY version, stack_size;

WITH old AS (SELECT * FROM lake.vacancies.gold VERSION AS OF 'hw3'),
ranked AS (
    SELECT c.stack_size, c.skills, c.vacancies, c.n_salary,
           h.median_salary AS hw3_median, c.median_salary AS current_median,
           row_number() OVER (PARTITION BY c.stack_size ORDER BY c.vacancies DESC, c.skills) AS pos
    FROM lake.vacancies.gold c
    JOIN old h ON c.stack_size = h.stack_size AND c.skills = h.skills
    WHERE h.median_salary IS NULL AND c.median_salary IS NOT NULL
)
SELECT stack_size, skills, vacancies, n_salary, hw3_median, current_median
FROM ranked
WHERE pos <= 3
ORDER BY stack_size, pos;
