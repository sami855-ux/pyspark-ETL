SELECT
    CIDADE,
    DELEGACIA,
    COUNT(NUM_BO) AS incident_count,
    MIN(DATA_OCORRENCIA) AS first_incident,
    MAX(DATA_OCORRENCIA) AS last_incident
FROM {{ ref('stg_incidents') }}
GROUP BY CIDADE, DELEGACIA;
