
SELECT
    emetteur_id,
    operateur,
    departement,
    statut,
    date_activation
FROM {{ ref('stg_emetteurs_5g') }}
WHERE est_operationnel = 1
  AND date_activation IS NULL
