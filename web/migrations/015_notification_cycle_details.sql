-- О5.4. Доповнення історії сповіщень ідентифікаторами циклу та машини.

UPDATE notification AS n
SET payload = n.payload || jsonb_build_object(
    'cycle_id', c.id::text,
    'machine_id', c.machine_id::text
)
FROM operation AS o
JOIN cycle AS c ON c.id = o.cycle_id
WHERE n.operation_id = o.id
  AND (
      n.payload->>'cycle_id' IS NULL
      OR n.payload->>'machine_id' IS NULL
  );