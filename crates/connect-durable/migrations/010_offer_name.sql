-- A retained native offer owns one public name across dispatch, release
-- and restart. Retry by the same logical operation still reads its receipt.
-- The first positive command is ConnectionOffer (1). Use the exclusive
-- ConnectionReplace bound (2) already loaded for the publication index.
-- The partial index must use the same predicate as the conflict target.
CREATE UNIQUE INDEX durable_offer_name ON durable_operations(connection_id)
    WHERE command<2 AND connection_id IS NOT NULL;
