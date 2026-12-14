-- Version 1 is db/init.sql, which Docker runs on a fresh database. Flyway baselines at 1 and
-- applies everything from here on.

-- When a ride was offered to its current driver, so offers stuck by a crash can be found.
ALTER TABLE rides ADD COLUMN assigned_at TIMESTAMP;

-- Rides that hold their driver: the offer is out, or the trip is under way.
-- Existing double bookings must go before the unique index can be built: keep each driver's
-- newest active ride and cancel the others.
WITH ranked AS (
    SELECT id,
           row_number() OVER (PARTITION BY driver_id ORDER BY requested_at DESC, id DESC) AS rn
    FROM rides
    WHERE driver_id IS NOT NULL
      AND status IN ('driver_assigned', 'accepted', 'en_route', 'arrived', 'in_progress')
)
UPDATE rides r
SET status = 'cancelled', cancelled_at = NOW()
FROM ranked
WHERE r.id = ranked.id AND ranked.rn > 1;

-- The real guard against double booking: Postgres refuses a second active ride for a driver,
-- whatever Redis believes about who is available.
CREATE UNIQUE INDEX rides_one_active_ride_per_driver
    ON rides (driver_id)
    WHERE status IN ('driver_assigned', 'accepted', 'en_route', 'arrived', 'in_progress');

-- drivers.status was never updated when a ride was accepted. Mark drivers on a trip as busy.
UPDATE drivers d
SET status = 'busy'
WHERE d.status = 'available'
  AND EXISTS (
      SELECT 1 FROM rides r
      WHERE r.driver_id = d.id AND r.status IN ('accepted', 'en_route', 'arrived', 'in_progress')
  );
