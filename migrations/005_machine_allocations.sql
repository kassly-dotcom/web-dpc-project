
-- O1.4: облік активного використання потужності машинами.

CREATE TABLE machine_allocation (
    allocation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    machine_id bigint NOT NULL,
    cycle_id text NOT NULL UNIQUE,
    floor_id bigint NOT NULL REFERENCES floor_power(floor_id),
    power_w integer NOT NULL CHECK (power_w > 0),
    allocated_at timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz
);

CREATE INDEX machine_allocation_active_machine
    ON machine_allocation(machine_id)
    WHERE released_at IS NULL;

CREATE INDEX machine_allocation_active_floor
    ON machine_allocation(floor_id)
    WHERE released_at IS NULL;
