CREATE TABLE IF NOT EXISTS flights (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flight_number VARCHAR(50) NOT NULL,
    airline VARCHAR(100) NOT NULL,
    origin VARCHAR(10) NOT NULL,
    destination VARCHAR(10) NOT NULL,
    departure_date DATE NOT NULL,
    departure_time TIMESTAMP NOT NULL,
    arrival_time TIMESTAMP NOT NULL,
    total_seats INT NOT NULL CHECK (total_seats > 0),
    available_seats INT NOT NULL CHECK (available_seats >= 0),
    price DECIMAL(10, 2) NOT NULL CHECK (price > 0),
    status VARCHAR(20) NOT NULL,
    UNIQUE (flight_number, departure_date)
);

CREATE TABLE IF NOT EXISTS seat_reservations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flight_id UUID NOT NULL REFERENCES flights(id),
    booking_id UUID NOT NULL UNIQUE,
    seat_count INT NOT NULL CHECK (seat_count > 0),
    status VARCHAR(20) NOT NULL
);

-- Insert some dummy data
INSERT INTO flights (id, flight_number, airline, origin, destination, departure_date, departure_time, arrival_time, total_seats, available_seats, price, status)
VALUES 
('11111111-1111-1111-1111-111111111111', 'SU1234', 'Aeroflot', 'SVO', 'LED', '2026-04-01', '2026-04-01 10:00:00', '2026-04-01 11:30:00', 150, 150, 5000.00, 'SCHEDULED'),
('22222222-2222-2222-2222-222222222222', 'S7123', 'S7 Airlines', 'DME', 'LED', '2026-04-01', '2026-04-01 12:00:00', '2026-04-01 13:30:00', 100, 100, 4500.00, 'SCHEDULED')
ON CONFLICT DO NOTHING;
