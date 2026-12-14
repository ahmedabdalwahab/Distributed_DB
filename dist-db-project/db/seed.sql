USE ticket_booking;

INSERT INTO users (id, full_name, email) VALUES
    ('11111111-1111-1111-1111-111111111101', 'Alice Hassan',   'alice@example.com'),
    ('11111111-1111-1111-1111-111111111102', 'Omar Khaled',    'omar@example.com'),
    ('11111111-1111-1111-1111-111111111103', 'Nour El-Din',    'nour@example.com'),
    ('11111111-1111-1111-1111-111111111104', 'Salma Tarek',    'salma@example.com'),
    ('11111111-1111-1111-1111-111111111105', 'Youssef Adel',   'youssef@example.com')
ON CONFLICT (email) DO NOTHING;

INSERT INTO events (id, title, venue, event_time, total_seats) VALUES
    ('22222222-2222-2222-2222-222222222201', 'Alexandria Tech Summit 2026',      'Bibliotheca Alexandrina',   '2026-12-28 10:00:00+02', 100),
    ('22222222-2222-2222-2222-222222222202', 'Mediterranean Symphony Concert',   'Alexandria Opera House',    '2027-01-05 20:00:00+02', 100),
    ('22222222-2222-2222-2222-222222222203', 'FCDS Robotics Championship Final', 'Alexandria Stadium Arena',  '2027-01-15 18:00:00+02', 100)
ON CONFLICT (id) DO NOTHING;

INSERT INTO seats (event_id, section, seat_number, price_cents, status)
SELECT
    e.id,
    CASE WHEN s.n <= 20 THEN 'VIP' ELSE 'STANDARD' END AS section,
    CASE
        WHEN s.n <= 20 THEN 'VIP-' || lpad(s.n::STRING, 2, '0')
        ELSE 'STD-' || lpad((s.n - 20)::STRING, 2, '0')
    END AS seat_number,
    CASE WHEN s.n <= 20 THEN 15000 ELSE 5000 END AS price_cents,
    'AVAILABLE'
FROM events e
CROSS JOIN generate_series(1, 100) AS s(n)
WHERE e.id IN (
    '22222222-2222-2222-2222-222222222201',
    '22222222-2222-2222-2222-222222222202',
    '22222222-2222-2222-2222-222222222203'
)
ON CONFLICT (event_id, seat_number) DO NOTHING;
