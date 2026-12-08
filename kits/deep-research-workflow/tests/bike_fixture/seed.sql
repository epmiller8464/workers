CREATE TABLE booking (
    id INTEGER PRIMARY KEY,
    member TEXT NOT NULL,
    slot TEXT NOT NULL
);
CREATE TABLE seat (booking_id INTEGER NOT NULL REFERENCES booking(id));
CREATE TABLE allocation (booking_id INTEGER NOT NULL REFERENCES booking(id));
CREATE TABLE hold (booking_id INTEGER NOT NULL REFERENCES booking(id));
