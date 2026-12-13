-- +goose Up
CREATE TABLE scheduler (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 grant_number bigint NOT NULL DEFAULT 0
);
INSERT INTO scheduler DEFAULT VALUES;
ALTER TABLE projects ADD COLUMN last_grant bigint NOT NULL DEFAULT 0;
ALTER TABLE recipients ADD COLUMN last_grant bigint NOT NULL DEFAULT 0,
 ADD COLUMN next_class int NOT NULL DEFAULT 0;
ALTER TABLE deliveries ADD COLUMN origin text NOT NULL DEFAULT 'original' CHECK(origin IN ('original','recovery'));
CREATE VIEW reservations AS
 SELECT e.project,e.recipient,e.endpoint,d.id AS delivery,d.generation
 FROM deliveries d JOIN events e ON e.id=d.event WHERE d.state='leased';

-- +goose Down
DROP VIEW reservations;
ALTER TABLE deliveries DROP COLUMN origin;
ALTER TABLE recipients DROP COLUMN last_grant, DROP COLUMN next_class;
ALTER TABLE projects DROP COLUMN last_grant;
DROP TABLE scheduler;
