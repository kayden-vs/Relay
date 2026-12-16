-- +goose Up
-- Old workers never captured the previous due time. NULL preserves that uncertainty.
ALTER TABLE attempts ADD COLUMN eligible_at timestamptz;
