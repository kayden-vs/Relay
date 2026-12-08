-- +goose Up
CREATE TABLE public.projects (
    id uuid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE public.projects;
