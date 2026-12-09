-- Destination and published rows (domains `destination`, `published`) are looked up by the
-- product, dataset and destination they're for, which sit in details.
CREATE INDEX versions_details_destination_idx ON catalog.versions (
    (details ->> 'product'), (details ->> 'dataset'), (details ->> 'destination_id')
);
