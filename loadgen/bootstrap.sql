-- Source tables for the Airbnb listings and the Boston crime incidents, plus a
-- read-only login for the ETL jobs. Runs on every loadgen start, so every
-- statement is safe to repeat.
--
-- Columns are in the same order as the CSV headers so COPY can load by position.
-- Every column is TEXT on purpose: the source holds the values exactly as they
-- appear in the files. Types, cleaning, and duplicate checks (so no primary
-- keys here) all happen in Spark in Step 4.

CREATE TABLE IF NOT EXISTS listings
(
    id                                           TEXT,
    listing_url                                  TEXT,
    scrape_id                                    TEXT,
    last_scraped                                 TEXT,
    source                                       TEXT,
    name                                         TEXT,
    description                                  TEXT,
    neighborhood_overview                        TEXT,
    picture_url                                  TEXT,
    host_id                                      TEXT,
    host_url                                     TEXT,
    host_profile_id                              TEXT,
    host_profile_url                             TEXT,
    host_name                                    TEXT,
    host_since                                   TEXT,
    hosts_time_as_user_years                     TEXT,
    hosts_time_as_user_months                    TEXT,
    hosts_time_as_host_years                     TEXT,
    hosts_time_as_host_months                    TEXT,
    host_location                                TEXT,
    host_about                                   TEXT,
    host_response_time                           TEXT,
    host_response_rate                           TEXT,
    host_acceptance_rate                         TEXT,
    host_is_superhost                            TEXT,
    host_thumbnail_url                           TEXT,
    host_picture_url                             TEXT,
    host_neighbourhood                           TEXT,
    host_listings_count                          TEXT,
    host_total_listings_count                    TEXT,
    host_verifications                           TEXT,
    host_has_profile_pic                         TEXT,
    host_identity_verified                       TEXT,
    neighbourhood                                TEXT,
    neighbourhood_cleansed                       TEXT,
    neighbourhood_group_cleansed                 TEXT,
    latitude                                     TEXT,
    longitude                                    TEXT,
    property_type                                TEXT,
    room_type                                    TEXT,
    accommodates                                 TEXT,
    bathrooms                                    TEXT,
    bathrooms_text                               TEXT,
    bedrooms                                     TEXT,
    beds                                         TEXT,
    amenities                                    TEXT,
    price                                        TEXT,
    price_quote_checkin_date                     TEXT,
    price_quote_checkout_date                    TEXT,
    price_quote_total_price                      TEXT,
    price_quote_price_per_night                  TEXT,
    price_quote_raw                              TEXT,
    minimum_nights                               TEXT,
    maximum_nights                               TEXT,
    minimum_minimum_nights                       TEXT,
    maximum_minimum_nights                       TEXT,
    minimum_maximum_nights                       TEXT,
    maximum_maximum_nights                       TEXT,
    minimum_nights_avg_ntm                       TEXT,
    maximum_nights_avg_ntm                       TEXT,
    calendar_updated                             TEXT,
    has_availability                             TEXT,
    availability_30                              TEXT,
    availability_60                              TEXT,
    availability_90                              TEXT,
    availability_365                             TEXT,
    calendar_last_scraped                        TEXT,
    number_of_reviews                            TEXT,
    number_of_reviews_ltm                        TEXT,
    number_of_reviews_l30d                       TEXT,
    availability_eoy                             TEXT,
    number_of_reviews_ly                         TEXT,
    estimated_occupancy_l365d                    TEXT,
    estimated_revenue_l365d                      TEXT,
    first_review                                 TEXT,
    last_review                                  TEXT,
    review_scores_rating                         TEXT,
    review_scores_accuracy                       TEXT,
    review_scores_cleanliness                    TEXT,
    review_scores_checkin                        TEXT,
    review_scores_communication                  TEXT,
    review_scores_location                       TEXT,
    review_scores_value                          TEXT,
    license                                      TEXT,
    instant_bookable                             TEXT,
    calculated_host_listings_count               TEXT,
    calculated_host_listings_count_entire_homes  TEXT,
    calculated_host_listings_count_private_rooms TEXT,
    calculated_host_listings_count_shared_rooms  TEXT,
    reviews_per_month                            TEXT
);

-- One incident_number can appear on several rows (one per offense).
CREATE TABLE IF NOT EXISTS crime
(
    incident_number     TEXT,
    offense_code        TEXT,
    offense_code_group  TEXT,
    offense_description TEXT,
    district            TEXT,
    reporting_area      TEXT,
    shooting            TEXT,
    occurred_on_date    TEXT,
    year                TEXT,
    month               TEXT,
    day_of_week         TEXT,
    hour                TEXT,
    ucr_part            TEXT,
    street              TEXT,
    lat                 TEXT,
    long                TEXT,
    location            TEXT
);

-- etluser can connect and SELECT, nothing else: a leaked ETL credential or a
-- buggy job cannot modify the source system.
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE airbnb TO readonly;
GRANT USAGE ON SCHEMA public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;
GRANT readonly TO etluser;
