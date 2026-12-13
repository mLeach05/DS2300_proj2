-- Ratings & Crime: strength of the link between crime density and review scores.
-- Pearson r across neighbourhoods with 10+ rated listings.
SELECT
    COUNT(*)                                              AS n_neighbourhoods,
    ROUND(corr(crimes_per_km2, avg_review_rating), 2)     AS r_rating,
    ROUND(corr(crimes_per_km2, avg_review_location), 2)   AS r_location,
    ROUND(corr(crimes_per_km2, avg_review_value), 2)      AS r_value,
    ROUND(corr(crimes_per_km2, avg_review_cleanliness), 2) AS r_cleanliness
FROM neighbourhood_summary
WHERE n_rated_listings >= 10;
