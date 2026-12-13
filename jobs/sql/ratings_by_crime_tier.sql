-- Ratings & Crime: do higher-crime neighbourhoods get lower review scores?
-- Splits neighbourhoods (10+ rated listings) into low / mid / high thirds by crime density.
WITH eligible AS (
    SELECT
        crimes_per_km2,
        avg_review_rating,
        avg_review_location,
        NTILE(3) OVER (ORDER BY crimes_per_km2) AS crime_tier
    FROM neighbourhood_summary
    WHERE n_rated_listings >= 10
)
SELECT
    crime_tier,
    COUNT(*)                              AS n_neighbourhoods,
    ROUND(AVG(crimes_per_km2), 1)         AS avg_crimes_per_km2,
    ROUND(AVG(avg_review_rating), 3)      AS avg_rating,
    ROUND(AVG(avg_review_location), 3)    AS avg_location_score
FROM eligible
GROUP BY crime_tier
ORDER BY crime_tier;