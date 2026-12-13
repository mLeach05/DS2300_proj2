-- Price & Crime: do higher-crime neighbourhoods charge less?
-- Splits neighbourhoods (10+ listings) into low / mid / high thirds by crime density.
WITH eligible AS (
    SELECT
        crimes_per_km2,
        median_price,
        median_price_entire_home,
        NTILE(3) OVER (ORDER BY crimes_per_km2) AS crime_tier
    FROM neighbourhood_summary
    WHERE n_listings >= 10
)
SELECT
    crime_tier,
    COUNT(*)                                 AS n_neighbourhoods,
    ROUND(AVG(crimes_per_km2), 1)            AS avg_crimes_per_km2,
    ROUND(AVG(median_price), 2)              AS avg_median_price,
    ROUND(AVG(median_price_entire_home), 2)  AS avg_median_price_entire_home
FROM eligible
GROUP BY crime_tier
ORDER BY crime_tier;