-- Price & Crime: strength of the link between crime density and price.
-- Pearson r across neighbourhoods with 10+ listings.
SELECT
    COUNT(*)                                          AS n_neighbourhoods,
    ROUND(corr(crimes_per_km2,  median_price), 2)     AS r_all_crime,
    ROUND(corr(violent_per_km2, median_price), 2)     AS r_violent,
    ROUND(corr(theft_per_km2,   median_price), 2)     AS r_theft,
    ROUND(corr(crimes_per_km2,  median_price_entire_home), 2) AS r_entire_home
FROM neighbourhood_summary
WHERE n_listings >= 10;