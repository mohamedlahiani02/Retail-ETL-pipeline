-- We use a CTE (WITH clause) to find and read ONLY the most recently modified file.
INSERT OVERWRITE de_internship_data_source.bronze_test.cdf_inbound_calendar_hierarchy
WITH source_data AS (
    SELECT
        TO_DATE(CAST(date AS STRING), 'yyyyMMdd') AS day_id,
        week_id,
        week_label,
        period_id,
        period_label,
        quarter_id,
        quarter_label,
        year_id,
        year_label,
        _metadata.file_modification_time
    FROM read_files(
        'abfss://examplecontainer@examplestorageacct.dfs.core.windows.net/dummy_gadget_data/cdf_inbound_calendar_hierarchy/',
        format => 'csv',
        header => true,
        delimiter => '|'
    )
)
SELECT
    day_id,
    week_id,
    week_label,
    period_id,
    period_label,
    quarter_id,
    quarter_label,
    year_id,
    year_label
FROM source_data
-- This is the magic line: It filters the data to ONLY include rows from the newest file
WHERE file_modification_time = (SELECT MAX(file_modification_time) FROM source_data);
