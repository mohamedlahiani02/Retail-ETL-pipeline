-- with the contents of the single most recent CSV file.
INSERT OVERWRITE de_internship_data_source.bronze_test.cdf_inbound_vendor
WITH source_data AS (
    SELECT
        vendor_id,
        vendor_name,
        _metadata.file_modification_time
    FROM read_files(
        'abfss://examplecontainer@examplestorageacct.dfs.core.windows.net/dummy_gadget_data/cdf_inbound_vendor/',
        format => 'csv',
        header => true,
        delimiter => '|'
    )
)
SELECT
    vendor_id,
    vendor_name
FROM source_data
-- Filters the data to ONLY include rows from the newest file in the folder
WHERE file_modification_time = (SELECT MAX(file_modification_time) FROM source_data);
